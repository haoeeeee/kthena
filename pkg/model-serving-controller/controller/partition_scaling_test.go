/*
Copyright The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func partitionScalingModelServing(name string, mode api.RolloutStrategyType) *api.ModelServing {
	ms := lifecycleMS(name, 1, 1, 0)
	ms.ResourceVersion = "1"
	ms.Spec.SchedulerName = "default-scheduler"
	ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: mode}
	config := api.RollingUpdateConfiguration{
		Partition: ptr.To(intstr.FromInt(5)), MaxUnavailable: ptr.To(intstr.FromInt(1)),
	}
	if mode == api.RoleRollingUpdate {
		ms.Spec.Template.Roles[0].RollingUpdateConfiguration = config
	} else {
		ms.Spec.RolloutStrategy.RollingUpdateConfiguration = &config
	}
	ms.Status.CurrentRevision = utils.ModelServingRevision(ms)
	ms.Status.UpdateRevision = ms.Status.CurrentRevision
	return ms
}

func TestPartitionScaleToZeroTemplateTiming(t *testing.T) {
	for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
		cases := []struct {
			name       string
			settleZero bool
			scaleRole  bool
			wantImage  string
		}{
			{name: "accept template at zero before expansion", settleZero: true, wantImage: "test:v2"},
			{name: "submit template with expansion", wantImage: "test:v1"},
			{name: "accept template with zero Role replicas before expansion", settleZero: true, scaleRole: true, wantImage: "test:v1"},
			{name: "submit template with Role expansion", scaleRole: true, wantImage: "test:v1"},
		}
		for _, tc := range cases {
			if tc.scaleRole && mode != api.RoleRollingUpdate {
				continue
			}
			t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				old := partitionScalingModelServing("partition-zero", mode)
				c := lifecycleController(t, old)
				pod := lifecyclePod(t, c, old, old, 0, "original-v1")
				key := utils.GetNamespaceName(old).String()

				zero := old.DeepCopy()
				zero.Generation++
				if tc.scaleRole {
					zero.Spec.Template.Roles[0].Replicas = ptr.To[int32](0)
				} else {
					zero.Spec.Replicas = ptr.To[int32](0)
				}
				publishZeroScaleTestModelServing(t, c, zero)
				require.NoError(t, c.syncModelServing(ctx, key))
				require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				c.deletePod(pod)
				require.NoError(t, c.syncModelServing(ctx, key))
				pods, err := c.kubeClientSet.CoreV1().Pods(old.Namespace).List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				require.Empty(t, pods.Items, "partition must not retain a replica during explicit scale-to-zero")
				zero, err = c.modelServingClient.WorkloadV1alpha1().ModelServings(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, old.Status.CurrentRevision, zero.Status.CurrentRevision)

				next := zero.DeepCopy()
				next.Generation++
				next.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
				target := utils.ModelServingRevision(next)
				if tc.settleZero {
					publishZeroScaleTestModelServing(t, c, next)
					require.NoError(t, c.syncModelServing(ctx, key))
					next, err = c.modelServingClient.WorkloadV1alpha1().ModelServings(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
					require.NoError(t, err)
					if tc.scaleRole {
						require.Equal(t, old.Status.CurrentRevision, next.Status.CurrentRevision, "zero Role replicas must retain the last completed global baseline")
					} else {
						require.Equal(t, target, next.Status.CurrentRevision, "zero desired Groups can accept a new completed baseline")
					}
					require.Equal(t, target, next.Status.UpdateRevision)
					next = next.DeepCopy()
					next.Generation++
				}
				if tc.scaleRole {
					next.Spec.Template.Roles[0].Replicas = ptr.To[int32](1)
				} else {
					next.Spec.Replicas = ptr.To[int32](1)
				}
				publishZeroScaleTestModelServing(t, c, next)
				require.NoError(t, c.syncModelServing(ctx, key))
				pods, err = c.kubeClientSet.CoreV1().Pods(old.Namespace).List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				require.Len(t, pods.Items, 1)
				require.Equal(t, tc.wantImage, pods.Items[0].Spec.Containers[0].Image)
				wantRevision := old.Status.CurrentRevision
				if tc.settleZero && !tc.scaleRole {
					wantRevision = target
				}
				require.Equal(t, wantRevision, utils.ObjectRevision(&pods.Items[0]))
				partition := next.Spec.RolloutStrategy.RollingUpdateConfiguration
				if mode == api.RoleRollingUpdate {
					partition = &next.Spec.Template.Roles[0].RollingUpdateConfiguration
				}
				require.EqualValues(t, 5, partition.Partition.IntVal, "scaling must preserve the configured ordinal boundary")
			})
		}
	}
}

func TestOversizedPartitionFreezesRolloutUntilLowered(t *testing.T) {
	for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			old := partitionScalingModelServing("partition-freeze", mode)
			next := old.DeepCopy()
			next.Generation++
			next.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
			c := lifecycleController(t, next, old)
			pod := lifecyclePod(t, c, next, old, 0, "protected-v1")
			key := utils.GetNamespaceName(next).String()
			require.NoError(t, c.syncModelServing(ctx, key))
			require.False(t, lifecycleDeletionMatches(c, pod))
			retained, err := c.kubeClientSet.CoreV1().Pods(next.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, pod.UID, retained.UID)
			require.Equal(t, "test:v1", retained.Spec.Containers[0].Image)

			next = next.DeepCopy()
			next.Generation++
			if mode == api.RoleRollingUpdate {
				next.Spec.Template.Roles[0].Partition = ptr.To(intstr.FromInt(0))
			} else {
				next.Spec.RolloutStrategy.RollingUpdateConfiguration.Partition = ptr.To(intstr.FromInt(0))
			}
			publishZeroScaleTestModelServing(t, c, next)
			require.NoError(t, c.syncModelServing(ctx, key))
			require.True(t, lifecycleDeletionMatches(c, pod), "lowering partition must release the old replica for rollout")
		})
	}
}

func TestRolePartitionDoesNotPreventScaleToZero(t *testing.T) {
	ctx := context.Background()
	old := partitionScalingModelServing("role-partition-zero", api.RoleRollingUpdate)
	c := lifecycleController(t, old)
	pod := lifecyclePod(t, c, old, old, 0, "protected-v1")
	zero := old.DeepCopy()
	zero.Generation++
	zero.Spec.Template.Roles[0].Replicas = ptr.To[int32](0)
	publishZeroScaleTestModelServing(t, c, zero)
	require.NoError(t, c.syncModelServing(ctx, utils.GetNamespaceName(zero).String()))
	require.True(t, lifecycleDeletionMatches(c, pod))
	require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
	c.deletePod(pod)
	require.NoError(t, c.syncModelServing(ctx, utils.GetNamespaceName(zero).String()))
	pods, err := c.kubeClientSet.CoreV1().Pods(old.Namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Empty(t, pods.Items)
}

func TestPartitionScaleToZeroRemovesProtectedSurge(t *testing.T) {
	for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
		for _, withFormal := range []bool{false, true} {
			name := "surge only"
			if withFormal {
				name = "formal and surge"
			}
			t.Run(string(mode)+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				old := partitionScalingModelServing("partition-surge-zero", mode)
				zero := old.DeepCopy()
				zero.Generation++
				zero.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
				if mode == api.RoleRollingUpdate {
					zero.Spec.Template.Roles[0].Replicas = ptr.To[int32](0)
					zero.Spec.Template.Roles[0].MaxSurge = ptr.To(intstr.FromInt(1))
				} else {
					zero.Spec.Replicas = ptr.To[int32](0)
					zero.Spec.RolloutStrategy.RollingUpdateConfiguration.MaxSurge = ptr.To(intstr.FromInt(1))
				}
				c := lifecycleController(t, zero, old)
				key := utils.GetNamespaceName(zero)
				var pods []*corev1.Pod
				for _, ordinal := range []int{0, 1} {
					if ordinal == 0 && !withFormal {
						continue
					}
					groupOrdinal, roleOrdinal := ordinal, 0
					if mode == api.RoleRollingUpdate {
						groupOrdinal, roleOrdinal = 0, ordinal
					}
					source := old
					if ordinal == 1 {
						source = zero
					}
					role := source.Spec.Template.Roles[0]
					group := utils.GenerateServingGroupName(zero.Name, groupOrdinal)
					id := utils.GenerateRoleID(role.Name, roleOrdinal)
					revision, hash := utils.ModelServingRevision(source), utils.CalRoleTemplateHash(role)
					pod := utils.GenerateEntryPod(role, zero, group, id, revision, hash)
					pod.UID = types.UID(pod.Name)
					pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
					if ordinal == 1 {
						scope := surgeServingGroup
						if mode == api.RoleRollingUpdate {
							scope = surgeRole
						}
						setSurgeScope(pod, scope)
					}
					_, err := c.kubeClientSet.CoreV1().Pods(zero.Namespace).Create(ctx, pod, metav1.CreateOptions{})
					require.NoError(t, err)
					require.NoError(t, c.podsInformer.GetIndexer().Add(pod))
					c.store.AddRunningPodToServingGroup(key, group, pod.Name, revision, hash, role.Name, id)
					require.NoError(t, c.store.UpdateRoleStatus(key, group, role.Name, id, datastore.RoleRunning))
					require.NoError(t, c.store.UpdateServingGroupStatus(key, group, datastore.ServingGroupRunning))
					pods = append(pods, pod)
				}

				require.NoError(t, c.syncModelServing(ctx, key.String()))
				for _, pod := range pods {
					require.True(t, lifecycleDeletionMatches(c, pod), "explicit scale-to-zero must remove protected formal and temporary instances")
				}
				c.kubeClientSet.(*kubefake.Clientset).ClearActions()
				require.NoError(t, c.syncModelServing(ctx, key.String()))
				for _, pod := range pods {
					require.False(t, lifecycleDeletionMatches(c, pod), "pending deletion must not be issued twice")
					require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
					c.deletePod(pod)
				}
				require.NoError(t, c.syncModelServing(ctx, key.String()))
				remaining, err := c.kubeClientSet.CoreV1().Pods(zero.Namespace).List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				require.Empty(t, remaining.Items, "surge must not keep scale-to-zero pending or be recreated")
			})
		}
	}
}
