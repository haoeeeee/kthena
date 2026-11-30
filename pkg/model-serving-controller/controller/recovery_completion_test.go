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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestCompletionWriteFailureDoesNotBlockHealthyScaleUp(t *testing.T) {
	ctx := context.Background()
	c, ms, pods := memberTestFixture(t, api.RoleRecreate)
	kube := c.kubeClientSet.(*kubefake.Clientset)
	for _, pod := range pods {
		pod.Status.Phase = "Running"
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
		_, err := kube.CoreV1().Pods(ms.Namespace).Update(ctx, pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
	}
	latest := ms.DeepCopy()
	*latest.Spec.Replicas = 2
	latest.Generation++
	_, err := c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, latest, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, c.modelServingsInformer.GetIndexer().Update(latest))
	kube.PrependReactor("patch", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("injected completion marker conflict")
	})
	err = c.syncModelServing(ctx, ms.Namespace+"/"+ms.Name)
	require.NoError(t, err)
	current, listErr := kube.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, listErr)
	found := false
	for _, pod := range current.Items {
		found = found || pod.Labels[api.GroupNameLabelKey] == ms.Name+"-1"
	}
	require.True(t, found, "completion conflicts must not starve SG scale-up")

}

func TestInterruptedRoleRolloutDoesNotExpandToWholeSG(t *testing.T) {
	ctx := context.Background()
	c, ms, _ := memberTestFixture(t, api.ServingGroupRecreate)
	c.podGroupManager = &fakePodGroupManager{}
	old := ms.DeepCopy()
	group := ms.Name + "-0"
	for _, role := range ms.Spec.Template.Roles {
		require.NoError(t, c.markRoleCreated(ctx, ms, group, role.Name, role.Name+"-0"))
	}
	latest := ms.DeepCopy()
	latest.Generation++
	latest.Spec.RolloutStrategy.Type = api.RoleRollingUpdate
	latest.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
	_, err := c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, latest, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, c.modelServingsInformer.GetIndexer().Update(latest))
	_, err = utils.CreateControllerRevision(ctx, c.kubeClientSet, c.controllerRevisionLister, latest, utils.ModelServingRevision(latest), latest.Spec.Template.Roles)
	require.NoError(t, err)
	kube := c.kubeClientSet.(*kubefake.Clientset)
	kube.PrependReactor("patch", "pods", func(a kubetesting.Action) (bool, runtime.Object, error) {
		action := a.(kubetesting.PatchAction)
		if action.GetName() == group+"-prefill-0-1" && strings.Contains(string(action.GetPatch()), "deletion-scope") {
			return true, nil, fmt.Errorf("old leader stops halfway through Role rollout marking")
		}
		return false, nil, nil
	})
	kube.ClearActions()
	require.Error(t, c.manageRollingUpdate(ctx, latest, utils.ModelServingRevision(latest), nil))
	require.Empty(t, patchContractDeletes(kube), "all markers are written before DELETE starts")
	live, err := kube.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	next := lifecycleController(t, latest, old)
	next.podGroupManager = &fakePodGroupManager{}
	nextKube := next.kubeClientSet.(*kubefake.Clientset)
	for i := range live.Items {
		pod := live.Items[i].DeepCopy()
		require.NoError(t, nextKube.Tracker().Add(pod))
		require.NoError(t, next.podsInformer.GetIndexer().Add(pod))
		if utils.GetRoleName(pod) == "prefill" {
			require.Empty(t, pod.Annotations[roleCreationCompleteAnnotation])
		} else {
			require.Equal(t, "true", pod.Annotations[roleCreationCompleteAnnotation])
		}
		next.store.AddServingGroupAndRole(utils.GetNamespaceName(latest), group, utils.ObjectRevision(pod), utils.ObjectRoleTemplateHash(pod), utils.GetRoleName(pod), utils.GetRoleID(pod))
	}
	err = next.syncModelServing(ctx, latest.Namespace+"/"+latest.Name)
	require.NoError(t, err)
	deletes := patchContractDeletes(nextKube)
	require.Contains(t, deletes, group+"-prefill-0-0")
	require.NotContains(t, deletes, group+"-other-0-0")
	require.NotContains(t, deletes, group+"-other-0-1")
}

func TestMarkedHistoricalRolesRespectPartitionAndWorkerLayout(t *testing.T) {
	for _, strategy := range []api.RolloutStrategyType{api.RoleRollingUpdate, api.ServingGroupRollingUpdate} {
		for _, sizes := range [][2]int32{{0, 1}, {1, 2}, {2, 1}, {1, 0}} {
			t.Run(fmt.Sprintf("%s/%d-%d", strategy, sizes[0], sizes[1]), func(t *testing.T) {
				ctx := context.Background()
				c, old, ms := workerLayoutFixture(t, sizes[0], sizes[1], strategy)
				old.ResourceVersion = "1"
				for i := 0; i < 3; i++ {
					require.NoError(t, c.markRoleCreated(ctx, old, "layout-0", "prefill", fmt.Sprintf("prefill-%d", i)))
				}
				latest := ms.DeepCopy()
				latest.ResourceVersion = "2"
				latest.Generation++
				if strategy == api.RoleRollingUpdate {
					latest.Spec.Template.Roles[0].Partition = ptr.To(intstr.FromInt(3))
				} else {
					latest.Spec.RolloutStrategy.RollingUpdateConfiguration = &api.RollingUpdateConfiguration{Partition: ptr.To(intstr.FromInt(1))}
				}
				_, err := c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, latest, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.NoError(t, c.modelServingsInformer.GetIndexer().Update(latest))
				patchContractRefreshCache(t, c, ms.Namespace)
				c.store = datastore.New()
				c.members = memberObservations{}
				for _, obj := range c.podsInformer.GetIndexer().List() {
					pod := obj.(*corev1.Pod)
					c.store.AddServingGroupAndRole(utils.GetNamespaceName(latest), "layout-0", utils.ObjectRevision(pod), utils.ObjectRoleTemplateHash(pod), utils.GetRoleName(pod), utils.GetRoleID(pod))
				}
				kube := c.kubeClientSet.(*kubefake.Clientset)
				kube.ClearActions()
				require.NoError(t, c.syncModelServing(ctx, latest.Namespace+"/"+latest.Name))
				require.Empty(t, patchContractDeletes(kube), "complete old layouts protected by partition cannot be mistaken for member loss")
			})
		}
	}
}

func TestMarkedRoleRecoveryAfterRestart(t *testing.T) {
	for _, policy := range []api.RecoveryPolicy{api.RoleRecreate, api.ServingGroupRecreate} {
		for _, markers := range []string{"complete", "partial", "absent", "legacy"} {
			for _, missingIndex := range []int{0, 1} {
				for _, surge := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/missing=%d/surge=%t", policy, markers, missingIndex, surge), func(t *testing.T) {
						ctx := context.Background()
						ms := lifecycleMS("marked-restart", 2, 1, 0)
						ms.ResourceVersion, ms.Spec.RecoveryPolicy = "1", policy
						ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: api.RoleRollingUpdate}
						role := &ms.Spec.Template.Roles[0]
						role.WorkerReplicas = 2
						role.WorkerTemplate = role.EntryTemplate.DeepCopy()
						role.MaxSurge = ptr.To(intstr.FromInt(1))
						other := role.DeepCopy()
						other.Name, other.WorkerReplicas = "other", 0
						ms.Spec.Template.Roles = append(ms.Spec.Template.Roles, *other)
						c := lifecycleController(t, ms)
						kube := c.kubeClientSet.(*kubefake.Clientset)
						created := 0
						kube.PrependReactor("create", "pods", func(a kubetesting.Action) (bool, runtime.Object, error) {
							created++
							pod := a.(kubetesting.CreateAction).GetObject().(*corev1.Pod)
							pod.UID = types.UID(fmt.Sprintf("%s-%d", pod.Name, created))
							return false, nil, nil
						})
						revision, group := utils.ModelServingRevision(ms), ms.Name+"-0"
						for ordinal := 0; ordinal < 2; ordinal++ {
							require.NoError(t, c.CreatePodsForServingGroup(ctx, ms, ordinal, revision, ms.Spec.Template.Roles))
						}
						original, err := kube.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
						require.NoError(t, err)
						if surge {
							role := *ms.Spec.Template.Roles[0].DeepCopy()
							require.NoError(t, c.CreatePodsByRole(ctx, role, ms, 1, 0, revision, utils.CalRoleTemplateHash(role), surgeRole))
						}
						missing := utils.GeneratePodName(group, "prefill-0", missingIndex)
						for i := range original.Items {
							pod := &original.Items[i]
							if pod.Labels[api.GroupNameLabelKey] == group && utils.GetRoleName(pod) == "prefill" {
								switch markers {
								case "partial":
									if pod.Name == utils.GeneratePodName(group, "prefill-0", 2) {
										delete(pod.Annotations, roleCreationCompleteAnnotation)
									}
								case "absent", "legacy":
									delete(pod.Annotations, roleCreationCompleteAnnotation)
									if markers == "legacy" {
										pod.Annotations[roleCreatedAnnotation] = "true"
									}
								}
							} else {
								// SG recovery only needs completion evidence from the missing Role.
								delete(pod.Annotations, roleCreationCompleteAnnotation)
							}
							_, err := kube.CoreV1().Pods(ms.Namespace).Update(ctx, pod, metav1.UpdateOptions{})
							require.NoError(t, err)
						}
						require.NoError(t, kube.CoreV1().Pods(ms.Namespace).Delete(ctx, missing, metav1.DeleteOptions{}))
						// Rebuild from surviving Pods, with no deletion callback or old process state.
						c.store, c.members = datastore.New(), memberObservations{}
						patchContractRefreshCache(t, c, ms.Namespace)
						for _, obj := range c.podsInformer.GetIndexer().List() {
							pod := obj.(*corev1.Pod)
							c.store.AddServingGroupAndRole(utils.GetNamespaceName(ms), pod.Labels[api.GroupNameLabelKey], utils.ObjectRevision(pod), utils.ObjectRoleTemplateHash(pod), utils.GetRoleName(pod), utils.GetRoleID(pod))
						}
						roles, err := c.store.GetRoleList(utils.GetNamespaceName(ms), group, "prefill")
						require.NoError(t, err)
						require.NotEmpty(t, roles)
						require.Equal(t, datastore.RoleCreating, roles[0].Status)
						require.False(t, roles[0].Initialized)
						kube.ClearActions()
						require.NoError(t, c.syncModelServing(ctx, ms.Namespace+"/"+ms.Name))
						for i := range original.Items {
							pod := &original.Items[i]
							if pod.Name == missing {
								continue
							}
							wantDelete := markers == "complete" && pod.Labels[api.GroupNameLabelKey] == group &&
								(policy == api.ServingGroupRecreate || utils.GetRoleName(pod) == "prefill")
							require.Equal(t, wantDelete, lifecycleDeletionMatches(c, pod), "original Pod %s", pod.Name)
						}
						if markers != "complete" {
							_, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, missing, metav1.GetOptions{})
							require.NoError(t, err, "an unmarked or partly marked Role should refill its missing Pod")
						}
					})
				}
			}
		}
	}
}
