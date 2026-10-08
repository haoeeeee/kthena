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
	"testing"
)

func TestInstanceLifecycle_SurgeContractionRespectsTotalDeletionBudget(t *testing.T) {
	for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
		for _, targetUnavailable := range []int{2, 1} {
			for _, pending := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/targetUnavailable=%d/pending=%t", mode, targetUnavailable, pending), func(t *testing.T) {
					ctx := context.Background()
					old := lifecycleMS("surge-contraction", 2, 1, 2)
					old.ResourceVersion = "1"
					old.Spec.RolloutStrategy.Type = mode
					if mode == api.RoleRollingUpdate {
						old.Spec.Replicas = ptr.To[int32](1)
						old.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
						old.Spec.Template.Roles[0].MaxUnavailable = ptr.To(intstr.FromInt(1))
						old.Spec.Template.Roles[0].MaxSurge = ptr.To(intstr.FromInt(2))
					}
					ms := old.DeepCopy()
					ms.Generation++
					ms.Spec.RolloutStrategy.RollingUpdateConfiguration.MaxSurge = ptr.To(intstr.FromInt(0))
					if mode == api.RoleRollingUpdate {
						ms.Spec.Template.Roles[0].MaxSurge = ptr.To(intstr.FromInt(0))
					}
					ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
					c := lifecycleController(t, ms, old)
					var extra []*corev1.Pod
					for i := 0; i < 4; i++ {
						template := ms
						if i >= 2 {
							template = old
						}
						group, id, scope := fmt.Sprintf("surge-contraction-%d", i), "prefill-0", surgeServingGroup
						if mode == api.RoleRollingUpdate {
							group, id, scope = "surge-contraction-0", fmt.Sprintf("prefill-%d", i), surgeRole
						}
						role := *template.Spec.Template.Roles[0].DeepCopy()
						revision, hash := utils.ModelServingRevision(template), utils.CalRoleTemplateHash(role)
						pod := utils.GenerateEntryPod(role, ms, group, id, revision, hash)
						pod.UID, pod.ResourceVersion = types.UID(fmt.Sprintf("pod-%d", i)), "1"
						if pending && i == 3 {
							now := metav1.Now()
							pod.DeletionTimestamp = &now
						}
						ready := i < 2 && i >= targetUnavailable
						condition, roleState, groupState := corev1.ConditionFalse, datastore.RoleCreating, datastore.ServingGroupCreating
						if ready {
							condition, roleState, groupState = corev1.ConditionTrue, datastore.RoleRunning, datastore.ServingGroupRunning
						}
						pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: condition}}}
						if i >= 2 {
							setSurgeScope(pod, scope)
							extra = append(extra, pod)
						}
						_, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Create(ctx, pod, metav1.CreateOptions{})
						require.NoError(t, err)
						require.NoError(t, c.podsInformer.GetIndexer().Add(pod))
						c.store.AddServingGroupAndRole(utils.GetNamespaceName(ms), group, revision, hash, "prefill", id)
						if ready {
							c.store.AddRunningPodToServingGroup(utils.GetNamespaceName(ms), group, pod.Name, revision, hash, "prefill", id)
						}
						require.NoError(t, c.store.UpdateRoleStatus(utils.GetNamespaceName(ms), group, "prefill", id, roleState))
						require.NoError(t, c.store.UpdateServingGroupStatus(utils.GetNamespaceName(ms), group, groupState))
					}
					c.kubeClientSet.(*kubefake.Clientset).ClearActions()
					if mode == api.ServingGroupRollingUpdate {
						require.NoError(t, c.syncServingGroupReplicas(ctx, ms, utils.ModelServingRevision(ms)))
					} else {
						require.NoError(t, c.syncRoleReplicas(ctx, ms, utils.ModelServingRevision(ms), nil))
					}
					// Include rolling replacement as well as replica reconciliation.
					require.NoError(t, c.manageRollingUpdate(ctx, ms, utils.ModelServingRevision(ms)))
					deleted := 0
					for _, pod := range extra {
						if lifecycleDeletionMatches(c, pod) {
							deleted++
						}
					}
					budget := 4 - 1 - targetUnavailable
					if pending {
						budget--
					}
					t.Logf("temporary deletions=%d; contract maxScaleDown=4-1-%d=%d", deleted, targetUnavailable, budget)
					require.Equal(t, min(2, budget), deleted)
				})
			}
		}
	}
}

func TestRevisionErrorPreservesLegalSurgeOnCorruptHistory(t *testing.T) {
	ctx := context.Background()
	old := lifecycleMS("surge-error", 1, 0, 1)
	old.ResourceVersion = "1"
	ms := old.DeepCopy()
	ms.Generation++
	ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
	c := lifecycleController(t, ms, old)
	lifecyclePod(t, c, ms, old, 0, "stable")
	surge := lifecyclePod(t, c, ms, ms, 1, "surge")
	surge.Annotations = map[string]string{surgeAnnotation: surgeServingGroup}
	surge.Status.Conditions[0].Status = corev1.ConditionFalse
	_, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Update(ctx, surge, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, c.podsInformer.GetIndexer().Update(surge))
	require.NoError(t, c.store.UpdateServingGroupStatus(utils.GetNamespaceName(ms), ms.Name+"-1", datastore.ServingGroupCreating))
	revision := utils.ModelServingRevision(ms)
	cr, err := utils.GetControllerRevision(ctx, c.kubeClientSet, ms, revision)
	require.NoError(t, err)
	cr.Data.Raw = []byte(`{"data":"invalid"}`)
	_, err = c.kubeClientSet.AppsV1().ControllerRevisions(ms.Namespace).Update(ctx, cr, metav1.UpdateOptions{})
	require.NoError(t, err)
	c.kubeClientSet.(*kubefake.Clientset).ClearActions()
	require.Error(t, c.syncModelServing(ctx, namespacedKey(ms.Namespace, ms.Name)))
	require.False(t, lifecycleDeletionMatches(c, surge), "unchanged replicas plus allowed target surge is not an explicit scale-down")
}
