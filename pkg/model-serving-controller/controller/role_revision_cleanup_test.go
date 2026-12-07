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
	"testing"

	"github.com/stretchr/testify/require"
	kthenafake "github.com/volcano-sh/kthena/client-go/clientset/versioned/fake"
	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	revisiontest "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils/test"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestIndependentRoleUpdatesReleaseObsoleteGroupRevision(t *testing.T) {
	ctx := context.Background()
	ms := createStandardModelServing("independent-history", 1, 1)
	ms.UID = "owner"
	ms.Spec.RevisionHistoryLimit = ptr.To[int32](0)
	ms.Spec.RolloutStrategy = &workload.RolloutStrategy{Type: workload.RoleRollingUpdate}
	second := *ms.Spec.Template.Roles[0].DeepCopy()
	second.Name = "decode"
	ms.Spec.Template.Roles = append(ms.Spec.Template.Roles, second)
	c := newRevisionTestController(t, ms)
	client := c.kubeClientSet.(*kubefake.Clientset)
	key, group := utils.GetNamespaceName(ms), ms.Name+"-0"
	roleRevisions := []string{utils.ModelServingRevision(ms), utils.ModelServingRevision(ms)}
	initialRevision := roleRevisions[0]

	for stage := 0; stage < 3; stage++ {
		if stage > 0 {
			ms = ms.DeepCopy()
			ms.Generation++
			ms.Spec.Template.Roles[stage-1].EntryTemplate.Spec.Containers[0].Image = "updated:v2"
			var err error
			ms, err = c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, ms, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NoError(t, c.modelServingsInformer.GetIndexer().Update(ms))
		}
		target := utils.ModelServingRevision(ms)
		_, err := utils.CreateControllerRevision(ctx, client, revisiontest.ControllerRevisions(client), ms, target, ms.Spec.Template.Roles)
		require.NoError(t, err)
		for i, role := range ms.Spec.Template.Roles {
			if stage > 0 && i != stage-1 {
				continue
			}
			if stage > 0 {
				id := utils.GenerateRoleID(role.Name, 0)
				podName := utils.GeneratePodName(group, id, 0)
				pod, err := c.podsLister.Pods(ms.Namespace).Get(podName)
				require.NoError(t, err)
				require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				require.NoError(t, client.CoreV1().Pods(ms.Namespace).Delete(ctx, podName, metav1.DeleteOptions{}))
				c.store.DeleteRunningPodFromServingGroup(key, group, podName)
				c.store.DeleteRole(key, group, role.Name, id)
			}
			roleRevisions[i] = target
			pod := addReadyLegacyGroupToController(t, c, ms, role, 0, target)
			_, err = client.CoreV1().Pods(ms.Namespace).Create(ctx, pod.DeepCopy(), metav1.CreateOptions{})
			require.NoError(t, err)
		}
		before, err := client.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		for attempt := 0; attempt < 2; attempt++ {
			require.NoError(t, c.UpdateModelServingStatus(ms, target))
			ms, err = c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Get(ctx, ms.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.NoError(t, c.modelServingsInformer.GetIndexer().Update(ms))
		}
		require.Equal(t, target, ms.Status.CurrentRevision)
		require.Equal(t, target, ms.Status.UpdateRevision)
		groupRevision, exists := c.store.GetServingGroupRevision(key, group)
		require.True(t, exists)
		require.Equal(t, target, groupRevision, "stage %d: completed Role rollout advances the group baseline", stage)
		for i, role := range ms.Spec.Template.Roles {
			roles, err := c.store.GetRoleList(key, group, role.Name)
			require.NoError(t, err)
			require.Len(t, roles, 1)
			require.Equal(t, roleRevisions[i], roles[0].Revision, "do not relabel unchanged Roles")
		}
		after, err := client.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		require.Equal(t, before.Items, after.Items, "status and history cleanup must not mutate Pods")
		history, err := client.AppsV1().ControllerRevisions(ms.Namespace).List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		wantCount := 2
		if stage == 0 {
			wantCount = 1
		}
		require.Len(t, history.Items, wantCount)
		if stage == 2 {
			obsolete, err := utils.GetControllerRevision(ctx, client, ms, initialRevision)
			require.NoError(t, err)
			require.Nil(t, obsolete)
		}
	}
}

func TestGroupRevisionPromotionPreservesUnfinishedHistory(t *testing.T) {
	for _, scenario := range []string{"not-ready", "partition", "missing-role", "deleting-group", "unknown-history", "all-zero", "serving-group", "live-terminating-pod", "status-write-failure"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			ms := createStandardModelServing("retained-history", 1, 1)
			ms.UID = "owner"
			ms.Spec.RevisionHistoryLimit = ptr.To[int32](0)
			ms.Spec.RolloutStrategy = &workload.RolloutStrategy{Type: workload.RoleRollingUpdate}
			old := ms.DeepCopy()
			ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "updated:v2"
			if scenario == "serving-group" {
				ms.Spec.RolloutStrategy.Type = workload.ServingGroupRollingUpdate
			}
			if scenario == "partition" {
				ms.Spec.Template.Roles[0].Partition = ptr.To(intstr.FromInt(1))
			}
			if scenario == "all-zero" {
				ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](0)
			}
			target := utils.ModelServingRevision(ms)
			// Already-converged status must not hide a stale group baseline, or
			// provide permission to promote an unfinished group.
			ms.Status.CurrentRevision, ms.Status.UpdateRevision = target, target
			c := newRevisionTestController(t, ms)
			client := c.kubeClientSet.(*kubefake.Clientset)
			for name, roles := range map[string][]workload.Role{"old": old.Spec.Template.Roles, target: ms.Spec.Template.Roles} {
				_, err := utils.CreateControllerRevision(ctx, client, revisiontest.ControllerRevisions(client), ms, name, roles)
				require.NoError(t, err)
			}
			key, group := utils.GetNamespaceName(ms), ms.Name+"-0"
			c.store.AddServingGroup(key, 0, "old")
			if scenario != "missing-role" && scenario != "all-zero" {
				role, revision := ms.Spec.Template.Roles[0], target
				if scenario == "partition" {
					role, revision = old.Spec.Template.Roles[0], "old"
				} else if scenario == "unknown-history" {
					revision = "missing-history"
				}
				pod := addReadyLegacyGroupToController(t, c, ms, role, 0, revision)
				if scenario == "not-ready" {
					require.NoError(t, c.store.UpdateRoleStatus(key, group, role.Name, utils.GenerateRoleID(role.Name, 0), datastore.RoleCreating))
				}
				_, err := client.CoreV1().Pods(ms.Namespace).Create(ctx, pod.DeepCopy(), metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if scenario == "deleting-group" {
				require.NoError(t, c.store.UpdateServingGroupStatus(key, group, datastore.ServingGroupDeleting))
			}
			if scenario == "live-terminating-pod" {
				// A live API reference not yet in the informer still protects its
				// history, even if cached observations allow baseline promotion.
				pod := utils.GenerateEntryPod(old.Spec.Template.Roles[0], ms, group, "prefill-1", "old", "old-hash")
				pod.DeletionTimestamp = ptr.To(metav1.Now())
				pod.Finalizers = []string{"test.example/hold"}
				_, err := client.CoreV1().Pods(ms.Namespace).Create(ctx, pod, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if scenario == "status-write-failure" {
				c.modelServingClient.(*kthenafake.Clientset).PrependReactor("update", "modelservings", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, fmt.Errorf("injected status write failure")
				})
			}
			err := c.UpdateModelServingStatus(ms, target)
			if scenario == "status-write-failure" {
				require.ErrorContains(t, err, "injected status write failure")
			} else {
				require.NoError(t, err)
			}
			groupRevision, exists := c.store.GetServingGroupRevision(key, group)
			require.True(t, exists)
			want := "old"
			if scenario == "live-terminating-pod" {
				want = target
			}
			require.Equal(t, want, groupRevision, "%s must retain its recovery baseline", scenario)
			history, err := utils.GetControllerRevision(ctx, client, ms, "old")
			require.NoError(t, err)
			require.NotNil(t, history, "retain pending recovery and live Pod history")
			if scenario == "live-terminating-pod" {
				require.NoError(t, client.CoreV1().Pods(ms.Namespace).Delete(ctx, ms.Name+"-0-prefill-1-0", metav1.DeleteOptions{}))
				require.NoError(t, c.UpdateModelServingStatus(ms, target))
				history, err = utils.GetControllerRevision(ctx, client, ms, "old")
				require.NoError(t, err)
				require.Nil(t, history, "retry cleanup once the last live reference disappears")
			}
		})
	}
}
