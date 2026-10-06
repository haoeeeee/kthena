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
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMissingHistoryAllowsOnlyProvenLaterChanges(t *testing.T) {
	old := createStandardModelServing("missing", 3, 1)
	old.UID = "missing-uid"
	old.Generation = 1
	decode := *old.Spec.Template.Roles[0].DeepCopy()
	decode.Name = "decode"
	old.Spec.Template.Roles = append(old.Spec.Template.Roles, decode)
	old.Status.UpdateRevision = "opaque-legacy"
	c := newRevisionTestController(t, old)
	t.Cleanup(c.workqueue.ShutDown)
	for _, role := range old.Spec.Template.Roles {
		addReadyLegacyGroupToController(t, c, old, role, 0, "opaque-legacy")
	}
	ctx := c.withRevisionHistory(context.Background(), old)
	checkpoint, err := c.revisionHistory(ctx, old).desiredRevision(ctx)
	require.NoError(t, err)
	groups, err := c.store.GetServingGroupByModelServing(utils.GetNamespaceName(old))
	require.NoError(t, err)
	require.Equal(t, templateUnknown, c.compareServingGroupTemplate(ctx, old, groups[0], checkpoint), "upgrade alone cannot authorize deletion")
	cr, err := utils.GetControllerRevision(ctx, c.kubeClientSet, old, "opaque-legacy")
	require.NoError(t, err)
	require.Nil(t, cr, "must not invent old history")
	ms := old.DeepCopy()
	ms.Status.UpdateRevision = checkpoint
	ms.Generation++
	ms.Spec.Template.Roles[1].EntryTemplate.Spec.Containers[0].Image = "decode:v2"
	ctx = c.withRevisionHistory(context.Background(), ms)
	target, err := c.revisionHistory(ctx, ms).desiredRevision(ctx)
	require.NoError(t, err)
	require.Equal(t, templateDifferent, c.compareServingGroupTemplate(ctx, ms, groups[0], target))
	// Fresh history context and a status already pointing at the target model a restart.
	ms.Status.UpdateRevision = target
	ctx = c.withRevisionHistory(context.Background(), ms)
	require.Equal(t, templateDifferent, c.compareServingGroupTemplate(ctx, ms, groups[0], target))
	ms.Spec.RolloutStrategy = &workloadv1alpha1.RolloutStrategy{Type: workloadv1alpha1.RoleRollingUpdate}
	selected, _, err := c.rolesToDeleteForRoleRollingUpdateInRound(ctx, ms, groups[0], nil)
	require.NoError(t, err)
	require.Equal(t, []roleToDelete{{roleName: "decode", roleID: "decode-0"}}, selected, "unmodified prefill must not be replaced")
	require.Equal(t, datastore.RoleRunning, c.store.GetRoleStatus(utils.GetNamespaceName(ms), groups[0].Name, "prefill", "prefill-0"))
}
func TestStatusRejectsNewGenerationAfterOldReconcile(t *testing.T) {
	ms := createStandardModelServing("generation", 0, 1)
	ms.UID = "generation-uid"
	ms.Generation = 1
	c := newRevisionTestController(t, ms)
	t.Cleanup(c.workqueue.ShutDown)
	latest := ms.DeepCopy()
	latest.Generation = 2
	latest.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "v2"
	require.NoError(t, c.modelServingsInformer.GetIndexer().Update(latest))
	require.Error(t, c.updateModelServingStatusInRound(context.Background(), ms, utils.ModelServingRevision(ms), nil))
	stored, err := c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Get(context.Background(), ms.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Zero(t, stored.Status.ObservedGeneration)
}

func addReadyLegacyGroupToController(
	t *testing.T,
	controller *ModelServingController,
	ms *workloadv1alpha1.ModelServing,
	role workloadv1alpha1.Role,
	ordinal int,
	revision string,
) *corev1.Pod {
	t.Helper()
	groupName := utils.GenerateServingGroupName(ms.Name, ordinal)
	roleID := utils.GenerateRoleID(role.Name, 0)
	pod := utils.GenerateEntryPod(*role.DeepCopy(), ms, groupName, roleID, revision, "legacy-role-hash")
	pod.UID = types.UID(fmt.Sprintf("%s-uid", pod.Name))
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, controller.podsInformer.GetIndexer().Add(pod))
	_, apiErr := controller.kubeClientSet.CoreV1().Pods(ms.Namespace).Create(context.Background(), pod.DeepCopy(), metav1.CreateOptions{})
	require.NoError(t, apiErr)
	key := utils.GetNamespaceName(ms)
	controller.store.AddRunningPodToServingGroup(key, groupName, pod.Name, revision, "legacy-role-hash", role.Name, roleID)
	require.NoError(t, controller.store.UpdateRoleStatus(key, groupName, role.Name, roleID, datastore.RoleRunning))
	require.NoError(t, controller.store.UpdateServingGroupStatus(key, groupName, datastore.ServingGroupRunning))
	return pod
}

func TestSemanticTerminatingCapacityChecksEveryPod(t *testing.T) {
	old := createStandardModelServing("semantic-terminating", 1, 1)
	old.UID = "semantic-terminating-uid"
	old.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Mi")}
	ms := old.DeepCopy()
	ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("4194304")
	c := newRevisionTestController(t, ms)
	_, err := utils.CreateControllerRevision(context.Background(), c.kubeClientSet, ms, "equal", old.Spec.Template.Roles)
	require.NoError(t, err)
	recordDifferentRevision(t, c, ms, "different")
	pod := addReadyLegacyGroupToController(t, c, ms, old.Spec.Template.Roles[0], 0, "equal")
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
	group := datastore.ServingGroup{Name: "semantic-terminating-0", Revision: "equal"}
	ctx := c.withRevisionHistory(context.Background(), ms)
	assert.Equal(t, templateEquivalent, c.terminatingRoleReplicas(ctx, ms, group)["prefill"][0])
	worker := pod.DeepCopy()
	worker.Name = "semantic-terminating-0-prefill-0-1"
	worker.Labels[workloadv1alpha1.RevisionLabelKey] = "different"
	require.NoError(t, c.podsInformer.GetIndexer().Add(worker))
	assert.Equal(t, templateDifferent, c.terminatingRoleReplicas(ctx, ms, group)["prefill"][0])
	// Live mixed observations must also remain old, even when the cached entry
	// comparison is equal to the target.
	role := datastore.Role{Name: "prefill-0", Revision: "equal", RoleTemplateHash: "opaque"}
	assert.Equal(t, templateDifferent, c.compareRoleTemplate(ctx, ms, group, "prefill", role))
	worker.Labels[workloadv1alpha1.RevisionLabelKey] = "equal"
	require.NoError(t, c.podsInformer.GetIndexer().Update(worker))
	assert.Equal(t, templateEquivalent, c.compareRoleTemplate(ctx, ms, group, "prefill", role))
}

func TestUnresolvedHistorySchedulesRetry(t *testing.T) {
	ms := createStandardModelServing("history-retry", 1, 1)
	ms.UID = "retry-uid"
	c := newRevisionTestController(t, ms)
	t.Cleanup(c.workqueue.ShutDown)
	_, err := c.revisionHistory(context.Background(), ms).roles(context.Background(), "missing")
	require.Error(t, err)
	require.Eventually(t, func() bool { return c.workqueue.Len() > 0 }, 7*time.Second, 20*time.Millisecond)
}
