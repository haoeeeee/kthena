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
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"testing"
)

func lifecycleMS(name string, n, u, s int32) *api.ModelServing {
	ms := createStandardModelServing(name, n, 1)
	ms.UID = types.UID(name + "-uid")
	ms.Generation = 1
	ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: api.ServingGroupRollingUpdate,
		RollingUpdateConfiguration: &api.RollingUpdateConfiguration{
			MaxUnavailable: ptr.To(intstr.FromInt32(u)), MaxSurge: ptr.To(intstr.FromInt32(s)),
		}}
	ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v1"
	return ms
}

func lifecycleController(t *testing.T, ms *api.ModelServing, histories ...*api.ModelServing) *ModelServingController {
	t.Helper()
	c := newRevisionTestController(t, ms)
	c.recorder = record.NewFakeRecorder(1000)
	c.initialSync.Store(true)
	t.Cleanup(c.workqueue.ShutDown)
	for _, historical := range append(histories, ms) {
		_, err := utils.CreateControllerRevision(context.Background(), c.kubeClientSet, historical, utils.ModelServingRevision(historical), historical.Spec.Template.Roles)
		require.NoError(t, err)
	}
	return c
}

func lifecyclePod(t *testing.T, c *ModelServingController, ms, template *api.ModelServing, group int, uid string) *corev1.Pod {
	t.Helper()
	role := *template.Spec.Template.Roles[0].DeepCopy()
	groupName := utils.GenerateServingGroupName(ms.Name, group)
	hash, revision := utils.CalRoleTemplateHash(role), utils.ModelServingRevision(template)
	pod := utils.GenerateEntryPod(role, ms, groupName, "prefill-0", revision, hash)
	pod.UID = types.UID(uid)
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	_, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, c.podsInformer.GetIndexer().Add(pod))
	key := utils.GetNamespaceName(ms)
	c.store.AddRunningPodToServingGroup(key, groupName, pod.Name, revision, hash, "prefill", "prefill-0")
	require.NoError(t, c.store.UpdateRoleStatus(key, groupName, "prefill", "prefill-0", datastore.RoleRunning))
	require.NoError(t, c.store.UpdateServingGroupStatus(key, groupName, datastore.ServingGroupRunning))
	return pod
}

func lifecycleDeletionMatches(c *ModelServingController, pod *corev1.Pod) bool {
	for _, action := range c.kubeClientSet.(*kubefake.Clientset).Actions() {
		if action.Matches("delete", "pods") && action.(kubetesting.DeleteAction).GetName() == pod.Name {
			return true
		}
		if action.Matches("delete-collection", "pods") {
			if action.(kubetesting.DeleteCollectionAction).GetListRestrictions().Labels.Matches(labels.Set(pod.Labels)) {
				return true
			}
		}
	}
	return false
}

func TestProtectedBudgetLive(t *testing.T) {
	ctx := context.Background()
	old := lifecycleMS("protected", 3, 1, 0)
	ms := old.DeepCopy()
	ms.Spec.RolloutStrategy.RollingUpdateConfiguration.Partition = ptr.To(intstr.FromInt(1))
	ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
	ms.Generation++
	ms.Status.CurrentRevision = utils.ModelServingRevision(old)
	c := lifecycleController(t, ms, old)
	for i := 0; i < 3; i++ {
		p := lifecyclePod(t, c, ms, old, i, fmt.Sprint(i))
		if i == 0 {
			q := p.DeepCopy()
			q.Status.Conditions[0].Status = corev1.ConditionFalse
			_, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).UpdateStatus(ctx, q, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NoError(t, c.podsInformer.GetIndexer().Update(q))
			c.updatePod(p, q)
		}
	}
	kube := c.kubeClientSet.(*kubefake.Clientset)
	kube.ClearActions()
	require.NoError(t, c.syncModelServing(ctx, utils.GetNamespaceName(ms).String()))
	for _, a := range kube.Actions() {
		if a.Matches("delete", "pods") {
			t.Errorf("unexpected delete %s", a.(kubetesting.DeleteAction).GetName())
		}
	}
}

func TestServingGroupRolloutAvailabilityLedger(t *testing.T) {
	for _, tc := range []struct {
		name    string
		n, u, p int
		states  []datastore.ServingGroupStatus
		target  []int
		want    []int
	}{
		{"healthy descending", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupRunning}, nil, []int{2}},
		{"protected failure cannot fund healthy deletion", 3, 1, 1, []datastore.ServingGroupStatus{datastore.ServingGroupCreating, datastore.ServingGroupRunning, datastore.ServingGroupRunning}, nil, nil},
		{"skip healthy higher ordinal for old failure", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupCreating, datastore.ServingGroupRunning, datastore.ServingGroupRunning}, nil, []int{0}},
		{"all old unavailable repairs one", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupCreating, datastore.ServingGroupCreating, datastore.ServingGroupCreating}, nil, []int{2}},
		{"new unavailable spends allowance", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupCreating, datastore.ServingGroupCreating, datastore.ServingGroupCreating}, []int{2}, nil},
		{"new unavailable surge no healthy credit", 3, 0, 0, []datastore.ServingGroupStatus{datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupCreating}, []int{3}, nil},
		{"new Ready surge supplies healthy credit", 3, 0, 0, []datastore.ServingGroupStatus{datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupRunning}, []int{3}, []int{2}},
		{"bad old plus unavailable new surge", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupRunning, datastore.ServingGroupRunning, datastore.ServingGroupCreating, datastore.ServingGroupCreating}, []int{3}, []int{2}},
		{"existing deletion cannot spend twice", 3, 1, 0, []datastore.ServingGroupStatus{datastore.ServingGroupCreating, datastore.ServingGroupCreating, datastore.ServingGroupDeleting}, nil, []int{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := createStandardModelServing("ledger", int32(tc.n), 1)
			ms.UID = "ledger-uid"
			ms.Spec.Template.Roles[0].WorkerReplicas = 0
			ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: api.ServingGroupRollingUpdate, RollingUpdateConfiguration: &api.RollingUpdateConfiguration{MaxUnavailable: ptr.To(intstr.FromInt(tc.u)), MaxSurge: ptr.To(intstr.FromInt(1)), Partition: ptr.To(intstr.FromInt(tc.p))}}
			c := newRevisionTestController(t, ms)
			recordDifferentRevision(t, c, ms, "old")
			target, err := c.revisionHistory(context.Background(), ms).desiredRevision(context.Background())
			require.NoError(t, err)
			for ordinal, status := range tc.states {
				revision := "old"
				for _, updated := range tc.target {
					if ordinal == updated {
						revision = target
					}
				}
				addReadyLegacyGroupToController(t, c, ms, ms.Spec.Template.Roles[0], ordinal, revision)
				require.NoError(t, c.store.UpdateServingGroupStatus(utils.GetNamespaceName(ms), utils.GenerateServingGroupName(ms.Name, ordinal), status))
			}
			for pass := 0; pass < 2; pass++ {
				require.NoError(t, c.manageRollingUpdateWithPolicy(context.Background(), ms, target, nil))
				groups, err := c.store.GetServingGroupByModelServing(utils.GetNamespaceName(ms))
				require.NoError(t, err)
				var deleting []int
				for _, group := range groups {
					if group.Status == datastore.ServingGroupDeleting {
						_, ordinal := utils.GetParentNameAndOrdinal(group.Name)
						deleting = append(deleting, ordinal)
					}
				}
				require.Equal(t, tc.want, deleting, "pass %d must not reuse in-flight credit", pass)
			}
		})
	}
}

func TestPodReadinessLossRevokesAvailabilityWithoutRecovery(t *testing.T) {
	ms := createStandardModelServing("readiness-loss", 1, 1)
	ms.UID = "readiness-loss-uid"
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	ms.Spec.Template.Roles[0].WorkerReplicas = 0
	c := newRevisionTestController(t, ms)
	revision, err := c.revisionHistory(context.Background(), ms).desiredRevision(context.Background())
	require.NoError(t, err)
	pod := addReadyLegacyGroupToController(t, c, ms, ms.Spec.Template.Roles[0], 0, revision)
	unready := pod.DeepCopy()
	unready.Status.Conditions[0].Status = corev1.ConditionFalse
	require.NoError(t, c.podsInformer.GetIndexer().Update(unready))
	c.updatePod(pod, unready)
	require.NoError(t, c.processPodInputs(context.Background(), ms))
	key := utils.GetNamespaceName(ms)
	require.Equal(t, datastore.RoleCreating, c.store.GetRoleStatus(key, "readiness-loss-0", "prefill", "prefill-0"))
	require.Equal(t, datastore.ServingGroupCreating, c.store.GetServingGroupStatus(key, "readiness-loss-0"))
	for _, action := range c.kubeClientSet.(*kubefake.Clientset).Actions() {
		require.NotEqual(t, "delete-collection", action.GetVerb(), "readiness loss must not trigger failure recovery")
	}
	require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
	c.updatePod(unready, pod)
	require.NoError(t, c.processPodInputs(context.Background(), ms))
	require.Equal(t, datastore.RoleRunning, c.store.GetRoleStatus(key, "readiness-loss-0", "prefill", "prefill-0"))
	require.Equal(t, datastore.ServingGroupRunning, c.store.GetServingGroupStatus(key, "readiness-loss-0"))
}

func TestRolloutRefreshesReadinessBeforeQueuedPodCallback(t *testing.T) {
	for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
		t.Run(string(mode), func(t *testing.T) {
			ms := createStandardModelServing("queued-ready", 3, 1)
			ms.UID = "queued-ready-uid"
			ms.Spec.Template.Roles[0].WorkerReplicas = 0
			ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: mode, RollingUpdateConfiguration: &api.RollingUpdateConfiguration{MaxUnavailable: ptr.To(intstr.FromInt(1))}}
			c := newRevisionTestController(t, ms)
			recordDifferentRevision(t, c, ms, "old")
			for i := 0; i < 3; i++ {
				pod := addReadyLegacyGroupToController(t, c, ms, ms.Spec.Template.Roles[0], i, "old")
				if i == 0 {
					pod.Status.Conditions[0].Status = corev1.ConditionFalse
					require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
				}
			}
			key := utils.GetNamespaceName(ms)
			require.Equal(t, datastore.ServingGroupRunning, c.store.GetServingGroupStatus(key, "queued-ready-0"))
			require.NoError(t, c.refreshRolloutAvailability(c.withRevisionHistory(t.Context(), ms), ms))
			require.Equal(t, datastore.ServingGroupCreating, c.store.GetServingGroupStatus(key, "queued-ready-0"))
			require.Equal(t, datastore.RoleCreating, c.store.GetRoleStatus(key, "queued-ready-0", "prefill", "prefill-0"))
			require.Equal(t, datastore.ServingGroupRunning, c.store.GetServingGroupStatus(key, "queued-ready-2"))
			if mode == api.ServingGroupRollingUpdate {
				require.NoError(t, c.manageRollingUpdateWithPolicy(context.Background(), ms, utils.ModelServingRevision(ms), nil))
				require.Equal(t, datastore.ServingGroupDeleting, c.store.GetServingGroupStatus(key, "queued-ready-0"))
				require.Equal(t, datastore.ServingGroupRunning, c.store.GetServingGroupStatus(key, "queued-ready-2"))
			}
		})
	}
}

func TestServingGroupTerminatingPodReservesRolloutBudgetAfterRestart(t *testing.T) {
	ms := createStandardModelServing("pending-delete", 3, 1)
	ms.UID = "pending-delete-uid"
	ms.Spec.Template.Roles[0].WorkerReplicas = 0
	ms.Spec.RolloutStrategy = &api.RolloutStrategy{Type: api.ServingGroupRollingUpdate, RollingUpdateConfiguration: &api.RollingUpdateConfiguration{MaxUnavailable: ptr.To(intstr.FromInt(1))}}
	c := newRevisionTestController(t, ms)
	recordDifferentRevision(t, c, ms, "old")
	for i := 0; i < 3; i++ {
		pod := addReadyLegacyGroupToController(t, c, ms, ms.Spec.Template.Roles[0], i, "old")
		if i == 0 {
			pod.DeletionTimestamp = ptr.To(metav1.Now())
			require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
		}
		if i != 1 {
			require.NoError(t, c.store.UpdateServingGroupStatus(utils.GetNamespaceName(ms), utils.GenerateServingGroupName(ms.Name, i), datastore.ServingGroupCreating))
		}
	}
	require.NoError(t, c.manageRollingUpdateWithPolicy(context.Background(), ms, utils.ModelServingRevision(ms), nil))
	require.Equal(t, datastore.ServingGroupCreating, c.store.GetServingGroupStatus(utils.GetNamespaceName(ms), "pending-delete-2"), "old terminating slot 0 already owns the only cleanup credit")
}
