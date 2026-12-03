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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func creationObservationFixture(t *testing.T) (*ModelServingController, *api.ModelServing, []*corev1.Pod) {
	t.Helper()
	ms := lifecycleMS("creation-observation", 1, 1, 0)
	ms.ResourceVersion = "1"
	ms.Spec.Template.Roles[0].WorkerReplicas = 1
	ms.Spec.Template.Roles[0].WorkerTemplate = ms.Spec.Template.Roles[0].EntryTemplate.DeepCopy()
	other := *ms.Spec.Template.Roles[0].DeepCopy()
	other.Name = "other"
	ms.Spec.Template.Roles = append(ms.Spec.Template.Roles, other)
	c := lifecycleController(t, ms)
	group, revision := ms.Name+"-0", utils.ModelServingRevision(ms)
	var pods []*corev1.Pod
	for _, role := range ms.Spec.Template.Roles {
		id, hash := role.Name+"-0", utils.CalRoleTemplateHash(role)
		for i := 0; i <= int(role.WorkerReplicas); i++ {
			// Pod construction injects env vars. Each member must have its own
			// template copy, so the fixture's recorded revision remains valid.
			var pod *corev1.Pod
			if i == 0 {
				pod = utils.GenerateEntryPod(*role.DeepCopy(), ms, group, id, revision, hash)
			} else {
				pod = utils.GenerateWorkerPod(*role.DeepCopy(), ms, group, id, i, revision, hash)
			}
			pod.UID, pod.ResourceVersion = types.UID(pod.Name+"-uid"), "10"
			setInstanceAnnotations(pod, map[string]string{groupInstanceAnnotation: "group-original", roleInstanceAnnotation: id})
			require.NoError(t, c.kubeClientSet.(*kubefake.Clientset).Tracker().Add(pod))
			require.NoError(t, c.podsInformer.GetIndexer().Add(pod.DeepCopy()))
			pods = append(pods, pod)
		}
		c.store.AddServingGroupAndRole(utils.GetNamespaceName(ms), group, revision, hash, role.Name, id)
	}
	return c, ms, pods
}

func TestConfirmCreatedRoleValidatesLiveScope(t *testing.T) {
	for _, state := range []string{"complete-notready", "absent", "missing", "extra", "mixed-instance", "mixed-template", "terminating", "foreign-member", "changed-group", "changed-role", "list-error", "unrelated-fault"} {
		t.Run(state, func(t *testing.T) {
			c, ms, pods := creationObservationFixture(t)
			ctx := memberTestSnapshot(t, c, ms)
			group := ms.Name + "-0"
			invalidateRolloutPodSnapshot(ctx)
			kube := c.kubeClientSet.(*kubefake.Clientset)
			worker := pods[1].DeepCopy()
			switch state {
			case "absent":
				for _, pod := range pods[:2] {
					require.NoError(t, kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), ms.Namespace, pod.Name))
				}
			case "missing":
				require.NoError(t, kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), ms.Namespace, worker.Name))
			case "extra":
				worker.Name = utils.GeneratePodName(group, "prefill-0", 2)
				worker.UID = "extra-member"
				require.NoError(t, kube.Tracker().Add(worker))
			case "mixed-instance":
				worker.Annotations[roleInstanceAnnotation] = "another-role-instance"
			case "mixed-template":
				worker.Labels[api.RevisionLabelKey] = "another-revision"
			case "terminating":
				now := metav1.Now()
				worker.DeletionTimestamp = &now
			case "foreign-member":
				worker.OwnerReferences[0].UID = "another-owner"
			case "changed-group", "changed-role":
				for _, pod := range pods[:2] {
					changed := pod.DeepCopy()
					if state == "changed-group" {
						changed.Annotations[groupInstanceAnnotation] = "new-group"
					} else {
						changed.Annotations[roleInstanceAnnotation] = "new-role"
					}
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), changed, ms.Namespace))
				}
			case "list-error":
				kube.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("completion read failed")
				})
			case "unrelated-fault":
				other := pods[2].DeepCopy()
				other.Status.Phase = corev1.PodFailed
				require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), other, ms.Namespace))
			}
			switch state {
			case "mixed-instance", "mixed-template", "terminating", "foreign-member":
				require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), worker, ms.Namespace))
			}
			// Leave both informer and old global snapshot untouched, so the
			// completion check must use the new scoped server observation.
			kube.ClearActions()
			err := c.confirmCreatedRole(ctx, ms, group, "prefill", "prefill-0", pods[0].Annotations)
			complete := state == "complete-notready" || state == "unrelated-fault"
			if complete {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			roles, err := c.store.GetRoleList(utils.GetNamespaceName(ms), group, "prefill")
			require.NoError(t, err)
			require.Len(t, roles, 1)
			require.Equal(t, complete, roles[0].Initialized)
			require.Equal(t, datastore.RoleCreating, roles[0].Status)
			require.True(t, ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot).dirty)
			lists, patches := 0, 0
			for _, action := range kube.Actions() {
				if action.GetResource().Resource != "pods" {
					continue
				}
				if action.Matches("patch", "pods") {
					require.True(t, complete, "only a complete Role may receive persisted completion markers")
					require.Contains(t, []string{pods[0].Name, pods[1].Name}, action.(kubetesting.PatchAction).GetName())
					patches++
					continue
				}
				require.Equal(t, "list", action.GetVerb(), "completion must not GET, delete, or update Pods")
				selector := action.(kubetesting.ListAction).GetListRestrictions().Labels
				id, exact := selector.RequiresExactMatch(api.RoleIDKey)
				require.True(t, exact)
				require.Equal(t, "prefill-0", id)
				lists++
			}
			require.Equal(t, 1, lists)
			wantPatches := 0
			if complete {
				wantPatches = 2
			}
			require.Equal(t, wantPatches, patches)
		})
	}
}

func TestCreatePodsByRoleKeepsCompletionScoped(t *testing.T) {
	c, ms, _ := creationObservationFixture(t)
	ctx := memberTestSnapshot(t, c, ms)
	role := ms.Spec.Template.Roles[0]
	kube := c.kubeClientSet.(*kubefake.Clientset)
	kube.ClearActions()
	require.NoError(t, c.CreatePodsByRole(ctx, *role.DeepCopy(), ms, 0, 0, utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role), ""))
	global, scoped := 0, 0
	for _, action := range kube.Actions() {
		if !action.Matches("list", "pods") {
			continue
		}
		selector := action.(kubetesting.ListAction).GetListRestrictions().Labels
		if _, exact := selector.RequiresExactMatch(api.ModelServingNameLabelKey); exact {
			global++
		}
		if _, exact := selector.RequiresExactMatch(api.RoleIDKey); exact {
			scoped++
		}
	}
	require.Zero(t, global, "creation completion must not refresh the whole MS snapshot")
	require.Zero(t, scoped, "complete cached members matching the AlreadyExists API reads need no completion LIST")
	require.True(t, ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot).dirty)
}

func TestConfirmCreatedRoleCacheAndFallback(t *testing.T) {
	for _, state := range []string{"complete", "legacy", "empty", "partial", "unknown-member", "replacement", "foreign-cache", "group", "role", "revision", "token", "terminating", "retiring", "extra", "expected-group", "expected-role", "missing-live", "pending-delete", "list-error"} {
		t.Run(state, func(t *testing.T) {
			c, ms, pods := creationObservationFixture(t)
			ctx := memberTestSnapshot(t, c, ms)
			invalidateRolloutPodSnapshot(ctx)
			group := ms.Name + "-0"
			kube := c.kubeClientSet.(*kubefake.Clientset)
			expected := map[string]string{groupInstanceAnnotation: "group-original", roleInstanceAnnotation: "prefill-0"}
			if state == "legacy" {
				expected[groupInstanceAnnotation], expected[roleInstanceAnnotation] = "", ""
				for _, original := range pods[:2] {
					pod := original.DeepCopy()
					setInstanceAnnotations(pod, expected)
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, ms.Namespace))
					require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
				}
			}
			// Model the API results of the successful POST/AlreadyExists paths.
			for _, pod := range pods[:2] {
				live, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				c.observeKnownMember(ms, live)
			}
			worker := pods[1].DeepCopy()
			switch state {
			case "empty":
				for _, pod := range pods[:2] {
					require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				}
			case "partial", "missing-live", "list-error":
				require.NoError(t, c.podsInformer.GetIndexer().Delete(worker))
				if state == "missing-live" {
					require.NoError(t, kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), ms.Namespace, worker.Name))
				}
				if state == "list-error" {
					kube.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
						return true, nil, apierrors.NewServiceUnavailable("completion read failed")
					})
				}
			case "unknown-member":
				c.members.mu.Lock()
				delete(c.members.owners[memberOwner(ms)].current, worker.Name)
				c.members.mu.Unlock()
			case "pending-delete":
				// A delivered DELETE must invalidate cached completion even if a
				// stale frame has left the old UID in informer storage.
				require.NoError(t, kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), ms.Namespace, worker.Name))
				c.deletePod(worker)
			case "replacement":
				// Cache still contains the previous UID; the API returned a replacement.
				worker.UID = "replacement-worker"
				require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), worker, ms.Namespace))
				c.observeKnownMember(ms, worker)
			case "foreign-cache":
				worker.OwnerReferences[0].UID = "previous-owner"
			case "group":
				worker.Annotations[groupInstanceAnnotation] = "previous-group"
			case "role":
				worker.Annotations[roleInstanceAnnotation] = "previous-role"
			case "revision":
				worker.Labels[api.RevisionLabelKey] = "previous-revision"
			case "token":
				worker.Annotations[creationTokenAnnotation] = "previous-post"
			case "expected-group":
				expected[groupInstanceAnnotation] = "new-group"
			case "expected-role":
				expected[roleInstanceAnnotation] = "new-role"
			case "terminating":
				now := metav1.Now()
				worker.DeletionTimestamp = &now
			case "retiring":
				worker.Annotations[deletionScopeAnnotation] = deleteRoleScope
			case "extra":
				worker.Name = utils.GeneratePodName(group, "prefill-0", 2)
				worker.UID = "extra-member"
				c.observeKnownMember(ms, worker)
			}
			switch state {
			case "foreign-cache", "group", "role", "revision", "token", "terminating", "retiring", "extra":
				require.NoError(t, c.podsInformer.GetIndexer().Update(worker))
			}
			kube.ClearActions()
			err := c.confirmCreatedRole(ctx, ms, group, "prefill", "prefill-0", expected)
			complete := state != "missing-live" && state != "pending-delete" && state != "list-error" && state != "expected-group" && state != "expected-role"
			if complete {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				if state == "list-error" {
					require.True(t, apierrors.IsServiceUnavailable(err))
				}
				if state == "expected-group" || state == "expected-role" {
					require.ErrorIs(t, err, errMemberObservationChanged)
				}
			}
			roles, err := c.store.GetRoleList(utils.GetNamespaceName(ms), group, "prefill")
			require.NoError(t, err)
			require.Len(t, roles, 1)
			require.Equal(t, complete, roles[0].Initialized)
			require.Equal(t, datastore.RoleCreating, roles[0].Status, "creation completion must not grant Ready")
			require.True(t, ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot).dirty)
			wantLists := 1
			if state == "complete" || state == "legacy" {
				wantLists = 0
			}
			requireInstanceAnnotationReads(t, kube, 0, wantLists, 0)
		})
	}
}

func TestConfirmCreatedRoleLargeWorkerLayoutUsesCache(t *testing.T) {
	ms := lifecycleMS("large-role-cache", 1, 1, 0)
	ms.ResourceVersion = "1"
	ms.Spec.Template.Roles[0].WorkerReplicas = 128
	ms.Spec.Template.Roles[0].WorkerTemplate = ms.Spec.Template.Roles[0].EntryTemplate.DeepCopy()
	c := lifecycleController(t, ms)
	kube := c.kubeClientSet.(*kubefake.Clientset)
	kube.PrependReactor("create", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
		pod := action.(kubetesting.CreateAction).GetObject().(*corev1.Pod)
		pod.UID = types.UID(pod.Name + "-uid")
		pod.Status.Phase = corev1.PodPending
		require.NoError(t, c.podsInformer.GetIndexer().Add(pod.DeepCopy()))
		return false, nil, nil
	})
	kube.ClearActions()
	role := ms.Spec.Template.Roles[0]
	ctx := c.withRevisionHistory(context.Background(), ms)
	require.NoError(t, c.CreatePodsByRole(ctx, *role.DeepCopy(), ms, 0, 0, utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role), ""))
	requireInstanceAnnotationReads(t, kube, 1, 0, 0)
	posts := 0
	for _, action := range kube.Actions() {
		if action.Matches("create", "pods") {
			posts++
		}
	}
	require.Equal(t, 129, posts)
	roles, err := c.store.GetRoleList(utils.GetNamespaceName(ms), ms.Name+"-0", role.Name)
	require.NoError(t, err)
	require.Len(t, roles, 1)
	require.True(t, roles[0].Initialized)
	require.Equal(t, datastore.RoleCreating, roles[0].Status)
}

func TestCachedRoleCompletionPersistenceKeepsInformerImmutable(t *testing.T) {
	c, ms, pods := creationObservationFixture(t)
	ms.Spec.RecoveryPolicy = api.RoleRecreate
	ctx := memberTestSnapshot(t, c, ms)
	invalidateRolloutPodSnapshot(ctx)
	kube := c.kubeClientSet.(*kubefake.Clientset)
	var before []*corev1.Pod
	for _, pod := range pods[:2] {
		c.observeKnownMember(ms, pod)
		cached, exists, err := c.podsInformer.GetIndexer().GetByKey(ms.Namespace + "/" + pod.Name)
		require.NoError(t, err)
		require.True(t, exists)
		before = append(before, cached.(*corev1.Pod).DeepCopy())
	}
	kube.ClearActions()
	require.NoError(t, c.confirmCreatedRole(ctx, ms, ms.Name+"-0", "prefill", "prefill-0", pods[0].Annotations))
	patches := 0
	for _, action := range kube.Actions() {
		if action.GetResource().Resource == "pods" {
			require.True(t, action.Matches("patch", "pods"), "cached confirmation should only persist the completion markers")
			patches++
		}
	}
	require.Equal(t, 2, patches)
	for i, pod := range pods[:2] {
		cached, exists, err := c.podsInformer.GetIndexer().GetByKey(ms.Namespace + "/" + pod.Name)
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, before[i], cached, "completion PATCH responses must not mutate informer objects")
		live, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "true", live.Annotations[roleCreationCompleteAnnotation])
	}
	require.True(t, ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot).dirty)
}
