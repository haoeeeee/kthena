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
	require.Equal(t, 1, scoped)
	require.True(t, ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot).dirty)
}
