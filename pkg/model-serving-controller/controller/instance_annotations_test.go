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
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
)

type instanceAnnotationOrderedInformer struct {
	cache.SharedIndexInformer
	indexer cache.Indexer
}

func (i instanceAnnotationOrderedInformer) GetIndexer() cache.Indexer {
	return i.indexer
}

type instanceAnnotationOrderedIndexer struct {
	cache.Indexer
	firstPod string
}

func (i instanceAnnotationOrderedIndexer) ByIndex(name, value string) ([]interface{}, error) {
	objects, err := i.Indexer.ByIndex(name, value)
	if err != nil {
		return nil, err
	}
	for n, object := range objects {
		if object.(*corev1.Pod).Name == i.firstPod {
			objects[0], objects[n] = objects[n], objects[0]
			break
		}
	}
	return objects, nil
}

func TestInstanceAnnotationsRetiringCacheMember(t *testing.T) {
	for _, state := range []string{"deleted", "still-retiring", "marker-cleared", "list-error"} {
		t.Run(state, func(t *testing.T) {
			c, ms, pods := creationObservationFixture(t)
			ctx, group := context.Background(), ms.Name+"-0"
			kube := c.kubeClientSet.(*kubefake.Clientset)
			retiring := pods[0].DeepCopy()
			retiring.Annotations[deletionScopeAnnotation] = deleteRoleScope
			require.NoError(t, c.podsInformer.GetIndexer().Update(retiring))
			switch state {
			case "deleted", "list-error":
				require.NoError(t, kube.CoreV1().Pods(ms.Namespace).Delete(ctx, retiring.Name, metav1.DeleteOptions{}))
			case "still-retiring":
				_, err := kube.CoreV1().Pods(ms.Namespace).Update(ctx, retiring.DeepCopy(), metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			// The surviving worker must be selected for the identity GET. Choosing
			// the deleted entry instead would hide the bug behind a NotFound fallback.
			c.podsInformer = instanceAnnotationOrderedInformer{
				SharedIndexInformer: c.podsInformer,
				indexer: instanceAnnotationOrderedIndexer{
					Indexer:  c.podsInformer.GetIndexer(),
					firstPod: pods[1].Name,
				},
			}
			if state == "list-error" {
				kube.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("membership read failed")
				})
			}
			kube.ClearActions()
			annotations, err := c.instanceAnnotations(ctx, ms, group, "prefill", "prefill-0")
			switch state {
			case "still-retiring":
				require.ErrorContains(t, err, "retiring Pod")
			case "list-error":
				require.True(t, apierrors.IsServiceUnavailable(err), "membership errors must propagate: %v", err)
			default:
				require.NoError(t, err)
				require.Equal(t, "group-original", annotations[groupInstanceAnnotation])
				require.Equal(t, "prefill-0", annotations[roleInstanceAnnotation])
			}
			requireInstanceAnnotationReads(t, kube, 0, 1, 1)
			for _, action := range kube.Actions() {
				if action.Matches("get", "pods") {
					require.Equal(t, pods[1].Name, action.(kubetesting.GetAction).GetName())
				}
			}
			cached, exists, err := c.podsInformer.GetIndexer().GetByKey(ms.Namespace + "/" + retiring.Name)
			require.NoError(t, err)
			require.True(t, exists)
			require.Equal(t, deleteRoleScope, cached.(*corev1.Pod).Annotations[deletionScopeAnnotation], "API fallback must leave informer storage unchanged")
		})
	}
}

func requireInstanceAnnotationReads(t *testing.T, kube *kubefake.Clientset, broad, scoped, gets int) {
	t.Helper()
	var actualBroad, actualScoped, actualGets int
	for _, action := range kube.Actions() {
		if action.Matches("get", "pods") {
			actualGets++
		}
		if action.Matches("list", "pods") {
			selector := action.(kubetesting.ListAction).GetListRestrictions().Labels
			if _, ok := selector.RequiresExactMatch(api.RoleIDKey); ok {
				actualScoped++
			} else {
				actualBroad++
			}
		}
	}
	require.Equal(t, broad, actualBroad, "group/MS LISTs")
	require.Equal(t, scoped, actualScoped, "Role LISTs")
	require.Equal(t, gets, actualGets, "Pod identity GETs")
}

func TestInstanceAnnotationsInformerFallback(t *testing.T) {
	for _, state := range []string{"hit", "group-miss", "role-miss", "partial", "foreign-cache", "new-role", "late-worker", "legacy-late-worker", "mixed-group", "legacy", "replacement", "deleted", "retiring", "hidden-retiring-worker", "get-error", "group-list-error", "role-list-error"} {
		t.Run(state, func(t *testing.T) {
			c, ms, pods := creationObservationFixture(t)
			ctx, group, roleID := context.Background(), ms.Name+"-0", "prefill-0"
			kube := c.kubeClientSet.(*kubefake.Clientset)
			broad, scoped, gets := 0, 0, 1
			wantGroup, wantRole := "group-original", roleID
			wantError := false
			switch state {
			case "group-miss", "group-list-error", "foreign-cache":
				for _, pod := range pods {
					require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				}
				broad, gets = 1, 0
				if state == "foreign-cache" {
					foreign := pods[0].DeepCopy()
					foreign.OwnerReferences[0].UID = "another-ms"
					require.NoError(t, c.podsInformer.GetIndexer().Add(foreign))
				}
			case "role-miss", "role-list-error":
				for _, pod := range pods[:2] {
					require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				}
				scoped = 1
			case "partial", "hidden-retiring-worker":
				require.NoError(t, c.podsInformer.GetIndexer().Delete(pods[1]))
				scoped = 1
				if state == "hidden-retiring-worker" {
					retiring := pods[1].DeepCopy()
					retiring.Annotations[deletionScopeAnnotation] = deleteRoleScope
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), retiring, ms.Namespace))
					wantError = true
				}
			case "new-role":
				roleID, scoped, wantRole = "prefill-1", 1, ""
			case "late-worker", "legacy-late-worker", "mixed-group":
				roleID, scoped, wantRole = "prefill-1", 1, "late-role"
				role := ms.Spec.Template.Roles[0]
				worker := utils.GenerateWorkerPod(*role.DeepCopy(), ms, group, roleID, 1, utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role))
				worker.UID = "late-worker"
				if state == "legacy-late-worker" {
					wantRole = ""
				}
				setInstanceAnnotations(worker, map[string]string{groupInstanceAnnotation: wantGroup, roleInstanceAnnotation: wantRole})
				if state == "mixed-group" {
					worker.Annotations[groupInstanceAnnotation] = "another-group"
					wantError = true
				}
				require.NoError(t, kube.Tracker().Add(worker))
			case "legacy":
				wantGroup, wantRole = "", ""
				for _, original := range pods {
					pod := original.DeepCopy()
					pod.Annotations[groupInstanceAnnotation], pod.Annotations[roleInstanceAnnotation] = "", ""
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, ms.Namespace))
					require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
				}
			case "replacement":
				broad, wantGroup, wantRole = 1, "new-group", "new-role"
				for _, original := range pods {
					pod := original.DeepCopy()
					pod.UID += "-replacement"
					pod.Annotations[groupInstanceAnnotation], pod.Annotations[roleInstanceAnnotation] = wantGroup, wantRole
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, ms.Namespace))
				}
			case "deleted":
				broad, wantGroup, wantRole = 1, "", ""
				for _, pod := range pods {
					require.NoError(t, kube.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), ms.Namespace, pod.Name))
				}
			case "retiring":
				broad, wantError = 1, true
				for _, original := range pods[:2] {
					pod := original.DeepCopy()
					pod.Annotations[deletionScopeAnnotation] = deleteRoleScope
					require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, ms.Namespace))
				}
			case "get-error":
				wantError = true
				kube.PrependReactor("get", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("identity read failed")
				})
			}
			if state == "group-list-error" || state == "role-list-error" {
				wantError = true
				kube.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("membership read failed")
				})
			}
			kube.ClearActions()
			annotations, err := c.instanceAnnotations(ctx, ms, group, "prefill", roleID)
			if wantError {
				require.Error(t, err)
				if state == "get-error" || state == "group-list-error" || state == "role-list-error" {
					require.True(t, apierrors.IsServiceUnavailable(err))
				} else if state == "mixed-group" {
					require.ErrorIs(t, err, errMemberObservationChanged)
				} else {
					require.ErrorContains(t, err, "retiring Pod")
				}
			} else {
				require.NoError(t, err)
				if state == "deleted" {
					require.NotEmpty(t, annotations[groupInstanceAnnotation])
					require.NotEqual(t, "group-original", annotations[groupInstanceAnnotation])
				} else {
					require.Equal(t, wantGroup, annotations[groupInstanceAnnotation])
				}
				if state == "new-role" || state == "deleted" {
					require.NotEmpty(t, annotations[roleInstanceAnnotation])
				} else {
					require.Equal(t, wantRole, annotations[roleInstanceAnnotation])
				}
			}
			requireInstanceAnnotationReads(t, kube, broad, scoped, gets)
			if state == "hit" {
				// Only the GET result is authoritative. Other cached members
				// must not become evidence for known-member loss recovery.
				require.Len(t, c.members.owners[memberOwner(ms)].current, 1)
			}
			if state == "deleted" {
				require.Empty(t, c.members.owners[memberOwner(ms)])
			}
			// API fallbacks must not mutate the informer to manufacture a hit.
			cached, exists, cacheErr := c.podsInformer.GetIndexer().GetByKey(ms.Namespace + "/" + pods[0].Name)
			require.NoError(t, cacheErr)
			if state == "replacement" || state == "deleted" {
				require.True(t, exists)
				require.Equal(t, pods[0].UID, cached.(*corev1.Pod).UID)
			}
		})
	}
}

// Exercise both production creation loops with a following informer and with
// no informer progress. Keep the latter's fallback cost visible, not hidden by
// inserting API responses into informer storage inside production code.
func TestInstanceAnnotationsCreationCost(t *testing.T) {
	for _, following := range []bool{false, true} {
		for _, initial := range []int{0, 500} {
			t.Run(fmt.Sprintf("following=%t/%d-to-1000", following, initial), func(t *testing.T) {
				ctx := context.Background()
				ms := lifecycleMS("informer-cost", 1, 1, 0)
				ms.ResourceVersion = "1"
				ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](1000)
				c := lifecycleController(t, ms)
				kube := c.kubeClientSet.(*kubefake.Clientset)
				role, group := ms.Spec.Template.Roles[0], ms.Name+"-0"
				revision, hash := utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role)
				var roles []datastore.Role
				for i := 0; i < initial; i++ {
					id := utils.GenerateRoleID(role.Name, i)
					pod := utils.GenerateEntryPod(*role.DeepCopy(), ms, group, id, revision, hash)
					pod.UID = types.UID(pod.Name)
					setInstanceAnnotations(pod, map[string]string{groupInstanceAnnotation: "existing-group", roleInstanceAnnotation: id})
					require.NoError(t, kube.Tracker().Add(pod))
					if following {
						require.NoError(t, c.podsInformer.GetIndexer().Add(pod.DeepCopy()))
					}
					c.store.AddServingGroupAndRole(utils.GetNamespaceName(ms), group, revision, hash, role.Name, id)
					roles = append(roles, datastore.Role{Name: id, Revision: revision, RoleTemplateHash: hash})
				}
				ctx = c.withRevisionHistory(ctx, ms)
				ctx, err := c.withRolloutPodSnapshot(ctx, ms)
				require.NoError(t, err)
				kube.PrependReactor("create", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
					pod := action.(kubetesting.CreateAction).GetObject().(*corev1.Pod)
					pod.UID = types.UID(pod.Name)
					if following {
						require.NoError(t, c.podsInformer.GetIndexer().Add(pod.DeepCopy()))
					}
					return false, nil, nil
				})
				returned := 0
				kube.PrependReactor("list", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
					selector := action.(kubetesting.ListAction).GetListRestrictions().Labels
					objects, err := kube.Tracker().List(corev1.SchemeGroupVersion.WithResource("pods"), corev1.SchemeGroupVersion.WithKind("Pod"), ms.Namespace)
					if err != nil {
						return true, nil, err
					}
					list := &corev1.PodList{}
					for _, pod := range objects.(*corev1.PodList).Items {
						if selector.Matches(labels.Set(pod.Labels)) {
							list.Items = append(list.Items, pod)
						}
					}
					returned += len(list.Items)
					return true, list, nil
				})
				kube.ClearActions()
				if initial == 0 {
					require.NoError(t, c.CreatePodsForServingGroup(ctx, ms, 0, revision, ms.Spec.Template.Roles))
				} else {
					require.NoError(t, c.scaleUpRoles(ctx, ms, group, role, roles, 1000, 0, revision, true))
				}
				created := 1000 - initial
				if following {
					first := 0
					if initial == 0 {
						first = 1
					}
					requireInstanceAnnotationReads(t, kube, first, created-first, created-first)
					require.Zero(t, returned, "complete creation observations come from the matching informer members")
				} else {
					requireInstanceAnnotationReads(t, kube, created, created, 0)
					require.Equal(t, created*(initial+999)/2+created, returned)
				}
				posts := 0
				groupID := ""
				for _, action := range kube.Actions() {
					if action.Matches("create", "pods") {
						pod := action.(kubetesting.CreateAction).GetObject().(*corev1.Pod)
						if posts == 0 {
							groupID = pod.Annotations[groupInstanceAnnotation]
						}
						require.Equal(t, groupID, pod.Annotations[groupInstanceAnnotation])
						posts++
					}
				}
				require.Equal(t, created, posts)
				require.NotEmpty(t, groupID)
				if initial > 0 {
					require.Equal(t, "existing-group", groupID)
				}
				snapshot := ctx.Value(rolloutPodSnapshotKey{}).(*rolloutPodSnapshot)
				require.True(t, snapshot.dirty)
				require.Len(t, snapshot.roles, initial)
				_, err = c.withRolloutPodSnapshot(ctx, ms)
				require.NoError(t, err)
				require.False(t, snapshot.dirty)
				require.Len(t, snapshot.roles, 1000)
			})
		}
	}
}

func TestInstanceAnnotationsLostCreateResponse(t *testing.T) {
	ms := lifecycleMS("informer-lost-response", 1, 1, 0)
	ms.ResourceVersion = "1"
	c := lifecycleController(t, ms)
	ctx := context.Background()
	kube := c.kubeClientSet.(*kubefake.Clientset)
	attempts := 0
	kube.PrependReactor("create", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
		attempts++
		receipt := action.(kubetesting.CreateAction).GetObject().(*corev1.Pod).DeepCopy()
		receipt.UID = "created-then-removed"
		c.updatePod(nil, receipt)
		return true, nil, apierrors.NewTimeoutError("accepted but response lost", 0)
	})
	role := ms.Spec.Template.Roles[0]
	revision, hash := utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role)
	require.Error(t, c.CreatePodsByRole(ctx, role, ms, 0, 0, revision, hash, ""))
	require.ErrorIs(t, c.CreatePodsByRole(ctx, role, ms, 0, 0, revision, hash, ""), errMemberObservationChanged)
	require.Equal(t, 1, attempts, "settle an accepted POST before creating another incarnation")
}

func TestInstanceAnnotationsAlreadyExistsRejectsChangedIdentity(t *testing.T) {
	for _, change := range []string{"group", "role", "retiring"} {
		t.Run(change, func(t *testing.T) {
			c, ms, pods := creationObservationFixture(t)
			ctx, group := context.Background(), ms.Name+"-0"
			instance, err := c.instanceAnnotations(ctx, ms, group, "prefill", "prefill-0")
			require.NoError(t, err)
			// Change a member after the cache/identity check but before POST.
			// A matching name, owner and template cannot authenticate incarnation.
			existing := pods[1].DeepCopy()
			switch change {
			case "group":
				existing.Annotations[groupInstanceAnnotation] = "replacement-group"
			case "role":
				existing.Annotations[roleInstanceAnnotation] = "replacement-role"
			case "retiring":
				existing.Annotations[deletionScopeAnnotation] = deleteRoleScope
			}
			kube := c.kubeClientSet.(*kubefake.Clientset)
			require.NoError(t, kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), existing, ms.Namespace))
			intended := pods[1].DeepCopy()
			setInstanceAnnotations(intended, instance)
			role := ms.Spec.Template.Roles[0]
			kube.ClearActions()
			err = c.createPod(ctx, ms, group, role.Name, "prefill-0", role.DeepCopy(), intended, false, nil, "worker")
			require.Error(t, err)
			if change == "retiring" {
				require.ErrorContains(t, err, "still deleting")
			} else {
				require.ErrorContains(t, err, "does not match expected identity")
			}
			for _, action := range kube.Actions() {
				require.False(t, action.Matches("delete", "pods"), "an identity conflict must preserve the existing member")
			}
			current, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, existing.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, existing.UID, current.UID)
			require.Equal(t, existing.Annotations, current.Annotations)
		})
	}
}
