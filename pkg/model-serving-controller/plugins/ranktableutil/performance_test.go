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

package ranktableutil

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	listers "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func requirePrepareReads(t *testing.T, f *fixture, cmGets, podLists int) {
	t.Helper()
	gets, lists := 0, 0
	for _, action := range f.client.Actions() {
		if action.Matches("get", "configmaps") {
			gets++
		}
		if action.Matches("list", "pods") {
			lists++
		}
	}
	require.Equal(t, cmGets, gets, "ConfigMap identity must be read from the API")
	require.Equal(t, podLists, lists, "Pod membership API reads")
}

func TestPrepareInformerKeepsLiveConfigMapReads(t *testing.T) {
	for _, source := range []string{"indexed", "lister", "empty", "replacement"} {
		t.Run(source, func(t *testing.T) {
			f := newFixture(t, 7, 0, 1, 2, 3, 4, 5, 6, 7)
			f.seed(t)
			cm := f.cm(t)
			if source == "replacement" {
				cm.UID = "replacement-cm"
				_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Update(context.Background(), cm, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
			for _, pod := range f.pods {
				require.NoError(t, index.Add(pod.DeepCopy()))
			}
			podLister := listers.NewPodLister(index)
			reads := 0
			if source == "lister" {
				f.req.PodLister = podLister
			} else {
				f.req.GetGroupPods = func() ([]*corev1.Pod, error) {
					reads++
					if source == "empty" {
						return nil, nil
					}
					return podLister.Pods(f.req.ModelServing.Namespace).List(labels.Everything())
				}
			}
			f.req.Stats = &plugins.ExecutionStats{}
			f.client.ClearActions()
			for _, pod := range f.pods {
				f.req.Pod = pod
				f.sync(t, Prepare)
			}
			requirePrepareReads(t, f, 8, 0)
			require.Equal(t, 8, f.req.Stats.CacheReads)
			if source != "lister" {
				require.Equal(t, 8, reads, "each preparation reads the informer without a batch memo")
			}
			noWrites(t, f.client)
			require.Equal(t, cm.Data, f.cm(t).Data, "preparation must not reset a published table")
		})
	}
}

func TestPrepareCreatesThenUsesInformerWithoutReceipt(t *testing.T) {
	f := newFixture(t, 1, 0, 1)
	reads := 0
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { reads++; return nil, nil }
	f.client.ClearActions()
	f.req.Pod = f.pods[0]
	f.sync(t, Prepare)
	requirePrepareReads(t, f, 1, 1)
	require.Zero(t, reads, "creating the output must confirm API membership")
	f.client.ClearActions()
	f.req.Pod = f.pods[1]
	f.sync(t, Prepare)
	requirePrepareReads(t, f, 1, 0)
	require.Equal(t, 1, reads, "a lagging informer must not block same-instance preparation")
	noWrites(t, f.client)
}

func TestPrepareIdentityChangesRequireLiveMembership(t *testing.T) {
	for _, roleLevel := range []bool{false, true} {
		for _, state := range []string{"missing", "legacy", "missing-old-present", "legacy-old-present", "old-present", "old-gone", "list-error", "foreign-owner"} {
			t.Run(fmt.Sprintf("role=%t/%s", roleLevel, state), func(t *testing.T) {
				ctx := context.Background()
				f := newFixture(t, 1, 0, 1)
				f.scope = NewScope(f.req, roleLevel, "ranktable.json")
				f.seed(t)
				cm := f.cm(t)
				reads := 0
				f.req.GetGroupPods = func() ([]*corev1.Pod, error) { reads++; return nil, nil }
				if state == "missing-old-present" || state == "legacy-old-present" {
					f.req.Pod = f.pods[0].DeepCopy()
					if roleLevel {
						f.req.Pod.Annotations[RoleInstance] = "new-role"
					} else {
						f.req.Pod.Annotations[GroupInstance] = "new-group"
					}
				}
				switch state {
				case "missing", "missing-old-present":
					require.NoError(t, f.client.CoreV1().ConfigMaps(cm.Namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{}))
				case "legacy", "legacy-old-present":
					cm.Annotations = nil
					_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
					require.NoError(t, err)
				case "foreign-owner":
					cm.OwnerReferences[0].UID = "other-owner"
					_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
					require.NoError(t, err)
				default:
					f.req.Pod = f.pods[0].DeepCopy()
					if roleLevel {
						f.req.Pod.Annotations[RoleInstance] = "new-role"
					} else {
						f.req.Pod.Annotations[GroupInstance] = "new-group"
					}
					if state == "old-gone" {
						for _, pod := range f.pods {
							require.NoError(t, f.client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}))
						}
					}
					if state == "list-error" {
						f.client.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
							return true, nil, apierrors.NewServiceUnavailable("unknown membership")
						})
					}
				}
				f.client.ClearActions()
				err := Sync(ctx, f.req, f.scope, Prepare, "test/ranktable", renderFixture)
				require.Zero(t, reads, "identity transitions cannot rely on an empty informer")
				lists := 1
				if state == "foreign-owner" {
					lists = 0
				}
				requirePrepareReads(t, f, 1, lists)
				if state == "old-present" || state == "list-error" || state == "foreign-owner" || state == "missing-old-present" || state == "legacy-old-present" {
					require.Error(t, err)
					if state == "old-present" {
						require.ErrorContains(t, err, "still has retiring members")
					}
					noWrites(t, f.client)
					if state == "missing-old-present" {
						_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Get(ctx, cm.Name, metav1.GetOptions{})
						require.True(t, apierrors.IsNotFound(err), "a missing output cannot bind to a new instance while old members remain")
					} else {
						require.Equal(t, cm.UID, f.cm(t).UID)
						require.Equal(t, cm.Data, f.cm(t).Data)
					}
				} else {
					require.NoError(t, err)
					actual := f.cm(t)
					require.Equal(t, "v1", actual.Annotations[identityBound])
					require.True(t, sameInstance(actual.Annotations, f.req.Pod.Annotations, roleLevel))
				}
			})
		}
	}
}

func TestPrepareCachedConflictChecksLiveMembership(t *testing.T) {
	for _, conflict := range []string{"role", "group", "group-role", "live-conflict"} {
		t.Run(conflict, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t, 1, 0, 1)
			if conflict == "group" || conflict == "group-role" {
				f.scope = NewScope(f.req, false, "ranktable.json")
			}
			f.seed(t)
			stale := f.pods[1].DeepCopy()
			if conflict == "group" {
				stale.Annotations[GroupInstance] = "old-group"
			} else {
				stale.Annotations[RoleInstance] = "old-role"
			}
			if conflict == "live-conflict" {
				_, err := f.client.CoreV1().Pods(stale.Namespace).Update(ctx, stale, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			before := stale.DeepCopy()
			f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return []*corev1.Pod{f.pods[0], stale}, nil }
			f.client.ClearActions()
			err := Sync(ctx, f.req, f.scope, Prepare, "test/ranktable", renderFixture)
			if conflict == "live-conflict" {
				require.Error(t, err)
			} else {
				require.NoError(t, err, "stale cached identities must not block the current instance")
			}
			requirePrepareReads(t, f, 1, 1)
			noWrites(t, f.client)
			require.Equal(t, before, stale, "API verification must not mutate cached membership")
		})
	}
}

func TestPrepareInformerFiltersScopeWithoutMutation(t *testing.T) {
	f := newFixture(t, 1, 0, 1)
	f.seed(t)
	cached := []*corev1.Pod{f.pods[1].DeepCopy(), f.pods[0].DeepCopy()}
	for _, kind := range []string{"namespace", "group", "role", "owner"} {
		pod := f.pods[0].DeepCopy()
		pod.Name += "-" + kind
		pod.Annotations[GroupInstance] = "other-group"
		switch kind {
		case "namespace":
			pod.Namespace = "another-namespace"
		case "group":
			pod.Labels[workloadv1alpha1.GroupNameLabelKey] = "another-group"
		case "role":
			pod.Labels[workloadv1alpha1.RoleLabelKey], pod.Labels[workloadv1alpha1.RoleIDKey] = "other", "other-0"
		case "owner":
			pod.OwnerReferences[0].UID = "another-owner"
		}
		cached = append(cached, pod)
	}
	before := make([]*corev1.Pod, len(cached))
	for i, pod := range cached {
		before[i] = pod.DeepCopy()
	}
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return cached, nil }
	f.client.ClearActions()
	f.sync(t, Prepare)
	requirePrepareReads(t, f, 1, 0)
	noWrites(t, f.client)
	require.Equal(t, before, cached, "filtering and sorting must not modify informer objects or their slice")
}

func TestPrepareInformerErrorIsRetryable(t *testing.T) {
	f := newFixture(t, 1, 0, 1)
	f.seed(t)
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return nil, apierrors.NewServiceUnavailable("cache read failed") }
	f.client.ClearActions()
	err := Sync(context.Background(), f.req, f.scope, Prepare, "test/ranktable", renderFixture)
	require.True(t, apierrors.IsServiceUnavailable(err))
	requirePrepareReads(t, f, 1, 0)
	noWrites(t, f.client)
}

func TestRefreshAndDeletionKeepLiveMemberReads(t *testing.T) {
	for _, mode := range []Mode{Refresh, UpdateExisting} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t, 1, 0, 1)
			f.seed(t)
			f.req.GetGroupPods = func() ([]*corev1.Pod, error) {
				t.Fatal("refresh/deletion must not use cached Pod membership")
				return nil, nil
			}
			worker := f.pods[1].DeepCopy()
			if mode == Refresh {
				worker.Status.Phase = corev1.PodPending
				_, err := f.client.CoreV1().Pods(worker.Namespace).Update(ctx, worker, metav1.UpdateOptions{})
				require.NoError(t, err)
			} else {
				f.req.Pod = worker
				require.NoError(t, f.client.CoreV1().Pods(worker.Namespace).Delete(ctx, worker.Name, metav1.DeleteOptions{}))
			}
			f.client.ClearActions()
			f.sync(t, mode)
			requirePrepareReads(t, f, 1, 1)
			require.False(t, completeCM(t, f.cm(t)))
		})
	}
}

func TestCachedRefreshDoesNotFollowSameNameReplacement(t *testing.T) {
	f := newFixture(t, 1, 0, 1)
	f.seed(t)
	cm := f.cm(t)
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	require.NoError(t, index.Add(cm.DeepCopy()))
	f.req.ConfigMapLister = listers.NewConfigMapLister(index)
	worker := f.pods[1].DeepCopy()
	worker.Status.Phase = corev1.PodPending
	_, err := f.client.CoreV1().Pods(worker.Namespace).Update(context.Background(), worker, metav1.UpdateOptions{})
	require.NoError(t, err)
	updates := 0
	f.client.PrependReactor("update", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
		updates++
		replacement := cm.DeepCopy()
		replacement.UID, replacement.ResourceVersion = "new-output", "2"
		replacement.Data[f.scope.Filename] = "replacement data"
		require.NoError(t, f.client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), replacement, cm.Namespace))
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, fmt.Errorf("replacement"))
	})
	f.sync(t, Refresh)
	require.Equal(t, 1, updates)
	require.Equal(t, "replacement data", f.cm(t).Data[f.scope.Filename])
	cached, err := f.req.ConfigMapLister.ConfigMaps(cm.Namespace).Get(cm.Name)
	require.NoError(t, err)
	require.Equal(t, cm.Data, cached.Data, "refresh must not mutate informer objects")
}
