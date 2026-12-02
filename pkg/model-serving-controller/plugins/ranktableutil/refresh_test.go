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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	listers "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func TestRefreshInformerSourcesAndFallback(t *testing.T) {
	for _, source := range []string{"indexed", "lister", "empty", "conflict", "missing-output", "legacy-output", "no-provider"} {
		t.Run(source, func(t *testing.T) {
			f := newFixture(t, 1, 0, 1)
			f.seed(t)
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
			for _, pod := range f.pods {
				require.NoError(t, index.Add(pod.DeepCopy()))
			}
			cached := append([]*corev1.Pod(nil), f.pods...)
			f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return cached, nil }
			wantLists := 0
			switch source {
			case "lister":
				f.req.GetGroupPods = nil
				f.req.PodLister = listers.NewPodLister(index)
			case "empty":
				cached = nil
				wantLists = 1
			case "conflict":
				old := cached[1].DeepCopy()
				old.Annotations[RoleInstance] = "retired"
				cached[1] = old
				wantLists = 1
			case "missing-output":
				require.NoError(t, f.client.CoreV1().ConfigMaps(f.req.ModelServing.Namespace).Delete(context.Background(), f.scope.Name, metav1.DeleteOptions{}))
				wantLists = 1
			case "legacy-output":
				cm := f.cm(t)
				delete(cm.Annotations, identityBound)
				_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Update(context.Background(), cm, metav1.UpdateOptions{})
				require.NoError(t, err)
				wantLists = 1
			case "no-provider":
				f.req.GetGroupPods = nil
				wantLists = 1
			}
			f.client.ClearActions()
			f.sync(t, Refresh)
			requirePrepareReads(t, f, 1, wantLists)
			require.True(t, completeCM(t, f.cm(t)))
		})
	}
}

func TestRefreshOverlaysLiveTriggerAndRecoversFromLag(t *testing.T) {
	for _, group := range []bool{false, true} {
		t.Run(fmt.Sprint(group), func(t *testing.T) {
			f := newFixture(t, 1, 0, 1)
			if group {
				f.scope = NewScope(f.req, false, "ranktable.json")
			}
			f.seed(t)
			cached := []*corev1.Pod{f.pods[0].DeepCopy(), f.pods[1].DeepCopy()}
			cached[0].Status.Phase = corev1.PodPending
			cached[1].Status.Phase = corev1.PodPending
			f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return cached, nil }
			f.sync(t, Refresh)
			require.False(t, completeCM(t, f.cm(t)), "the still-lagging sibling must keep the table Initializing")
			cached[1] = f.pods[1].DeepCopy()
			f.client.ClearActions()
			f.sync(t, Refresh)
			requirePrepareReads(t, f, 1, 0)
			require.True(t, completeCM(t, f.cm(t)), "live trigger must override its stale Pending cache entry")
			require.Equal(t, corev1.PodPending, cached[0].Status.Phase, "informer storage must remain read-only")
			// A RoleSync has no triggering Pod. A later cache observation must
			// independently finish convergence even without replaying Running.
			f.req.Pod = nil
			f.sync(t, Refresh)
			require.False(t, completeCM(t, f.cm(t)))
			cached[0] = f.pods[0].DeepCopy()
			f.sync(t, Refresh)
			require.True(t, completeCM(t, f.cm(t)))
		})
	}
}

func TestRefreshRejectsRetiredTriggerBeforeCache(t *testing.T) {
	f := newFixture(t, 0, 0)
	f.seed(t)
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { t.Fatal("retired trigger cannot enter cache path"); return nil, nil }
	replacement := f.pods[0].DeepCopy()
	replacement.UID = "replacement"
	_, err := f.client.CoreV1().Pods(replacement.Namespace).Update(context.Background(), replacement, metav1.UpdateOptions{})
	require.NoError(t, err)
	f.client.ClearActions()
	f.sync(t, Refresh)
	noWrites(t, f.client)
}

func TestRefreshReuseInvalidation(t *testing.T) {
	for _, change := range []string{"annotation", "ip", "phase", "pod-uid", "member-removed", "template", "output-data", "output-annotations", "output-uid", "output-rv", "output-missing", "new-reconcile"} {
		t.Run(change, func(t *testing.T) {
			f := newFixture(t, 1, 0, 1)
			f.scope = NewScope(f.req, false, "ranktable.json")
			f.scope.RenderKey = "fixture-renderer"
			f.seed(t)
			cached := []*corev1.Pod{f.pods[0].DeepCopy(), f.pods[1].DeepCopy()}
			f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return cached, nil }
			ctx := WithRefreshReuse(context.Background())
			renders := 0
			render := func(complete bool, pods []*corev1.Pod, timestamp string) (string, error) {
				renders++
				return renderFixture(complete, pods, timestamp)
			}
			run := func() { require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", render)) }
			run()
			require.Equal(t, 1, renders)
			run()
			require.Equal(t, 1, renders, "identical Running observations must skip render")
			cm := f.cm(t)
			switch change {
			case "annotation":
				cached[1].Annotations["test/ranktable"] = "new-device-data"
			case "ip":
				cached[1].Status.PodIP = "192.0.2.200"
			case "phase":
				cached[1].Status.Phase = corev1.PodPending
			case "pod-uid":
				cached[1].UID = "new-worker"
			case "member-removed":
				cached = cached[:1]
			case "template":
				f.scope.RenderKey = "changed-renderer"
			case "output-data":
				cm.Data[f.scope.Filename] = "edited"
			case "output-annotations":
				cm.Annotations["edited"] = "true"
			case "output-uid":
				cm.UID = "new-output"
			case "output-rv":
				cm.ResourceVersion = "new-version"
			case "output-missing":
				require.NoError(t, f.client.CoreV1().ConfigMaps(cm.Namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{}))
			case "new-reconcile":
				ctx = WithRefreshReuse(context.Background())
			}
			if len(change) >= 7 && change[:7] == "output-" && change != "output-missing" {
				_, err := f.client.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			run()
			require.Greater(t, renders, 1, "changed inputs/output must not hit reuse")
			before := renders
			run()
			require.Equal(t, before, renders, "newly observed inputs can subsequently be reused")
			reuse := ctx.Value(refreshReuseKey{}).(*refreshReuse)
			require.Len(t, reuse.outputs, 1, "retain only the latest result per output")
		})
	}
}

func TestRefreshFailureCannotAcknowledgeInputs(t *testing.T) {
	for _, failure := range []string{"render", "write"} {
		t.Run(failure, func(t *testing.T) {
			f := newFixture(t, 0, 0)
			f.seed(t)
			f.scope.RenderKey = "fixture-renderer"
			ctx := WithRefreshReuse(context.Background())
			failed, renders := true, 0
			f.client.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
				if failure == "write" && failed {
					return true, nil, apierrors.NewServiceUnavailable("injected")
				}
				return false, nil, nil
			})
			render := func(bool, []*corev1.Pod, string) (string, error) {
				renders++
				if failure == "render" && failed {
					return "", fmt.Errorf("injected render error")
				}
				return "changed", nil
			}
			require.Error(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", render))
			require.Empty(t, ctx.Value(refreshReuseKey{}).(*refreshReuse).outputs)
			failed = false
			require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", render))
			before := renders
			require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", render))
			require.Equal(t, before, renders)
		})
	}
}

func TestRefreshInformerSameNameNewUIDConfirmsAPI(t *testing.T) {
	f := newFixture(t, 0, 0)
	f.seed(t)
	cached := f.pods[0].DeepCopy()
	cached.UID = types.UID("different-uid")
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return []*corev1.Pod{cached}, nil }
	f.client.ClearActions()
	f.sync(t, Refresh)
	requirePrepareReads(t, f, 1, 1)
	require.True(t, completeCM(t, f.cm(t)))
	require.Equal(t, types.UID("different-uid"), cached.UID)
}

func TestRefreshInformerFailureRemainsRetryable(t *testing.T) {
	f := newFixture(t, 0, 0)
	f.seed(t)
	failed := true
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) {
		if failed {
			return nil, fmt.Errorf("injected informer error")
		}
		return f.pods, nil
	}
	ctx := WithRefreshReuse(context.Background())
	f.scope.RenderKey = "fixture-renderer"
	f.client.ClearActions()
	require.Error(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", renderFixture))
	noWrites(t, f.client)
	require.Empty(t, ctx.Value(refreshReuseKey{}).(*refreshReuse).outputs)
	failed = false
	require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", renderFixture))
	require.Len(t, ctx.Value(refreshReuseKey{}).(*refreshReuse).outputs, 1)
}

func TestRefreshReuseStillValidatesAppliedHistory(t *testing.T) {
	f := newFixture(t, 1, 0, 1)
	f.seed(t)
	f.scope.RenderKey = "fixture-renderer"
	f.req.GetGroupPods = func() ([]*corev1.Pod, error) { return f.pods, nil }
	ctx := WithRefreshReuse(context.Background())
	require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", renderFixture))
	cr, err := f.client.AppsV1().ControllerRevisions(f.req.ModelServing.Namespace).Get(ctx, "model-history", metav1.GetOptions{})
	require.NoError(t, err)
	require.NoError(t, f.client.AppsV1().ControllerRevisions(cr.Namespace).Delete(ctx, cr.Name, metav1.DeleteOptions{}))
	require.Error(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", renderFixture))
	require.False(t, completeCM(t, f.cm(t)), "a prior successful render cannot hide missing applied history")
	_, err = f.client.AppsV1().ControllerRevisions(cr.Namespace).Create(ctx, cr, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, Sync(ctx, f.req, f.scope, Refresh, "test/ranktable", renderFixture))
	require.True(t, completeCM(t, f.cm(t)))
}
