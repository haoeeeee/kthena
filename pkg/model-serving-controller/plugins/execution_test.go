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

package plugins

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	listers "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func TestObservedHookKeepsRequestAndRestoresStats(t *testing.T) {
	req := &HookRequest{Stats: &ExecutionStats{}, Pod: &corev1.Pod{}}
	previous := req.Stats
	want := errors.New("hook failure")
	err := runHook(context.Background(), req, "example", "OnPodCreate", func(_ context.Context, actual *HookRequest) error {
		require.Same(t, req, actual)
		RecordAPIRead(actual)
		RecordAPIWrite(actual)
		RecordCacheRead(actual)
		RecordMembers(actual, 16)
		require.Equal(t, &ExecutionStats{APIReads: 1, APIWrites: 1, CacheReads: 1, Members: 16}, actual.Stats)
		actual.Pod.Name = "mutated"
		return want
	})
	require.ErrorIs(t, err, want)
	require.Same(t, previous, req.Stats)
	require.Equal(t, "mutated", req.Pod.Name)
}

func TestReadConfigMapCacheCopyAndLiveFallback(t *testing.T) {
	for _, mode := range []string{"cached", "missing", "live"} {
		t.Run(mode, func(t *testing.T) {
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "output", UID: "live"}, Data: map[string]string{"value": "original"}}
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
			if mode != "missing" {
				require.NoError(t, index.Add(cm.DeepCopy()))
			}
			client := fake.NewSimpleClientset(cm)
			req := &HookRequest{ModelServing: &api.ModelServing{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}}, ConfigMapLister: listers.NewConfigMapLister(index), KubeClient: client, Stats: &ExecutionStats{}}
			actual, err := ReadConfigMap(context.Background(), req, cm.Name, mode != "live")
			require.NoError(t, err)
			actual.Data["value"] = "mutated"
			if mode == "cached" {
				require.Empty(t, client.Actions())
				cached, err := req.ConfigMapLister.ConfigMaps("ns").Get(cm.Name)
				require.NoError(t, err)
				require.Equal(t, "original", cached.Data["value"])
			} else {
				require.Len(t, client.Actions(), 1)
				require.Equal(t, 1, req.Stats.APIReads)
			}
		})
	}
}

func TestDiscoveryCachedInputsAndConflictFallback(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged", true: "conflict"}[conflict], func(t *testing.T) {
			ms := &api.ModelServing{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "ms", UID: "owner"}}
			cachedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod", Labels: map[string]string{api.GroupNameLabelKey: "group", api.RoleLabelKey: "decode"}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"}}
			trigger := cachedPod.DeepCopy()
			trigger.Status.PodIP = "10.0.0.2"
			want := `{"decode":["10.0.0.2"]}`
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "group-discovery", UID: "cm"}, Data: map[string]string{DiscoveryFileName: want}}
			if conflict {
				cm.Data[DiscoveryFileName] = "{}"
			}
			index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
			require.NoError(t, index.Add(cm.DeepCopy()))
			client := fake.NewSimpleClientset(cm)
			updates := 0
			if conflict {
				client.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
					updates++
					if updates == 1 {
						return true, nil, apierrorsConflict()
					}
					return false, nil, nil
				})
			}
			req := &HookRequest{ModelServing: ms, ServingGroup: "group", Pod: trigger, KubeClient: client, ConfigMapLister: listers.NewConfigMapLister(index), Stats: &ExecutionStats{}, GetGroupPods: func() ([]*corev1.Pod, error) { return []*corev1.Pod{cachedPod}, nil }}
			plugin := &PodDiscoveryPlugin{name: PodDiscoveryPluginName}
			require.NoError(t, plugin.OnPodReady(context.Background(), req))
			require.Equal(t, "10.0.0.1", cachedPod.Status.PodIP)
			for _, action := range client.Actions() {
				require.False(t, action.Matches("list", "pods"))
			}
			if conflict {
				require.Equal(t, 1, req.Stats.APIReads)
				require.Equal(t, 2, req.Stats.APIWrites)
				live, err := client.CoreV1().ConfigMaps("ns").Get(context.Background(), cm.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, want, live.Data[DiscoveryFileName])
			} else {
				require.Empty(t, client.Actions())
			}
		})
	}
}

func apierrorsConflict() error {
	return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "output", errors.New("stale cached version"))
}
