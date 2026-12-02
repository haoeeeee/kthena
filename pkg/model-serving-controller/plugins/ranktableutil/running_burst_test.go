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

package ranktableutil_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	podranktable "github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins/pod-ranktable"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins/ranktable"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins/ranktableutil"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
)

func runningBurstFixture(tb testing.TB, name string, count int) (plugins.Plugin, *plugins.HookRequest, []*corev1.Pod, *fake.Clientset, cache.Indexer) {
	tb.Helper()
	tb.Setenv("POD_NAMESPACE", "templates")
	ctx := context.Background()
	role := api.Role{Name: "worker", Replicas: ptr.To(int32(count)), EntryTemplate: api.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "a"}}}}}
	ms := &api.ModelServing{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "burst", UID: "owner"}, Spec: api.ModelServingSpec{Template: api.ServingGroup{Roles: []api.Role{role}}}}
	client := fake.NewSimpleClientset()
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	require.NoError(tb, index.Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "template", Namespace: "templates"}, Data: map[string]string{
		"ranktable-level": "group", "pod-parser-template": "parser", "filename": "ranktable.json", "mount-path": "/ranktable",
		"ranktable-template": `{"status":"{{ .Status }}","count":{{ .ServerCount }},"servers":{{ .Servers | toJson }}}`,
	}}))
	require.NoError(tb, index.Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "parser", Namespace: "templates"}, Data: map[string]string{
		"annotation-name": "test/ranktable", "parser-template": "{{ $d := . | fromJson }}\nserverId: {{ $d.server | quote }}\ndevices: []",
	}}))
	factory := ranktable.NewRanktablePlugin
	if name == "pod-ranktable" {
		factory = podranktable.NewPodRanktablePlugin
	}
	plugin, err := factory(api.PluginSpec{Config: &apiextv1.JSON{Raw: []byte(`{"template":"template"}`)}})
	require.NoError(tb, err)
	pods := make([]*corev1.Pod, count)
	for i := range pods {
		id := fmt.Sprintf("worker-%d", i)
		pod := utils.GenerateEntryPod(role, ms, "burst-0", id, "history", utils.CalRoleTemplateHash(role))
		pod.UID = types.UID(id)
		pod.Annotations = map[string]string{ranktableutil.GroupInstance: "group", ranktableutil.RoleInstance: id, "test/ranktable": fmt.Sprintf(`{"server":"server-%d"}`, i)}
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: fmt.Sprintf("10.0.%d.%d", i/250, i%250+1)}
		pods[i] = pod
		_, err := client.CoreV1().Pods(ms.Namespace).Create(ctx, pod, metav1.CreateOptions{})
		require.NoError(tb, err)
	}
	req := &plugins.HookRequest{ModelServing: ms, ServingGroup: "burst-0", RoleName: role.Name, RoleID: "worker-0", Pod: pods[0], Role: role.DeepCopy(), KubeClient: client, ConfigMapLister: listers.NewConfigMapLister(index), GetGroupPods: func() ([]*corev1.Pod, error) { return pods, nil }}
	require.NoError(tb, plugin.OnPodCreate(ctx, req))
	require.NoError(tb, plugin.OnPodRunning(ctx, req))
	scope := ranktableutil.NewScope(req, false, "ranktable.json")
	cm, err := client.CoreV1().ConfigMaps(ms.Namespace).Get(ctx, scope.Name, metav1.GetOptions{})
	require.NoError(tb, err)
	require.NoError(tb, index.Add(cm))
	client.ClearActions()
	req.Stats = &plugins.ExecutionStats{}
	return plugin, req, pods, client, index
}

func TestThousandPodRunningAndRoleSyncReuse(t *testing.T) {
	for _, name := range []string{"ranktable", "pod-ranktable"} {
		t.Run(name, func(t *testing.T) {
			plugin, req, pods, client, _ := runningBurstFixture(t, name, 1000)
			ctx := ranktableutil.WithRefreshReuse(context.Background())
			for _, pod := range pods {
				req.Pod, req.RoleID = pod, utils.GetRoleID(pod)
				require.NoError(t, plugin.OnPodRunning(ctx, req))
			}
			req.Pod = nil
			for _, pod := range pods {
				req.RoleID = utils.GetRoleID(pod)
				require.NoError(t, plugin.OnRoleSync(ctx, req))
			}
			require.Equal(t, 1999, req.Stats.OutputReuses, "one generation for 1000 Running + 1000 RoleSync hooks")
			lists, gets, writes := 0, 0, 0
			for _, action := range client.Actions() {
				if action.Matches("list", "pods") {
					lists++
				}
				if action.Matches("get", "pods") {
					gets++
				}
				if action.GetVerb() == "create" || action.GetVerb() == "update" || action.GetVerb() == "delete" || action.GetVerb() == "patch" {
					writes++
				}
			}
			require.Zero(t, lists)
			require.Equal(t, 1000, gets, "every Running trigger retains its API identity check")
			require.Zero(t, writes)
			scope := ranktableutil.NewScope(req, false, "ranktable.json")
			cm, err := client.CoreV1().ConfigMaps(req.ModelServing.Namespace).Get(ctx, scope.Name, metav1.GetOptions{})
			require.NoError(t, err)
			var result struct {
				Status string
				Count  int
			}
			require.NoError(t, json.Unmarshal([]byte(cm.Data[scope.Filename]), &result))
			expectedStatus := ranktable.RanktableStatusCompleted
			if name == "pod-ranktable" {
				expectedStatus = podranktable.RanktableStatusCompleted
			}
			require.Equal(t, expectedStatus, result.Status)
			require.Equal(t, 1000, result.Count)
		})
	}
}

// Measure repeated Running hooks against an already-published 1000-member
// table, with the same informer member source and identity checks in both cases.
func BenchmarkThousandMemberRunning(b *testing.B) {
	for _, name := range []string{"ranktable", "pod-ranktable"} {
		for _, reuse := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/reuse=%v", name, reuse), func(b *testing.B) {
				plugin, req, pods, _, _ := runningBurstFixture(b, name, 1000)
				ctx := context.Background()
				if reuse {
					ctx = ranktableutil.WithRefreshReuse(ctx)
				}
				require.NoError(b, plugin.OnPodRunning(ctx, req))
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					req.Pod = pods[i%len(pods)]
					req.RoleID = utils.GetRoleID(req.Pod)
					if err := plugin.OnPodRunning(ctx, req); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestBothPluginsTemplateChangesInvalidateReuse(t *testing.T) {
	for _, name := range []string{"ranktable", "pod-ranktable"} {
		t.Run(name, func(t *testing.T) {
			plugin, req, _, _, index := runningBurstFixture(t, name, 2)
			ctx := ranktableutil.WithRefreshReuse(context.Background())
			require.NoError(t, plugin.OnPodRunning(ctx, req))
			require.NoError(t, plugin.OnPodRunning(ctx, req))
			require.Equal(t, 1, req.Stats.OutputReuses)
			req.Pod = nil
			for _, change := range []struct{ cm, field, suffix string }{
				{"template", "ranktable-template", "{{/* changed renderer */}}"},
				{"parser", "parser-template", "\n"},
			} {
				template, err := req.ConfigMapLister.ConfigMaps("templates").Get(change.cm)
				require.NoError(t, err)
				modified := template.DeepCopy()
				modified.Data[change.field] += change.suffix
				require.NoError(t, index.Update(modified))
				before := req.Stats.OutputReuses
				require.NoError(t, plugin.OnRoleSync(ctx, req))
				require.Equal(t, before, req.Stats.OutputReuses, "effective template changes must force generation")
				require.NoError(t, plugin.OnRoleSync(ctx, req))
				require.Equal(t, before+1, req.Stats.OutputReuses)
			}
		})
	}
}
