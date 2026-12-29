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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func TestPodHashNameBeforeDNS(t *testing.T) {
	ms := &api.ModelServing{}
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.Plugins = []api.PluginSpec{{Name: HeadlessServicePluginName, Type: api.PluginTypeBuiltIn}, {Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
	chain, err := NewChain(DefaultRegistry, ms.Spec.Plugins)
	require.NoError(t, err)
	for _, group := range []string{"model", strings.Repeat("g", 47), strings.Repeat("g", 63)} {
		req := &HookRequest{ModelServing: ms, ServingGroup: group, RoleID: "decode-xyz", Role: &api.Role{WorkerTemplate: &api.PodTemplateSpec{}}}
		for range 2 {
			req.Pod = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{api.RankLabelKey: "1"}}}
			require.NoError(t, chain.OnPodCreate(t.Context(), req))
			name := req.Pod.Name
			require.LessOrEqual(t, len(name), 63)
			require.Equal(t, name, req.Pod.Spec.Hostname)
			require.Equal(t, DiscoveryServiceName(utils.HashPodName(group, req.RoleID, 0)), req.Pod.Spec.Subdomain)
			require.True(t, utils.ValidHashPodName(ms, group, req.RoleID, 1, name))
			require.False(t, utils.ValidHashPodName(ms, group, req.RoleID, 1, name+"x"))
			require.False(t, utils.ValidHashPodName(ms, group, req.RoleID, 1, name[:len(name)-1]+"0"))
			require.False(t, utils.ValidHashPodName(ms, group, req.RoleID, 0, name))
			rank, err := workerIndex(&corev1.Container{}, req)
			require.NoError(t, err)
			require.Equal(t, 1, rank)
			if req.RetryPodName != "" {
				require.Equal(t, req.RetryPodName, name)
			}
			req.RetryPodName = name
		}
	}
}

func TestPodHashDiscoverySkipsDuplicate(t *testing.T) {
	ms := &api.ModelServing{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "test", UID: "ms"}}
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.Plugins = []api.PluginSpec{{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
	gid, rid := utils.NewInstanceID(), utils.NewInstanceID()
	group, id := utils.HashGroupName(ms.Name, gid), utils.HashRoleID("decode", rid)
	p := utils.GenerateEntryPod(api.Role{Name: "decode"}, ms, group, id, "rev", "h")
	p.Labels[api.GroupInstanceIDLabelKey] = gid
	p.Labels[api.RoleInstanceIDLabelKey] = rid
	p.Labels[api.RankLabelKey] = "0"
	p.Name = utils.NewHashPodName(group, id, 0)
	p.UID = "a"
	p.Status.Phase = corev1.PodRunning
	p.Status.PodIP = "192.0.2.1"
	dup := p.DeepCopy()
	dup.Name = utils.NewHashPodName(group, id, 0)
	dup.UID = "b"
	dup.Status.PodIP = "192.0.2.2"
	kube := fake.NewSimpleClientset(dup, p)
	req := &HookRequest{ModelServing: ms, ServingGroup: group, GroupInstanceID: gid, RoleID: id, RoleName: "decode", Pod: p, KubeClient: kube}
	require.NoError(t, (&PodDiscoveryPlugin{}).OnPodReady(t.Context(), req))
	cm, err := kube.CoreV1().ConfigMaps(ms.Namespace).Get(t.Context(), group+ConfigMapNameSuffix, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, cm.Data[DiscoveryFileName], p.Status.PodIP)
	require.NotContains(t, cm.Data[DiscoveryFileName], dup.Status.PodIP)
}
