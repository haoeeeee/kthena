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

package webhook

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func TestPodHashAdmissionAndEviction(t *testing.T) {
	ms := &api.ModelServing{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "test", UID: "ms"}}
	spec := api.PluginSpec{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}
	ms.Spec.Plugins = []api.PluginSpec{spec}
	require.NotEmpty(t, validateReplicaIdentity(ms))
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	require.Empty(t, validateReplicaIdentity(ms))
	ms.Spec.Plugins[0].Scope = &api.PluginScope{Roles: []string{"decode"}}
	require.NotEmpty(t, validateReplicaIdentity(ms))
	ms.Spec.Plugins = []api.PluginSpec{spec, spec}
	require.NotEmpty(t, validateReplicaIdentity(ms))
	ms.Spec.Plugins = []api.PluginSpec{spec}
	gid, rid := utils.NewInstanceID(), utils.NewInstanceID()
	group, id := utils.HashGroupName(ms.Name, gid), utils.HashRoleID("decode", rid)
	p := utils.GenerateEntryPod(api.Role{Name: "decode"}, ms, group, id, "rev", "h")
	p.Labels[api.GroupInstanceIDLabelKey] = gid
	p.Labels[api.RoleInstanceIDLabelKey] = rid
	p.Labels[api.RankLabelKey] = "0"
	p.Name = utils.NewHashPodName(group, id, 0)
	p.UID = "entry"
	p.Status.Phase = corev1.PodRunning
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, role := hashPodUnits(ms, p)
	require.True(t, hashInstanceReady(ms, role, []*corev1.Pod{p}, 1))
	require.False(t, hashInstanceReady(ms, role, []*corev1.Pod{p, p}, 2))
	plain := ms.DeepCopy()
	plain.Spec.Plugins = nil
	require.False(t, hashInstanceReady(plain, role, []*corev1.Pod{p}, 1))
	require.NotEmpty(t, validatePluginsImmutable(ms, plain))
}
