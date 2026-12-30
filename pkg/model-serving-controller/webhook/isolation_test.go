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
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	batch "volcano.sh/apis/pkg/apis/batch/v1alpha1"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	kthenafake "github.com/volcano-sh/kthena/client-go/clientset/versioned/fake"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func TestHashIsolationAdmission(t *testing.T) {
	const pod = `{"scope":"Pod","name":"p"}`
	const role = `{"scope":"Role","name":"g/r"}`
	const group = `{"scope":"ServingGroup","name":"g"}`
	for _, tc := range []struct {
		name, request string
		policy        api.RecoveryPolicy
		podHash, ok   bool
	}{
		{"Pod", pod, api.NoneRestartPolicy, true, true},
		{"batch", `{"scope":"Pod","names":["a","b"]}`, api.NoneRestartPolicy, true, true},
		{"Role", role, api.NoneRestartPolicy, false, true},
		{"Role same scope", role, api.RoleRecreate, false, true},
		{"ServingGroup", group, api.ServingGroupRecreate, false, true},
		{"wrong recovery", role, api.ServingGroupRecreate, true, false},
		{"role recovery", pod, api.RoleRecreate, true, false},
		{"no suffix", pod, api.NoneRestartPolicy, false, false},
		{"ambiguous role", `{"scope":"Role","name":"r"}`, api.NoneRestartPolicy, true, false},
		{"timeout", `{"scope":"Pod","name":"p","timeout":60}`, api.NoneRestartPolicy, true, false},
		{"duplicates", `{"scope":"Pod","names":["p","p"]}`, api.NoneRestartPolicy, true, false},
		{"ambiguous", `{"scope":"Pod","name":"p","names":["b"]}`, api.NoneRestartPolicy, true, false},
		{"duplicate keys", `{"scope":"Pod","name":"p","name":"q"}`, api.NoneRestartPolicy, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := immutableAdmissionModelServing(api.ServingGroupRollingUpdate)
			ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
			ms.Spec.RecoveryPolicy = tc.policy
			ms.Spec.Plugins = nil
			if tc.podHash {
				ms.Spec.Plugins = []api.PluginSpec{{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
			}
			next := ms.DeepCopy()
			next.Annotations = map[string]string{utils.FaultIsolationAnnotation: tc.request}
			v := NewModelServingValidator()
			ok, why := v.validateModelServingUpdate(ms, next)
			require.Equal(t, tc.ok, ok, why)
			if !ok {
				return
			}
			ok, _ = v.validateModelServing(next)
			require.False(t, ok)
			different := next.DeepCopy()
			different.Annotations[utils.FaultIsolationAnnotation] = `{"scope":"ServingGroup","name":"different"}`
			ok, _ = v.validateModelServingUpdate(next, different)
			require.False(t, ok)
			ok, why = v.validateModelServingUpdate(next, ms)
			require.True(t, ok, why)
		})
	}
	ms := immutableAdmissionModelServing(api.ServingGroupRollingUpdate)
	ms.Annotations = map[string]string{utils.FaultIsolationAnnotation: group}
	_, err := utils.ParseIsolation(ms)
	require.ErrorContains(t, err, "requires Hash")
}

func TestHashDetachAdmission(t *testing.T) {
	ms := immutableAdmissionModelServing(api.ServingGroupRollingUpdate)
	ms.Namespace, ms.UID = "ns", "owner"
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.Plugins = []api.PluginSpec{{Name: plugins.HeadlessServicePluginName, Type: api.PluginTypeBuiltIn}}
	gid, rid := utils.NewInstanceID(), utils.NewInstanceID()
	role := ms.Spec.Template.Roles[0]
	group, id := utils.HashGroupName(ms.Name, gid), utils.HashRoleID(role.Name, rid)
	ms.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":"Role","name":%q}`, group+"/"+id)}
	p := utils.GenerateEntryPod(role, ms, group, id, "revision", "template")
	p.UID = "pod"
	p.OwnerReferences = append(p.OwnerReferences, metav1.OwnerReference{Name: "keep", UID: "other", Kind: "Other", APIVersion: "v1"})
	p.Labels[api.GroupInstanceIDLabelKey] = gid
	p.Labels[api.RoleInstanceIDLabelKey] = rid
	p.Labels[api.RankLabelKey] = "0"
	p.Labels[api.ScaleRepresentativeLabelKey] = string(ms.UID)
	p.Annotations = map[string]string{scheduling.KubeGroupNameAnnotationKey: group, batch.TaskSpecKey: id}
	for _, tc := range []struct {
		name   string
		mutate func(*api.ModelServing, *managedObject)
	}{
		{"valid", nil},
		{"old UID", func(m *api.ModelServing, _ *managedObject) { m.UID = "new" }},
		{"no request", func(m *api.ModelServing, _ *managedObject) { m.Annotations = nil }},
		{"different role", func(m *api.ModelServing, _ *managedObject) {
			m.Annotations[utils.FaultIsolationAnnotation] = fmt.Sprintf(`{"scope":"Role","name":"%s/other"}`, group)
		}},
		{"unrelated owner", func(_ *api.ModelServing, m *managedObject) { m.OwnerReferences = nil }},
		{"change rank", func(_ *api.ModelServing, m *managedObject) { m.Labels[api.RankLabelKey] = "1" }},
		{"change revision", func(_ *api.ModelServing, m *managedObject) { m.Labels[api.RevisionLabelKey] = "different" }},
		{"keep scale", func(_ *api.ModelServing, m *managedObject) { m.Labels[api.ScaleRepresentativeLabelKey] = "owner" }},
		{"keep name", func(_ *api.ModelServing, m *managedObject) { m.Labels[api.ModelServingNameLabelKey] = ms.Name }},
		{"keep scheduler", func(_ *api.ModelServing, m *managedObject) {
			m.Annotations[scheduling.KubeGroupNameAnnotationKey] = group
		}},
		{"drop task", func(_ *api.ModelServing, m *managedObject) { delete(m.Annotations, batch.TaskSpecKey) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := ms.DeepCopy()
			obj := &managedObject{ObjectMeta: *p.ObjectMeta.DeepCopy()}
			obj.OwnerReferences = obj.OwnerReferences[1:]
			delete(obj.Annotations, scheduling.KubeGroupNameAnnotationKey)
			delete(obj.Labels, api.ScaleRepresentativeLabelKey)
			delete(obj.Labels, api.ModelServingNameLabelKey)
			if tc.mutate != nil {
				tc.mutate(parent, obj)
			}
			req := &admissionv1.AdmissionRequest{Operation: admissionv1.Update, Namespace: ms.Namespace}
			req.Resource.Resource = "pods"
			raw, err := json.Marshal(p)
			require.NoError(t, err)
			req.OldObject.Raw = raw
			v := NewHashMetadataValidator(kthenafake.NewSimpleClientset(parent), "system")
			err = v.validate(t.Context(), req, obj)
			if tc.mutate == nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
