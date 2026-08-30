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
	"bytes"
	"encoding/json"
	"github.com/stretchr/testify/assert"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"net/http"
	"net/http/httptest"
	"testing"
	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
)

func TestModelServingValidatorNetworkTopologyIsImmutableOnUpdate(t *testing.T) {
	newModelServing := func() *workloadv1alpha1.ModelServing {
		return &workloadv1alpha1.ModelServing{
			TypeMeta: v1.TypeMeta{
				APIVersion: workloadv1alpha1.SchemeGroupVersion.String(),
				Kind:       "ModelServing",
			},
			ObjectMeta: v1.ObjectMeta{Name: "immutable-topology"},
			Spec: workloadv1alpha1.ModelServingSpec{
				Replicas:      ptr.To[int32](1),
				SchedulerName: "volcano",
				Template: workloadv1alpha1.ServingGroup{
					NetworkTopology: &workloadv1alpha1.NetworkTopology{
						GroupPolicy: &schedulingv1beta1.NetworkTopologySpec{
							Mode: schedulingv1beta1.HardNetworkTopologyMode,
						},
						ServingGroupAntiAffinity: &workloadv1alpha1.ServingGroupAntiAffinity{
							Required: []workloadv1alpha1.ServingGroupAffinityTerm{{TopologyTierName: "rack"}},
						},
					},
					Roles: []workloadv1alpha1.Role{{
						Name:     "predictor",
						Replicas: ptr.To[int32](1),
						EntryTemplate: workloadv1alpha1.PodTemplateSpec{Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "predictor", Image: "nginx:latest"}},
						}},
					}},
				},
			},
		}
	}

	tests := []struct {
		name        string
		mutate      func(oldModelServing, modelServing *workloadv1alpha1.ModelServing)
		wantAllowed bool
	}{
		{
			name: "allows ModelServing and Role scaling with unchanged topology",
			mutate: func(_, modelServing *workloadv1alpha1.ModelServing) {
				modelServing.Spec.Replicas = ptr.To[int32](2)
				modelServing.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
			},
			wantAllowed: true,
		},
		{
			name: "rejects adding network topology",
			mutate: func(oldModelServing, _ *workloadv1alpha1.ModelServing) {
				oldModelServing.Spec.Template.NetworkTopology = nil
			},
		},
		{
			name: "rejects removing network topology",
			mutate: func(_, modelServing *workloadv1alpha1.ModelServing) {
				modelServing.Spec.Template.NetworkTopology = nil
			},
		},
		{
			name: "rejects changing aggregation policy",
			mutate: func(_, modelServing *workloadv1alpha1.ModelServing) {
				modelServing.Spec.Template.NetworkTopology.GroupPolicy.Mode = schedulingv1beta1.SoftNetworkTopologyMode
			},
		},
		{
			name: "rejects changing affinity policy",
			mutate: func(_, modelServing *workloadv1alpha1.ModelServing) {
				modelServing.Spec.Template.NetworkTopology.ServingGroupAntiAffinity.Required[0].TopologyTierName = "zone"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldModelServing := newModelServing()
			modelServing := oldModelServing.DeepCopy()
			tt.mutate(oldModelServing, modelServing)

			oldRaw, err := json.Marshal(oldModelServing)
			assert.NoError(t, err)
			newRaw, err := json.Marshal(modelServing)
			assert.NoError(t, err)

			admissionReview := admissionv1.AdmissionReview{
				TypeMeta: v1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
				Request: &admissionv1.AdmissionRequest{
					UID:       types.UID("immutable-topology-test"),
					Operation: admissionv1.Update,
					Object:    runtime.RawExtension{Raw: newRaw},
					OldObject: runtime.RawExtension{Raw: oldRaw},
				},
			}
			body, err := json.Marshal(admissionReview)
			assert.NoError(t, err)

			request := httptest.NewRequest(http.MethodPost, "/validate-workload-ai-v1alpha1-modelserving", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			NewModelServingValidator().Handle(response, request)

			assert.Equal(t, http.StatusOK, response.Code)
			var responseReview admissionv1.AdmissionReview
			assert.NoError(t, json.Unmarshal(response.Body.Bytes(), &responseReview))
			if assert.NotNil(t, responseReview.Response) {
				assert.Equal(t, tt.wantAllowed, responseReview.Response.Allowed)
				if !tt.wantAllowed && assert.NotNil(t, responseReview.Response.Result) {
					assert.Contains(t, responseReview.Response.Result.Message, "spec.template.networkTopology")
					assert.Contains(t, responseReview.Response.Result.Message, "field is immutable")
				}
			}
		})
	}
}

func TestValidateTopologyAffinity(t *testing.T) {
	newModelServing := func() *workloadv1alpha1.ModelServing {
		return &workloadv1alpha1.ModelServing{
			Spec: workloadv1alpha1.ModelServingSpec{
				SchedulerName: "volcano",
				Template: workloadv1alpha1.ServingGroup{
					Roles: []workloadv1alpha1.Role{
						{Name: "prefill", Replicas: ptr.To[int32](2)},
						{Name: "decode", Replicas: ptr.To[int32](2)},
					},
					NetworkTopology: &workloadv1alpha1.NetworkTopology{
						ServingGroupAntiAffinity: &workloadv1alpha1.ServingGroupAntiAffinity{
							Required: []workloadv1alpha1.ServingGroupAffinityTerm{{TopologyTierName: "communication-domain"}},
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name         string
		mutate       func(*workloadv1alpha1.ModelServing)
		wantContains []string
	}{
		{
			name: "valid required and preferred rules",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				weight := int32(60)
				nodeTier := int32(0)
				ms.Spec.Template.NetworkTopology.ServingGroupAntiAffinity.Preferred = []workloadv1alpha1.ServingGroupAffinityTerm{
					{Weight: &weight, TopologyTier: &nodeTier},
				}
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTierName: "rack"},
					},
				}
				ms.Spec.Template.NetworkTopology.RoleAntiAffinity = &workloadv1alpha1.RoleAntiAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill"}, TopologyTierName: "node"},
						{Roles: []string{"decode"}, TopologyTierName: "node"},
					},
				}
			},
		},
		{
			name: "network topology without affinity rules preserves existing validation behavior",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				ms.Spec.SchedulerName = "default-scheduler"
				ms.Spec.Template.NetworkTopology = &workloadv1alpha1.NetworkTopology{}
			},
		},
		{
			name: "requires volcano scheduler",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				ms.Spec.SchedulerName = "default-scheduler"
			},
			wantContains: []string{"affinity rules require schedulerName to be volcano"},
		},
		{
			name: "rejects empty topology affinity",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				ms.Spec.Template.NetworkTopology = &workloadv1alpha1.NetworkTopology{
					ServingGroupAntiAffinity: &workloadv1alpha1.ServingGroupAntiAffinity{},
				}
			},
			wantContains: []string{"at least one topology affinity term"},
		},
		{
			name: "rejects missing and duplicate tiers",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				tier := int32(1)
				ms.Spec.Template.NetworkTopology.ServingGroupAntiAffinity.Required = []workloadv1alpha1.ServingGroupAffinityTerm{
					{},
					{TopologyTierName: "rack", TopologyTier: &tier},
				}
			},
			wantContains: []string{
				"spec.template.networkTopology.servingGroupAntiAffinity.required[0]",
				"spec.template.networkTopology.servingGroupAntiAffinity.required[1]",
				"exactly one of topologyTierName and topologyTier",
			},
		},
		{
			name: "validates required and preferred weights",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				requiredWeight := int32(1)
				invalidPreferredWeight := int32(101)
				ms.Spec.Template.NetworkTopology.ServingGroupAntiAffinity.Required[0].Weight = &requiredWeight
				ms.Spec.Template.NetworkTopology.ServingGroupAntiAffinity.Preferred = []workloadv1alpha1.ServingGroupAffinityTerm{
					{TopologyTierName: "rack"},
					{Weight: &invalidPreferredWeight, TopologyTierName: "rack"},
				}
			},
			wantContains: []string{
				"weight must not be set in a required term",
				"weight is required in a preferred term",
				"must be between 1 and 100",
			},
		},
		{
			name: "validates Role references cardinality and uniqueness",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill"}, TopologyTierName: "rack"},
						{Roles: []string{"prefill", "missing", "prefill"}, TopologyTierName: "rack"},
					},
				}
			},
			wantContains: []string{
				"must contain at least 2 distinct Role name(s)",
				"Not found",
				"Duplicate value",
			},
		},
		{
			name: "defers named-tier relationship validation to Volcano",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTierName: "rack"},
					},
				}
				ms.Spec.Template.NetworkTopology.RoleAntiAffinity = &workloadv1alpha1.RoleAntiAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTierName: "rack"},
					},
				}
			},
		},
		{
			name: "allows equal numeric Role tiers",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				rackTier := int32(1)
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTier: &rackTier},
					},
				}
				ms.Spec.Template.NetworkTopology.RoleAntiAffinity = &workloadv1alpha1.RoleAntiAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTier: &rackTier},
					},
				}
			},
		},
		{
			name: "rejects broader numeric anti-affinity tier",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				nodeTier := int32(0)
				rackTier := int32(1)
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTier: &nodeTier},
					},
				}
				ms.Spec.Template.NetworkTopology.RoleAntiAffinity = &workloadv1alpha1.RoleAntiAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTier: &rackTier},
					},
				}
			},
			wantContains: []string{"broader anti-affinity tier"},
		},
		{
			name: "allows affinity at rack and anti-affinity at node",
			mutate: func(ms *workloadv1alpha1.ModelServing) {
				nodeTier := int32(0)
				rackTier := int32(1)
				ms.Spec.Template.NetworkTopology.RoleAffinity = &workloadv1alpha1.RoleAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill", "decode"}, TopologyTier: &rackTier},
					},
				}
				ms.Spec.Template.NetworkTopology.RoleAntiAffinity = &workloadv1alpha1.RoleAntiAffinity{
					Required: []workloadv1alpha1.RoleAffinityTerm{
						{Roles: []string{"prefill"}, TopologyTier: &nodeTier},
						{Roles: []string{"decode"}, TopologyTier: &nodeTier},
					},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := newModelServing()
			tt.mutate(ms)
			errs := validateTopologyAffinity(ms)
			if len(tt.wantContains) == 0 {
				assert.Empty(t, errs)
				return
			}
			combined := errs.ToAggregate().Error()
			for _, expected := range tt.wantContains {
				assert.Contains(t, combined, expected)
			}
		})
	}
}
