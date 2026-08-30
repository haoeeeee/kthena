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
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins/ranktable"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestValidateRanktablePlugin(t *testing.T) {
	// Setup fake client
	kubeClient := fake.NewSimpleClientset()
	v := &ModelServingValidator{KubeClient: kubeClient}

	// Create a valid template ConfigMap in default namespace
	templateName := "valid-template"
	_, err := kubeClient.CoreV1().ConfigMaps("default").Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: v1.ObjectMeta{
			Name:      templateName,
			Namespace: "default",
		},
	}, v1.CreateOptions{})
	assert.NoError(t, err)

	// Helper to create JSON config
	createConfig := func(template string) *apiextensionsv1.JSON {
		cfg := ranktable.RanktableConfig{
			Template: template,
		}
		bytes, _ := json.Marshal(cfg)
		return &apiextensionsv1.JSON{Raw: bytes}
	}

	tests := []struct {
		name          string
		ms            *workloadv1alpha1.ModelServing
		setupEnv      func()
		teardownEnv   func()
		expectedError bool
		errorMsg      string
	}{
		{
			name: "valid ranktable plugin config",
			ms: &workloadv1alpha1.ModelServing{
				Spec: workloadv1alpha1.ModelServingSpec{
					Plugins: []workloadv1alpha1.PluginSpec{
						{
							Name:   ranktable.PluginName,
							Config: createConfig(templateName),
						},
					},
				},
			},
			expectedError: false,
		},
		{
			name: "missing template config",
			ms: &workloadv1alpha1.ModelServing{
				Spec: workloadv1alpha1.ModelServingSpec{
					Plugins: []workloadv1alpha1.PluginSpec{
						{
							Name:   ranktable.PluginName,
							Config: createConfig(""),
						},
					},
				},
			},
			expectedError: true,
			errorMsg:      "ranktable template is required",
		},
		{
			name: "non-existent template configmap",
			ms: &workloadv1alpha1.ModelServing{
				Spec: workloadv1alpha1.ModelServingSpec{
					Plugins: []workloadv1alpha1.PluginSpec{
						{
							Name:   ranktable.PluginName,
							Config: createConfig("non-existent-template"),
						},
					},
				},
			},
			expectedError: true,
			errorMsg:      "ranktable template ConfigMap 'non-existent-template' not found",
		},
		{
			name: "valid template in custom namespace",
			ms: &workloadv1alpha1.ModelServing{
				Spec: workloadv1alpha1.ModelServingSpec{
					Plugins: []workloadv1alpha1.PluginSpec{
						{
							Name:   ranktable.PluginName,
							Config: createConfig("custom-template"),
						},
					},
				},
			},
			setupEnv: func() {
				os.Setenv("POD_NAMESPACE", "custom-ns")
				_, _ = kubeClient.CoreV1().ConfigMaps("custom-ns").Create(context.Background(), &corev1.ConfigMap{
					ObjectMeta: v1.ObjectMeta{
						Name:      "custom-template",
						Namespace: "custom-ns",
					},
				}, v1.CreateOptions{})
			},
			teardownEnv: func() {
				os.Unsetenv("POD_NAMESPACE")
				_ = kubeClient.CoreV1().ConfigMaps("custom-ns").Delete(context.Background(), "custom-template", v1.DeleteOptions{})
			},
			expectedError: false,
		},
		{
			name: "missing template in custom namespace",
			ms: &workloadv1alpha1.ModelServing{
				Spec: workloadv1alpha1.ModelServingSpec{
					Plugins: []workloadv1alpha1.PluginSpec{
						{
							Name:   ranktable.PluginName,
							Config: createConfig("missing-custom-template"),
						},
					},
				},
			},
			setupEnv: func() {
				os.Setenv("POD_NAMESPACE", "custom-ns")
			},
			teardownEnv: func() {
				os.Unsetenv("POD_NAMESPACE")
			},
			expectedError: true,
			errorMsg:      "ranktable template ConfigMap 'missing-custom-template' not found in namespace 'custom-ns'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setupEnv != nil {
				tt.setupEnv()
			}
			if tt.teardownEnv != nil {
				defer tt.teardownEnv()
			}

			errs := v.validateRanktablePlugin(context.Background(), tt.ms)
			if tt.expectedError {
				assert.NotEmpty(t, errs)
				found := false
				for _, err := range errs {
					if err.Detail != "" && strings.Contains(err.Detail, tt.errorMsg) {
						found = true
						break
					}
				}
				// If detail check failed, check string representation or fallback
				if !found {
					// re-check roughly
					for _, err := range errs {
						if strings.Contains(err.Error(), tt.errorMsg) {
							found = true
							break
						}
					}
				}
				assert.True(t, found, "Expected error message '%s' not found in %v", tt.errorMsg, errs)
			} else {
				assert.Empty(t, errs)
			}
		})
	}
}
