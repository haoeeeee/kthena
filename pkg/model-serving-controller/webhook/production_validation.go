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
	"fmt"
	"os"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins/ranktable"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (v *ModelServingValidator) validateRanktablePlugin(ctx context.Context, ms *workloadv1alpha1.ModelServing) field.ErrorList {
	var allErrs field.ErrorList

	for i, p := range ms.Spec.Plugins {
		if p.Name == ranktable.PluginName {
			var cfg ranktable.RanktableConfig
			if err := plugins.DecodeJSON(p.Config, &cfg); err != nil {
				allErrs = append(allErrs, field.Invalid(
					field.NewPath("spec").Child("plugins").Index(i).Child("config"),
					p.Config,
					fmt.Sprintf("failed to decode ranktable plugin config: %v", err),
				))
				continue
			}

			if cfg.Template == "" {
				allErrs = append(allErrs, field.Required(
					field.NewPath("spec").Child("plugins").Index(i).Child("config").Child("template"),
					"ranktable template is required",
				))
				continue
			}

			// Check if the template ConfigMap exists
			ns := ranktable.RanktableTemplateDefaultNamespace
			if podNamespace := os.Getenv("POD_NAMESPACE"); podNamespace != "" {
				ns = podNamespace
			}

			if v.KubeClient == nil {
				return append(allErrs, field.InternalError(field.NewPath("spec", "plugins"), fmt.Errorf("ranktable validation requires a Kubernetes client")))
			}
			_, err := v.KubeClient.CoreV1().ConfigMaps(ns).Get(ctx, cfg.Template, metav1.GetOptions{})
			if err != nil {
				allErrs = append(allErrs, field.Invalid(
					field.NewPath("spec").Child("plugins").Index(i).Child("config").Child("template"),
					cfg.Template,
					fmt.Sprintf("ranktable template ConfigMap '%s' not found in namespace '%s'", cfg.Template, ns),
				))
			}
		}
	}

	return allErrs
}
