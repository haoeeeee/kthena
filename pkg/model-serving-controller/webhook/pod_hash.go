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
	"k8s.io/apimachinery/pkg/util/validation/field"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func validatePodHashPlugin(ms *workload.ModelServing) field.ErrorList {
	var errs field.ErrorList
	seenPodHash := false
	for i, spec := range ms.Spec.Plugins {
		if spec.Name != utils.PodHashPluginName {
			continue
		}
		p := field.NewPath("spec", "plugins").Index(i)
		if seenPodHash {
			errs = append(errs, field.Duplicate(p.Child("name"), spec.Name))
		}
		seenPodHash = true
		if ms.Spec.ReplicaIdentity != workload.ReplicaIdentityHash || spec.Type != workload.PluginTypeBuiltIn || spec.Scope != nil || spec.Config != nil {
			errs = append(errs, field.Forbidden(p, "pod-hash requires Hash identity, BuiltIn type and no scope or config"))
		}
	}
	return errs
}
