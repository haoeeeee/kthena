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
	"maps"
	"reflect"
	"slices"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func isHashDetachRequest(req *admissionv1.AdmissionRequest, old, obj *managedObject) bool {
	return req.Operation == admissionv1.Update && req.Resource.Group == "" && req.Resource.Resource == "pods" && req.SubResource == "" &&
		old.Labels[workload.GroupInstanceIDLabelKey] != "" && metav1.GetControllerOfNoCopy(old) != nil && metav1.GetControllerOfNoCopy(obj) == nil
}

// Only a live request on the original owner can release this specific Pod.
// Check the exact metadata delta before allowing the protected fields to change.
func (v *HashMetadataValidator) validateDetach(ctx context.Context, namespace string, old, obj *managedObject) error {
	owner := metav1.GetControllerOfNoCopy(old)
	if owner.Kind != workload.ModelServingKind.Kind || owner.APIVersion != workload.GroupVersion.String() || old.Namespace != namespace ||
		old.UID == "" || old.UID != obj.UID || old.Name != obj.Name || old.DeletionTimestamp != nil || old.Annotations[workload.HashDeletionAnnotationKey] != "" {
		return fmt.Errorf("not a detachable Hash Pod")
	}
	ms, err := v.client.WorkloadV1alpha1().ModelServings(namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("cannot verify isolation request: %w", err)
	}
	target, err := utils.ParseIsolation(ms)
	if err != nil || ms.UID != owner.UID || ms.DeletionTimestamp != nil || !target.Matches(old) {
		return fmt.Errorf("no active fault isolation request for Pod %s", old.Name)
	}
	if _, ok := utils.HashMemberRank(ms, &corev1.Pod{ObjectMeta: old.ObjectMeta}); !ok {
		return fmt.Errorf("invalid original Hash member %s", old.Name)
	}
	if _, ok := utils.DetachedHashRank(ms, &corev1.Pod{ObjectMeta: obj.ObjectMeta}); !ok {
		return fmt.Errorf("remove the controller owner, PodGroup annotation and scale-owner label together on %s", old.Name)
	}

	expected := old.ObjectMeta.DeepCopy()
	expected.OwnerReferences = slices.DeleteFunc(expected.OwnerReferences, func(ref metav1.OwnerReference) bool { return ref.Controller != nil && *ref.Controller })
	delete(expected.Annotations, scheduling.KubeGroupNameAnnotationKey)
	delete(expected.Labels, workload.ScaleRepresentativeLabelKey)
	// The shared selector must stop matching every detached member of a
	// Role using headless discovery, including its entry Pod.
	for _, plugin := range ms.Spec.Plugins {
		if plugin.Name == plugins.HeadlessServicePluginName && (plugin.Scope == nil || len(plugin.Scope.Roles) == 0 || slices.Contains(plugin.Scope.Roles, utils.GetRoleName(old))) {
			delete(expected.Labels, workload.ModelServingNameLabelKey)
		}
	}
	if !slices.EqualFunc(expected.OwnerReferences, obj.OwnerReferences, func(a, b metav1.OwnerReference) bool { return reflect.DeepEqual(a, b) }) ||
		!maps.Equal(expected.Labels, obj.Labels) || !maps.Equal(expected.Annotations, obj.Annotations) {
		return fmt.Errorf("invalid isolation patch for %s: remove the name selector for headless discovery and preserve unrelated metadata", old.Name)
	}
	return nil
}

func validateIsolationUpdate(oldModelServing, modelServing *workload.ModelServing) error {
	if _, err := utils.ParseIsolation(modelServing); err != nil {
		return err
	}
	if before, ok := oldModelServing.Annotations[utils.FaultIsolationAnnotation]; ok {
		if after, active := modelServing.Annotations[utils.FaultIsolationAnnotation]; active && before != after {
			return fmt.Errorf("clear the current fault isolation request before replacing it")
		}
	}
	return nil
}
