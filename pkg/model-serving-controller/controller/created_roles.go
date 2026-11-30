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

package controller

import (
	"context"
	"encoding/json"
	"fmt"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

// Validate the full historical layout before recording process-local creation
// completion. A wholly absent Role after restart is simply refilled.
func (c *ModelServingController) validateRoleCreation(ctx context.Context, ms *api.ModelServing, group, role, instance string, pods []*corev1.Pod) error {
	observed := datastore.Role{Name: instance, Revision: utils.ObjectRevision(pods[0]), RoleTemplateHash: utils.ObjectRoleTemplateHash(pods[0])}
	template, revision, hash, err := c.roleTemplateForInstance(ctx, ms, group, role, observed, pods)
	if err != nil {
		return err
	}
	groupInstance, roleInstance := pods[0].Annotations[groupInstanceAnnotation], pods[0].Annotations[roleInstanceAnnotation]
	names := map[string]bool{}
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil ||
			pod.Annotations[groupInstanceAnnotation] != groupInstance || pod.Annotations[roleInstanceAnnotation] != roleInstance ||
			utils.ObjectRevision(pod) != revision || (utils.ObjectRoleTemplateHash(pod) != "" && utils.ObjectRoleTemplateHash(pod) != hash) {
			return fmt.Errorf("cannot mark incomplete or mixed Role %s/%s", group, instance)
		}
		names[pod.Name] = true
	}
	if len(names) != 1+int(template.WorkerReplicas) {
		return fmt.Errorf("cannot mark incomplete Role %s/%s", group, instance)
	}
	for i := 0; i <= int(template.WorkerReplicas); i++ {
		if !names[utils.GeneratePodName(group, instance, i)] {
			return fmt.Errorf("cannot mark absent member of Role %s/%s", group, instance)
		}
	}
	return nil
}

func roleCompletionEnabled(ms *api.ModelServing) bool {
	return ms.ResourceVersion != "" &&
		(ms.Spec.RecoveryPolicy == api.RoleRecreate || ms.Spec.RecoveryPolicy == api.ServingGroupRecreate)
}

// Callers obtain Pods from owner-filtered observations of the same Role instance.
func isActiveRoleMember(first, pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && pod.Annotations[deletionScopeAnnotation] == "" &&
		pod.Annotations[groupInstanceAnnotation] == first.Annotations[groupInstanceAnnotation] &&
		pod.Annotations[roleInstanceAnnotation] == first.Annotations[roleInstanceAnnotation] &&
		utils.ObjectRevision(pod) == utils.ObjectRevision(first) &&
		utils.ObjectRoleTemplateHash(pod) == utils.ObjectRoleTemplateHash(first)
}

func persistedRoleCreationObserved(ms *api.ModelServing, pods []*corev1.Pod) bool {
	if !roleCompletionEnabled(ms) || len(pods) == 0 {
		return false
	}
	for _, pod := range pods {
		if pod.Annotations[roleCreationCompleteAnnotation] != "true" || !isActiveRoleMember(pods[0], pod) {
			return false
		}
	}
	return true
}

// Only call after observing the complete applied layout. A marker write
// failure is retryable and does not withhold Ready or block other work.
func (c *ModelServingController) persistRoleCompletion(ctx context.Context, ms *api.ModelServing, pods []*corev1.Pod) {
	if !roleCompletionEnabled(ms) || len(pods) == 0 || c.podDeletionPlanCoversPod(ms, pods[0]) {
		return
	}
	for _, pod := range pods {
		if !isActiveRoleMember(pods[0], pod) {
			return
		}
	}
	for _, pod := range pods {
		if pod.Annotations[roleCreationCompleteAnnotation] == "true" {
			continue
		}
		updated, err := c.patchRoleCompletion(ctx, pod, ptr.To("true"))
		if err != nil {
			invalidateRolloutPodSnapshot(ctx)
			klog.ErrorS(err, "Record Role creation completion", "pod", klog.KObj(pod))
			c.enqueueModelServingAfter(ms, enqueueAfter)
			return
		}
		// These Pods come from the API snapshot, not the informer.
		pod.Annotations, pod.ResourceVersion = updated.Annotations, updated.ResourceVersion
	}
}

func (c *ModelServingController) patchRoleCompletion(ctx context.Context, pod *corev1.Pod, value *string) (*corev1.Pod, error) {
	patch, err := json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{
		"uid": pod.UID, "resourceVersion": pod.ResourceVersion,
		"annotations": map[string]interface{}{roleCreationCompleteAnnotation: value},
	}})
	if err != nil {
		return nil, err
	}
	return c.kubeClientSet.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
}
