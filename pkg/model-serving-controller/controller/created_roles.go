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
	"fmt"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// Creation evidence belongs to one incarnation, independently of readiness.
// In particular a surviving Worker from a previous Role cannot complete it.
func completeCreation(ms *workloadv1alpha1.ModelServing, group, id string, role workloadv1alpha1.Role, revision, hash string, pods []*corev1.Pod) bool {
	if len(pods) == 0 || len(pods) != 1+int(role.WorkerReplicas) || !rolePodsComplete(ms, group, id, role, revision, pods, false) {
		return false
	}
	anchor := pods[0].Annotations
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.Annotations[groupInstanceAnnotation] != anchor[groupInstanceAnnotation] || p.Annotations[roleInstanceAnnotation] != anchor[roleInstanceAnnotation] {
			return false
		}
		if actual := utils.ObjectRoleTemplateHash(p); actual != "" && actual != hash && actual != utils.CalRoleTemplateHash(role) {
			return false
		}
	}
	return true
}

func (c *ModelServingController) markRoleCreated(ctx context.Context, ms *workloadv1alpha1.ModelServing, servingGroupName string, role workloadv1alpha1.Role, roleID, revision, roleTemplateHash string) error {
	// Use a fresh read after CREATE, bypassing any pre-creation round snapshot.
	selector := labels.Set{workloadv1alpha1.GroupNameLabelKey: servingGroupName, workloadv1alpha1.RoleLabelKey: role.Name, workloadv1alpha1.RoleIDKey: roleID}
	list, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return err
	}
	members := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		if podOwnedForDeletion(&list.Items[i], ms) {
			members = append(members, &list.Items[i])
		}
	}
	if !completeCreation(ms, servingGroupName, roleID, role, revision, roleTemplateHash, members) {
		if roleCoordination(ms) != nil || c.updatesInPlace(ms) {
			c.enqueueModelServingAfter(ms, enqueueAfter)
			return nil
		}
		return fmt.Errorf("incomplete creation of Role %s/%s", servingGroupName, roleID)
	}
	key := utils.GetNamespaceName(ms)
	c.store.AddRole(key, servingGroupName, role.Name, roleID, revision, roleTemplateHash)
	return c.store.MarkRoleInitialized(key, servingGroupName, role.Name, roleID)
}
