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
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"slices"
	"sync"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// podDeletionTargets retains one in-process deletion decision's original Pod
// identities across API failures. It is not a membership store or restart log.
// A retry never takes another snapshot or includes replacement Pods.
type podDeletionTargets struct {
	owner     types.NamespacedName
	scope     string
	zeroScale bool // immutable reason for retiring the last Role
	mu        sync.Mutex
	targets   map[string]types.UID
	done      map[string]bool
	namespace string
	ownerName string
	ownerUID  types.UID
}

// Delete snapshots current owned Pods once, then submits named, UID-fenced
// deletions. API acceptance completes each target here; callers separately
// observe Pod disappearance before releasing workload capacity.
func (d *podDeletionTargets) Delete(ctx context.Context, client kubernetes.Interface, ms *workload.ModelServing, selector labels.Selector) error {
	if client == nil || ms == nil || selector == nil {
		return fmt.Errorf("Pod deletion requires Kubernetes client, ModelServing and selector")
	}
	invalidateRolloutPodSnapshot(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	pods := client.CoreV1().Pods(ms.Namespace)
	if d.targets == nil {
		existing, err := pods.List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
		if err != nil {
			return fmt.Errorf("snapshot Pods for ModelServing %s/%s deletion: %w", ms.Namespace, ms.Name, err)
		}
		d.targets, d.done = make(map[string]types.UID), make(map[string]bool)
		d.namespace, d.ownerName, d.ownerUID = ms.Namespace, ms.Name, ms.UID
		for i := range existing.Items {
			pod := &existing.Items[i]
			if podOwnedForDeletion(pod, ms) {
				d.targets[pod.Name] = pod.UID
			}
		}
	} else if d.namespace != ms.Namespace || d.ownerName != ms.Name || d.ownerUID != ms.UID {
		return fmt.Errorf("Pod deletion targets belong to a different ModelServing identity")
	}
	names := make([]string, 0, len(d.targets))
	for name := range d.targets {
		names = append(names, name)
	}
	slices.Sort(names)
	if d.scope != "" {
		// Mark the entire set first. No DELETE is sent if any PATCH fails.
		if err := d.mark(ctx, client, ms, names); err != nil {
			return err
		}
	}
	for _, name := range names {
		if d.done[name] {
			continue
		}
		uid := d.targets[name]
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			d.done[name] = true
			continue
		}
		if err != nil {
			return fmt.Errorf("get original Pod %s/%s for deletion: %w", ms.Namespace, name, err)
		}
		if pod.UID != uid || !podOwnedForDeletion(pod, ms) {
			d.done[name] = true
			continue
		}
		err = pods.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete original Pod %s/%s (UID %s): %w", ms.Namespace, name, uid, err)
		}
		d.done[name] = true
	}
	return nil
}

func podOwnedForDeletion(pod *corev1.Pod, ms *workload.ModelServing) bool {
	owner := metav1.GetControllerOf(pod)
	return pod.Namespace == ms.Namespace && owner != nil && owner.UID == ms.UID && owner.Name == ms.Name &&
		owner.Kind == workload.ModelServingKind.Kind && owner.APIVersion == workload.SchemeGroupVersion.String()
}

// replacements reports excluded live Pods and whether the selector is empty. The
// caller must wait/reconcile their identity, never expand the original targets.
func (d *podDeletionTargets) replacements(ctx context.Context, client kubernetes.Interface, namespace string, selector labels.Selector) ([]string, []corev1.Pod, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	pods, err := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, nil, false, err
	}
	var names []string
	for _, pod := range pods.Items {
		if uid, known := d.targets[pod.Name]; !known || uid != pod.UID {
			names = append(names, pod.Name)
		}
	}
	slices.Sort(names)
	if len(names) != len(pods.Items) {
		return names, nil, false, nil
	}
	return names, pods.Items, len(pods.Items) == 0, nil
}

// Rebuild only when the entire original target set has disappeared.
// A mixed, foreign or unidentified set must not inherit the old deletion.
func (c *ModelServingController) observeReplacement(ms *workload.ModelServing, key auxiliaryCleanupKey, pods []corev1.Pod) {
	c.enqueueModelServingAfter(ms, enqueueAfter)
	if len(pods) == 0 {
		return
	}
	for i := range pods {
		p := &pods[i]
		if !podOwnedForDeletion(p, ms) || p.DeletionTimestamp != nil || utils.ObjectRevision(p) == "" || utils.GetRoleName(p) == "" || utils.GetRoleID(p) == "" {
			return
		}
	}
	owner := utils.GetNamespaceName(ms)
	if key.role == "" {
		c.forgetGroupCleanup(ms.UID, key.group)
		c.store.DeleteServingGroup(owner, key.group)
	} else {
		c.roleCleanups.Delete(key)
		c.podDeletions.Delete(key)
		c.store.DeleteRole(owner, key.group, key.role, key.id)
	}
	for i := range pods {
		p := &pods[i]
		c.store.AddServingGroupAndRole(owner, key.group, utils.ObjectRevision(p), utils.ObjectRoleTemplateHash(p), utils.GetRoleName(p), utils.GetRoleID(p))
	}
}

const (
	deletionScopeAnnotation = "workload.kthena.io/deletion-scope"
	deleteGroupScope        = "ServingGroup"
	deleteRoleScope         = "Role"
)

func deletionKey(ms *workload.ModelServing, scope, group, role, id string) auxiliaryCleanupKey {
	if scope == deleteGroupScope {
		role, id = "", ""
	}
	return auxiliaryCleanupKey{ms.UID, group, role, id}
}

func (d *podDeletionTargets) mark(ctx context.Context, client kubernetes.Interface, ms *workload.ModelServing, names []string) error {
	pods := client.CoreV1().Pods(ms.Namespace)
	for _, name := range names {
		if d.done[name] {
			continue
		}
		pod, err := pods.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if pod.UID != d.targets[name] || !podOwnedForDeletion(pod, ms) {
			continue
		}
		if scope := pod.Annotations[deletionScopeAnnotation]; scope == d.scope || scope == deleteGroupScope {
			continue
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": pod.UID, "resourceVersion": pod.ResourceVersion, "annotations": map[string]string{deletionScopeAnnotation: d.scope}}})
		if err != nil {
			return err
		}
		if _, err = pods.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (c *ModelServingController) pruneDeletionTargets(owner types.NamespacedName, uid types.UID) {
	c.podDeletions.Range(func(k, v any) bool {
		key := k.(auxiliaryCleanupKey)
		if v.(*podDeletionTargets).owner == owner && (uid == "" || key.uid != uid) {
			c.podDeletions.CompareAndDelete(k, v)
			c.roleCleanups.Delete(key)
		}
		return true
	})
}

func (c *ModelServingController) deletionCoversPod(ms *workload.ModelServing, pod *corev1.Pod) bool {
	if markedForDeletion(pod) {
		return true
	}
	group := pod.Labels[workload.GroupNameLabelKey]
	if _, ok := c.podDeletions.Load(auxiliaryCleanupKey{uid: ms.UID, group: group}); ok {
		return true
	}
	_, ok := c.podDeletions.Load(auxiliaryCleanupKey{ms.UID, group, utils.GetRoleName(pod), utils.GetRoleID(pod)})
	return ok
}
func markedForDeletion(pod *corev1.Pod) bool {
	scope := pod.Annotations[deletionScopeAnnotation]
	return scope == deleteRoleScope || scope == deleteGroupScope
}

// Restore a finite set from surviving marked UIDs, never from a fresh
// snapshot of the entire Role. A replacement may already share its labels.
func (c *ModelServingController) restoreDeletionIntents(ctx context.Context, ms *workload.ModelServing) error {
	list, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labels.Set{workload.ModelServingNameLabelKey: ms.Name}.String()})
	if err != nil {
		return err
	}
	owner := utils.GetNamespaceName(ms)
	marked := map[auxiliaryCleanupKey][]*corev1.Pod{}
	for i := range list.Items {
		p := &list.Items[i]
		if !markedForDeletion(p) || !podOwnedForDeletion(p, ms) {
			continue
		}
		group, role, id := p.Labels[workload.GroupNameLabelKey], utils.GetRoleName(p), utils.GetRoleID(p)
		if group == "" || role == "" || id == "" {
			return fmt.Errorf("marked Pod %s has incomplete deletion identity", p.Name)
		}
		k := deletionKey(ms, p.Annotations[deletionScopeAnnotation], group, role, id)
		marked[k] = append(marked[k], p)
	}
	for k, pods := range marked {
		if k.role != "" && len(marked[auxiliaryCleanupKey{uid: ms.UID, group: k.group}]) > 0 {
			continue
		}
		if _, ok := c.podDeletions.Load(k); ok {
			continue
		}
		d := &podDeletionTargets{owner: owner, scope: pods[0].Annotations[deletionScopeAnnotation], zeroScale: allRolesZero(ms), namespace: ms.Namespace, ownerName: ms.Name, ownerUID: ms.UID, targets: map[string]types.UID{}, done: map[string]bool{}}
		for _, p := range pods {
			d.targets[p.Name] = p.UID
			c.store.AddServingGroupAndRole(owner, k.group, utils.ObjectRevision(p), utils.ObjectRoleTemplateHash(p), utils.GetRoleName(p), utils.GetRoleID(p))
		}
		if k.role == "" {
			err = c.store.UpdateServingGroupStatus(owner, k.group, datastore.ServingGroupDeleting)
		} else {
			err = c.store.UpdateRoleStatus(owner, k.group, k.role, k.id, datastore.RoleDeleting)
		}
		if err != nil {
			return err
		}
		c.podDeletions.LoadOrStore(k, d)
	}
	return nil
}

func (c *ModelServingController) deleteConflictingPod(ctx context.Context, ms *workload.ModelServing, pod *corev1.Pod) error {
	if c.deletionCoversPod(ms, pod) {
		return fmt.Errorf("Pod %s is covered by a deletion plan", pod.Name)
	}
	uid := pod.UID
	return c.kubeClientSet.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
}
