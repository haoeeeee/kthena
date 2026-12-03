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
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/uuid"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

const (
	groupInstanceAnnotation        = "workload.kthena.io/group-instance"
	roleInstanceAnnotation         = "workload.kthena.io/role-instance"
	roleCreatedAnnotation          = "workload.kthena.io/role-created"
	roleCreationCompleteAnnotation = "workload.kthena.io/role-creation-complete"
	deletionScopeAnnotation        = "workload.kthena.io/deletion-scope"
)

// Informer callbacks and workqueue reconciles both change lifecycle state. The
// queue alone does not serialize them. Locks are per key, and are released from
// the map when the last waiter leaves; unrelated ModelServings never share a lock.
type lifecycleLocks struct {
	mu      sync.Mutex
	entries map[string]*lifecycleLock
}

type lifecycleLock struct {
	mu    sync.Mutex
	users int
}

func (l *lifecycleLocks) lock(key string) func() {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*lifecycleLock)
	}
	e := l.entries[key]
	if e == nil {
		e = &lifecycleLock{}
		l.entries[key] = e
	}
	e.users++
	l.mu.Unlock()
	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		l.mu.Lock()
		defer l.mu.Unlock()
		e.users--
		if e.users == 0 {
			delete(l.entries, key)
		}
	}
}

// currentPodEvent discards a queued event for a previous UID and uses the latest
// observation for the same UID (in particular, Ready must not revive Deleting).
func (c *ModelServingController) currentPodEvent(pod *corev1.Pod) *corev1.Pod {
	if pod.UID == "" {
		return pod
	} // Synthetic objects without an API identity.
	observed := c.capturePodObservation(pod)
	latest, err := c.podsLister.Pods(pod.Namespace).Get(pod.Name)
	// A stale Watch frame can overwrite the informer store before this callback.
	// API objects always carry resourceVersion; synthetic fixtures may not.
	if pod.ResourceVersion != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		latest, err = c.kubeClientSet.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	}
	if err != nil || latest.UID != pod.UID {
		c.enqueueModelServingByChildResourceAfter(pod, enqueueAfter)
		return nil
	}
	if c.modelServingLister != nil {
		if ms, _, err := c.getModelServingByChildResource(latest); err == nil && utils.IsOwnedByModelServingWithUID(latest, ms.UID) {
			c.observeLivePodEpisode(ms, latest, observed)
			if pod.ResourceVersion != "" {
				c.observeKnownMember(ms, latest)
			}
		}
	}
	return latest
}

func (c *ModelServingController) stalePodDeletion(ms *workloadv1alpha1.ModelServing, pod *corev1.Pod) bool {
	stale, _, err := c.deletionObservation(context.Background(), ms, pod)
	return stale || err != nil
}

// Keep Unknown distinct from a stale notification so the worker retains the
// DELETE input on read failures. Freeze siblings before the final absence GET:
// a replacement created after that GET must never enter this recovery's plan.
func (c *ModelServingController) deletionObservation(ctx context.Context, ms *workloadv1alpha1.ModelServing, pod *corev1.Pod) (bool, []*corev1.Pod, error) {
	if pod.Annotations[deletionScopeAnnotation] == deleteRoleScope || pod.Annotations[deletionScopeAnnotation] == deleteGroupScope {
		return true, nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// A removed worker ordinal may have no same-name replacement. Its surviving
	// siblings still identify whether the Role/SG has already been replaced.
	selector := labels.Set{workloadv1alpha1.GroupNameLabelKey: pod.Labels[workloadv1alpha1.GroupNameLabelKey]}
	pods, err := c.podsLister.Pods(pod.Namespace).List(selector.AsSelector())
	if ms.ResourceVersion != "" {
		var live *corev1.PodList
		live, err = c.kubeClientSet.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
		pods = nil
		if err == nil {
			for i := range live.Items {
				pods = append(pods, &live.Items[i])
			}
		}
	}
	if err != nil {
		return false, nil, err
	}
	owned := make([]*corev1.Pod, 0, len(pods))
	for _, sibling := range pods {
		if !utils.IsOwnedByModelServingWithUID(sibling, ms.UID) {
			continue
		}
		if sibling.Annotations[groupInstanceAnnotation] != pod.Annotations[groupInstanceAnnotation] {
			return true, nil, nil
		}
		// RecoveryPolicy and rollout mode are mutable. The event must still
		// belong to the current Role incarnation before its failure can be
		// expanded to a whole-group recovery under the latest policy.
		if utils.GetRoleName(sibling) == utils.GetRoleName(pod) && utils.GetRoleID(sibling) == utils.GetRoleID(pod) &&
			sibling.Annotations[roleInstanceAnnotation] != pod.Annotations[roleInstanceAnnotation] {
			return true, nil, nil
		}
		owned = append(owned, sibling)
	}
	latest, err := c.podsLister.Pods(pod.Namespace).Get(pod.Name)
	if ms.ResourceVersion != "" {
		latest, err = c.kubeClientSet.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil {
			return true, nil, nil
		}
	}
	if err == nil && latest.UID != pod.UID {
		return true, nil, nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return false, nil, err
	}
	return false, owned, nil
}

// instanceAnnotations survives controller restarts and partial Pod creation.
// Existing legacy members remain in their untagged cohort until replaced.
func (c *ModelServingController) instanceAnnotations(ctx context.Context, ms *workloadv1alpha1.ModelServing, group, role, instance string) (map[string]string, error) {
	members, err := c.podsForInstanceAnnotations(ctx, ms, group, role, instance)
	if err != nil {
		return nil, err
	}
	groupID, roleID := string(uuid.NewUUID()), string(uuid.NewUUID())
	if members.groupMember != nil {
		groupID = members.groupMember.Annotations[groupInstanceAnnotation]
	}
	if len(members.rolePods) > 0 {
		roleID = members.rolePods[0].Annotations[roleInstanceAnnotation]
	}
	for _, pod := range members.rolePods {
		if pod.DeletionTimestamp != nil || pod.Annotations[deletionScopeAnnotation] != "" {
			return nil, fmt.Errorf("Role %s/%s still has retiring Pod UID %s", group, instance, pod.UID)
		}
	}
	return map[string]string{groupInstanceAnnotation: groupID, roleInstanceAnnotation: roleID}, nil
}

func setInstanceAnnotations(pod *corev1.Pod, instance map[string]string) {
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	for key, value := range instance {
		pod.Annotations[key] = value
	}
	// Do not propagate the retired completion marker from templates/plugins.
	// Completion evidence is assigned only after the live Role is complete.
	delete(pod.Annotations, roleCreatedAnnotation)
	delete(pod.Annotations, roleCreationCompleteAnnotation)
	delete(pod.Annotations, deletionScopeAnnotation)
	delete(pod.Annotations, creationTokenAnnotation)
}

// Record that all members were created, independently of whether they are
// Ready. The marker preserves this observation across controller restarts.
func (c *ModelServingController) markRoleCreated(ctx context.Context, ms *workloadv1alpha1.ModelServing, group, role, instance string) error {
	if ms.ResourceVersion == "" {
		return nil
	}
	pods, err := c.podsForRoleObservation(ctx, ms, group, role, instance)
	if err != nil {
		return err
	}
	return c.markRoleCreatedFromPods(ctx, ms, group, role, instance, pods)
}

// confirmCreatedRole prefers a complete cache view matching the API-observed
// members just submitted. An unusable cache falls back to a scoped API read.
// Other callers retain their existing rollout-observation semantics.
func (c *ModelServingController) confirmCreatedRole(ctx context.Context, ms *workloadv1alpha1.ModelServing, group, role, instance string, expected map[string]string) error {
	if ms.ResourceVersion == "" {
		return nil
	}
	pods := c.cachedPodsForCreatedRole(ctx, ms, group, role, instance, expected)
	if pods == nil {
		var err error
		pods, err = c.listRolePods(ctx, ms, group, role, instance)
		if err != nil {
			return err
		}
	}
	if len(pods) > 0 && (pods[0].Annotations[groupInstanceAnnotation] != expected[groupInstanceAnnotation] ||
		pods[0].Annotations[roleInstanceAnnotation] != expected[roleInstanceAnnotation]) {
		return fmt.Errorf("%w: created Role %s/%s changed incarnation", errMemberObservationChanged, group, instance)
	}
	return c.markRoleCreatedFromPods(ctx, ms, group, role, instance, pods)
}

// Callers supply an API observation, or a complete cache view matching the
// API-observed members of the create path. Submitted templates alone cannot
// establish Initialized, which is evidence used by missing-member recovery.
func (c *ModelServingController) markRoleCreatedFromPods(ctx context.Context, ms *workloadv1alpha1.ModelServing, group, role, instance string, pods []*corev1.Pod) error {
	if len(pods) == 0 {
		return fmt.Errorf("cannot record creation of absent Role %s/%s", group, instance)
	}
	if err := c.validateRoleCreation(ctx, ms, group, role, instance, pods); err != nil {
		return err
	}
	// Creation can finish before the informer has inserted the Role. Register it
	// before recording completion; later AddRole calls preserve this evidence.
	key := utils.GetNamespaceName(ms)
	c.store.AddRole(key, group, role, instance, utils.ObjectRevision(pods[0]), utils.ObjectRoleTemplateHash(pods[0]))
	if err := c.store.MarkRoleInitialized(key, group, role, instance); err != nil {
		return err
	}
	c.persistRoleCompletion(ctx, ms, pods)
	return nil
}

// Process-local evidence still covers losses observed by this controller.
func roleCreationObserved(role datastore.Role) bool {
	return role.Initialized || role.Status == datastore.RoleRunning
}
