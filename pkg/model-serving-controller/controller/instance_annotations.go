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

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// instanceAnnotationMembers separates the group identity source from the
// requested replica's members. It is local to one identity lookup.
type instanceAnnotationMembers struct {
	groupMember *corev1.Pod
	rolePods    []*corev1.Pod
}

func (m *instanceAnnotationMembers) addPod(ms *api.ModelServing, pod *corev1.Pod, role, instance string) {
	if !utils.IsOwnedByModelServingWithUID(pod, ms.UID) {
		return
	}
	if m.groupMember == nil {
		m.groupMember = pod
	}
	if utils.GetRoleName(pod) == role && utils.GetRoleID(pod) == instance {
		m.rolePods = append(m.rolePods, pod)
	}
}

// Prefer informer membership, but authenticate the member supplying incarnation
// identity. A cache miss cannot establish that a group or replica is absent.
// No API result is written into informer storage or retained for another lookup.
func (c *ModelServingController) podsForInstanceAnnotations(ctx context.Context, ms *api.ModelServing, group, role, instance string) (*instanceAnnotationMembers, error) {
	cached, err := c.cachedInstanceAnnotationMembers(ms, group, role, instance)
	if err != nil {
		return nil, err
	}
	if cached.groupMember == nil {
		return c.listGroupPodsForInstanceAnnotations(ctx, ms, group, role, instance)
	}

	// An incomplete or otherwise unusable cache view falls back to an API read.
	// This check does not record Role creation.
	useCachedRole := len(cached.rolePods) > 0 && c.validateRoleCreation(ctx, ms, group, role, instance, cached.rolePods) == nil
	// A live identity source does not make other cached members current.
	// Reobserve retiring members before deciding whether they block creation.
	for _, pod := range cached.rolePods {
		if pod.DeletionTimestamp != nil || pod.Annotations[deletionScopeAnnotation] != "" {
			useCachedRole = false
			break
		}
	}
	member := cached.groupMember
	if useCachedRole {
		member = cached.rolePods[0]
	}
	live, err := c.readLiveInstanceAnnotationMember(ctx, ms, member)
	if err != nil {
		return nil, err
	}
	if live == nil {
		return c.listGroupPodsForInstanceAnnotations(ctx, ms, group, role, instance)
	}

	rolePods := cached.rolePods
	if !useCachedRole {
		rolePods, err = c.listRolePods(ctx, ms, group, role, instance)
		if err != nil {
			return nil, err
		}
		for _, pod := range rolePods {
			c.observeKnownMember(ms, pod)
		}
	}

	members := &instanceAnnotationMembers{}
	members.addPod(ms, live, role, instance)
	for _, pod := range rolePods {
		if pod.Annotations[groupInstanceAnnotation] != live.Annotations[groupInstanceAnnotation] {
			return nil, fmt.Errorf("%w: Role %s/%s conflicts with group incarnation", errMemberObservationChanged, group, instance)
		}
		// Keep the just-read member ahead of any cached copy of that member.
		if pod.Name != live.Name {
			members.addPod(ms, pod, role, instance)
		}
	}
	return members, nil
}

func (c *ModelServingController) cachedInstanceAnnotationMembers(ms *api.ModelServing, group, role, instance string) (*instanceAnnotationMembers, error) {
	pods, err := c.getPodsByIndex(GroupNameKey, ms.Namespace+"/"+group)
	if err != nil {
		return nil, err
	}
	members := &instanceAnnotationMembers{}
	for _, pod := range pods {
		members.addPod(ms, pod, role, instance)
	}
	return members, nil
}

// A nil member means the cached identity is no longer usable; the caller must
// reobserve the group rather than treat this as proof that the group is absent.
func (c *ModelServingController) readLiveInstanceAnnotationMember(ctx context.Context, ms *api.ModelServing, cached *corev1.Pod) (*corev1.Pod, error) {
	live, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Get(ctx, cached.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if live.UID != cached.UID || !utils.IsOwnedByModelServingWithUID(live, ms.UID) ||
		!sameMemberScope(live, cached) || live.DeletionTimestamp != nil || live.Annotations[deletionScopeAnnotation] != "" {
		return nil, nil
	}
	c.observeKnownMember(ms, live)
	return live, nil
}

func (c *ModelServingController) listGroupPodsForInstanceAnnotations(ctx context.Context, ms *api.ModelServing, group, role, instance string) (*instanceAnnotationMembers, error) {
	list, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.Set{api.GroupNameLabelKey: group}.String(),
	})
	if err != nil {
		return nil, err
	}
	members := &instanceAnnotationMembers{}
	for i := range list.Items {
		pod := &list.Items[i]
		c.observeKnownMember(ms, pod)
		members.addPod(ms, pod, role, instance)
	}
	return members, nil
}
