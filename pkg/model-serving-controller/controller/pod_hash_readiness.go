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
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// On an initial informer list the parent may not yet be cached. Queue
// the immutable Role key in that case and resolve it after cache sync.
func (c *ModelServingController) needsHashRoleGate(pod *corev1.Pod) bool {
	l := pod.Labels
	if l[workloadv1alpha1.GroupInstanceIDLabelKey] == "" || l[workloadv1alpha1.RoleInstanceIDLabelKey] == "" || l[workloadv1alpha1.RankLabelKey] == "" || c.modelServingLister == nil {
		return false
	}
	ms, _, err := c.getModelServingByChildResource(pod)
	return err != nil || utils.PodHashEnabled(ms)
}

// Coalesce events by Role identity. Resolve names in the worker after cache sync.
func (c *ModelServingController) enqueueHashRoleGate(pod *corev1.Pod) {
	l := pod.Labels
	gid, rid := l[workloadv1alpha1.GroupInstanceIDLabelKey], l[workloadv1alpha1.RoleInstanceIDLabelKey]
	c.readinessGateQueue.Add(strings.Join([]string{"hash", pod.Namespace, l[workloadv1alpha1.ModelServingNameLabelKey], gid, rid}, "/"))
}

// A repeated rank cannot substitute for another worker, even if both are
// Ready. Terminating duplicates block readiness until their UIDs disappear.
func (c *ModelServingController) syncHashRoleGate(ctx context.Context, ns, name, gid, rid string) error {
	ms, err := c.modelServingLister.ModelServings(ns).Get(name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if ms.Spec.ReplicaIdentity != workloadv1alpha1.ReplicaIdentityHash {
		return nil
	}
	pods, err := c.podsLister.Pods(ns).List(labels.SelectorFromSet(labels.Set{
		workloadv1alpha1.ModelServingNameLabelKey: name,
		workloadv1alpha1.GroupInstanceIDLabelKey:  gid,
		workloadv1alpha1.RoleInstanceIDLabelKey:   rid,
	}))
	if err != nil {
		return err
	}
	ranks := make(map[int]*corev1.Pod, len(pods))
	var entries []*corev1.Pod
	valid := true
	for _, p := range pods {
		if !metav1.IsControlledBy(p, ms) {
			continue
		}
		rank, ok := utils.HashMemberRank(ms, p)
		if !ok {
			valid = false
			continue
		}
		if ranks[rank] != nil {
			valid = false
		}
		ranks[rank] = p
		if rank == 0 && !utils.IsPodTerminating(p) && utils.HasReadinessGate(p, workloadv1alpha1.RoleReadyConditionType) {
			entries = append(entries, p)
		}
	}
	for _, entry := range entries {
		expected, err := c.expectedWorkerReplicasForEntry(ctx, ms, entry)
		if err != nil {
			return err
		}
		ready := 0
		for i := 1; i <= expected; i++ {
			if p := ranks[i]; isWorkerPodReadyForEntry(p) && utils.GetRoleName(p) == utils.GetRoleName(entry) {
				ready++
			}
		}
		if err := c.patchEntryReadinessGateCondition(ctx, entry, valid && len(ranks) == expected+1 && ready == expected, ready, expected); err != nil {
			return err
		}
	}
	return nil
}
