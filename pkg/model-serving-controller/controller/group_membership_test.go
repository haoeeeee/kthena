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
	"github.com/stretchr/testify/require"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"testing"
)

func TestGroupMembersFaultDoesNotBlockScalingOrCreateSurge(t *testing.T) {
	ctx := context.Background()
	old := lifecycleMS("member-budget", 3, 1, 1)
	ms := old.DeepCopy()
	ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
	c := lifecycleController(t, ms, old)
	for i := 0; i < 3; i++ {
		pod := lifecyclePod(t, c, ms, old, i, fmt.Sprintf("uid-%d", i))
		if i == 0 {
			pod.Status.Conditions[0].Status = corev1.ConditionFalse
			require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
		}
	}
	require.NoError(t, c.syncServingGroupReplicas(ctx, ms, utils.ModelServingRevision(ms)))
	require.NoError(t, c.syncRoleReplicas(ctx, ms, utils.ModelServingRevision(ms), nil))
	pods, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, pods.Items, 6)
	groups, err := c.store.GetServingGroupByModelServing(utils.GetNamespaceName(ms))
	require.NoError(t, err)
	require.Len(t, groups, 3, "member changes alone do not create a surge group")
}

func TestGroupMembersScaleAllGroupsWithoutReadyBarrier(t *testing.T) {
	for _, unavailable := range []int32{0, 1} {
		t.Run(fmt.Sprintf("unavailable=%d", unavailable), func(t *testing.T) {
			ctx := context.Background()
			old := lifecycleMS("members", 3, unavailable, 1)
			ms := old.DeepCopy()
			ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
			c := lifecycleController(t, ms, old)
			for i := 0; i < 3; i++ {
				lifecyclePod(t, c, ms, old, i, fmt.Sprintf("old-%d", i))
			}
			require.Equal(t, utils.ModelServingRevision(old), utils.ModelServingRevision(ms))
			require.NoError(t, c.refreshRolloutAvailability(ctx, ms))
			require.NoError(t, c.syncRoleReplicas(ctx, ms, utils.ModelServingRevision(ms), nil))
			pods, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, pods.Items, 6, "every group expands before any new Pod becomes Ready")
			for i := 0; i < 3; i++ {
				group := fmt.Sprintf("members-%d", i)
				pod, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Get(ctx, group+"-prefill-0-0", metav1.GetOptions{})
				require.NoError(t, err)
				require.EqualValues(t, fmt.Sprintf("old-%d", i), pod.UID)
				ready, err := c.checkServingGroupReady(ms, group)
				require.NoError(t, err)
				require.False(t, ready)
			}
			require.NoError(t, c.syncRoleReplicas(ctx, ms, utils.ModelServingRevision(ms), nil))
			pods, err = c.kubeClientSet.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, pods.Items, 6, "reconcile is idempotent")
		})
	}
}
