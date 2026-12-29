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

package controller_manager

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	msutils "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	"github.com/volcano-sh/kthena/test/e2e/utils"
)

func TestModelServingPodHash(t *testing.T) {
	ctx, client, kube := setupControllerManagerE2ETest(t)
	ms := createBasicModelServing("test-pod-hash-long-names", 1, 1, createRole("decode", 1, 1))
	ms.Spec.SchedulerName = corev1.DefaultSchedulerName
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	ms.Spec.Plugins = []api.PluginSpec{{Name: "headless-service", Type: api.PluginTypeBuiltIn}, {Name: "pod-hash", Type: api.PluginTypeBuiltIn}}
	roots := client.WorkloadV1alpha1().ModelServings(testNamespace)
	_, err := roots.Create(ctx, ms, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	require.ErrorContains(t, err, "pod-hash")
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	createAndWaitForModelServing(t, ctx, client, ms)
	initial := waitHashAvailable(t, ctx, client, ms.Name)
	pods := kube.CoreV1().Pods(testNamespace)
	selector := metav1.ListOptions{LabelSelector: modelServingLabelSelector(ms.Name)}
	members := func() map[int]*corev1.Pod {
		list, err := pods.List(ctx, selector)
		require.NoError(t, err)
		result := map[int]*corev1.Pod{}
		for i := range list.Items {
			p := &list.Items[i]
			rank, ok := msutils.HashMemberRank(initial, p)
			require.True(t, ok, p.Name)
			require.Equal(t, p.Name, p.Spec.Hostname)
			require.LessOrEqual(t, len(p.Name), 63)
			require.Nil(t, result[rank])
			result[rank] = p
		}
		return result
	}
	before := members()
	require.Len(t, before, 2)
	group, id := before[0].Labels[api.GroupNameLabelKey], msutils.GetRoleID(before[0])
	serviceUID := func() types.UID {
		s, err := kube.CoreV1().Services(testNamespace).Get(ctx, msutils.HashPodName(group, id, 0), metav1.GetOptions{})
		require.NoError(t, err)
		return s.UID
	}
	uid := serviceUID()
	for _, rank := range []int{1, 0} {
		old := before[rank]
		require.NoError(t, pods.Delete(ctx, old.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &old.UID}}))
		require.Eventually(t, func() bool {
			list, err := pods.List(ctx, selector)
			if err != nil || len(list.Items) != 2 {
				return false
			}
			for _, p := range list.Items {
				if p.UID == old.UID || !utils.IsPodReady(p) || p.DeletionTimestamp != nil {
					return false
				}
			}
			return true
		}, 2*time.Minute, time.Second)
		after := members()
		require.Len(t, after, 2)
		require.Equal(t, before[1-rank].UID, after[1-rank].UID)
		require.Equal(t, strconv.Itoa(rank), after[rank].Labels[api.RankLabelKey])
		for _, label := range []string{api.GroupInstanceIDLabelKey, api.RoleInstanceIDLabelKey} {
			require.Equal(t, old.Labels[label], after[rank].Labels[label])
		}
		require.Equal(t, uid, serviceUID())
		before = after
	}
	for _, n := range []int32{2, 1, 0} {
		updateModelServingWithRetry(t, ctx, client, ms.Name, func(m *api.ModelServing) { m.Spec.Replicas = ptr.To(n) })
		waitHashAvailable(t, ctx, client, ms.Name)
	}
	waitForPodsGone(t, ctx, kube, selector.LabelSelector, time.Minute)
}

func TestModelServingPodHashInPlace(t *testing.T) {
	ctx, client, kube := setupControllerManagerE2ETest(t)
	ms := newInPlaceModelServing("test-pod-hash-in-place", api.RoleRollingUpdate, 1, 1, 1)
	ms.Spec.SchedulerName = corev1.DefaultSchedulerName
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.Plugins = []api.PluginSpec{{Name: "pod-hash", Type: api.PluginTypeBuiltIn}}
	createAndWaitForModelServing(t, ctx, client, ms)
	waitHashAvailable(t, ctx, client, ms.Name)
	before := snapshotPods(t, ctx, kube, ms.Name)
	require.Len(t, before, 2)
	updateModelServingWithRetry(t, ctx, client, ms.Name, func(m *api.ModelServing) {
		m.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = nginxAlpineImage
	})
	waitForInPlaceUpdated(t, ctx, kube, ms.Name, nginxAlpineImage, "prefill")
	waitHashAvailable(t, ctx, client, ms.Name)
	require.Equal(t, before, snapshotPods(t, ctx, kube, ms.Name))
}
