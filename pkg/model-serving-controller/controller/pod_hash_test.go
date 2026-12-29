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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func podHashMS() *api.ModelServing {
	ms := hashTestMS("decode")
	ms.Spec.Plugins = []api.PluginSpec{{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
	role := &ms.Spec.Template.Roles[0]
	role.WorkerReplicas = 1
	role.WorkerTemplate = role.EntryTemplate.DeepCopy()
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	return ms
}

func TestPodHashRetryOnlyDisputedRank(t *testing.T) {
	ctx := t.Context()
	ms := podHashMS()
	ms.Spec.Template.Roles[0].WorkerReplicas = 2
	c, kube, _ := newHashExecutionTest(t, ms)
	var attempts []string
	kube.PrependReactor("create", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
		p := a.(clienttesting.CreateAction).GetObject().(*corev1.Pod)
		if p.Labels[api.RankLabelKey] != "1" {
			return false, nil, nil
		}
		attempts = append(attempts, p.Name)
		switch len(attempts) {
		case 1:
			return true, nil, context.DeadlineExceeded
		case 2:
			return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, p.Name)
		}
		return false, nil, nil
	})
	require.NoError(t, c.reconcileHash(ctx, ms))
	require.ErrorIs(t, c.reconcileHash(ctx, ms), context.DeadlineExceeded)
	first := attempts[0]
	state, _ := c.hashStates.Load(ms.UID)
	st := state.(*hashState)
	st.inFlight[first].recheck = time.Time{}
	require.True(t, apierrors.IsAlreadyExists(c.reconcileHash(ctx, ms)))
	st.inFlight[first].recheck = time.Time{}
	for range 8 {
		require.NoError(t, c.reconcileHash(ctx, ms))
	}
	require.Equal(t, []string{first, first, first}, attempts)
	require.Empty(t, st.inFlight)
	list, err := kube.CoreV1().Pods(ms.Namespace).List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 3)
	for i := range list.Items {
		_, valid := utils.HashMemberRank(ms, &list.Items[i])
		require.True(t, valid)
	}
}

func TestPodHashRestartDuplicate(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		rank                        int
		conflict, detached, timeout bool
	}{
		{"worker", 1, false, false, false}, {"entry", 0, false, false, false}, {"conflicting-template", 1, true, false, false},
		{"foreign", 1, false, true, false}, {"delete-timeout", 1, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ms := podHashMS()
			ms.Spec.RecoveryPolicy = api.RoleRecreate
			c, kube, client := newHashExecutionTest(t, ms)
			pods := kube.CoreV1().Pods(ms.Namespace)
			reconcile := func() { require.NoError(t, c.reconcileHash(ctx, ms)) }
			for range 8 {
				reconcile()
			}
			before, err := pods.List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, before.Items, 2)
			var other *corev1.Pod
			for i := range before.Items {
				if before.Items[i].Labels[api.RankLabelKey] == strconv.Itoa(tc.rank) {
					other = before.Items[i].DeepCopy()
				}
			}
			require.NotNil(t, other)
			other.Name = utils.NewHashPodName(other.Labels[api.GroupNameLabelKey], utils.GetRoleID(other), tc.rank)
			other.UID = ""
			other.CreationTimestamp = metav1.Now()
			other.ResourceVersion = "100"
			if tc.conflict {
				other.Labels[api.RoleTemplateHashLabelKey] = "other"
			}
			if tc.detached {
				other.OwnerReferences = nil
			}
			other, err = pods.Create(ctx, other, metav1.CreateOptions{})
			require.NoError(t, err)
			c.hashStates.Delete(ms.UID)
			deletes := 0
			kube.PrependReactor("delete", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
				action := a.(clienttesting.DeleteAction)
				require.Equal(t, other.Name, action.GetName())
				pre := action.GetDeleteOptions().Preconditions
				require.NotNil(t, pre)
				require.Equal(t, other.UID, *pre.UID)
				require.Equal(t, other.ResourceVersion, *pre.ResourceVersion)
				deletes++
				if tc.timeout && deletes == 1 {
					return true, nil, context.DeadlineExceeded
				}
				return false, nil, nil
			})
			if tc.timeout {
				require.ErrorIs(t, c.reconcileHash(ctx, ms), context.DeadlineExceeded)
				state, _ := c.hashStates.Load(ms.UID)
				state.(*hashState).inFlight[other.Name].recheck = time.Time{}
			}
			reconcile()
			status := func() int32 {
				root, err := client.WorkloadV1alpha1().ModelServings(ms.Namespace).Get(ctx, ms.Name, metav1.GetOptions{})
				require.NoError(t, err)
				return root.Status.AvailableReplicas
			}
			if !tc.detached {
				require.Zero(t, status())
			}
			for range 6 {
				reconcile()
			}
			for _, p := range before.Items {
				live, err := pods.Get(ctx, p.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, p.UID, live.UID)
			}
			_, err = pods.Get(ctx, other.Name, metav1.GetOptions{})
			if tc.conflict || tc.detached {
				require.NoError(t, err)
				require.Zero(t, deletes)
			} else {
				require.True(t, apierrors.IsNotFound(err))
			}
			if tc.conflict {
				require.Zero(t, status())
			} else {
				require.Equal(t, int32(1), status())
			}
		})
	}
}

func TestPodHashFirstNameCollision(t *testing.T) {
	for _, tc := range []string{"detached", "foreign", "accepted", "timeout-accepted"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			ms := podHashMS()
			c, kube, _ := newHashExecutionTest(t, ms)
			var first *corev1.Pod
			var attempts int
			kube.PrependReactor("create", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
				p := a.(clienttesting.CreateAction).GetObject().(*corev1.Pod)
				if p.Labels[api.RankLabelKey] != "1" {
					return false, nil, nil
				}
				attempts++
				if attempts > 1 {
					return false, nil, nil
				}
				first = p.DeepCopy()
				first.UID = "existing"
				setPodReady(first, true)
				switch tc {
				case "detached":
					first.OwnerReferences = nil
					delete(first.Labels, api.ModelServingNameLabelKey)
				case "foreign":
					first.OwnerReferences = nil
					first.Labels = nil
				}
				require.NoError(t, kube.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), first, ms.Namespace))
				if tc == "timeout-accepted" {
					return true, nil, context.DeadlineExceeded
				}
				return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, p.Name)
			})
			require.NoError(t, c.reconcileHash(ctx, ms))
			err := c.reconcileHash(ctx, ms)
			if tc == "timeout-accepted" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				require.True(t, apierrors.IsAlreadyExists(err))
			}
			if tc == "foreign" {
				require.ErrorContains(t, c.reconcileHash(ctx, ms), "unrelated Pod")
				require.Equal(t, 1, attempts)
				return
			}
			for range 8 {
				require.NoError(t, c.reconcileHash(ctx, ms))
			}
			live, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, first.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, first.UID, live.UID)
			if tc == "detached" {
				require.Equal(t, 2, attempts)
				require.Empty(t, live.OwnerReferences)
			} else {
				require.Equal(t, 1, attempts)
			}
		})
	}
}

func TestPodHashGateRejectsDuplicateAndMissingRanks(t *testing.T) {
	ms := podHashMS()
	c := newRevisionTestController(t, ms)
	t.Cleanup(c.readinessGateQueue.ShutDown)
	ctx := c.withRevisionHistory(t.Context(), ms)
	role := ms.Spec.Template.Roles[0]
	gid, rid := utils.NewInstanceID(), utils.NewInstanceID()
	group, id := utils.HashGroupName(ms.Name, gid), utils.HashRoleID(role.Name, rid)
	rev, hash := utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(role)
	entry := utils.GenerateEntryPod(role, ms, group, id, rev, hash)
	worker := utils.GenerateWorkerPod(role, ms, group, id, 1, rev, hash)
	for rank, p := range []*corev1.Pod{entry, worker} {
		p.Name = utils.NewHashPodName(group, id, rank)
		p.Labels[api.GroupInstanceIDLabelKey] = gid
		p.Labels[api.RoleInstanceIDLabelKey] = rid
		p.Labels[api.RankLabelKey] = strconv.Itoa(rank)
		setPodReady(p, true)
	}
	entry.UID = "entry"
	worker.UID = "worker"
	entry, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Create(ctx, entry, metav1.CreateOptions{})
	require.NoError(t, err)
	index := c.podsInformer.GetIndexer()
	require.NoError(t, index.Add(entry))
	require.NoError(t, index.Add(worker))
	check := func(status corev1.ConditionStatus) {
		t.Helper()
		c.enqueueEntryReadinessGate(worker)
		key := "hash/" + ms.Namespace + "/" + ms.Name + "/" + gid + "/" + rid
		assertReadinessGateQueued(t, c, key)
		require.NoError(t, c.syncEntryReadinessGate(ctx, key))
		got := refreshPodInCache(t, c, ms.Namespace, entry.Name)
		require.Equal(t, status, utils.GetPodCondition(&got.Status, api.RoleReadyConditionType).Status)
	}
	check(corev1.ConditionTrue)
	dup := worker.DeepCopy()
	dup.UID = "new"
	dup.Name = utils.NewHashPodName(group, id, 1)
	require.NoError(t, index.Add(dup))
	check(corev1.ConditionFalse)
	require.NoError(t, index.Delete(dup))
	check(corev1.ConditionTrue)
	require.NoError(t, index.Delete(worker))
	check(corev1.ConditionFalse)
}
