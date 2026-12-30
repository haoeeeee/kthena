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
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func TestHashIsolationIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, scope                         string
		policy                              api.RecoveryPolicy
		missed, restart, headless, lastRole bool
	}{
		{"role missed", "Role", api.NoneRestartPolicy, true, false, false, false},
		{"role filtered delete", "Role", api.NoneRestartPolicy, true, false, true, false},
		{"role pause", "Role", api.RoleRecreate, false, true, true, false},
		{"role cold after release", "Role", api.NoneRestartPolicy, true, true, true, false},
		{"last role", "Role", api.NoneRestartPolicy, false, true, false, true},
		{"group pause", "ServingGroup", api.ServingGroupRecreate, false, true, true, false},
		{"group missed", "ServingGroup", api.NoneRestartPolicy, true, false, false, false},
		{"one rank", "Pod", api.NoneRestartPolicy, false, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ms := hashTestMS("decode", "prefill")
			if tc.lastRole {
				ms.Spec.Template.Roles = ms.Spec.Template.Roles[:1]
			}
			ms.Spec.RecoveryPolicy = tc.policy
			role := &ms.Spec.Template.Roles[0]
			role.WorkerReplicas = 1
			role.WorkerTemplate = role.EntryTemplate.DeepCopy()
			if tc.scope == "Pod" {
				ms.Spec.Plugins = append(ms.Spec.Plugins, api.PluginSpec{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn})
			}
			if tc.headless {
				ms.Spec.Plugins = append(ms.Spec.Plugins, api.PluginSpec{Name: plugins.HeadlessServicePluginName, Type: api.PluginTypeBuiltIn})
			}
			c, kube, client := newHashExecutionTest(t, ms)
			owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
			pods := kube.CoreV1().Pods(ms.Namespace)
			reconcile := func() {
				for range 10 {
					require.NoError(t, c.reconcileHash(ctx, ms))
				}
			}
			list := func() []corev1.Pod {
				result, err := pods.List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				return result.Items
			}
			set := func(raw string) {
				owner, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
				require.NoError(t, err)
				if raw == "" {
					delete(owner.Annotations, utils.FaultIsolationAnnotation)
				} else {
					owner.Annotations = map[string]string{utils.FaultIsolationAnnotation: raw}
				}
				_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			reconcile()
			before := list()
			require.Len(t, before, len(ms.Spec.Template.Roles)+1)
			var old corev1.Pod
			for _, p := range before {
				if utils.GetRoleName(&p) == "decode" && p.Labels[api.RankLabelKey] == "0" {
					old = p
				}
			}
			require.NotEmpty(t, old.UID)
			group := old.Labels[api.GroupNameLabelKey]
			name := map[string]string{"Pod": old.Name, "Role": group + "/" + utils.GetRoleID(&old), "ServingGroup": group}[tc.scope]
			set(fmt.Sprintf(`{"scope":%q,"name":%q}`, tc.scope, name))
			saved := map[types.UID]bool{}
			for i := range before {
				p := &before[i]
				if tc.scope == "Pod" && old.UID != p.UID || tc.scope == "Role" && utils.GetRoleID(p) != utils.GetRoleID(&old) {
					continue
				}
				p.OwnerReferences = nil
				if tc.headless {
					delete(p.Labels, api.ModelServingNameLabelKey)
				}
				delete(p.Labels, api.ScaleRepresentativeLabelKey)
				_, err := pods.Update(ctx, p, metav1.UpdateOptions{})
				require.NoError(t, err)
				saved[p.UID] = true
				if !tc.missed {
					if tc.restart {
						c.hashStates.Delete(ms.UID)
					}
					reconcile()
					require.Len(t, list(), len(before), "early replacement")
					live, err := kube.CoreV1().Services(ms.Namespace).List(ctx, metav1.ListOptions{})
					require.NoError(t, err)
					if tc.headless {
						require.Len(t, live.Items, 2)
					}
				}
			}
			set("")
			if tc.restart {
				c.hashStates.Delete(ms.UID)
			}
			reconcile()
			after := list()
			require.Len(t, after, len(before)+len(saved))
			for i := range after {
				p := &after[i]
				if saved[p.UID] {
					require.Nil(t, metav1.GetControllerOf(p))
					require.Nil(t, p.DeletionTimestamp)
					delete(saved, p.UID)
					continue
				}
				require.True(t, metav1.IsControlledBy(p, ms))
				require.Equal(t, tc.lastRole || tc.scope == "ServingGroup", group != p.Labels[api.GroupNameLabelKey])
				if utils.GetRoleName(p) == "decode" {
					require.Equal(t, tc.scope == "Pod", utils.GetRoleID(p) == utils.GetRoleID(&old))
				}
			}
			require.Empty(t, saved)
			if tc.scope == "Pod" {
				// The retained rank has the same Role ID as its replacement.
				// Losing all managed ranks later must still follow None.
				for i := range after {
					p := &after[i]
					if metav1.IsControlledBy(p, ms) && utils.GetRoleID(p) == utils.GetRoleID(&old) {
						require.NoError(t, pods.Delete(ctx, p.Name, metav1.DeleteOptions{}))
					}
				}
				reconcile()
				recovered := list()
				require.Len(t, recovered, len(after))
				for i := range recovered {
					p := &recovered[i]
					if utils.GetRoleName(p) == "decode" {
						require.Equal(t, utils.GetRoleID(&old), utils.GetRoleID(p))
						require.Equal(t, p.UID != old.UID, metav1.IsControlledBy(p, ms))
					}
				}
			}
			if tc.headless {
				live, err := kube.CoreV1().Services(ms.Namespace).List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				require.Len(t, live.Items, 2)
				for _, s := range live.Items {
					require.Equal(t, tc.scope == "Pod", utils.GetRoleID(&s) == utils.GetRoleID(&old))
				}
			}
		})
	}
}

func TestHashIsolationBatch(t *testing.T) {
	ms := hashTestMS("decode", "prefill")
	ms.Spec.Replicas = ptr.To[int32](2)
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	ms.Spec.Plugins = []api.PluginSpec{{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
	c, kube, client := newHashExecutionTest(t, ms)
	ctx := t.Context()
	run := func() {
		for range 12 {
			require.NoError(t, c.reconcileHash(ctx, ms))
		}
	}
	run()
	pods := kube.CoreV1().Pods(ms.Namespace)
	list, err := pods.List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 4)
	owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
	owner, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
	require.NoError(t, err)
	names := []string{}
	for _, p := range list.Items[:3] {
		names = append(names, p.Name)
	}
	data, err := json.Marshal(names)
	require.NoError(t, err)
	owner.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":"Pod","names":%s}`, data)}
	_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
	require.NoError(t, err)
	for _, p := range list.Items[:3] {
		p.OwnerReferences = nil
		delete(p.Labels, api.ScaleRepresentativeLabelKey)
		_, err = pods.Update(ctx, &p, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	c.hashStates.Delete(ms.UID)
	run()
	// Unrelated ordinary loss is repaired even with one group and one
	// role in the other group held empty by the same request.
	sibling := list.Items[3]
	require.NoError(t, pods.Delete(ctx, sibling.Name, metav1.DeleteOptions{}))
	run()
	live, err := pods.List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, live.Items, 4)
	for _, p := range live.Items {
		if metav1.IsControlledBy(&p, ms) {
			require.NotEqual(t, sibling.UID, p.UID)
			require.Equal(t, utils.GetRoleID(&sibling), utils.GetRoleID(&p))
		}
	}
	owner, err = owners.Get(ctx, ms.Name, metav1.GetOptions{})
	require.NoError(t, err)
	delete(owner.Annotations, utils.FaultIsolationAnnotation)
	_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
	require.NoError(t, err)
	run()
	live, err = pods.List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, live.Items, 7)
}

func TestHashIsolationLookupFailure(t *testing.T) {
	ms := hashTestMS("decode")
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	c, kube, _ := newHashExecutionTest(t, ms)
	c.recorder = record.NewFakeRecorder(16)
	for range 6 {
		require.NoError(t, c.reconcileHash(t.Context(), ms))
	}
	pods := kube.CoreV1().Pods(ms.Namespace)
	list, err := pods.List(t.Context(), metav1.ListOptions{})
	require.NoError(t, err)
	before := list.Items[0]
	require.NoError(t, pods.Delete(t.Context(), before.Name, metav1.DeleteOptions{}))
	failed := errors.New("lookup failed")
	block := true
	kube.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) { return block, nil, failed })
	require.ErrorIs(t, c.reconcileHash(t.Context(), ms), failed)
	state, _ := c.hashStates.Load(ms.UID)
	require.Contains(t, state.(*hashState).members, before.UID)
	require.Empty(t, state.(*hashState).losses)
	block = false
	for range 6 {
		require.NoError(t, c.reconcileHash(t.Context(), ms))
	}
	restored, err := pods.Get(t.Context(), before.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotEqual(t, before.UID, restored.UID)
}

// The CREATE response is the only identity evidence. The request, Add and
// subsequent owner removal have all been missed by the time we reconcile.
func TestHashIsolationBeforeFirstAdd(t *testing.T) {
	for _, filtered := range []bool{true, false} {
		t.Run(fmt.Sprint("selector-removed-", filtered), func(t *testing.T) {
			ctx := t.Context()
			ms := hashTestMS("decode")
			ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
			c, kube, _ := newHashExecutionTest(t, ms)
			pods := kube.CoreV1().Pods(ms.Namespace)
			for range 2 {
				require.NoError(t, c.reconcileHash(ctx, ms))
			}
			list, err := pods.List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, list.Items, 1)
			p := &list.Items[0]
			value, _ := c.hashStates.Load(ms.UID)
			require.Contains(t, value.(*hashState).pending, p.Labels[api.RoleInstanceIDLabelKey])
			p.OwnerReferences = nil
			if filtered {
				delete(p.Labels, api.ModelServingNameLabelKey)
			}
			_, err = pods.Update(ctx, p, metav1.UpdateOptions{})
			require.NoError(t, err)
			for range 8 {
				require.NoError(t, c.reconcileHash(ctx, ms))
			}
			list, err = pods.List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, list.Items, 2)
			for _, next := range list.Items {
				if next.UID != p.UID {
					require.True(t, metav1.IsControlledBy(&next, ms))
					require.NotEqual(t, p.Labels[api.GroupInstanceIDLabelKey], next.Labels[api.GroupInstanceIDLabelKey])
				}
			}
		})
	}
}

func TestHashIsolationRequestFencesWrites(t *testing.T) {
	ms := hashTestMS("d")
	c, _, client := newHashExecutionTest(t, ms)
	state := &hashState{}
	c.hashStates.Store(ms.UID, state)
	r := hashRound{ctx: t.Context(), ms: ms, state: state, ModelServingController: c}
	next := ms.DeepCopy()
	next.Annotations = map[string]string{utils.FaultIsolationAnnotation: `{"scope":"ServingGroup","name":"example"}`}
	_, err := client.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(t.Context(), next, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.ErrorContains(t, r.stillCurrent(), "changed during reconciliation")
	c.updateModelServing(ms, next)
	require.False(t, r.canWrite())
	require.Equal(t, 1, c.workqueue.Len())
	c.updateModelServing(next, ms)
	require.Equal(t, uint64(2), state.ownerChanges.Load())
}

func TestHashIsolationStaleSibling(t *testing.T) {
	ctx := t.Context()
	ms := hashTestMS("decode")
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	ms.Spec.Template.Roles[0].WorkerReplicas = 1
	ms.Spec.Template.Roles[0].WorkerTemplate = ms.Spec.Template.Roles[0].EntryTemplate.DeepCopy()
	c, kube, _ := newHashExecutionTest(t, ms)
	for range 6 {
		require.NoError(t, c.reconcileHash(ctx, ms))
	}
	pods := kube.CoreV1().Pods(ms.Namespace)
	list, err := pods.List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 2)
	// Only the second detachment has reached the local cache.
	require.NoError(t, c.podsInformer.GetIndexer().Add(list.Items[0].DeepCopy()))
	for _, p := range list.Items {
		p.OwnerReferences = nil
		delete(p.Labels, api.ScaleRepresentativeLabelKey)
		_, err = pods.Update(ctx, &p, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	c.initialSync.Store(true)
	state, _ := c.hashStates.Load(ms.UID)
	round := hashRound{ctx: ctx, ms: ms, state: state.(*hashState), ModelServingController: c, pool: hashPool{n: 1}}
	require.NoError(t, round.observe())
	require.Empty(t, round.groups)
	require.Empty(t, round.state.losses)
	require.Empty(t, round.state.anchors)
	require.NotEmpty(t, round.state.stalePods)
}

func TestHashIsolationPausesFailedMember(t *testing.T) {
	for _, policy := range []api.RecoveryPolicy{api.NoneRestartPolicy, api.RoleRecreate, api.ServingGroupRecreate} {
		t.Run(string(policy), func(t *testing.T) {
			ctx := t.Context()
			ms := hashTestMS("decode")
			ms.Spec.RecoveryPolicy = policy
			ms.Spec.Plugins = []api.PluginSpec{{Name: utils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
			c, kube, client := newHashExecutionTest(t, ms)
			pods := kube.CoreV1().Pods(ms.Namespace)
			owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
			run := func() corev1.Pod {
				for range 8 {
					require.NoError(t, c.reconcileHash(ctx, ms))
				}
				list, err := pods.List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				require.Len(t, list.Items, 1)
				return list.Items[0]
			}
			p := run()
			scope, name := "Pod", p.Name
			if policy == api.RoleRecreate {
				scope, name = "Role", p.Labels[api.GroupNameLabelKey]+"/"+utils.GetRoleID(&p)
			}
			if policy == api.ServingGroupRecreate {
				scope, name = "ServingGroup", p.Labels[api.GroupNameLabelKey]
			}
			m, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
			require.NoError(t, err)
			m.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":%q,"name":%q}`, scope, name)}
			_, err = owners.Update(ctx, m, metav1.UpdateOptions{})
			require.NoError(t, err)
			p.Status = corev1.PodStatus{Phase: corev1.PodFailed}
			_, err = pods.UpdateStatus(ctx, &p, metav1.UpdateOptions{})
			require.NoError(t, err)
			held := run()
			require.Equal(t, p.UID, held.UID)
			require.Empty(t, held.Annotations[api.HashDeletionAnnotationKey])
			// An explicit cancellation without detaching releases normal recovery.
			m, err = owners.Get(ctx, ms.Name, metav1.GetOptions{})
			require.NoError(t, err)
			delete(m.Annotations, utils.FaultIsolationAnnotation)
			_, err = owners.Update(ctx, m, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NotEqual(t, p.UID, run().UID)
		})
	}
}

// The MS GET and the Pod LIST can straddle the start of an isolation.
// A partial Pod observation must not erase the only UID linking a later
// fallback deletion to the detached sibling.
func TestHashIsolationSnapshotFence(t *testing.T) {
	for _, timing := range []string{"active", "already-cleared", "read-error", "stale-release", "cold-release"} {
		t.Run(timing, func(t *testing.T) {
			ctx := t.Context()
			ms := hashTestMS("decode", "prefill")
			ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
			role := &ms.Spec.Template.Roles[0]
			role.WorkerReplicas = 1
			role.WorkerTemplate = role.EntryTemplate.DeepCopy()
			c, kube, client := newHashExecutionTest(t, ms)
			pods := kube.CoreV1().Pods(ms.Namespace)
			owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
			run := func() []corev1.Pod {
				for range 8 {
					require.NoError(t, c.reconcileHash(ctx, ms))
				}
				list, err := pods.List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				return list.Items
			}
			var entry, worker, other corev1.Pod
			for _, p := range run() {
				switch {
				case utils.GetRoleName(&p) == "prefill":
					other = p
				case utils.IsEntryPod(&p):
					entry = p
				default:
					worker = p
				}
			}
			group := entry.Labels[api.GroupNameLabelKey]
			rid := utils.GetRoleID(&entry)
			before, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
			require.NoError(t, err)
			owner := before.DeepCopy()
			// The fake client does not advance resourceVersion on update.
			owner.ResourceVersion = "active"
			owner.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":"Role","name":"%s/%s"}`, group, rid)}
			_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
			require.NoError(t, err)
			entry.OwnerReferences = nil
			delete(entry.Labels, api.ScaleRepresentativeLabelKey)
			_, err = pods.Update(ctx, &entry, metav1.UpdateOptions{})
			require.NoError(t, err)
			finish := func() {
				require.NoError(t, pods.Delete(ctx, worker.Name, metav1.DeleteOptions{}))
				delete(owner.Annotations, utils.FaultIsolationAnnotation)
				owner.ResourceVersion = "cleared"
				_, err := owners.Update(ctx, owner, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			if timing == "stale-release" || timing == "cold-release" {
				// The owner watch has caught up, but the Pod cache still contains
				// the deleted worker. Test with and without a previous snapshot.
				if timing == "cold-release" {
					c.hashStates.Delete(ms.UID)
				} else {
					require.Len(t, run(), 3)
				}
				finish()
				for _, pod := range []*corev1.Pod{&entry, &worker, &other} {
					require.NoError(t, c.podsInformer.GetIndexer().Add(pod))
				}
				go c.revisionsInformer.RunWithContext(ctx)
				require.Eventually(t, c.revisionsInformer.HasSynced, 5*time.Second, time.Millisecond)
				c.initialSync.Store(true)
				require.NoError(t, c.reconcileHash(ctx, ms))
				c.initialSync.Store(false)
			} else {
				fail := timing == "read-error"
				readErr := errors.New("owner read failed")
				if timing == "already-cleared" {
					// The LIST saw the worker. The request finished before the owner recheck.
					partial, err := pods.List(ctx, metav1.ListOptions{})
					require.NoError(t, err)
					finish()
					kube.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
						result := partial
						partial = nil
						return result != nil, result, nil
					})
				} else if fail {
					client.PrependReactor("get", "modelservings", func(clienttesting.Action) (bool, runtime.Object, error) {
						return fail, nil, readErr
					})
				}
				value, _ := c.hashStates.Load(ms.UID)
				state := value.(*hashState)
				r := hashRound{ctx: ctx, ModelServingController: c, state: state, ms: before, pool: hashPool{n: 1}}
				err = r.observe()
				if fail {
					require.ErrorIs(t, err, readErr)
					fail = false
				} else {
					require.ErrorIs(t, err, errHashWaiting)
					require.True(t, r.truncated)
				}
				require.Contains(t, state.members, entry.UID)
				require.Contains(t, state.members, worker.UID)
				require.Empty(t, state.losses)
				if timing != "already-cleared" {
					finish()
				}
			}
			after := run()
			require.Len(t, after, 4)
			var replacement string
			var ranks []string
			for _, p := range after {
				require.Equal(t, group, p.Labels[api.GroupNameLabelKey])
				switch p.UID {
				case entry.UID:
					require.Nil(t, metav1.GetControllerOf(&p))
				case other.UID:
					require.True(t, metav1.IsControlledBy(&p, ms))
				default:
					require.True(t, metav1.IsControlledBy(&p, ms))
					require.Equal(t, "decode", utils.GetRoleName(&p))
					require.NotEqual(t, rid, utils.GetRoleID(&p))
					if replacement == "" {
						replacement = utils.GetRoleID(&p)
					}
					require.Equal(t, replacement, utils.GetRoleID(&p))
					ranks = append(ranks, p.Labels[api.RankLabelKey])
				}
			}
			require.ElementsMatch(t, []string{"0", "1"}, ranks)
		})
	}
}

// The caller keeps the first Pod and deletes the rest of the target. Exercise
// different watch boundaries, including a complete request between snapshots.
func TestHashIsolationMixedExit(t *testing.T) {
	for _, scope := range []string{"Role", "ServingGroup"} {
		for _, timing := range []string{"held", "fast-release", "missed", "restart", "other-loss"} {
			t.Run(scope+"/"+timing, func(t *testing.T) {
				ctx := t.Context()
				ms := hashTestMS("decode", "prefill")
				ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
				role := &ms.Spec.Template.Roles[0]
				role.WorkerReplicas = 1
				role.WorkerTemplate = role.EntryTemplate.DeepCopy()
				c, kube, client := newHashExecutionTest(t, ms)
				owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
				pods := kube.CoreV1().Pods(ms.Namespace)
				run := func() []corev1.Pod {
					for range 8 {
						require.NoError(t, c.reconcileHash(ctx, ms))
					}
					result, err := pods.List(ctx, metav1.ListOptions{})
					require.NoError(t, err)
					return result.Items
				}
				before := run()
				require.Len(t, before, 3)
				var entry, worker, other corev1.Pod
				for _, p := range before {
					switch {
					case utils.GetRoleName(&p) == "prefill":
						other = p
					case utils.IsEntryPod(&p):
						entry = p
					default:
						worker = p
					}
				}
				group := entry.Labels[api.GroupNameLabelKey]
				name := group
				if scope == "Role" {
					name += "/" + utils.GetRoleID(&entry)
				}
				set := func(active bool) {
					m, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
					require.NoError(t, err)
					if active {
						m.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":%q,"name":%q}`, scope, name)}
					} else {
						delete(m.Annotations, utils.FaultIsolationAnnotation)
					}
					_, err = owners.Update(ctx, m, metav1.UpdateOptions{})
					require.NoError(t, err)
				}
				set(true)
				entry.OwnerReferences = nil
				delete(entry.Labels, api.ScaleRepresentativeLabelKey)
				_, err := pods.Update(ctx, &entry, metav1.UpdateOptions{})
				require.NoError(t, err)
				if timing != "missed" {
					require.Len(t, run(), 3)
				}
				require.NoError(t, pods.Delete(ctx, worker.Name, metav1.DeleteOptions{}))
				if scope == "ServingGroup" && timing == "other-loss" {
					// Observe the first Role going empty before deleting a
					// different Role that never had a detached member.
					require.Len(t, run(), 2)
				}
				if scope == "ServingGroup" || timing == "other-loss" {
					require.NoError(t, pods.Delete(ctx, other.Name, metav1.DeleteOptions{}))
				}
				if timing == "restart" {
					c.hashStates.Delete(ms.UID)
				}
				if timing != "missed" && timing != "fast-release" {
					want := 1
					if scope == "Role" {
						want++
					}
					require.Len(t, run(), want, "target must remain paused")
				}
				set(false)
				after := run()
				require.Len(t, after, 4)
				for _, p := range after {
					if p.UID == entry.UID {
						require.Nil(t, metav1.GetControllerOf(&p))
						continue
					}
					require.True(t, metav1.IsControlledBy(&p, ms))
					require.Equal(t, scope == "ServingGroup", group != p.Labels[api.GroupNameLabelKey])
					if utils.GetRoleName(&p) == "decode" {
						require.NotEqual(t, utils.GetRoleID(&entry), utils.GetRoleID(&p))
					} else if scope == "Role" {
						require.Equal(t, utils.GetRoleID(&other), utils.GetRoleID(&p))
						if timing != "other-loss" {
							require.Equal(t, other.UID, p.UID)
						}
					}
				}
			})
		}
	}
}

// A subsequent request for another group must not mask an entire isolation
// that completed between observations.
func TestHashIsolationSuccessiveGroups(t *testing.T) {
	ctx := t.Context()
	ms := hashTestMS("decode", "prefill")
	ms.Spec.Replicas = ptr.To[int32](2)
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	c, kube, client := newHashExecutionTest(t, ms)
	owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
	pods := kube.CoreV1().Pods(ms.Namespace)
	run := func() []corev1.Pod {
		for range 8 {
			require.NoError(t, c.reconcileHash(ctx, ms))
		}
		list, err := pods.List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		return list.Items
	}
	set := func(group string) {
		m, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
		require.NoError(t, err)
		if group == "" {
			delete(m.Annotations, utils.FaultIsolationAnnotation)
		} else {
			m.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":"ServingGroup","name":%q}`, group)}
		}
		_, err = owners.Update(ctx, m, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	before := run()
	require.Len(t, before, 4)
	saved := before[0]
	first := saved.Labels[api.GroupNameLabelKey]
	var second string
	var survivors []types.UID
	set(first)
	saved.OwnerReferences = nil
	delete(saved.Labels, api.ScaleRepresentativeLabelKey)
	_, err := pods.Update(ctx, &saved, metav1.UpdateOptions{})
	require.NoError(t, err)
	for _, p := range before[1:] {
		if p.Labels[api.GroupNameLabelKey] == first {
			require.NoError(t, pods.Delete(ctx, p.Name, metav1.DeleteOptions{}))
		} else {
			second = p.Labels[api.GroupNameLabelKey]
			survivors = append(survivors, p.UID)
		}
	}
	require.Len(t, survivors, 2)
	set("")
	set(second)
	after := run()
	require.Len(t, after, 5)
	var remaining []types.UID
	for _, p := range after {
		if p.UID == saved.UID {
			require.Nil(t, metav1.GetControllerOf(&p))
			continue
		}
		require.True(t, metav1.IsControlledBy(&p, ms))
		require.NotEqual(t, first, p.Labels[api.GroupNameLabelKey])
		if p.Labels[api.GroupNameLabelKey] == second {
			remaining = append(remaining, p.UID)
		}
	}
	require.ElementsMatch(t, survivors, remaining)
}

// A restarted controller sees a half-finished operation. After release, a
// later ordinary last-member loss must still obey None's identity retention.
func TestHashIsolationMixedLastRole(t *testing.T) {
	ctx := t.Context()
	ms := hashTestMS("decode")
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	role := &ms.Spec.Template.Roles[0]
	role.WorkerReplicas = 3
	role.WorkerTemplate = role.EntryTemplate.DeepCopy()
	c, kube, client := newHashExecutionTest(t, ms)
	owners := client.WorkloadV1alpha1().ModelServings(ms.Namespace)
	pods := kube.CoreV1().Pods(ms.Namespace)
	run := func(n int) []corev1.Pod {
		t.Helper()
		for range 8 {
			require.NoError(t, c.reconcileHash(ctx, ms))
		}
		result, err := pods.List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		require.Len(t, result.Items, n)
		return result.Items
	}
	before := run(4)
	first := before[0]
	owner, err := owners.Get(ctx, ms.Name, metav1.GetOptions{})
	require.NoError(t, err)
	owner.Annotations = map[string]string{utils.FaultIsolationAnnotation: fmt.Sprintf(`{"scope":"Role","name":"%s/%s"}`, first.Labels[api.GroupNameLabelKey], utils.GetRoleID(&first))}
	_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
	require.NoError(t, err)
	for _, p := range before[:2] {
		p.OwnerReferences = nil
		delete(p.Labels, api.ScaleRepresentativeLabelKey)
		_, err = pods.Update(ctx, &p, metav1.UpdateOptions{})
		require.NoError(t, err)
		run(4)
	}
	c.hashStates.Delete(ms.UID)
	run(4)
	for i, p := range before[2:] {
		require.NoError(t, pods.Delete(ctx, p.Name, metav1.DeleteOptions{}))
		run(3 - i)
	}
	owner, err = owners.Get(ctx, ms.Name, metav1.GetOptions{})
	require.NoError(t, err)
	delete(owner.Annotations, utils.FaultIsolationAnnotation)
	_, err = owners.Update(ctx, owner, metav1.UpdateOptions{})
	require.NoError(t, err)
	replacements := map[string]types.UID{}
	for _, p := range run(6) {
		if metav1.IsControlledBy(&p, ms) {
			require.NotEqual(t, first.Labels[api.GroupNameLabelKey], p.Labels[api.GroupNameLabelKey])
			require.NotEqual(t, utils.GetRoleID(&first), utils.GetRoleID(&p))
			replacements[p.Name] = p.UID
			require.NoError(t, pods.Delete(ctx, p.Name, metav1.DeleteOptions{}))
		}
	}
	require.Len(t, replacements, 4)
	for _, p := range run(6) {
		if metav1.IsControlledBy(&p, ms) {
			require.Contains(t, replacements, p.Name)
			require.NotEqual(t, replacements[p.Name], p.UID)
			delete(replacements, p.Name)
		} else {
			require.Contains(t, []types.UID{before[0].UID, before[1].UID}, p.UID)
		}
	}
	require.Empty(t, replacements)
}
