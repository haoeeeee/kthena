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
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	volcanoclient "volcano.sh/apis/pkg/client/clientset/versioned"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	msutils "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	"github.com/volcano-sh/kthena/test/e2e/utils"
)

func TestModelServingHashIsolation(t *testing.T) {
	ctx, client, kube := setupControllerManagerE2ETest(t)
	cfg, err := utils.GetKubeConfig()
	require.NoError(t, err)
	vc, err := volcanoclient.NewForConfig(cfg)
	require.NoError(t, err)
	groups := vc.SchedulingV1beta1().PodGroups(testNamespace)
	pods := kube.CoreV1().Pods(testNamespace)
	services := kube.CoreV1().Services(testNamespace)
	ms := createBasicModelServing("test-iso", 1, 2, createRole("decode", 2, 1))
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	ms.Spec.SchedulerName = "volcano"
	ms.Spec.Template.GangPolicy = &api.GangPolicy{MinRoleReplicas: map[string]int32{"decode": 1}}
	ms.Spec.Plugins = []api.PluginSpec{{Name: "headless-service", Type: api.PluginTypeBuiltIn}, {Name: "pod-hash", Type: api.PluginTypeBuiltIn}}
	createAndWaitForModelServing(t, ctx, client, ms)
	owner := waitHashAvailable(t, ctx, client, ms.Name)
	selector := metav1.ListOptions{LabelSelector: modelServingLabelSelector(ms.Name)}
	set := func(scope, name string) {
		t.Helper()
		updateModelServingWithRetry(t, ctx, client, ms.Name, func(m *api.ModelServing) {
			if scope == "" {
				delete(m.Annotations, msutils.FaultIsolationAnnotation)
				return
			}
			if m.Annotations == nil {
				m.Annotations = map[string]string{}
			}
			m.Annotations[msutils.FaultIsolationAnnotation] = fmt.Sprintf(`{"scope":%q,"name":%q}`, scope, name)
		})
	}
	saved := map[string]types.UID{}
	detach := func(p corev1.Pod) error {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			live, err := pods.Get(ctx, p.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			require.Equal(t, p.UID, live.UID)
			require.True(t, metav1.IsControlledBy(live, owner))
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
				"uid": p.UID, "resourceVersion": live.ResourceVersion, "ownerReferences": nil,
				"annotations": map[string]any{scheduling.KubeGroupNameAnnotationKey: nil},
				"labels":      map[string]any{api.ModelServingNameLabelKey: nil, api.ScaleRepresentativeLabelKey: nil},
			}})
			require.NoError(t, err)
			_, err = pods.Patch(ctx, p.Name, types.MergePatchType, patch, metav1.PatchOptions{})
			if err == nil {
				saved[p.Name] = p.UID
				t.Cleanup(func() {
					_ = pods.Delete(context.Background(), p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &p.UID}})
				})
			}
			return err
		})
	}
	members := func(n int) []corev1.Pod {
		t.Helper()
		list, err := pods.List(ctx, selector)
		require.NoError(t, err)
		require.Len(t, list.Items, n)
		for _, pod := range list.Items {
			require.True(t, metav1.IsControlledBy(&pod, owner))
		}
		return list.Items
	}
	release := func() {
		t.Helper()
		set("", "")
		require.Eventually(t, func() bool {
			list, err := pods.List(ctx, selector)
			if err != nil || len(list.Items) != 4 {
				return false
			}
			for _, p := range list.Items {
				if !utils.IsPodReady(p) || p.DeletionTimestamp != nil {
					return false
				}
			}
			return true
		}, 2*time.Minute, time.Second)
		waitHashAvailable(t, ctx, client, ms.Name)
		for name, uid := range saved {
			p, err := pods.Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, uid, p.UID)
			require.Nil(t, metav1.GetControllerOf(p))
			require.Nil(t, p.DeletionTimestamp)
			require.NotContains(t, p.Labels, api.ScaleRepresentativeLabelKey)
			require.NotContains(t, p.Annotations, scheduling.KubeGroupNameAnnotationKey)
		}
	}
	before := members(4)
	first := before[0]
	group, id := first.Labels[api.GroupNameLabelKey], msutils.GetRoleID(&first)
	entry := msutils.HashPodName(group, id, 0)
	service, err := services.Get(ctx, entry, metav1.GetOptions{})
	require.NoError(t, err)
	require.ErrorContains(t, detach(first), "no active fault isolation")
	t.Log("Pod isolation retains Role identity and Service UID")
	set("Pod", first.Name)
	require.ErrorContains(t, detach(before[1]), "no active fault isolation")
	require.NoError(t, detach(first))
	release()
	after, err := services.Get(ctx, entry, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, service.UID, after.UID)
	t.Log("Role isolation holds a vacant slot across controller restart")
	set("Role", group+"/"+id)
	for _, p := range members(4) {
		if msutils.GetRoleID(&p) == id {
			require.NoError(t, detach(p))
		}
	}
	members(2)
	managers := kube.CoreV1().Pods(kthenaNamespace)
	opts := metav1.ListOptions{LabelSelector: "app.kubernetes.io/component=kthena-controller-manager"}
	old, err := managers.List(ctx, opts)
	require.NoError(t, err)
	require.Len(t, old.Items, 1)
	require.NoError(t, managers.Delete(ctx, old.Items[0].Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		list, err := managers.List(ctx, opts)
		return err == nil && len(list.Items) == 1 && list.Items[0].UID != old.Items[0].UID && utils.IsPodReady(list.Items[0])
	}, 2*time.Minute, time.Second)
	// Force a separate repair before releasing the held slot.
	sibling := members(2)[0]
	require.NoError(t, pods.Delete(ctx, sibling.Name, metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		list, err := pods.List(ctx, selector)
		if err != nil || len(list.Items) != 2 {
			return false
		}
		for _, p := range list.Items {
			if !utils.IsPodReady(p) || p.UID == sibling.UID || msutils.GetRoleID(&p) == id {
				return false
			}
		}
		return true
	}, 2*time.Minute, time.Second)
	release()
	for _, p := range members(4) {
		require.Equal(t, group, p.Labels[api.GroupNameLabelKey])
		require.NotEqual(t, id, msutils.GetRoleID(&p))
	}
	_, err = services.Get(ctx, entry, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
	t.Log("ServingGroup isolation releases the old PodGroup and replaces all identities")
	set("ServingGroup", group)
	for _, p := range members(4) {
		require.NoError(t, detach(p))
	}
	release()
	for _, p := range members(4) {
		require.NotEqual(t, group, p.Labels[api.GroupNameLabelKey])
	}
	_, err = groups.Get(ctx, group, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
}

// Without Headless Services the detached Pods still match the name label
// watched by the informer. Membership must follow the owner, not that label.
func TestModelServingHashIsolationWithoutHeadless(t *testing.T) {
	for _, scope := range []string{"Role", "Pod"} {
		t.Run(scope, func(t *testing.T) {
			ctx, client, kube := setupControllerManagerE2ETest(t)
			ms := createBasicModelServing("test-iso-plain", 2, 1, createRole("decode", 1, 0), createRole("prefill", 1, 0))
			if scope == "Pod" {
				ms.Name = "test-iso-batch"
				ms.Spec.Plugins = []api.PluginSpec{{Name: msutils.PodHashPluginName, Type: api.PluginTypeBuiltIn}}
			}
			ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
			ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
			ms.Spec.SchedulerName = corev1.DefaultSchedulerName
			createAndWaitForModelServing(t, ctx, client, ms)
			owner := waitHashAvailable(t, ctx, client, ms.Name)
			pods := kube.CoreV1().Pods(testNamespace)
			selector := metav1.ListOptions{LabelSelector: modelServingLabelSelector(ms.Name)}
			before, err := pods.List(ctx, selector)
			require.NoError(t, err)
			require.Len(t, before.Items, 4)
			first := before.Items[0]
			targets := []corev1.Pod{first}
			group := first.Labels[api.GroupNameLabelKey]
			request := map[string]any{"scope": scope, "name": group + "/" + msutils.GetRoleID(&first)}
			if scope == "Pod" {
				for _, p := range before.Items {
					if p.Labels[api.GroupNameLabelKey] != group && msutils.GetRoleName(&p) != msutils.GetRoleName(&first) {
						targets = append(targets, p)
					}
				}
				require.Len(t, targets, 2)
				request = map[string]any{"scope": scope, "names": []string{first.Name, targets[1].Name}}
			}
			data, err := json.Marshal(request)
			require.NoError(t, err)
			updateModelServingWithRetry(t, ctx, client, ms.Name, func(m *api.ModelServing) {
				if m.Annotations == nil {
					m.Annotations = map[string]string{}
				}
				m.Annotations[msutils.FaultIsolationAnnotation] = string(data)
			})
			detached := map[types.UID]bool{}
			for _, target := range targets {
				err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
					live, err := pods.Get(ctx, target.Name, metav1.GetOptions{})
					if err != nil {
						return err
					}
					require.Equal(t, target.UID, live.UID)
					require.True(t, metav1.IsControlledBy(live, owner))
					require.Len(t, live.OwnerReferences, 1)
					live.OwnerReferences = nil
					delete(live.Labels, api.ScaleRepresentativeLabelKey)
					_, err = pods.Update(ctx, live, metav1.UpdateOptions{})
					return err
				})
				require.NoError(t, err)
				detached[target.UID] = true
				t.Cleanup(func() {
					_ = pods.Delete(context.Background(), target.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &target.UID}})
				})
			}
			updateModelServingWithRetry(t, ctx, client, ms.Name, func(m *api.ModelServing) { delete(m.Annotations, msutils.FaultIsolationAnnotation) })
			require.Eventually(t, func() bool {
				list, err := pods.List(ctx, selector)
				if err != nil || len(list.Items) != 4+len(targets) {
					return false
				}
				representatives := map[string]bool{}
				for _, p := range list.Items {
					if detached[p.UID] {
						if metav1.GetControllerOf(&p) != nil || p.DeletionTimestamp != nil || p.Labels[api.ScaleRepresentativeLabelKey] != "" {
							return false
						}
						continue
					}
					if !metav1.IsControlledBy(&p, owner) || !utils.IsPodReady(p) {
						return false
					}
					if p.Labels[api.ScaleRepresentativeLabelKey] == string(owner.UID) {
						representatives[p.Labels[api.GroupInstanceIDLabelKey]] = true
					}
				}
				return len(representatives) == 2
			}, 2*time.Minute, time.Second)
			waitHashAvailable(t, ctx, client, ms.Name)
			for _, target := range targets {
				live, err := pods.Get(ctx, target.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, target.UID, live.UID)
				require.Nil(t, metav1.GetControllerOf(live))
				others, err := pods.List(ctx, metav1.ListOptions{LabelSelector: api.RoleInstanceIDLabelKey + "=" + target.Labels[api.RoleInstanceIDLabelKey]})
				require.NoError(t, err)
				require.Len(t, others.Items, 1)
			}
		})
	}
}
