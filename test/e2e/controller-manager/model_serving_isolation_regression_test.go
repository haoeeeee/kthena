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
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	volcanoclient "volcano.sh/apis/pkg/client/clientset/versioned"

	clientset "github.com/volcano-sh/kthena/client-go/clientset/versioned"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	msutils "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	"github.com/volcano-sh/kthena/test/e2e/utils"
)

// Record physical identities separately from the live selector. Old Pods can
// either keep the name label or disappear from the informer altogether.
type isolationCase struct {
	t      *testing.T
	ctx    context.Context
	client *clientset.Clientset
	kube   *kubernetes.Clientset
	ms     *api.ModelServing
	saved  map[string]types.UID
}

func isolationMS(name string, groups, replicas, workers int32, suffix bool) *api.ModelServing {
	ms := createBasicModelServing(name, groups, replicas, createRole("decode", replicas, workers))
	ms.Spec.SchedulerName = corev1.DefaultSchedulerName
	ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
	ms.Spec.RecoveryPolicy = api.NoneRestartPolicy
	if suffix {
		ms.Spec.Plugins = []api.PluginSpec{{Name: "pod-hash", Type: api.PluginTypeBuiltIn}}
	}
	return ms
}

func startIsolationCase(t *testing.T, ms *api.ModelServing) *isolationCase {
	t.Helper()
	ctx, c, k := setupControllerManagerE2ETest(t)
	created, err := c.WorkloadV1alpha1().ModelServings(testNamespace).Create(ctx, ms, metav1.CreateOptions{})
	require.NoError(t, err)
	f := &isolationCase{t, ctx, c, k, created, map[string]types.UID{}}
	t.Cleanup(func() {
		opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &created.UID}}
		if err := c.WorkloadV1alpha1().ModelServings(testNamespace).Delete(ctx, created.Name, opts); err != nil && !apierrors.IsNotFound(err) {
			t.Error(err)
		}
		for name, uid := range f.saved {
			if err := k.CoreV1().Pods(testNamespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
				t.Error(err)
			}
		}
	})
	return f
}

func (f *isolationCase) update(mutate func(*api.ModelServing)) {
	f.t.Helper()
	updateModelServingWithRetry(f.t, f.ctx, f.client, f.ms.Name, mutate)
}
func (f *isolationCase) begin(scope string, p corev1.Pod) {
	name := p.Labels[api.GroupNameLabelKey]
	switch scope {
	case "Pod":
		name = p.Name
	case "Role":
		name += "/" + msutils.GetRoleID(&p)
	case "ServingGroup":
	default:
		f.t.Fatal(scope)
	}
	f.update(func(m *api.ModelServing) {
		if m.Annotations == nil {
			m.Annotations = map[string]string{}
		}
		m.Annotations[msutils.FaultIsolationAnnotation] = fmt.Sprintf(`{"scope":%q,"name":%q}`, scope, name)
	})
}
func (f *isolationCase) release() {
	f.update(func(m *api.ModelServing) { delete(m.Annotations, msutils.FaultIsolationAnnotation) })
}
func (f *isolationCase) detach(p corev1.Pod) {
	f.t.Helper()
	pods := f.kube.CoreV1().Pods(testNamespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live, err := pods.Get(f.ctx, p.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		require.Equal(f.t, p.UID, live.UID)
		require.True(f.t, metav1.IsControlledBy(live, f.ms))
		owners := slices.DeleteFunc(live.OwnerReferences, func(ref metav1.OwnerReference) bool {
			return ref.UID == f.ms.UID && ref.Controller != nil && *ref.Controller
		})
		labels := map[string]any{api.ScaleRepresentativeLabelKey: nil}
		for _, plugin := range f.ms.Spec.Plugins {
			if plugin.Name == "headless-service" {
				labels[api.ModelServingNameLabelKey] = nil
			}
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid": p.UID, "resourceVersion": live.ResourceVersion, "ownerReferences": owners,
			"labels": labels, "annotations": map[string]any{scheduling.KubeGroupNameAnnotationKey: nil},
		}})
		if err != nil {
			return err
		}
		_, err = pods.Patch(f.ctx, p.Name, types.MergePatchType, patch, metav1.PatchOptions{})
		return err
	})
	require.NoError(f.t, err)
	f.saved[p.Name] = p.UID
}
func (f *isolationCase) checkSaved() {
	f.t.Helper()
	for name, uid := range f.saved {
		p, err := f.kube.CoreV1().Pods(testNamespace).Get(f.ctx, name, metav1.GetOptions{})
		require.NoError(f.t, err)
		require.Equal(f.t, uid, p.UID)
		require.Nil(f.t, p.DeletionTimestamp)
		require.Nil(f.t, metav1.GetControllerOf(p))
		require.NotContains(f.t, p.Labels, api.ScaleRepresentativeLabelKey)
		require.NotContains(f.t, p.Annotations, scheduling.KubeGroupNameAnnotationKey)
	}
}
func (f *isolationCase) managed() []corev1.Pod {
	f.t.Helper()
	list, err := f.kube.CoreV1().Pods(testNamespace).List(f.ctx, metav1.ListOptions{LabelSelector: modelServingLabelSelector(f.ms.Name)})
	require.NoError(f.t, err)
	return slices.DeleteFunc(list.Items, func(p corev1.Pod) bool { return !metav1.IsControlledBy(&p, f.ms) })
}
func (f *isolationCase) ready(n int) []corev1.Pod {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		list := f.managed()
		return len(list) == n && !slices.ContainsFunc(list, func(p corev1.Pod) bool { return !utils.IsPodReady(p) || p.DeletionTimestamp != nil })
	}, 90*time.Second, time.Second)
	waitHashAvailable(f.t, f.ctx, f.client, f.ms.Name)
	f.checkSaved()
	result := f.managed()
	require.Len(f.t, result, n)
	ranks := map[string]bool{}
	for _, p := range result {
		rank, ok := msutils.HashMemberRank(f.ms, &p)
		require.True(f.t, ok)
		key := fmt.Sprintf("%s/%d", p.Labels[api.RoleInstanceIDLabelKey], rank)
		require.False(f.t, ranks[key], "duplicate rank %s", key)
		ranks[key] = true
	}
	return result
}

func TestModelServingIsolationMatrix(t *testing.T) {
	for i, tc := range []struct {
		scope             string
		policy            api.RecoveryPolicy
		replicas, workers int32
		suffix            bool
	}{
		{"Pod", api.NoneRestartPolicy, 2, 1, true},
		{"Pod", api.NoneRestartPolicy, 2, 0, true},
		{"Pod", api.NoneRestartPolicy, 1, 0, true},
		{"Role", api.NoneRestartPolicy, 2, 1, false},
		{"Role", api.RoleRecreate, 2, 1, false},
		{"Role", api.RoleRecreate, 1, 0, true},
		{"ServingGroup", api.NoneRestartPolicy, 2, 1, false},
		{"ServingGroup", api.RoleRecreate, 2, 0, true},
		{"ServingGroup", api.ServingGroupRecreate, 2, 1, false},
	} {
		t.Run(fmt.Sprintf("%s-%s-%d", tc.scope, tc.policy, i), func(t *testing.T) {
			ms := isolationMS(fmt.Sprintf("iso-matrix-%d", i), 1, tc.replicas, tc.workers, tc.suffix)
			ms.Spec.RecoveryPolicy = tc.policy
			f := startIsolationCase(t, ms)
			n := int(tc.replicas * (1 + tc.workers))
			before := f.ready(n)
			target := before[0]
			gid, rid := target.Labels[api.GroupInstanceIDLabelKey], target.Labels[api.RoleInstanceIDLabelKey]
			f.begin(tc.scope, target)
			survivors := map[types.UID]bool{}
			for _, p := range before {
				if tc.scope == "ServingGroup" || tc.scope == "Role" && p.Labels[api.RoleInstanceIDLabelKey] == rid || target.UID == p.UID {
					f.detach(p)
				} else {
					survivors[p.UID] = true
				}
			}
			f.release()
			after := f.ready(n)
			emptyGroup := len(survivors) == 0
			emptyRole := tc.scope != "Pod" || tc.workers == 0
			for _, p := range after {
				require.Equal(t, emptyGroup, p.Labels[api.GroupInstanceIDLabelKey] != gid)
				if !survivors[p.UID] {
					require.Equal(t, emptyRole, p.Labels[api.RoleInstanceIDLabelKey] != rid)
				}
				delete(survivors, p.UID)
			}
			require.Empty(t, survivors)
		})
	}
}

// Restart through a Deployment rollout. A webhook-only interval lets us
// exercise a missed request with real admission and no reconciliation.
func (f *isolationCase) managerArgs(args []string) []string {
	f.t.Helper()
	deployments := f.kube.AppsV1().Deployments(kthenaNamespace)
	const name = "kthena-controller-manager"
	current, err := deployments.Get(f.ctx, name, metav1.GetOptions{})
	require.NoError(f.t, err)
	previous := slices.Clone(current.Spec.Template.Spec.Containers[0].Args)
	if args == nil {
		return previous
	}
	require.NoError(f.t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		d, err := deployments.Get(f.ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		d.Spec.Template.Spec.Containers[0].Args = args
		_, err = deployments.Update(f.ctx, d, metav1.UpdateOptions{})
		return err
	}))
	require.Eventually(f.t, func() bool {
		d, err := deployments.Get(f.ctx, name, metav1.GetOptions{})
		if err != nil || d.Status.ObservedGeneration != d.Generation || d.Status.UpdatedReplicas != 1 || d.Status.AvailableReplicas != 1 {
			return false
		}
		pods, err := f.kube.CoreV1().Pods(kthenaNamespace).List(f.ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/component=kthena-controller-manager"})
		return err == nil && len(pods.Items) == 1 && utils.IsPodReady(pods.Items[0]) && slices.Equal(pods.Items[0].Spec.Containers[0].Args, args)
	}, 2*time.Minute, time.Second)
	require.NoError(f.t, waitForWebhookReadyE(f.ctx, f.client, testNamespace))
	return previous
}

func (f *isolationCase) overrideManager(flag string) func() {
	original := f.managerArgs(nil)
	key, _, _ := strings.Cut(flag, "=")
	args := slices.DeleteFunc(slices.Clone(original), func(s string) bool { return strings.HasPrefix(s, key+"=") })
	restored := false
	restore := func() {
		if !restored {
			f.managerArgs(original)
			restored = true
		}
	}
	f.t.Cleanup(restore)
	f.managerArgs(append(args, flag))
	return restore
}

func TestModelServingIsolationInterrupted(t *testing.T) {
	ms := isolationMS("iso-interrupted", 1, 1, 7, false)
	ms.Spec.RecoveryPolicy = api.RoleRecreate
	f := startIsolationCase(t, ms)
	before := f.ready(8)
	f.begin("Role", before[0])
	for _, p := range before[:3] {
		f.detach(p)
	}
	remaining := map[types.UID]bool{}
	for _, p := range before[3:] {
		remaining[p.UID] = true
	}
	assertPaused := func() {
		list := f.managed()
		require.Len(t, list, 5)
		for _, p := range list {
			require.True(t, remaining[p.UID])
			require.Nil(t, p.DeletionTimestamp)
			require.Empty(t, p.Annotations[api.HashDeletionAnnotationKey])
		}
		f.checkSaved()
	}
	assertPaused()
	// Restart in the middle of the request, then hold it while another
	// workload is fully reconciled. The caller has no active session.
	restore := f.overrideManager("--v=3")
	other := startIsolationCase(t, isolationMS("iso-unrelated", 1, 1, 0, false))
	other.ready(1)
	assertPaused()
	for _, p := range before[3:] {
		f.detach(p)
	}
	f.release()
	after := f.ready(8)
	for _, p := range after {
		require.NotEqual(t, msutils.GetRoleID(&before[0]), msutils.GetRoleID(&p))
	}
	restore()
	f.checkSaved()
}

func TestModelServingIsolationMissedRequest(t *testing.T) {
	ms := isolationMS("iso-offline", 1, 2, 1, false)
	ms.Spec.Plugins = []api.PluginSpec{{Name: "headless-service", Type: api.PluginTypeBuiltIn}}
	f := startIsolationCase(t, ms)
	before := f.ready(4)
	old := before[0]
	restore := f.overrideManager("--controllers=autoscaler")
	f.begin("Role", old)
	for _, p := range before {
		if msutils.GetRoleID(&p) == msutils.GetRoleID(&old) {
			f.detach(p)
		}
	}
	f.release()
	require.Len(t, f.managed(), 2)
	restore()
	for _, p := range f.ready(4) {
		require.Equal(t, old.Labels[api.GroupInstanceIDLabelKey], p.Labels[api.GroupInstanceIDLabelKey])
		require.NotEqual(t, msutils.GetRoleID(&old), msutils.GetRoleID(&p))
	}
}

func TestModelServingIsolationRepeatedRank(t *testing.T) {
	f := startIsolationCase(t, isolationMS("iso-repeat", 1, 1, 1, true))
	before := f.ready(2)
	var entry, worker corev1.Pod
	for _, p := range before {
		if p.Labels[api.RankLabelKey] == "1" {
			worker = p
		} else {
			entry = p
		}
	}
	for range 3 {
		f.begin("Pod", worker)
		f.detach(worker)
		f.release()
		for _, p := range f.ready(2) {
			require.Equal(t, msutils.GetRoleID(&entry), msutils.GetRoleID(&p))
			if p.Labels[api.RankLabelKey] == "0" {
				require.Equal(t, entry.UID, p.UID)
			} else {
				require.NotEqual(t, worker.UID, p.UID)
				worker = p
			}
		}
	}
	require.Len(t, f.saved, 3)
}

func TestModelServingIsolationRealFailure(t *testing.T) {
	for _, failure := range []string{"failed", "crashloop", "restart"} {
		t.Run(failure, func(t *testing.T) {
			ms := isolationMS("iso-"+failure, 1, 1, 0, true)
			ms.Spec.Template.RestartGracePeriodSeconds = ptr.To[int64](10)
			spec := &ms.Spec.Template.Roles[0].EntryTemplate.Spec
			spec.Volumes = []corev1.Volume{{Name: "trigger", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
			spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "trigger", MountPath: "/trigger"}}
			command := "while [ ! -f /trigger/exit ]; do sleep 1; done; "
			if failure == "restart" {
				command += "rm /trigger/exit; "
			}
			spec.Containers[0].Command = []string{"sh", "-c", command + "exit 17"}
			if failure == "failed" {
				spec.RestartPolicy = corev1.RestartPolicyNever
			}
			if failure != "failed" {
				ms.Spec.RecoveryPolicy = api.RoleRecreate
			}
			f := startIsolationCase(t, ms)
			original := f.ready(1)[0]
			scope := "Role"
			if failure == "failed" {
				scope = "Pod"
			}
			if failure != "failed" {
				f.begin(scope, original)
			}
			out, err := exec.CommandContext(f.ctx, "kubectl", "-n", testNamespace, "exec", original.Name, "--", "touch", "/trigger/exit").CombinedOutput()
			require.NoError(t, err, string(out))
			require.Eventually(t, func() bool {
				p, err := f.kube.CoreV1().Pods(testNamespace).Get(f.ctx, original.Name, metav1.GetOptions{})
				if err != nil || p.UID != original.UID || p.DeletionTimestamp != nil {
					return false
				}
				if failure == "failed" {
					return p.Status.Phase == corev1.PodFailed
				}
				for _, s := range p.Status.ContainerStatuses {
					if failure == "restart" && s.RestartCount > 0 && s.State.Running != nil {
						return true
					}
					if failure == "crashloop" && s.State.Waiting != nil && s.State.Waiting.Reason == "CrashLoopBackOff" {
						return true
					}
				}
				return false
			}, time.Minute, 500*time.Millisecond)
			if failure == "failed" {
				// The upper layer learns about the fault before requesting isolation.
				f.begin(scope, original)
			}
			// Observe beyond the configured grace before handing the Pod off.
			require.Never(t, func() bool {
				pods := f.managed()
				return len(pods) != 1 || pods[0].UID != original.UID || pods[0].DeletionTimestamp != nil || pods[0].Annotations[api.HashDeletionAnnotationKey] != ""
			}, 12*time.Second, time.Second)
			f.detach(original)
			f.release()
			require.NotEqual(t, original.UID, f.ready(1)[0].UID)
		})
	}
}

func (f *isolationCase) replace(scope string, p corev1.Pod, n int) []corev1.Pod {
	f.t.Helper()
	f.begin(scope, p)
	for _, q := range f.managed() {
		if p.UID == q.UID || scope == "Role" && p.Labels[api.RoleInstanceIDLabelKey] == q.Labels[api.RoleInstanceIDLabelKey] || scope == "ServingGroup" && p.Labels[api.GroupInstanceIDLabelKey] == q.Labels[api.GroupInstanceIDLabelKey] {
			f.detach(q)
		}
	}
	f.release()
	return f.ready(n)
}

// Available can stay true during a rollout, especially when only an
// annotation releases Rollout Guard. Wait for the actual target Pods.
func (f *isolationCase) upgraded(n int) []corev1.Pod {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		pods := f.managed()
		if len(pods) != n {
			return false
		}
		for _, p := range pods {
			if p.DeletionTimestamp != nil || !utils.IsPodReady(p) || (p.Labels[api.RankLabelKey] == "0" && p.Spec.Containers[0].Image != nginxAlpineImage) {
				return false
			}
		}
		return true
	}, 2*time.Minute, time.Second)
	return f.ready(n)
}

func TestModelServingIsolationLifecycle(t *testing.T) {
	ms := isolationMS("iso-history", 1, 2, 1, true)
	ms.Spec.SchedulerName = "volcano"
	ms.Spec.Template.GangPolicy = &api.GangPolicy{MinRoleReplicas: map[string]int32{"decode": 1}}
	ms.Spec.Plugins = append(ms.Spec.Plugins, api.PluginSpec{Name: "headless-service", Type: api.PluginTypeBuiltIn})
	f := startIsolationCase(t, ms)
	after := f.ready(4)
	for _, scope := range []string{"Pod", "Role", "ServingGroup"} {
		after = f.replace(scope, after[0], 4)
	}
	for _, n := range []int32{2, 1, 0, 1} {
		f.update(func(m *api.ModelServing) { m.Spec.Replicas = ptr.To(n) })
		f.ready(4 * int(n))
	}
	f.update(func(m *api.ModelServing) {
		m.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = nginxAlpineImage
	})
	f.upgraded(4)
	cfg, err := utils.GetKubeConfig()
	require.NoError(t, err)
	vc, err := volcanoclient.NewForConfig(cfg)
	require.NoError(t, err)
	selector := metav1.ListOptions{LabelSelector: modelServingLabelSelector(ms.Name)}
	services := f.kube.CoreV1().Services(testNamespace)
	groups := vc.SchedulingV1beta1().PodGroups(testNamespace)
	check := func(s, g int) bool {
		svc, e := services.List(f.ctx, selector)
		pg, err := groups.List(f.ctx, selector)
		return e == nil && err == nil && len(svc.Items) == s && len(pg.Items) == g
	}
	require.True(t, check(4, 1))
	require.NoError(t, f.client.WorkloadV1alpha1().ModelServings(testNamespace).Delete(f.ctx, ms.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &f.ms.UID}}))
	require.Eventually(t, func() bool { return len(f.managed()) == 0 && check(0, 0) }, time.Minute, time.Second)
	f.checkSaved()
}

func TestModelServingIsolationRolloutGuard(t *testing.T) {
	const key = "modelserving.volcano.sh/rollout-version"
	ms := isolationMS("iso-guard", 1, 1, 1, true)
	ms.Annotations = map[string]string{key: "1"}
	f := startIsolationCase(t, ms)
	before := f.ready(2)
	f.update(func(m *api.ModelServing) {
		m.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = nginxAlpineImage
	})
	require.Eventually(t, func() bool {
		m, err := f.client.WorkloadV1alpha1().ModelServings(testNamespace).Get(f.ctx, ms.Name, metav1.GetOptions{})
		return err == nil && meta.IsStatusConditionTrue(m.Status.Conditions, "RolloutBlocked")
	}, time.Minute, time.Second)
	f.begin("Role", before[0])
	for _, p := range before {
		f.detach(p)
	}
	f.release()
	require.Eventually(t, func() bool {
		list := f.managed()
		if len(list) != 2 {
			return false
		}
		for _, p := range list {
			if !utils.IsPodReady(p) || p.Spec.Containers[0].Image != nginxImage || msutils.GetRoleID(&p) == msutils.GetRoleID(&before[0]) {
				return false
			}
		}
		return true
	}, time.Minute, time.Second)
	f.update(func(m *api.ModelServing) { m.Annotations[key] = "2" })
	f.upgraded(2)
}

func TestModelServingIsolationRoleRollout(t *testing.T) {
	for _, inplace := range []bool{true, false} {
		t.Run(fmt.Sprintf("inplace-%v", inplace), func(t *testing.T) {
			ms := newInPlaceModelServing(fmt.Sprintf("iso-coord-%v", inplace), api.RoleRollingUpdate, 1, 2, 1)
			ms.Spec.SchedulerName = corev1.DefaultSchedulerName
			ms.Spec.ReplicaIdentity = api.ReplicaIdentityHash
			ms.Spec.Plugins = []api.PluginSpec{{Name: "pod-hash", Type: api.PluginTypeBuiltIn}}
			ms.Spec.Template.Roles[1].Replicas = ptr.To[int32](2)
			ms.Spec.RolloutStrategy.RoleCoordination = &api.RoleCoordination{MaxSkew: ptr.To(intstr.FromString("100%")), Dependencies: []api.RoleRolloutDependency{{Role: "prefill", DependsOn: []string{"decode"}}}}
			if !inplace {
				ms.Spec.RolloutStrategy.UpdateMethod = api.RecreateUpdateMethod
			}
			f := startIsolationCase(t, ms)
			initial := f.ready(4)
			prior := f.replace("Role", initial[0], 4)
			f.update(func(m *api.ModelServing) {
				for i := range m.Spec.Template.Roles {
					m.Spec.Template.Roles[i].EntryTemplate.Spec.Containers[0].Image = nginxAlpineImage
				}
			})
			for _, p := range f.upgraded(4) {
				require.Equal(t, nginxAlpineImage, p.Spec.Containers[0].Image)
				require.Equal(t, inplace, slices.ContainsFunc(prior, func(old corev1.Pod) bool { return old.UID == p.UID }))
			}
		})
	}
}

func TestModelServingIsolationEviction(t *testing.T) {
	ms := isolationMS("iso-eviction", 2, 1, 0, true)
	ms.Spec.RolloutStrategy.EvictionStrategy = &api.EvictionStrategySpec{ProtectionLevel: api.ProtectionLevelServingGroup, MinAvailable: ptr.To(intstr.FromInt(1))}
	f := startIsolationCase(t, ms)
	list := f.ready(2)
	evict := func(p corev1.Pod) error {
		return f.kube.PolicyV1().Evictions(testNamespace).Evict(f.ctx, &policyv1.Eviction{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: testNamespace}, DeleteOptions: &metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}, Preconditions: &metav1.Preconditions{UID: &p.UID}}})
	}
	require.NoError(t, evict(list[1]))
	f.begin("Pod", list[0])
	f.detach(list[0])
	require.Eventually(t, func() bool {
		err := evict(list[1])
		return err != nil && strings.Contains(err.Error(), "ModelServing "+ms.Name+" has 1 ready") && strings.Contains(err.Error(), "minAvailable is 1")
	}, 30*time.Second, time.Second)
	require.NoError(t, evict(list[0]))
	f.release()
	f.ready(2)
	require.Eventually(t, func() bool { return evict(list[1]) == nil }, 30*time.Second, time.Second)
	f.checkSaved()
}

func TestModelServingIsolationBootstrap(t *testing.T) {
	ms := isolationMS("iso-seed", 2, 1, 0, true)
	ms.Spec.Template.Roles[0] = createEntryOnlyBootstrapRole("decode", 1)
	ms.Spec.SchedulerName = "volcano"
	ms.Spec.Template.GangPolicy = &api.GangPolicy{MinRoleReplicas: map[string]int32{"decode": 1}}
	ms.Spec.BootstrapAccelerateStrategy = &api.BootstrapAccelerateStrategy{InitialSeedReplicas: ptr.To(intstr.FromInt32(1)), ModelExpress: &api.ModelExpressConfig{EngineContainers: []string{"test-container"}, ReadyURL: bootstrapE2EReadyURL}}
	f := startIsolationCase(t, ms)
	waitSeed := func() corev1.Pod {
		t.Helper()
		var pod corev1.Pod
		require.Eventually(t, func() bool {
			live := f.managed()
			if len(live) != 1 || live[0].Status.Phase != corev1.PodRunning {
				return false
			}
			pod = live[0]
			return true
		}, time.Minute, time.Second)
		return pod
	}
	seed := waitSeed()
	f.begin("ServingGroup", seed)
	f.detach(seed)
	f.release()
	replacement := waitSeed()
	require.NotEqual(t, seed.Labels[api.GroupInstanceIDLabelKey], replacement.Labels[api.GroupInstanceIDLabelKey])
	// A retained seed becoming Ready must not unlock the remaining group.
	require.NoError(t, releaseBootstrapPodGate(f.ctx, f.kube, seed))
	require.Eventually(t, func() bool {
		p, err := f.kube.CoreV1().Pods(testNamespace).Get(f.ctx, seed.Name, metav1.GetOptions{})
		return err == nil && utils.IsPodReady(*p)
	}, time.Minute, time.Second)
	require.Never(t, func() bool { return len(f.managed()) != 1 }, 5*time.Second, time.Second)
	require.NoError(t, releaseBootstrapPodGate(f.ctx, f.kube, replacement))
	var follower corev1.Pod
	require.Eventually(t, func() bool {
		for _, p := range f.managed() {
			if p.UID != replacement.UID && p.Status.Phase == corev1.PodRunning {
				follower = p
				return true
			}
		}
		return false
	}, time.Minute, time.Second)
	require.NoError(t, releaseBootstrapPodGate(f.ctx, f.kube, follower))
	for _, p := range f.ready(2) {
		assertModelExpressContainerEnv(t, p.Spec.Containers[0], bootstrapModelRevision(ms.Name, msutils.ObjectRoleTemplateHash(&p), 0))
	}
}

func TestModelServingIsolationPlugins(t *testing.T) {
	for _, plugin := range []string{"ranktable", "pod-ranktable"} {
		t.Run(plugin, func(t *testing.T) {
			ctx, _, k := setupControllerManagerE2ETest(t)
			configs := k.CoreV1().ConfigMaps(kthenaNamespace)
			prefix := testNamespace + "-" + plugin
			install := func(name string, data map[string]string) {
				cm, err := configs.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{api.GroupNameLabelKey: "modelserving-controller"}}, Data: data}, metav1.CreateOptions{})
				require.NoError(t, err)
				t.Cleanup(func() {
					_ = configs.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &cm.UID}})
				})
			}
			const annotation = "ascend.com/ranktable"
			install(prefix+"-parser", map[string]string{"annotation-name": annotation, "parser-template": `serverId: "{{ . }}"
devices:
- deviceId: "0"
  deviceIp: "192.0.2.1"`})
			install(prefix, map[string]string{"inference-engine": "mindie", "ranktable-level": "role", "pod-parser-template": prefix + "-parser", "ranktable-template": `{"members":"{{ .Status }} {{ .TotalDevices }}{{ range .Servers }} {{ .ServerId }}{{ end }}"}`, "mount-path": "/etc/ranktable", "filename": "ranktable.json"})
			ms := isolationMS("iso-"+plugin, 1, 1, 1, true)
			role := &ms.Spec.Template.Roles[0]
			role.EntryTemplate.Metadata = &api.Metadata{Annotations: map[string]string{annotation: "entry"}}
			role.WorkerTemplate.Metadata = &api.Metadata{Annotations: map[string]string{annotation: "worker"}}
			ms.Spec.Plugins = append(ms.Spec.Plugins, api.PluginSpec{Name: plugin, Type: api.PluginTypeBuiltIn, Config: &apiextensionsv1.JSON{Raw: []byte(fmt.Sprintf(`{"template":%q}`, prefix))}}, api.PluginSpec{Name: "pod-discovery", Type: api.PluginTypeBuiltIn})
			f := startIsolationCase(t, ms)
			cms := k.CoreV1().ConfigMaps(testNamespace)
			check := func(pods []corev1.Pod) string {
				t.Helper()
				table := ""
				ips := []string{}
				for _, pod := range pods {
					ips = append(ips, pod.Status.PodIP)
					idx := slices.IndexFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "ranktable" && v.ConfigMap != nil })
					require.NotEqual(t, -1, idx)
					name := pod.Spec.Volumes[idx].ConfigMap.Name
					if table != "" {
						require.Equal(t, table, name)
					}
					table = name
				}
				slices.Sort(ips)
				want := "Completed 2 entry worker"
				if plugin == "pod-ranktable" {
					want = "completed 2 " + strings.Join(ips, " ")
				}
				discovery := pods[0].Labels[api.GroupNameLabelKey] + "-discovery"
				require.Eventually(t, func() bool {
					cm, e := cms.Get(ctx, table, metav1.GetOptions{})
					d, err := cms.Get(ctx, discovery, metav1.GetOptions{})
					data := map[string][]string{}
					return e == nil && err == nil && cm.Data["ranktable.json"] == fmt.Sprintf(`{"members":%q}`, want) && json.Unmarshal([]byte(d.Data["ips.json"]), &data) == nil && slices.Equal(data["decode"], ips)
				}, 35*time.Second, time.Second, "ranktable %s and discovery %s must contain only current members", table, discovery)
				return table
			}
			initial := f.ready(2)
			oldTable := check(initial)
			f.begin("Pod", initial[0])
			f.detach(initial[0])
			// Check the pause, before a replacement's Running callback can hide stale data.
			discovery := initial[0].Labels[api.GroupNameLabelKey] + "-discovery"

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				cm, e := cms.Get(ctx, oldTable, metav1.GetOptions{})
				require.NoError(c, e)
				d, e := cms.Get(ctx, discovery, metav1.GetOptions{})
				require.NoError(c, e)
				tableData, discoveryData := cm.Data["ranktable.json"], d.Data["ips.json"]
				require.JSONEq(c, fmt.Sprintf(`{"decode":[%q]}`, initial[1].Status.PodIP), discoveryData)
				require.Contains(c, strings.ToLower(tableData), "initializing")
			}, 10*time.Second, time.Second)
			f.release()
			after := f.ready(2)
			require.Equal(t, oldTable, check(after))
			after = f.replace("Role", after[0], 2)
			require.NotEqual(t, oldTable, check(after))
		})
	}
}

// Without pod-hash the old name remains occupied. An early unlock cannot
// repair a partial Role. The caller must finish the same target.
func TestModelServingIsolationResumePartial(t *testing.T) {
	for _, scope := range []string{"Role", "ServingGroup"} {
		t.Run(scope, func(t *testing.T) {
			f := startIsolationCase(t, isolationMS("iso-resume-"+strings.ToLower(scope), 1, 1, 1, false))
			before := f.ready(2)
			f.begin(scope, before[0])
			f.release() // cancelling before any detach is safe
			f.begin(scope, before[0])
			f.detach(before[0])
			f.release()
			require.Eventually(t, func() bool {
				events, err := f.kube.CoreV1().Events(testNamespace).List(f.ctx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(f.ms.UID)})
				if err != nil {
					return false
				}
				return slices.ContainsFunc(events.Items, func(e corev1.Event) bool {
					return e.Reason == "HashReconcileFailed" && strings.Contains(e.Message, before[0].Name) && strings.Contains(e.Message, "already exists")
				})
			}, 30*time.Second, time.Second)
			f.checkSaved()
			f.begin(scope, before[0])
			f.detach(before[1])
			f.release()
			for _, p := range f.ready(2) {
				require.NotEqual(t, msutils.GetRoleID(&before[0]), msutils.GetRoleID(&p))
			}
		})
	}
}

// After a partial detach the upper layer may abandon preservation of
// the remaining target Pods. It must wait for actual removal before release.
func TestModelServingIsolationMixedExit(t *testing.T) {
	for i, tc := range []struct {
		scope  string
		policy api.RecoveryPolicy
		suffix bool
	}{
		{"Role", api.NoneRestartPolicy, false},
		{"Role", api.RoleRecreate, true},
		{"ServingGroup", api.NoneRestartPolicy, false},
		{"ServingGroup", api.RoleRecreate, false},
		{"ServingGroup", api.ServingGroupRecreate, true},
	} {
		t.Run(fmt.Sprintf("%s-%s", tc.scope, tc.policy), func(t *testing.T) {
			ms := isolationMS(fmt.Sprintf("iso-mixed-%d", i), 1, 2, 1, tc.suffix)
			ms.Spec.RecoveryPolicy = tc.policy
			ms.Spec.Plugins = append(ms.Spec.Plugins, api.PluginSpec{Name: "headless-service", Type: api.PluginTypeBuiltIn})
			f := startIsolationCase(t, ms)
			before := f.ready(4)
			first := before[0]
			f.begin(tc.scope, first)
			f.detach(first)
			survivors := map[types.UID]bool{}
			pods := f.kube.CoreV1().Pods(testNamespace)
			for _, p := range before[1:] {
				if tc.scope == "Role" && msutils.GetRoleID(&p) != msutils.GetRoleID(&first) {
					survivors[p.UID] = true
					continue
				}
				require.NoError(t, pods.Delete(f.ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &p.UID}}))
				require.Eventually(t, func() bool {
					_, err := pods.Get(f.ctx, p.Name, metav1.GetOptions{})
					return apierrors.IsNotFound(err)
				}, time.Minute, 250*time.Millisecond)
			}
			require.Never(t, func() bool {
				list := f.managed()
				return len(list) != len(survivors) || slices.ContainsFunc(list, func(p corev1.Pod) bool { return !survivors[p.UID] || p.DeletionTimestamp != nil })
			}, 3*time.Second, 500*time.Millisecond)
			f.checkSaved()
			f.release()
			for _, p := range f.ready(4) {
				require.Equal(t, tc.scope == "ServingGroup", first.Labels[api.GroupInstanceIDLabelKey] != p.Labels[api.GroupInstanceIDLabelKey])
				require.NotEqual(t, msutils.GetRoleID(&first), msutils.GetRoleID(&p))
				delete(survivors, p.UID)
			}
			require.Empty(t, survivors)
		})
	}
}
