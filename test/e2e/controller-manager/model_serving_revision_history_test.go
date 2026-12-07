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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	controllerutils "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

func TestIndependentRoleUpdatesCleanRevisionHistory(t *testing.T) {
	ctx, kthenaClient, kubeClient := setupControllerManagerE2ETest(t)
	ms := &workload.ModelServing{
		ObjectMeta: metav1.ObjectMeta{Name: "independent-role-history", Namespace: testNamespace},
		Spec: workload.ModelServingSpec{
			Replicas: ptr.To[int32](1), SchedulerName: "default-scheduler",
			RecoveryPolicy: workload.NoneRestartPolicy, RevisionHistoryLimit: ptr.To[int32](0),
			RolloutStrategy: &workload.RolloutStrategy{Type: workload.RoleRollingUpdate},
		},
	}
	for _, name := range []string{"prefill", "decode"} {
		ms.Spec.Template.Roles = append(ms.Spec.Template.Roles, workload.Role{
			Name: name, Replicas: ptr.To[int32](1), WorkerReplicas: 0,
			RollingUpdateConfiguration: workload.RollingUpdateConfiguration{
				Partition: ptr.To(intstr.FromInt(0)), MaxUnavailable: ptr.To(intstr.FromInt(1)), MaxSurge: ptr.To(intstr.FromInt(0)),
			},
			EntryTemplate: workload.PodTemplateSpec{Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: ptr.To[int64](0),
				Containers: []corev1.Container{{Name: "server", Image: nginxImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{"sh", "-c", "exec sleep 86400"},
					Env:             []corev1.EnvVar{{Name: "REVISION_TEST_VERSION", Value: "v1"}}}},
			}},
		})
	}
	ms, err := kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Create(ctx, ms, metav1.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Delete(ctx, ms.Name, metav1.DeleteOptions{}))
	})
	selector := fmt.Sprintf("%s=%s", workload.ModelServingNameLabelKey, ms.Name)
	waitState := func(versions map[string]string, count int) map[string]corev1.Pod {
		t.Helper()
		var observed map[string]corev1.Pod
		require.Eventually(t, func() bool {
			current, err := kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Get(ctx, ms.Name, metav1.GetOptions{})
			if err != nil || current.Status.ObservedGeneration != current.Generation ||
				current.Status.AvailableReplicas != 1 || current.Status.UpdatedReplicas != 1 ||
				current.Status.CurrentRevision == "" || current.Status.CurrentRevision != current.Status.UpdateRevision {
				return false
			}
			pods, err := kubeClient.CoreV1().Pods(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
			if err != nil || len(pods.Items) != 2 {
				return false
			}
			history, err := kubeClient.AppsV1().ControllerRevisions(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
			if err != nil || len(history.Items) != count {
				return false
			}
			revisions := map[string]bool{}
			for _, revision := range history.Items {
				if !metav1.IsControlledBy(&revision, current) {
					return false
				}
				revisions[revision.Labels[workload.RevisionLabelKey]] = true
			}
			observed = map[string]corev1.Pod{}
			for _, pod := range pods.Items {
				role := pod.Labels[workload.RoleLabelKey]
				if _, exists := versions[role]; !exists || pod.DeletionTimestamp != nil ||
					!controllerutils.IsPodRunningAndReady(&pod) || !revisions[controllerutils.ObjectRevision(&pod)] {
					return false
				}
				version := ""
				for _, env := range pod.Spec.Containers[0].Env {
					if env.Name == "REVISION_TEST_VERSION" {
						version = env.Value
					}
				}
				if version != versions[role] {
					return false
				}
				observed[role] = pod
			}
			return len(observed) == 2
		}, 3*time.Minute, time.Second, "expected completed Role rollout with %d revisions", count)
		return observed
	}
	initial := waitState(map[string]string{"prefill": "v1", "decode": "v1"}, 1)
	updateRole := func(index int) {
		t.Helper()
		current, err := kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Get(ctx, ms.Name, metav1.GetOptions{})
		require.NoError(t, err)
		current.Spec.Template.Roles[index].EntryTemplate.Spec.Containers[0].Env[0].Value = "v2"
		_, err = kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Update(ctx, current, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	updateRole(0)
	afterFirst := waitState(map[string]string{"prefill": "v2", "decode": "v1"}, 2)
	require.NotEqual(t, initial["prefill"].UID, afterFirst["prefill"].UID)
	require.Equal(t, initial["decode"].UID, afterFirst["decode"].UID)
	updateRole(1)
	afterSecond := waitState(map[string]string{"prefill": "v2", "decode": "v2"}, 2)
	require.Equal(t, afterFirst["prefill"].UID, afterSecond["prefill"].UID)
	require.NotEqual(t, afterFirst["decode"].UID, afterSecond["decode"].UID)
	for _, pod := range afterSecond {
		require.NotEqual(t, controllerutils.ObjectRevision(ptr.To(initial["prefill"])), controllerutils.ObjectRevision(&pod))
	}
}
