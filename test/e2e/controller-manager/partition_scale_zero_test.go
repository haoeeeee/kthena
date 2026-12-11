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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
)

func TestPartitionScaleToZeroDuringSurge(t *testing.T) {
	for _, mode := range []workload.RolloutStrategyType{workload.ServingGroupRollingUpdate, workload.RoleRollingUpdate} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, kthenaClient, kubeClient := setupControllerManagerE2ETest(t)
			name := "partition-zero-group"
			scope := "serving-group"
			if mode == workload.RoleRollingUpdate {
				name, scope = "partition-zero-role", "role"
			}
			ms := createBasicModelServing(name, 1, 1)
			ms.Spec.SchedulerName = "default-scheduler"
			ms.Spec.RecoveryPolicy = workload.RoleRecreate
			ms.Spec.RolloutStrategy = &workload.RolloutStrategy{Type: mode}
			config := workload.RollingUpdateConfiguration{Partition: ptr.To(intstr.FromInt(0)), MaxUnavailable: ptr.To(intstr.FromInt(0)), MaxSurge: ptr.To(intstr.FromInt(1))}
			if mode == workload.RoleRollingUpdate {
				ms.Spec.Template.Roles[0].RollingUpdateConfiguration = config
			} else {
				ms.Spec.RolloutStrategy.RollingUpdateConfiguration = &config
			}
			ms.Spec.Template.Roles[0].EntryTemplate.Spec = corev1.PodSpec{
				TerminationGracePeriodSeconds: ptr.To[int64](2),
				Containers: []corev1.Container{{
					Name: "server", Image: "busybox:1.36",
					Command:        []string{"sh", "-c", "trap 'exit 0' TERM; while true; do sleep 1; done"},
					ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}, PeriodSeconds: 1},
				}},
			}
			createAndWaitForModelServing(t, ctx, kthenaClient, ms)
			pods, err := kubeClient.CoreV1().Pods(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: modelServingLabelSelector(name)})
			require.NoError(t, err)
			require.Len(t, pods.Items, 1)
			originalUID := pods.Items[0].UID

			// Hold the new template unready so a genuine marked surge remains
			// alongside the available old instance with maxUnavailable=0.
			updateModelServingWithRetry(t, ctx, kthenaClient, name, func(current *workload.ModelServing) {
				current.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].ReadinessProbe.Exec.Command = []string{"false"}
			})
			err = wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
				pods, err := kubeClient.CoreV1().Pods(testNamespace).List(ctx, metav1.ListOptions{LabelSelector: modelServingLabelSelector(name)})
				if err != nil || len(pods.Items) != 2 {
					return false, err
				}
				oldPresent, surgePresent := false, false
				for _, pod := range pods.Items {
					oldPresent = oldPresent || (pod.UID == originalUID && pod.DeletionTimestamp == nil)
					surgePresent = surgePresent || (pod.Annotations["modelserving.volcano.sh/surge"] == scope && pod.Status.Phase == corev1.PodRunning)
				}
				return oldPresent && surgePresent, nil
			})
			require.NoError(t, err, "expected a live old instance and an unready marked surge")

			updateModelServingWithRetry(t, ctx, kthenaClient, name, func(current *workload.ModelServing) {
				if mode == workload.RoleRollingUpdate {
					current.Spec.Template.Roles[0].Partition = ptr.To(intstr.FromInt(5))
					current.Spec.Template.Roles[0].Replicas = ptr.To[int32](0)
				} else {
					current.Spec.RolloutStrategy.RollingUpdateConfiguration.Partition = ptr.To(intstr.FromInt(5))
					current.Spec.Replicas = ptr.To[int32](0)
				}
			})
			waitForPodsGone(t, ctx, kubeClient, modelServingLabelSelector(name), 3*time.Minute)
			current, err := kthenaClient.WorkloadV1alpha1().ModelServings(testNamespace).Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			partition := current.Spec.RolloutStrategy.RollingUpdateConfiguration
			if mode == workload.RoleRollingUpdate {
				partition = &current.Spec.Template.Roles[0].RollingUpdateConfiguration
			}
			require.EqualValues(t, 5, partition.Partition.IntVal, "explicit scale-to-zero must preserve the configured partition")
		})
	}
}
