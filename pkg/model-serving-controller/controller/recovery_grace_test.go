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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestInstanceLifecycle_GraceRevalidatesLiveState(t *testing.T) {
	for _, change := range []string{"none", "infinite", "extend", "ready", "plain-notready", "pod-uid", "ms-uid", "get-failure", "delete-conflict", "recover"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			ms := lifecycleMS("live-grace", 1, 1, 0)
			ms.ResourceVersion = "1"
			c := lifecycleController(t, ms)
			pod := lifecyclePod(t, c, ms, ms, 0, "failed-uid")
			pod.ResourceVersion = "10"
			pod.Status.Conditions[0].Status = corev1.ConditionFalse
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", RestartCount: 1}}
			require.NoError(t, c.podsInformer.GetIndexer().Update(pod.DeepCopy()))
			latestPod, latestMS := pod.DeepCopy(), ms.DeepCopy()
			switch change {
			case "none":
				latestMS.Spec.RecoveryPolicy = api.NoneRestartPolicy
			case "infinite":
				latestMS.Spec.Template.RestartGracePeriodSeconds = ptr.To[int64](-1)
			case "extend":
				latestMS.Spec.Template.RestartGracePeriodSeconds = ptr.To[int64](120)
			case "ready":
				latestPod.Status.Conditions[0].Status = corev1.ConditionTrue
			case "plain-notready":
				latestPod.Status.ContainerStatuses = nil
			case "pod-uid":
				latestPod.UID = "replacement"
			case "ms-uid":
				latestMS.UID = "replacement"
			}
			_, err := c.modelServingClient.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, latestMS, metav1.UpdateOptions{})
			require.NoError(t, err)
			_, err = c.kubeClientSet.CoreV1().Pods(ms.Namespace).Update(ctx, latestPod, metav1.UpdateOptions{})
			require.NoError(t, err)
			kube := c.kubeClientSet.(*kubefake.Clientset)
			if change == "get-failure" {
				kube.PrependReactor("get", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewServiceUnavailable("injected GET failure")
				})
			}
			if change == "delete-conflict" {
				kube.PrependReactor("delete", "pods", func(a kubetesting.Action) (bool, runtime.Object, error) {
					pre := a.(kubetesting.DeleteAction).GetDeleteOptions().Preconditions
					require.Equal(t, pod.UID, *pre.UID)
					require.Equal(t, pod.ResourceVersion, *pre.ResourceVersion)
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, pod.Name, fmt.Errorf("Ready changed after GET"))
				})
			}
			started := time.Now().Add(-time.Minute)
			c.graceMap.Store(getPodGracePeriodKey(pod), started)
			kube.ClearActions()
			delay, err := c.recoverPodAfterGrace(ctx, ms, pod, started)
			if change == "get-failure" || change == "delete-conflict" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if change == "extend" {
				require.Greater(t, delay, time.Duration(0))
			}
			require.Equal(t, change == "recover" || change == "delete-conflict", lifecycleDeletionMatches(c, pod))
		})
	}
}
func TestInstanceLifecycle_GraceStopsWithController(t *testing.T) {
	ms := lifecycleMS("stopped-grace", 1, 1, 0)
	c := lifecycleController(t, ms)
	pod := lifecyclePod(t, c, ms, ms, 0, "failed-uid")
	ctx, cancel := context.WithCancel(context.Background())
	c.recoveryCtx = ctx
	started := time.Now().Add(-time.Minute)
	c.graceMap.Store(getPodGracePeriodKey(pod), started)
	cancel()
	c.waitForPodRecovery(ms, pod, started)
	require.False(t, lifecycleDeletionMatches(c, pod))
	_, pending := c.graceMap.Load(getPodGracePeriodKey(pod))
	require.False(t, pending)
}

func (c *ModelServingController) handlePodAfterGraceTime(ms *api.ModelServing, pod *corev1.Pod) {
	started := time.Now()
	c.graceMap.Store(getPodGracePeriodKey(pod), started)
	c.waitForPodRecovery(ms, pod, started)
}
