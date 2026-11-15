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
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"testing"
)

func TestInstanceLifecycle_ColdStartRetainsFailedInstanceForRollout(t *testing.T) {
	for _, changed := range []bool{false, true} {
		for _, mode := range []api.RolloutStrategyType{api.ServingGroupRollingUpdate, api.RoleRollingUpdate} {
			for _, recovery := range []string{"none", "grace-minus-one"} {
				for _, health := range []string{"failed", "restarting", "plain-not-ready"} {
					t.Run(fmt.Sprintf("changed=%t/%s/%s/%s", changed, mode, recovery, health), func(t *testing.T) {
						ctx, cancel := context.WithCancel(context.Background())
						t.Cleanup(cancel)
						old := lifecycleMS("cold-fault", 1, 1, 0)
						old.ResourceVersion = "1"
						old.Spec.RolloutStrategy.Type = mode
						old.Spec.Template.Roles[0].MaxUnavailable = ptr.To(intstr.FromInt(1))
						old.Spec.RecoveryPolicy = api.NoneRestartPolicy
						old.Spec.Template.RestartGracePeriodSeconds = ptr.To[int64](60)
						if recovery == "grace-minus-one" {
							old.Spec.RecoveryPolicy = api.RoleRecreate
							old.Spec.Template.RestartGracePeriodSeconds = ptr.To[int64](-1)
						}
						ms := old.DeepCopy()
						if changed {
							ms.Generation++
							ms.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
						}
						ms.Status.CurrentRevision = utils.ModelServingRevision(old)
						ms.Status.UpdateRevision = utils.ModelServingRevision(ms)
						c := lifecycleController(t, ms, old)
						c.recoveryCtx = ctx
						role := *old.Spec.Template.Roles[0].DeepCopy()
						pod := utils.GenerateEntryPod(role, ms, "cold-fault-0", "prefill-0", utils.ModelServingRevision(old), utils.CalRoleTemplateHash(role))
						pod.UID, pod.ResourceVersion = "old-fault", "5"
						pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}}
						if health == "failed" {
							pod.Status.Phase = corev1.PodFailed
						} else if health == "restarting" {
							pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: role.EntryTemplate.Spec.Containers[0].Name, RestartCount: 1}}
						}
						_, err := c.kubeClientSet.CoreV1().Pods(ms.Namespace).Create(ctx, pod, metav1.CreateOptions{})
						require.NoError(t, err)
						require.NoError(t, c.podsInformer.GetIndexer().Add(pod))
						c.initialSync.Store(false)
						c.syncAll()
						c.kubeClientSet.(*kubefake.Clientset).ClearActions()
						var lastErr error
						for attempt := 0; attempt < 3; attempt++ {
							lastErr = c.syncModelServing(ctx, namespacedKey(ms.Namespace, ms.Name))
							if lifecycleDeletionMatches(c, pod) {
								break
							}
						}
						t.Logf("health=%s observedGroup=%s reconcileError=%v", health, c.store.GetServingGroupStatus(utils.GetNamespaceName(ms), "cold-fault-0"), lastErr)
						require.Equal(t, changed, lifecycleDeletionMatches(c, pod), "rollout must recognize an existing unhealthy old instance after restart; None/-1 only disable proactive failure recovery")
					})
				}
			}
		}
	}
}
