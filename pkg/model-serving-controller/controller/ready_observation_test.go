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
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func TestReadyUsesOneLiveRoleObservation(t *testing.T) {
	for _, state := range []string{"ready", "cache-missing", "api-missing", "notready", "history-missing"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			ms := lifecycleMS("ready-observation", 1, 1, 0)
			ms.ResourceVersion = "1"
			role := &ms.Spec.Template.Roles[0]
			role.WorkerReplicas = 1
			role.WorkerTemplate = role.EntryTemplate.DeepCopy()
			c := lifecycleController(t, ms)
			entry := lifecyclePod(t, c, ms, ms, 0, "entry")
			group := entry.Labels[api.GroupNameLabelKey]
			worker := utils.GenerateWorkerPod(*role, ms, group, "prefill-0", 1, utils.ModelServingRevision(ms), utils.CalRoleTemplateHash(*role))
			worker.UID = "worker"
			worker.Status = *entry.Status.DeepCopy()
			if state == "notready" {
				worker.Status.Conditions[0].Status = corev1.ConditionFalse
			}
			kube := c.kubeClientSet.(*kubefake.Clientset)
			if state != "api-missing" {
				_, err := kube.CoreV1().Pods(ms.Namespace).Create(ctx, worker, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if state != "cache-missing" {
				require.NoError(t, c.podsInformer.GetIndexer().Add(worker))
			}
			key := utils.GetNamespaceName(ms)
			c.store.DeleteRole(key, group, role.Name, "prefill-0")
			c.store.AddRole(key, group, role.Name, "prefill-0", utils.ObjectRevision(entry), utils.ObjectRoleTemplateHash(entry))
			if state == "history-missing" {
				require.NoError(t, kube.AppsV1().ControllerRevisions(ms.Namespace).Delete(ctx, utils.GenerateControllerRevisionName(ms.Name, utils.ObjectRevision(entry)), metav1.DeleteOptions{}))
			}
			kube.ClearActions()
			require.NoError(t, c.handleObservedReadyPod(ms, group, entry))
			lists := 0
			for _, action := range kube.Actions() {
				if action.Matches("list", "pods") {
					lists++
					selector := action.(kubetesting.ListAction).GetListRestrictions().Labels
					value, found := selector.RequiresExactMatch(api.RoleIDKey)
					require.True(t, found)
					require.Equal(t, "prefill-0", value)
				}
			}
			require.Equal(t, 1, lists, "Ready and creation validation must share one live Role LIST")
			ready := state == "ready" || state == "cache-missing"
			require.Equal(t, ready, c.store.GetRoleStatus(key, group, role.Name, "prefill-0") == datastore.RoleRunning)
			instances, err := c.store.GetRoleList(key, group, role.Name)
			require.NoError(t, err)
			require.Equal(t, ready, instances[0].Initialized)
		})
	}
}
