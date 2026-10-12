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

	"github.com/stretchr/testify/require"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func TestOrphanRoleRetry(t *testing.T) {
	ctx := context.Background()
	ms := lifecycleMS("retry", 1, 1, 0)
	c := lifecycleController(t, ms)
	p := lifecyclePod(t, c, ms, ms, 0, "original")
	kube := c.kubeClientSet.(*kubefake.Clientset)
	blocked := true
	kube.PrependReactor("delete", "pods", func(a kubetesting.Action) (bool, runtime.Object, error) {
		if blocked {
			return true, nil, apierrors.NewServiceUnavailable("retry")
		}
		return false, nil, nil
	})
	require.Error(t, c.DeleteRole(ctx, ms, "retry-0", "prefill", "prefill-0"))
	blocked = false
	require.NoError(t, kube.CoreV1().Pods(ms.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{}))
	require.NoError(t, c.podsInformer.GetIndexer().Delete(p))
	require.NoError(t, c.finishPendingDeletions(ctx, ms))
	require.Equal(t, datastore.RoleNotFound, c.store.GetRoleStatus(utils.GetNamespaceName(ms), "retry-0", "prefill", "prefill-0"))
	require.NoError(t, c.syncRoleReplicas(ctx, ms, utils.ModelServingRevision(ms), nil))
	_, err := kube.CoreV1().Pods(ms.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
	require.NoError(t, err)
}

func TestOrphanedRoleDeletionRetainsOriginalUIDs(t *testing.T) {
	for _, replace := range []bool{false, true} {
		for _, missingGroup := range []bool{false, true} {
			t.Run(fmt.Sprintf("replacement=%v/missingGroup=%v", replace, missingGroup), func(t *testing.T) {
				ctx := context.Background()
				ms := lifecycleMS("orphan", 1, 1, 0)
				c := lifecycleController(t, ms)
				pod := lifecyclePod(t, c, ms, ms, 0, "original")
				client := c.kubeClientSet.(*kubefake.Clientset)
				deny := true
				client.PrependReactor("delete", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
					if deny {
						return true, nil, apierrors.NewServiceUnavailable("retry")
					}
					return false, nil, nil
				})
				key := auxiliaryCleanupKey{ms.UID, "orphan-0", "prefill", "prefill-0"}
				require.Error(t, c.DeleteRole(ctx, ms, key.group, key.role, key.id))
				if missingGroup {
					c.store.DeleteServingGroup(utils.GetNamespaceName(ms), key.group)
				} else {
					c.store.DeleteRole(utils.GetNamespaceName(ms), key.group, key.role, key.id)
				}
				require.Error(t, c.finishPendingDeletions(ctx, ms))
				deny = false
				require.NoError(t, c.podsInformer.GetIndexer().Delete(pod))
				if replace {
					pod = pod.DeepCopy()
					pod.UID = "replacement"
					_, err := client.CoreV1().Pods(ms.Namespace).Update(ctx, pod, metav1.UpdateOptions{})
					require.NoError(t, err)
				}
				client.ClearActions()
				require.NoError(t, c.finishPendingDeletions(ctx, ms))
				_, pending := c.podDeletions.Load(key)
				require.False(t, pending)
				if replace {
					for _, a := range client.Actions() {
						require.False(t, a.Matches("delete", "pods"))
					}
					current, err := client.CoreV1().Pods(ms.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
					require.NoError(t, err)
					require.Equal(t, pod.UID, current.UID)
				} else {
					require.NoError(t, c.syncModelServing(ctx, namespacedKey(ms.Namespace, ms.Name)))
					_, err := client.CoreV1().Pods(ms.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
					require.NoError(t, err)
				}
			})
		}
	}
}
