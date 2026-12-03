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
	kthenafake "github.com/volcano-sh/kthena/client-go/clientset/versioned/fake"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/podgroupmanager"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	testhelper "github.com/volcano-sh/kthena/pkg/model-serving-controller/utils/test"
	apiextfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	volcanofake "volcano.sh/apis/pkg/client/clientset/versioned/fake"
	pglisters "volcano.sh/apis/pkg/client/listers/scheduling/v1beta1"
)

func TestPodGroupConsecutiveRolloutsKeepWriteGuards(t *testing.T) {
	for _, roleMode := range []bool{false, true} {
		for _, resize := range []bool{false, true} {
			t.Run(fmt.Sprintf("roleMode=%t/resize=%t", roleMode, resize), func(t *testing.T) {
				ctx := context.Background()
				ms := lifecycleMS("podgroup-intent", 1, 1, 0)
				ms.ResourceVersion = "1"
				if roleMode {
					ms.Spec.RolloutStrategy.Type = api.RoleRollingUpdate
				}
				c := newRevisionTestController(t, ms)
				t.Cleanup(c.workqueue.ShutDown)
				recorder := record.NewFakeRecorder(20)
				c.recorder = recorder
				client := c.modelServingClient.(*kthenafake.Clientset)
				volcano := volcanofake.NewSimpleClientset()
				manager := podgroupmanager.NewManager(c.kubeClientSet, volcano, apiextfake.NewSimpleClientset(testhelper.CreatePodGroupCRD()), nil)
				index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
				manager.PodGroupLister = pglisters.NewPodGroupLister(index)
				c.podGroupManager = manager
				group := ms.Name + "-0"
				ensure := func(target *api.ModelServing) error {
					return c.createOrUpdatePodGroupByServingGroupWithRoles(ctx, target, group, target.Spec.Template.Roles)
				}
				require.NoError(t, ensure(ms))
				pg, err := volcano.SchedulingV1beta1().PodGroups(ms.Namespace).Get(ctx, group, metav1.GetOptions{})
				require.NoError(t, err)
				require.NoError(t, index.Add(pg.DeepCopy()))
				client.ClearActions()
				volcano.ClearActions()
				for i := 0; i < 3; i++ {
					require.NoError(t, ensure(ms))
				}
				require.Empty(t, client.Actions(), "unchanged PodGroups must not GET ModelServing")
				require.Empty(t, volcano.Actions())

				v2 := ms.DeepCopy()
				v2.Generation++
				v2.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v2"
				v3 := v2.DeepCopy()
				v3.Generation++
				v3.Spec.Template.Roles[0].EntryTemplate.Spec.Containers[0].Image = "test:v3"
				if resize {
					v2.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
					v3.Spec.Template.Roles[0].Replicas = ptr.To[int32](3)
				}
				// The API has V3 while both informers still describe the old state.
				_, err = client.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, v3, metav1.UpdateOptions{})
				require.NoError(t, err)
				client.ClearActions()
				if resize {
					require.ErrorIs(t, ensure(v2), errStaleRolloutIntent)
				} else {
					require.NoError(t, ensure(v2), "an unchanged PodGroup has no write to reject")
					require.Empty(t, client.Actions())
				}
				require.Empty(t, volcano.Actions(), "V2 must not overwrite PodGroup after V3 arrived")
				require.ErrorIs(t, c.createOrUpdatePodGroupByServingGroupWithRoles(ctx, v2, group+"-new", v2.Spec.Template.Roles), errStaleRolloutIntent)
				require.Empty(t, volcano.Actions(), "stale generation must not create a missing PodGroup either")
				require.Empty(t, recorder.Events, "intent rejection must not add PodGroupSyncFailed events")
				role := v2.Spec.Template.Roles[0]
				err = c.CreatePodsByRole(ctx, role, v2, 0, 0, utils.ModelServingRevision(v2), utils.CalRoleTemplateHash(role), "")
				require.ErrorIs(t, err, errStaleRolloutIntent, "a no-op PodGroup must not bypass the Pod create guard")
				for _, action := range c.kubeClientSet.(*kubefake.Clientset).Actions() {
					require.False(t, action.Matches("create", "pods"))
				}

				require.NoError(t, ensure(v3))
				pg, err = volcano.SchedulingV1beta1().PodGroups(ms.Namespace).Get(ctx, group, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, int32(utils.ExpectedPodNum(v3)), pg.Spec.MinMember)
				require.NoError(t, index.Update(pg.DeepCopy()))
				// Return to the original target in a later generation. No remembered
				// "already synced" result may hide this update.
				rollback := ms.DeepCopy()
				rollback.Generation = v3.Generation + 1
				_, err = client.WorkloadV1alpha1().ModelServings(ms.Namespace).Update(ctx, rollback, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.NoError(t, ensure(rollback))
				pg, err = volcano.SchedulingV1beta1().PodGroups(ms.Namespace).Get(ctx, group, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, int32(utils.ExpectedPodNum(ms)), pg.Spec.MinMember)
			})
		}
	}
}
