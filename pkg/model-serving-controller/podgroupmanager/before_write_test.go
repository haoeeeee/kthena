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

package podgroupmanager

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubetesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	pg "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	volcanofake "volcano.sh/apis/pkg/client/clientset/versioned/fake"
	pglisters "volcano.sh/apis/pkg/client/listers/scheduling/v1beta1"
)

func podGroupWriteFixture(t *testing.T) (*Manager, *volcanofake.Clientset, *api.ModelServing, cache.Indexer) {
	t.Helper()
	client := volcanofake.NewSimpleClientset()
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	m := &Manager{volcanoClient: client, PodGroupLister: pglisters.NewPodGroupLister(index)}
	m.hasPodGroupCRD.Store(true)
	ms := newMinimalMS("")
	require.NoError(t, m.createPodGroup(context.Background(), ms, "test-ms-0", nil))
	obj, err := client.SchedulingV1beta1().PodGroups(ms.Namespace).Get(context.Background(), "test-ms-0", metav1.GetOptions{})
	require.NoError(t, err)
	require.NoError(t, index.Add(obj.DeepCopy()))
	client.ClearActions()
	return m, client, ms, index
}

func TestPodGroupNoWriteSkipsIntentRead(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged", true: "disabled"}[disabled], func(t *testing.T) {
			m, client, ms, _ := podGroupWriteFixture(t)
			if disabled {
				ms.Spec.SchedulerName = "default-scheduler"
			}
			calls := 0
			err, _ := m.CreateOrUpdatePodGroup(context.Background(), ms, "test-ms-0", func() error {
				calls++
				return errors.New("unexpected intent read")
			})
			require.NoError(t, err)
			require.Zero(t, calls)
			require.Empty(t, client.Actions())
		})
	}
}

func TestPodGroupWriteRejectsStaleIntent(t *testing.T) {
	for _, create := range []bool{false, true} {
		t.Run(map[bool]string{false: "update", true: "create"}[create], func(t *testing.T) {
			m, client, ms, index := podGroupWriteFixture(t)
			if create {
				obj, exists, err := index.GetByKey(ms.Namespace + "/test-ms-0")
				require.NoError(t, err)
				require.True(t, exists)
				require.NoError(t, index.Delete(obj))
			}
			ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
			stale := errors.New("ModelServing changed")
			calls := 0
			err, _ := m.CreateOrUpdatePodGroup(context.Background(), ms, "test-ms-0", func() error {
				calls++
				return stale
			})
			require.ErrorIs(t, err, stale)
			require.Equal(t, 1, calls)
			require.Empty(t, client.Actions(), "a rejected intent must not issue any write")
		})
	}
}

func TestPodGroupConflictRechecksIntent(t *testing.T) {
	m, client, ms, _ := podGroupWriteFixture(t)
	ms.Spec.Template.Roles[0].Replicas = ptr.To[int32](2)
	writes := 0
	client.PrependReactor("update", "podgroups", func(kubetesting.Action) (bool, runtime.Object, error) {
		writes++
		return true, nil, apierrors.NewConflict(pg.Resource("podgroups"), "test-ms-0", errors.New("concurrent update"))
	})
	calls := 0
	stale := errors.New("a newer rollout arrived during retry")
	err, _ := m.CreateOrUpdatePodGroup(context.Background(), ms, "test-ms-0", func() error {
		calls++
		if calls == 2 {
			return stale
		}
		return nil
	})
	require.ErrorIs(t, err, stale)
	require.Equal(t, 2, calls)
	require.Equal(t, 1, writes, "the new generation must prevent the second write attempt")
}
