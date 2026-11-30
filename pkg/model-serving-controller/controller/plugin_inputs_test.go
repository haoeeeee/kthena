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
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func TestDiscoveryOutputDeletionRetriesWithoutPodChanges(t *testing.T) {
	c, kube, ms, pod := discoveryControllerFixture(t)
	require.NoError(t, c.maintainPodDiscovery(context.Background(), ms))
	name := pod.Labels[api.GroupNameLabelKey] + plugins.ConfigMapNameSuffix
	cm, err := kube.CoreV1().ConfigMaps(ms.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	cm.UID = "output-uid"
	require.NoError(t, c.configMapsInformer.GetIndexer().Add(cm.DeepCopy()))
	require.NoError(t, kube.CoreV1().ConfigMaps(ms.Namespace).Delete(context.Background(), name, metav1.DeleteOptions{}))
	require.NoError(t, c.configMapsInformer.GetIndexer().Delete(cm))
	kube.ClearActions()
	c.pluginConfigMapChanged(cache.DeletedFinalStateUnknown{Obj: cm})
	require.Empty(t, kube.Actions(), "informer callbacks must remain cache-only")
	require.NoError(t, c.maintainPodDiscovery(context.Background(), ms))
	got, err := kube.CoreV1().ConfigMaps(ms.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, cm.Data, got.Data)
}

func TestDiscoveryChangeDuringHookCannotBeAcknowledged(t *testing.T) {
	c, _, ms, pod := discoveryControllerFixture(t)
	record := c.recordPodDiscovery(ms, pod)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name:            pod.Labels[api.GroupNameLabelKey] + plugins.ConfigMapNameSuffix,
		Namespace:       ms.Namespace,
		Labels:          map[string]string{api.GroupNameLabelKey: pod.Labels[api.GroupNameLabelKey], "app.kubernetes.io/managed-by": "model-serving-controller"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ms, api.SchemeGroupVersion.WithKind("ModelServing"))},
	}}
	c.pluginConfigMapChanged(cm)
	record()
	scope := discoveryScope{pod.Labels[api.GroupNameLabelKey], pod.Annotations[groupInstanceAnnotation]}
	require.True(t, c.discovery.owners[ownerKey(ms)][scope].pending)
}

func TestPluginConfigMapChangesIgnoreOtherOwner(t *testing.T) {
	c, kube, ms, _ := discoveryControllerFixture(t)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "output", Namespace: ms.Namespace,
		Labels:          map[string]string{"app.kubernetes.io/component": "ranktable"},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ms, api.SchemeGroupVersion.WithKind("ModelServing"))},
	}}
	cm.OwnerReferences[0].UID = "old-owner"
	before := c.discoveryVersion(ms)
	c.pluginConfigMapChanged(cm)
	require.Equal(t, before, c.discoveryVersion(ms))
	require.Empty(t, kube.Actions())
}
