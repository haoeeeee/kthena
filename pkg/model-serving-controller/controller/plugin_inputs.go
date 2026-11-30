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
	"fmt"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func (c *ModelServingController) pluginGroupPods(namespace, group string) func() ([]*corev1.Pod, error) {
	return func() ([]*corev1.Pod, error) {
		return c.getPodsByIndex(GroupNameKey, fmt.Sprintf("%s/%s", namespace, group))
	}
}

// This callback only invalidates local output acknowledgements and queues the
// existing reconcile. In particular, it never waits for the lifecycle lock.
func (c *ModelServingController) pluginConfigMapChanged(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return
	}
	owner := metav1.GetControllerOf(cm)
	if owner == nil || owner.Kind != "ModelServing" || owner.APIVersion != api.SchemeGroupVersion.String() {
		return
	}
	ms, err := c.modelServingLister.ModelServings(cm.Namespace).Get(owner.Name)
	if err != nil || ms.UID != owner.UID {
		return
	}
	group := cm.Labels[api.GroupNameLabelKey]
	discovery := group != "" && cm.Name == group+plugins.ConfigMapNameSuffix && cm.Labels["app.kubernetes.io/managed-by"] == "model-serving-controller"
	if !discovery && cm.Labels["app.kubernetes.io/component"] != "ranktable" {
		return
	}
	if discovery {
		c.discovery.mu.Lock()
		if c.discovery.versions == nil {
			c.discovery.versions = make(map[ownerInputKey]uint64)
		}
		key := ownerKey(ms)
		c.discovery.versions[key]++
		for scope, output := range c.discovery.owners[key] {
			if scope.group == group {
				output.pending = true
				c.discovery.owners[key][scope] = output
			}
		}
		c.discovery.mu.Unlock()
	}
	c.enqueueModelServing(ms)
}

func (c *ModelServingController) discoveryVersion(ms *api.ModelServing) uint64 {
	c.discovery.mu.Lock()
	defer c.discovery.mu.Unlock()
	return c.discovery.versions[ownerKey(ms)]
}

// A delayed success must not acknowledge a ConfigMap change observed during
// the API call. Keep the existing maintenance path pending in that case.
func (c *ModelServingController) storeObservedDiscoveryOutput(ms *api.ModelServing, scope discoveryScope, output discoveryOutput, version uint64) {
	c.discovery.mu.Lock()
	key := ownerKey(ms)
	changed := c.discovery.versions[key] != version
	if changed {
		output.pending = true
	}
	if c.discovery.owners == nil {
		c.discovery.owners = make(map[ownerInputKey]map[discoveryScope]discoveryOutput)
	}
	if c.discovery.owners[key] == nil {
		c.discovery.owners[key] = make(map[discoveryScope]discoveryOutput)
	}
	c.discovery.owners[key][scope] = output
	c.discovery.mu.Unlock()
	if changed {
		c.enqueueModelServing(ms)
	}
}
