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

package plugins

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

// ExecutionStats describes one synchronous hook invocation. It deliberately has
// no owner-labelled global series, so a large batch does not grow metric labels.
type ExecutionStats struct {
	APIReads, APIWrites, CacheReads, Members int
	OutputReuses                             int
}

// RecordAPIRead counts an instrumented built-in API read, including retries.
func RecordAPIRead(req *HookRequest) {
	if req.Stats != nil {
		req.Stats.APIReads++
	}
}

// RecordAPIWrite counts an instrumented built-in API write attempt.
func RecordAPIWrite(req *HookRequest) {
	if req.Stats != nil {
		req.Stats.APIWrites++
	}
}

// RecordCacheRead counts a local lister/index access.
func RecordCacheRead(req *HookRequest) {
	if req.Stats != nil {
		req.Stats.CacheReads++
	}
}

// RecordMembers counts member objects inspected by an instrumented hook.
func RecordMembers(req *HookRequest, count int) {
	if req.Stats != nil {
		req.Stats.Members += count
	}
}

func runHook(ctx context.Context, req *HookRequest, name, hook string, call func(context.Context, *HookRequest) error) error {
	if req == nil {
		return call(ctx, req)
	}
	stats := &ExecutionStats{}
	previous := req.Stats
	req.Stats = stats
	defer func() { req.Stats = previous }()
	start := time.Now()
	err := call(ctx, req)
	klog.V(4).InfoS("Plugin hook completed", "plugin", name, "hook", hook,
		"duration", time.Since(start), "apiReads", stats.APIReads, "apiWrites", stats.APIWrites,
		"cacheReads", stats.CacheReads, "members", stats.Members, "outputReuses", stats.OutputReuses,
		"modelServing", klog.KObj(req.ModelServing), "group", req.ServingGroup, "roleID", req.RoleID, "error", err)
	return err
}

// ReadConfigMap uses only positive cache entries. A missing entry is not proof
// of absence; writes and retries can request a live read. Always return a copy.
func ReadConfigMap(ctx context.Context, req *HookRequest, name string, allowCache bool) (*corev1.ConfigMap, error) {
	if allowCache && req.ConfigMapLister != nil {
		RecordCacheRead(req)
		cm, err := req.ConfigMapLister.ConfigMaps(req.ModelServing.Namespace).Get(name)
		if err == nil {
			return cm.DeepCopy(), nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	}
	RecordAPIRead(req)
	return req.KubeClient.CoreV1().ConfigMaps(req.ModelServing.Namespace).Get(ctx, name, metav1.GetOptions{})
}
