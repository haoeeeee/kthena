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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	listerv1 "k8s.io/client-go/listers/core/v1"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
)

// HookRequest carries the context for plugin hook invocations.
type HookRequest struct {
	ModelServing    *workloadv1alpha1.ModelServing
	ServingGroup    string
	RoleName        string
	RoleID          string
	RoleIndex       int
	Role            *workloadv1alpha1.Role
	IsEntry         bool
	Pod             *corev1.Pod
	PodLister       listerv1.PodLister
	ConfigMapLister listerv1.ConfigMapLister
	KubeClient      kubernetes.Interface
	ServiceLister   listerv1.ServiceLister

	// GetGroupPods reads the already-synced informer index; returned objects are read-only.
	GetGroupPods func() ([]*corev1.Pod, error)
	Stats        *ExecutionStats
}

// Plugin defines the lifecycle hooks implemented by a plugin.
type Plugin interface {
	Name() string
	// OnPodCreate is invoked before the controller creates the Pod. Mutations are applied in-place to req.Pod.
	OnPodCreate(ctx context.Context, req *HookRequest) error
	// OnPodRunning is invoked when the controller observes the Pod running, even
	// if its containers have not become ready yet.
	OnPodRunning(ctx context.Context, req *HookRequest) error
	// OnPodReady is invoked when the controller observes the Pod running and ready.
	OnPodReady(ctx context.Context, req *HookRequest) error
	// OnPodDelete is invoked after the controller observes a Pod deletion.
	OnPodDelete(ctx context.Context, req *HookRequest) error
	// OnRoleSync idempotently ensures resources for an active Role.
	OnRoleSync(ctx context.Context, req *HookRequest) error
	// OnRoleDelete deletes resources associated with a Role. It must not wait for
	// the underlying resources to disappear.
	OnRoleDelete(ctx context.Context, req *HookRequest) error
	// OnServingGroupDelete is invoked when a serving group is deleted.
	OnServingGroupDelete(ctx context.Context, req *HookRequest) error
}
