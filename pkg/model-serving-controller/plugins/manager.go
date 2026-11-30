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
	"encoding/json"
	"fmt"
	"slices"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// Factory constructs a Plugin from a PluginSpec.
type Factory func(spec workloadv1alpha1.PluginSpec) (Plugin, error)

// Registry keeps a mapping from plugin name to factory.
type Registry struct {
	factories         map[string]Factory
	roleDeletePlugins map[string]struct{}
}

var DefaultRegistry = NewRegistry()

func NewRegistry() *Registry {
	return &Registry{
		factories:         map[string]Factory{},
		roleDeletePlugins: map[string]struct{}{},
	}
}

func (r *Registry) Register(name string, factory Factory) {
	r.factories[name] = factory
}

// RegisterRoleDelete marks a plugin whose Role delete hook must also run when
// the plugin is no longer present in the current ModelServing spec. This lets
// Role deletion clean resources created before the plugin was removed.
func (r *Registry) RegisterRoleDelete(name string) {
	r.roleDeletePlugins[name] = struct{}{}
}

// entry couples the instantiated plugin with its spec for scope evaluation.
type entry struct {
	plugin Plugin
	spec   workloadv1alpha1.PluginSpec
}

// Chain represents an ordered list of plugins built from a ModelServing spec.
type Chain struct {
	entries []entry
}

// NewChain builds a Chain from plugin specs and the registry.
func NewChain(registry *Registry, specs []workloadv1alpha1.PluginSpec) (*Chain, error) {
	if registry == nil {
		return &Chain{}, nil
	}
	var entries []entry
	seen := make(map[string]struct{}, len(specs))
	for _, spec := range specs {
		if _, ok := seen[spec.Name]; ok {
			return nil, fmt.Errorf("plugin %s is configured more than once", spec.Name)
		}
		seen[spec.Name] = struct{}{}
		if spec.Type != workloadv1alpha1.PluginTypeBuiltIn {
			return nil, fmt.Errorf("plugin %s has unsupported type %s", spec.Name, spec.Type)
		}
		factory, ok := registry.factories[spec.Name]
		if !ok {
			return nil, fmt.Errorf("plugin %s not registered", spec.Name)
		}
		p, err := factory(spec)
		if err != nil {
			return nil, fmt.Errorf("build plugin %s: %w", spec.Name, err)
		}
		entries = append(entries, entry{plugin: p, spec: spec})
	}
	return &Chain{entries: entries}, nil
}

// NewRoleDeleteChain builds the configured plugin chain and appends cleanup
// plugins that must run on Role deletion even if they have since been removed
// from the ModelServing spec.
func NewRoleDeleteChain(registry *Registry, specs []workloadv1alpha1.PluginSpec) (*Chain, error) {
	chain, err := NewChain(registry, specs)
	if err != nil {
		return nil, err
	}

	var names []string
	for name := range registry.roleDeletePlugins {
		names = append(names, name)
		for i := range chain.entries {
			if chain.entries[i].spec.Name == name {
				// Deletion owns resources created under previous plugin scopes too.
				chain.entries[i].spec.Scope = nil
			}
		}
	}
	sort.Strings(names)

	for _, name := range names {
		configured := false
		for i := range chain.entries {
			if chain.entries[i].spec.Name == name {
				configured = true
				break
			}
		}
		if configured {
			continue
		}
		factory, ok := registry.factories[name]
		if !ok {
			return nil, fmt.Errorf("role delete plugin %s not registered", name)
		}
		spec := workloadv1alpha1.PluginSpec{Name: name, Type: workloadv1alpha1.PluginTypeBuiltIn}
		plugin, err := factory(spec)
		if err != nil {
			return nil, fmt.Errorf("build role delete plugin %s: %w", name, err)
		}
		chain.entries = append(chain.entries, entry{plugin: plugin, spec: spec})
	}
	return chain, nil
}

// OnPodCreate executes plugins in order. Mutations are applied to req.Pod.
func (c *Chain) OnPodCreate(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRun(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnPodCreate", entry.plugin.OnPodCreate); err != nil {
			return fmt.Errorf("plugin %s OnPodCreate: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// OnPodRunning executes plugins' running hooks in order.
func (c *Chain) OnPodRunning(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRun(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnPodRunning", entry.plugin.OnPodRunning); err != nil {
			return fmt.Errorf("plugin %s OnPodRunning: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// PodDiscoveryEligible applies the original Pod hook scope to the built-in
// discovery plugin. The controller rechecks it when selecting a retry trigger.
func (c *Chain) PodDiscoveryEligible(req *HookRequest) bool {
	return c.podDiscovery(req) != nil
}

func (c *Chain) podDiscovery(req *HookRequest) *PodDiscoveryPlugin {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if plugin, ok := entry.plugin.(*PodDiscoveryPlugin); ok && shouldRun(entry.spec, req) {
			return plugin
		}
	}
	return nil
}

// MaintainPodDiscovery converges Running/NotReady member output independently
// of the original hook chain. Its error must only schedule this output's retry;
// it must not prevent later Running hooks from being attempted. Ready Pods use
// the original OnPodReady path instead.
func (c *Chain) MaintainPodDiscovery(ctx context.Context, req *HookRequest) (bool, error) {
	plugin := c.podDiscovery(req)
	if plugin == nil || req.Pod == nil || req.Pod.DeletionTimestamp != nil ||
		req.Pod.Status.Phase != corev1.PodRunning || utils.IsPodRunningAndReady(req.Pod) {
		return false, nil
	}
	return true, runHook(ctx, req, plugin.Name(), "MaintainDiscovery", func(ctx context.Context, req *HookRequest) error { return plugin.syncConfigMap(ctx, req, true) })
}

// RetryPodDiscovery completes an already pending independent output update.
// A trigger may have become Ready since its original NotReady maintenance
// failed. Callers must consume a successful original Ready update first and
// must never create this retry merely because the original hook chain failed.
func (c *Chain) RetryPodDiscovery(ctx context.Context, req *HookRequest) (bool, error) {
	plugin := c.podDiscovery(req)
	if plugin == nil || req.Pod == nil || req.Pod.DeletionTimestamp != nil || req.Pod.Status.Phase != corev1.PodRunning {
		return false, nil
	}
	return true, runHook(ctx, req, plugin.Name(), "MaintainDiscovery", func(ctx context.Context, req *HookRequest) error { return plugin.syncConfigMap(ctx, req, true) })
}

// OnPodReady executes plugins' ready hooks in order.
func (c *Chain) OnPodReady(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRun(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnPodReady", entry.plugin.OnPodReady); err != nil {
			return fmt.Errorf("plugin %s OnPodReady: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// OnPodDelete executes plugins' delete hooks in order.
func (c *Chain) OnPodDelete(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRun(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnPodDelete", entry.plugin.OnPodDelete); err != nil {
			return fmt.Errorf("plugin %s OnPodDelete: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// OnRoleSync executes Role sync hooks in plugin order.
func (c *Chain) OnRoleSync(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRunRole(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnRoleSync", entry.plugin.OnRoleSync); err != nil {
			return fmt.Errorf("plugin %s OnRoleSync: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// OnRoleDelete executes Role delete hooks in plugin order.
func (c *Chain) OnRoleDelete(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRunRole(entry.spec, req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnRoleDelete", entry.plugin.OnRoleDelete); err != nil {
			return fmt.Errorf("plugin %s OnRoleDelete: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}

// OnServingGroupDelete executes plugins' group delete hooks in order.
func (c *Chain) OnServingGroupDelete(ctx context.Context, req *HookRequest) error {
	if c == nil {
		return nil
	}
	for _, entry := range c.entries {
		if !shouldRunServingGroup(req) {
			continue
		}
		if err := runHook(ctx, req, entry.plugin.Name(), "OnServingGroupDelete", entry.plugin.OnServingGroupDelete); err != nil {
			return fmt.Errorf("plugin %s OnServingGroupDelete: %w", entry.plugin.Name(), err)
		}
	}
	return nil
}
func matchesTarget(target workloadv1alpha1.PluginTarget, needle workloadv1alpha1.PluginTarget) bool {
	return target == needle || target == workloadv1alpha1.PluginTargetAll
}

func containsRole(roles []string, role string) bool {
	return slices.Contains(roles, role)
}

func shouldRun(spec workloadv1alpha1.PluginSpec, req *HookRequest) bool {
	if req == nil {
		return false
	}
	if spec.Scope == nil {
		return true
	}
	if len(spec.Scope.Roles) > 0 && !containsRole(spec.Scope.Roles, req.RoleName) {
		return false
	}
	if spec.Scope.Target == "" {
		return true
	}
	if req.IsEntry {
		return matchesTarget(spec.Scope.Target, workloadv1alpha1.PluginTargetEntry)
	}
	return matchesTarget(spec.Scope.Target, workloadv1alpha1.PluginTargetWorker)
}

func shouldRunRole(spec workloadv1alpha1.PluginSpec, req *HookRequest) bool {
	if req == nil {
		return false
	}
	if spec.Scope == nil {
		return true
	}
	return len(spec.Scope.Roles) == 0 || containsRole(spec.Scope.Roles, req.RoleName)
}

func shouldRunServingGroup(req *HookRequest) bool {
	return req != nil
}

// DecodeJSON decodes a plugin config into the provided out struct. It is a helper for built-in plugins.
func DecodeJSON(cfg *apiextensionsv1.JSON, out any) error {
	if cfg == nil || len(cfg.Raw) == 0 {
		return nil
	}
	return json.Unmarshal(cfg.Raw, out)
}
