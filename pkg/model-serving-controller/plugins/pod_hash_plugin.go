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
	"fmt"
	"strconv"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

type podHashPlugin struct{ BasePlugin }

func init() {
	DefaultRegistry.Register(utils.PodHashPluginName, func(spec api.PluginSpec) (Plugin, error) {
		if spec.Scope != nil || spec.Config != nil {
			return nil, fmt.Errorf("pod-hash requires all members and accepts no config")
		}
		return &podHashPlugin{}, nil
	})
}

func (*podHashPlugin) Name() string                { return utils.PodHashPluginName }
func (*podHashPlugin) SupportsInPlaceUpdate() bool { return true }

func (*podHashPlugin) OnPodCreate(_ context.Context, req *HookRequest) error {
	if req == nil || req.Pod == nil || !utils.PodHashEnabled(req.ModelServing) {
		return fmt.Errorf("pod-hash requires Hash identity")
	}
	rank, err := strconv.Atoi(req.Pod.Labels[api.RankLabelKey])
	if err != nil || rank < 0 || (rank == 0) != req.IsEntry {
		return fmt.Errorf("invalid pod-hash rank")
	}
	if req.RetryPodName != "" {
		if !utils.ValidHashPodName(req.ModelServing, req.ServingGroup, req.RoleID, rank, req.RetryPodName) {
			return fmt.Errorf("invalid pod-hash retry name")
		}
		req.Pod.Name = req.RetryPodName
	} else {
		req.Pod.Name = utils.NewHashPodName(req.ServingGroup, req.RoleID, rank)
	}
	return nil
}

// assignPodHash runs only the naming hook. Subsequent plugins see the
// final physical name regardless of the configured plugin order.
func (c *Chain) assignPodHash(ctx context.Context, req *HookRequest) error {
	for _, e := range c.entries {
		if e.spec.Name == utils.PodHashPluginName {
			if err := e.plugin.OnPodCreate(ctx, req); err != nil {
				return fmt.Errorf("plugin %s OnPodCreate: %w", e.spec.Name, err)
			}
			break
		}
	}
	return nil
}
