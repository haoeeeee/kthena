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
	"errors"
	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// Reconcile both directions from complete physical Role observations. A healthy
// Creating placeholder is not an old-unavailable candidate. Keep uncertainty
// distinct from observed unavailability so lookup errors cannot grant credit.
func (c *ModelServingController) refreshRolloutAvailability(ctx context.Context, ms *workloadv1alpha1.ModelServing) error {
	key := utils.GetNamespaceName(ms)
	groups, err := c.store.GetServingGroupByModelServing(key)
	if errors.Is(err, datastore.ErrServingGroupNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, err = c.withRolloutPodSnapshot(ctx, ms)
	if err != nil {
		return err
	}

	for _, group := range groups {
		if group.Status == datastore.ServingGroupDeleting {
			continue
		}
		roles, err := c.store.GetRolesByGroup(key, group.Name)
		if err != nil {
			return err
		}
		unknown := false
		for roleName, instances := range roles {
			for _, instance := range instances {
				if instance.Status == datastore.RoleDeleting {
					continue
				}
				ready, readyErr := c.checkRoleReadyInRound(ctx, ms, group.Name, roleName, instance.Name)
				state := datastore.RoleCreating
				if readyErr != nil {
					state = datastore.RoleCreating
					unknown = true
				} else if ready {

					state = datastore.RoleRunning
				}
				if state != instance.Status {
					if err := c.store.UpdateRoleStatus(key, group.Name, roleName, instance.Name, state); err != nil {
						return err
					}
				}
			}
		}
		ready, readyErr := c.checkServingGroupReadyWithContext(ctx, ms, group.Name)
		state := datastore.ServingGroupCreating
		if unknown || readyErr != nil {
			state = datastore.ServingGroupCreating
		} else if ready {
			state = datastore.ServingGroupRunning
		}
		if state != group.Status {
			if err := c.store.UpdateServingGroupStatus(key, group.Name, state); err != nil {
				return err
			}
		}
	}
	return nil
}
