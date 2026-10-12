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
	"fmt"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/datastore"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func allRolesZero(ms *api.ModelServing) bool {
	for _, role := range ms.Spec.Template.Roles {
		if roleReplicas(role) != 0 {
			return false
		}
	}
	return true
}

// Only explicit zero membership retires an applied identity. A positive
// target with missing Pods must still recover from its recorded revision.
func (c *ModelServingController) forgetEmptyServingGroups(ctx context.Context, ms *api.ModelServing) error {
	if !allRolesZero(ms) {
		return nil
	}
	owner := utils.GetNamespaceName(ms)
	groups, err := c.store.GetServingGroupByModelServing(owner)
	if errors.Is(err, datastore.ErrServingGroupNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, group := range groups {
		if err := c.retireEmptyGroup(ctx, ms, group); err != nil {
			return err
		}
	}
	return nil
}

// Called only for a confirmed scale to zero, including a delayed completion
// whose final Pod disappeared before the next expansion was observed.
func (c *ModelServingController) retireEmptyGroup(ctx context.Context, ms *api.ModelServing, group datastore.ServingGroup) error {
	owner := utils.GetNamespaceName(ms)

	if group.Status == datastore.ServingGroupDeleting {
		return nil
	}
	roles, err := c.store.GetRolesByGroup(owner, group.Name)
	if err != nil {
		return err
	}
	occupied := false
	for _, instances := range roles {
		occupied = occupied || len(instances) > 0
	}
	if occupied {
		return nil
	}
	pods, err := c.getPodsByIndex(GroupNameKey, fmt.Sprintf("%s/%s", ms.Namespace, group.Name))
	if err != nil {
		return err
	}
	for _, pod := range pods {
		occupied = occupied || podOwnedForDeletion(pod, ms)
	}
	if occupied {
		return nil
	}
	c.podDeletions.Range(func(k, _ any) bool {
		key := k.(auxiliaryCleanupKey)
		occupied = key.uid == ms.UID && key.group == group.Name
		return !occupied
	})
	if occupied {
		return nil
	}
	if err := c.checkRolloutIntent(ctx, ms); err != nil {
		return err
	}
	if err := c.podGroupManager.DeletePodGroup(ctx, ms, group.Name); err != nil {
		return err
	}
	if err := c.runServingGroupDeletePlugins(ctx, ms, group.Name); err != nil {
		return err
	}
	c.store.DeleteServingGroup(owner, group.Name)
	return nil
}
