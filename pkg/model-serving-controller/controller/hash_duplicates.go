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
	"strconv"

	corev1 "k8s.io/api/core/v1"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/inplace"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// A CREATE can outlive the leader that sent it. Retain all physical UIDs in
// the snapshot for loss detection and verifyDisruption, but only one winner
// per rank. Guard the group until the extra UIDs have actually disappeared.
func (r *hashRound) checkDuplicateRanks(g *hashGroup) error {
	var detail error
	var extras []*corev1.Pod
	for _, x := range g.instances {
		if len(x.pods) == len(x.ranks) {
			continue
		}
		applied, err := r.workload(x.revision)
		if err != nil {
			return err
		}
		role, err := historicalRole(applied, x.role, x.revision)
		if err != nil {
			return err
		}
		template, err := utils.RoleRevisionHash(applied, x.role)
		if err != nil {
			return err
		}
		for _, p := range x.pods {
			rank, _ := strconv.Atoi(p.Labels[api.RankLabelKey]) // already validated by hashIdentity
			keep := x.ranks[rank]
			if keep == p {
				continue
			}
			detail = fmt.Errorf("duplicate rank %d in %s/%s: %s (%s), %s (%s)", rank, g.name, utils.GetRoleID(p), keep.Name, keep.UID, p.Name, p.UID)
			if g.updating || x.updating || rank > int(role.WorkerReplicas) || p.UID == keep.UID ||
				r.state.sealed[p.UID] != "" || r.state.sealed[keep.UID] != "" ||
				inplace.InProgress(p) || inplace.InProgress(keep) ||
				utils.ObjectRevision(p) != x.revision || utils.ObjectRevision(keep) != x.revision ||
				utils.ObjectRoleTemplateHash(p) != template || utils.ObjectRoleTemplateHash(keep) != template {
				return fmt.Errorf("cannot verify safe cleanup of %w", detail)
			}
			if p.DeletionTimestamp == nil && keep.DeletionTimestamp == nil && !r.reserved(p) && !r.reserved(keep) {
				extras = append(extras, p)
			}
		}
	}
	if detail != nil {
		// Keep reporting DuplicateHashMember while deletion or an eviction
		// reservation is pending, even if there is no write to issue this round.
		g.duplicateRanks = true
		g.duplicates = extras
	}
	return detail
}

func (r *hashRound) offerDuplicateRemovals(g *hashGroup) {
	r.block("DuplicateHashMember", g.guard.Error())
	for _, p := range g.duplicates {
		r.offer(hashCandidate{class: rootResume, op: removeDuplicateMember, parent: g, pod: p})
	}
}
