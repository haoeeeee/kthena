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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// Rebuilt each round. A held slot limits births only. It is never a Ready
// replica, an applied revision, or evidence of an unexpected failure.
type hashIsolation struct {
	request *utils.Isolation
	ranks   map[string]map[int]bool
	groups  map[string]bool
	roles   map[string]hashMember
	slots   map[string]int
}

func (r *hashRound) initIsolation() error {
	request, err := utils.ParseIsolation(r.ms)
	if err != nil {
		return err
	}
	r.isolation = hashIsolation{request: request}
	r.coldSnapshot = r.initialSync.Load() && r.state.members == nil
	return nil
}

// A paused instance can temporarily have no Pods referencing its
// Services or PodGroup. Keep those resources until the request ends.
func (h *hashIsolation) retainAuxiliary(a *hashAuxiliary) {
	for gid := range h.groups {
		a.groups[gid] = true
	}
	for rid := range h.roles {
		a.roles[rid] = true
	}
}

func (h *hashIsolation) wholeGroup(g *hashGroup) bool {
	return h.request != nil && h.request.Group == g.name && h.request.RoleID == ""
}

func (h *hashIsolation) wholeRole(g *hashGroup, x *hashReplica) bool {
	return h.wholeGroup(g) || h.request != nil && h.request.Group == g.name && h.request.RoleID == utils.HashRoleID(x.role, x.id)
}

// Only use the desired size to trigger a live read, never to infer a loss.
// On restart a cached worker can outlive both the request and the actual Pod.
func (r *hashRound) incompleteColdSnapshot(managed int) bool {
	if !r.coldSnapshot || managed == 0 {
		return false
	}
	perGroup := 0
	for _, role := range r.ms.Spec.Template.Roles {
		perGroup += roleReplicas(role) * (1 + int(role.WorkerReplicas))
	}
	return managed != perGroup*modelServingReplicas(r.ms)
}

func (r *hashRound) missingMember(pods []*corev1.Pod) bool {
	if r.coldSnapshot {
		managed := 0
		for _, p := range pods {
			if metav1.IsControlledBy(p, r.ms) {
				managed++
			}
		}
		return r.incompleteColdSnapshot(managed)
	}
	if len(r.state.members) == 0 {
		return false
	}
	remaining := len(r.state.members)
	for uid := range r.state.sealed {
		if _, ok := r.state.members[uid]; ok {
			remaining--
		}
	}
	for _, p := range pods {
		if _, known := r.state.members[p.UID]; known && r.state.sealed[p.UID] == "" && metav1.IsControlledBy(p, r.ms) {
			remaining--
		}
	}
	return remaining > 0
}

// A filtered Delete event may mean either a deletion or an owner change.
// A live lookup must not require the name selector removed for Headless Services.
// Bound API calls for a large batch, including a cold leader with no member map.
func (r *hashRound) isolationEvidence(members map[types.UID]hashMember) ([]*corev1.Pod, error) {
	names := map[string]bool{}
	// Most multi-member operations affect a single ServingGroup. Keep
	// that query scoped even after its last member loses the name label.
	group := ""
	multiple := false
	for uid, m := range r.state.members {
		if _, found := members[uid]; !found && m.name != "" && r.state.sealed[uid] == "" {
			names[m.name] = true
			g := utils.HashGroupName(r.ms.Name, m.gid)
			multiple = multiple || group != "" && group != g
			group = g
		}
	}
	req := r.isolation.request
	if req != nil {
		if req.Group != "" {
			multiple = multiple || group != "" && group != req.Group
			group = req.Group
		}
		for name := range req.Pods {
			names[name] = true
		}
	}
	if len(names) == 0 && group == "" {
		return nil, nil
	}
	if !r.guardRequest(false, nil) {
		return nil, utils.ErrHashBatchFull
	}
	pods := r.kubeClientSet.CoreV1().Pods(r.ms.Namespace)
	if len(names) == 1 && (req == nil || req.Group == "") {
		for name := range names {
			p, err := pods.Get(r.ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			return []*corev1.Pod{p}, nil
		}
	}
	selector := api.GroupInstanceIDLabelKey
	if group != "" && !multiple && (req == nil || req.Group != "") {
		selector = labels.Set{api.GroupNameLabelKey: group}.String()
	}
	list, err := pods.List(r.ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	var result []*corev1.Pod
	for i := range list.Items {
		p := &list.Items[i]
		if names[p.Name] || req.Matches(p) {
			result = append(result, p)
		}
	}
	return result, nil
}

func (r *hashRound) observeIsolation(members map[types.UID]hashMember) (map[types.UID]bool, error) {
	evidence, err := r.isolationEvidence(members)
	if err != nil {
		return nil, err
	}
	h := &r.isolation
	detached := map[types.UID]bool{}
	recheckOwner := h.request == nil && r.incompleteColdSnapshot(len(members))
	if h.request != nil {
		h.groups = map[string]bool{}
		h.roles = map[string]hashMember{}
		h.ranks = map[string]map[int]bool{}
		h.slots = map[string]int{}
	}
	for _, p := range evidence {
		previous, known := r.state.members[p.UID]
		_, current := members[p.UID]
		if metav1.IsControlledBy(p, r.ms) {
			if known && !current {
				r.state.refreshPods = true
				return nil, fmt.Errorf("missing live Hash member %s in observation", p.Name)
			}
			continue
		}
		rank, valid := utils.DetachedHashRank(r.ms, p)
		gid, rid, role := p.Labels[api.GroupInstanceIDLabelKey], p.Labels[api.RoleInstanceIDLabelKey], utils.GetRoleName(p)
		if current {
			// A patch raced the snapshot. Reobserve before deciding which parent survived.
			r.state.refreshPods = true
			r.truncated = true
			return nil, errHashWaiting
		}
		matches := h.request.Matches(p)
		if known && r.state.sealed[p.UID] == "" {
			if !valid || previous.name != p.Name || previous.gid != gid || previous.rid != rid || previous.role != role || previous.rank != rank {
				return nil, fmt.Errorf("cannot verify detached Hash member %s (%s)", p.Name, p.UID)
			}
			detached[p.UID] = true
			recheckOwner = recheckOwner || !matches
			klog.V(2).InfoS("Hash Pod detached", "pod", klog.KObj(p), "uid", p.UID, "modelServing", klog.KObj(r.ms))
		}
		if !valid || !matches {
			continue
		}
		h.groups[gid] = true
		h.roles[rid] = hashMember{gid: gid, role: role}
		if h.ranks[rid] == nil {
			h.ranks[rid] = map[int]bool{}
		}
		h.ranks[rid][rank] = true
	}
	// The owner GET can precede a detach while the Pod LIST sees only
	// part of it. Do not forget the old UIDs until both reads agree.
	// The annotation may already have been set and cleared between GETs.
	if recheckOwner {
		if !r.guardRequest(false, nil) {
			return nil, utils.ErrHashBatchFull
		}
		live, err := r.modelServingClient.WorkloadV1alpha1().ModelServings(r.ms.Namespace).Get(r.ctx, r.ms.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if live.UID != r.ms.UID || live.ResourceVersion != r.ms.ResourceVersion || isolationChanged(r.ms, live) {
			r.state.refreshPods = true
			r.truncated = true
			return nil, errHashWaiting
		}
	}
	return detached, nil
}

// An unrelated loss can restore a virtual parent under recoveryPolicy
// None. Count the held slots only after those identities are resolved.
func (h *hashIsolation) reserve(groups map[string]*hashGroup, instances map[string]*hashReplica) {
	for gid := range h.groups {
		if groups[gid] == nil {
			h.slots["groups"]++
		}
	}
	for rid, m := range h.roles {
		if g := groups[m.gid]; g != nil && instances[rid] == nil {
			h.slots[poolKey(g, m.role)]++
		}
	}
}

func (r *hashRound) needsRepair(g *hashGroup, x *hashReplica) bool {
	if g.serviceMissing[x.id] {
		return true
	}
	required := r.requiredRanks(x)
	if len(x.ranks) >= required {
		return false
	}
	for rank := 0; rank < required; rank++ {
		if x.ranks[rank] == nil && !r.isolation.ranks[x.id][rank] {
			return true
		}
	}
	return false
}

// Resolve detached members before the loss detector restores missing members.
func (r *hashRound) isolationExits(members map[types.UID]hashMember, groups map[string]*hashGroup, instances map[string]*hashReplica) (map[types.UID]bool, error) {
	detached, err := r.observeIsolation(members)
	if err != nil {
		return nil, err
	}
	r.classifyIsolationExits(members, detached, groups, instances)
	// Release prior recovery identities before computing this round's
	// independent losses. Map iteration order must not erase a new anchor.
	for uid := range detached {
		m := r.state.members[uid]
		if instances[m.rid] == nil {
			delete(r.state.losses, m.rid)
		}
		if groups[m.gid] == nil {
			delete(r.state.anchors, m.gid)
		}
	}
	return detached, nil
}

// classifyIsolationExits prevents a fallback DELETE of the remaining members
// from recreating an empty Role under the name of a retained Pod. Only the
// old UID is evidence. A previous isolation's orphan in a LIST is not.
func (r *hashRound) classifyIsolationExits(members map[types.UID]hashMember, exits map[types.UID]bool, groups map[string]*hashGroup, instances map[string]*hashReplica) {
	h := &r.isolation
	// If release races the last DELETE, remember what we observed while
	// the request was active. Each new snapshot replaces this evidence.
	inTarget := func(m hashMember) bool {
		if h.request == nil || !h.groups[m.gid] {
			return false
		}
		if h.request.RoleID == "" {
			return h.request.Group != ""
		}
		_, ok := h.roles[m.rid]
		return ok
	}
	if h.request != nil && h.request.Group != "" {
		for uid, m := range members {
			if inTarget(m) {
				m.isolating = true
				members[uid] = m
				// The release can reach us before the last Pod DELETE event.
				// Confirm the sibling is still live before forgetting this flag.
				r.state.refreshPods = true
			}
		}
	}
	// A complete request may fit between two observations. Infer the
	// retiring scope only when its last managed member has also gone.
	emptyRoles, emptyGroups := map[string]bool{}, map[string]bool{}
	for uid := range exits {
		m := r.state.members[uid]
		if instances[m.rid] == nil {
			emptyRoles[m.rid] = true
		}
		// A newer request may already be holding a different group.
		// Only a request covering this group can constrain its exit scope.
		if groups[m.gid] == nil && !h.groups[m.gid] {
			emptyGroups[m.gid] = true
		}
	}
	for uid, m := range r.state.members {
		if _, live := members[uid]; live || r.state.sealed[uid] != "" {
			continue
		}
		if emptyRoles[m.rid] || emptyGroups[m.gid] || m.isolating || inTarget(m) {
			exits[uid] = true
		}
	}
}

// Only hold a pure creation that would fill a paused slot. Deficits in
// the same pool and paired rollout actions still use the normal planner.
func (h *hashIsolation) holdsCreation(key string, action hashAction, pool *hashPool) bool {
	held := h.slots[key]
	return held > 0 && action.create != "" && action.retire == nil && pool.active+held >= pool.n
}

func isolationChanged(old, current *api.ModelServing) bool {
	return old.Annotations[utils.FaultIsolationAnnotation] != current.Annotations[utils.FaultIsolationAnnotation]
}
