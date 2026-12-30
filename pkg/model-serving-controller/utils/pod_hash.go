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

package utils

import (
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
)

const PodHashPluginName = "pod-hash"
const podSuffixLength = 5

func PodHashEnabled(ms *workload.ModelServing) bool {
	if ms == nil || ms.Spec.ReplicaIdentity != workload.ReplicaIdentityHash {
		return false
	}
	for _, spec := range ms.Spec.Plugins {
		if spec.Name == PodHashPluginName {
			return true
		}
	}
	return false
}

// Reserve room for the suffix before shortening long DNS names. Service names
// continue to use HashPodName regardless of the physical Pod incarnation.
func podHashPrefix(group, role string, rank int) string {
	return hashPodBase(group, role, rank, validation.DNS1035LabelMaxLength-1-podSuffixLength) + "-"
}

func NewHashPodName(group, role string, rank int) string {
	return podHashPrefix(group, role, rank) + NewInstanceID()[:podSuffixLength]
}

func ValidHashPodName(ms *workload.ModelServing, group, role string, rank int, name string) bool {
	if !PodHashEnabled(ms) {
		return name == HashPodName(group, role, rank)
	}
	suffix, ok := strings.CutPrefix(name, podHashPrefix(group, role, rank))
	if !ok || len(suffix) != podSuffixLength {
		return false
	}
	for _, ch := range suffix {
		if !(ch >= 'a' && ch <= 'z' || ch >= '2' && ch <= '7') {
			return false
		}
	}
	return true
}

// HashMemberRank validates membership independently of the physical Pod name.
func HashMemberRank(ms *workload.ModelServing, p *corev1.Pod) (int, bool) {
	l := p.Labels
	if !HasHashGroupIdentity(p, ms, l[workload.GroupInstanceIDLabelKey]) {
		return 0, false
	}
	return hashRankAndName(ms, p)
}

func hashRankAndName(ms *workload.ModelServing, p *corev1.Pod) (int, bool) {
	l := p.Labels
	rid := l[workload.RoleInstanceIDLabelKey]
	rank, err := strconv.Atoi(l[workload.RankLabelKey])
	return rank, err == nil && rank >= 0 && strconv.Itoa(rank) == l[workload.RankLabelKey] &&
		ValidInstanceID(rid) && GetRoleName(p) != "" && HashRoleID(GetRoleName(p), rid) == GetRoleID(p) &&
		(rank == 0) == (l[workload.EntryLabelKey] == Entry) &&
		ValidHashPodName(ms, l[workload.GroupNameLabelKey], GetRoleID(p), rank, p.Name)
}

// PreferHashMember is independent of readiness and list iteration order.
func PreferHashMember(a, b *corev1.Pod) bool {
	if (a.DeletionTimestamp == nil) != (b.DeletionTimestamp == nil) {
		return a.DeletionTimestamp == nil
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.UID < b.UID
}
