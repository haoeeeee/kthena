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
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/json"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
)

const FaultIsolationAnnotation = "workload.kthena.io/fault-isolation"

// Isolation is one active request. Role IDs are scoped to their ServingGroup.
// The absence of the annotation releases all targets in the same round.
type Isolation struct {
	Group, RoleID string
	Pods          map[string]bool
}

func ParseIsolation(ms *api.ModelServing) (*Isolation, error) {
	raw, ok := ms.Annotations[FaultIsolationAnnotation]
	if !ok {
		return nil, nil
	}
	if ms.Spec.ReplicaIdentity != api.ReplicaIdentityHash {
		return nil, errors.New("fault isolation requires Hash identity")
	}
	var request struct {
		Scope string   `json:"scope"`
		Name  string   `json:"name"`
		Names []string `json:"names"`
	}
	strict, err := json.UnmarshalStrict([]byte(raw), &request)
	if err != nil || len(strict) > 0 {
		return nil, fmt.Errorf("invalid fault isolation request: %w", errors.Join(append(strict, err)...))
	}
	target := &Isolation{}
	switch request.Scope {
	case "Pod":
		if !PodHashEnabled(ms) || ms.Spec.RecoveryPolicy != api.NoneRestartPolicy {
			return nil, errors.New("Pod isolation requires pod-hash and recoveryPolicy None")
		}
		if request.Name != "" && request.Names == nil {
			request.Names = []string{request.Name}
		} else if request.Name != "" || len(request.Names) == 0 {
			return nil, errors.New("specify one Pod name or a non-empty names list")
		}
		target.Pods = make(map[string]bool, len(request.Names))
		for _, name := range request.Names {
			if len(validation.IsDNS1035Label(name)) != 0 || target.Pods[name] {
				return nil, fmt.Errorf("invalid or duplicate Pod name %q", name)
			}
			target.Pods[name] = true
		}
	case "Role", "ServingGroup":
		target.Group = request.Name
		if request.Scope == "Role" {
			if ms.Spec.RecoveryPolicy == api.ServingGroupRecreate {
				return nil, errors.New("Role isolation cannot contain ServingGroupRecreate recovery")
			}
			target.Group, target.RoleID, _ = strings.Cut(request.Name, "/")
			if len(validation.IsDNS1035Label(target.RoleID)) != 0 {
				return nil, errors.New("Role name must be <group-name>/<role-id>")
			}
		}
		if request.Names != nil || len(validation.IsDNS1035Label(target.Group)) != 0 {
			return nil, errors.New("expected a single ServingGroup name or <group-name>/<role-id>")
		}
	default:
		return nil, errors.New("fault isolation scope must be Pod, Role or ServingGroup")
	}
	return target, nil
}

func (i *Isolation) Matches(obj metav1.Object) bool {
	if i == nil {
		return false
	}
	if i.Pods != nil {
		return i.Pods[obj.GetName()]
	}
	return obj.GetLabels()[api.GroupNameLabelKey] == i.Group && (i.RoleID == "" || i.RoleID == GetRoleID(obj))
}

// DetachedHashRank only checks the remaining protected identity. Callers must
// also match a previous Pod UID, an explicit request, or the complete IDs of
// an owned resource. Never adopt an orphan on the strength of these labels.
func DetachedHashRank(ms *api.ModelServing, p *corev1.Pod) (int, bool) {
	l := p.Labels
	_, scale := l[api.ScaleRepresentativeLabelKey]
	_, scheduled := p.Annotations[scheduling.KubeGroupNameAnnotationKey]
	name, hasName := l[api.ModelServingNameLabelKey]
	gid := l[api.GroupInstanceIDLabelKey]
	if ms.Spec.ReplicaIdentity != api.ReplicaIdentityHash || p.Namespace != ms.Namespace || p.UID == "" || p.DeletionTimestamp != nil ||
		metav1.GetControllerOfNoCopy(p) != nil || scale || scheduled || p.Annotations[api.HashDeletionAnnotationKey] != "" ||
		hasName && name != ms.Name || ObjectRevision(p) == "" || ObjectRoleTemplateHash(p) == "" ||
		!ValidInstanceID(gid) || l[api.GroupNameLabelKey] != HashGroupName(ms.Name, gid) {
		return 0, false
	}
	return hashRankAndName(ms, p)
}
