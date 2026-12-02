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

package ranktableutil

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

type refreshReuseKey struct{}

type outputKey struct{ namespace, name, filename string }
type refreshOutput struct {
	fingerprint [32]byte
	cm          *corev1.ConfigMap
}

type refreshReuse struct {
	mu      sync.Mutex
	outputs map[outputKey]refreshOutput
}

// WithRefreshReuse shares successful, identical output within one reconcile.
// Member reads and lifecycle checks are never skipped. Nothing survives into
// another reconcile, and failed renders/writes cannot acknowledge an input.
func WithRefreshReuse(ctx context.Context) context.Context {
	return context.WithValue(ctx, refreshReuseKey{}, &refreshReuse{outputs: make(map[outputKey]refreshOutput)})
}

func refreshFingerprint(req *plugins.HookRequest, scope Scope, annotation string, complete bool, pods []*corev1.Pod) [32]byte {
	type member struct {
		Name                                        string
		UID                                         types.UID
		Group, Role, Revision, Hash, IP, Annotation string
		Phase                                       corev1.PodPhase
		Annotated                                   bool
	}
	inputs := struct {
		Owner      types.UID
		Generation int64
		Scope      Scope
		Annotation string
		Complete   bool
		Members    []member
	}{Owner: req.ModelServing.UID, Generation: req.ModelServing.Generation, Scope: scope, Annotation: annotation, Complete: complete}
	inputs.Members = make([]member, 0, len(pods))
	for _, pod := range pods {
		value, annotated := pod.Annotations[annotation]
		inputs.Members = append(inputs.Members, member{Name: pod.Name, UID: pod.UID,
			Group: pod.Annotations[GroupInstance], Role: pod.Annotations[RoleInstance],
			Revision: utils.ObjectRevision(pod), Hash: utils.ObjectRoleTemplateHash(pod),
			IP: pod.Status.PodIP, Annotation: value, Annotated: annotated, Phase: pod.Status.Phase})
	}
	// The input contains only strings, integers, maps of strings and slices.
	data, _ := json.Marshal(inputs)
	return sha256.Sum256(data)
}

func (r *refreshReuse) matches(key outputKey, fingerprint [32]byte, cm *corev1.ConfigMap) bool {
	if r == nil || cm == nil {
		return false
	}
	r.mu.Lock()
	entry := r.outputs[key]
	previous := entry.cm
	r.mu.Unlock()
	return entry.fingerprint == fingerprint && previous != nil && previous.UID == cm.UID && previous.ResourceVersion == cm.ResourceVersion &&
		maps.Equal(previous.Data, cm.Data) && maps.Equal(previous.Annotations, cm.Annotations)
}

func (r *refreshReuse) remember(key outputKey, fingerprint [32]byte, cm *corev1.ConfigMap) {
	if r == nil || cm == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outputs[key] = refreshOutput{fingerprint: fingerprint, cm: cm.DeepCopy()}
}
