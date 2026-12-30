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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

func (r *hashRound) checkDetachedCreate(q *hashReceipt, p *corev1.Pod) bool {
	return q.kind == writeCreate && q.uid != "" && (p == nil || !metav1.IsControlledBy(p, r.ms))
}

// A Pod can be detached before the first Add reaches the informer.
// Retire its pending birth as well as its receipt, otherwise planBirth
// could reuse the detached identity even after a successful CREATE.
// Return the live Pod for normal receipt checks if the lookup found a
// different identity or an owned Pod outside the original selector.
func (r *hashRound) resolveDetachedCreate(name string, q *hashReceipt, p *corev1.Pod) (*corev1.Pod, bool, error) {
	if p == nil && r.state.pending[q.rid] != nil {
		if !r.guardRequest(false, nil) {
			return nil, false, utils.ErrHashBatchFull
		}
		found, err := r.kubeClientSet.CoreV1().Pods(r.ms.Namespace).Get(r.ctx, name, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, false, err
		}
		if err == nil {
			p = found
		}
	}
	if p != nil && p.UID == q.uid && q.sameMember(p) {
		if _, detached := utils.DetachedHashRank(r.ms, p); detached {
			delete(r.state.inFlight, name)
			delete(r.state.pending, q.rid)
			return p, true, nil
		}
	}
	return p, false, nil
}
