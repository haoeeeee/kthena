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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/plugins"
	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
)

// resolvePodHashCollision checks a rejected first CREATE against a live
// snapshot. A missing or retained occupant releases the receipt. A matching
// managed Pod must still pass the regular CREATE identity checks.
func (r *hashRound) resolvePodHashCollision(name string, q *hashReceipt, p *corev1.Pod) (bool, error) {
	// A retained or unrelated object may no longer match the list selector.
	if p == nil {
		if !r.guardRequest(false, nil) {
			return false, utils.ErrHashBatchFull
		}
		occupant, err := r.kubeClientSet.CoreV1().Pods(r.ms.Namespace).Get(r.ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			delete(r.state.inFlight, name)
			return true, nil
		}
		if err != nil {
			return false, err
		}
		p = occupant
		if metav1.IsControlledBy(p, r.ms) {
			r.state.refreshPods = true
			return false, fmt.Errorf("conflicting Pod outside the observed snapshot at %s", name)
		}
	}
	if metav1.GetControllerOfNoCopy(p) == nil && q.sameMember(p) && utils.ObjectRevision(p) == q.value {
		delete(r.state.inFlight, name)
		return true, nil
	}
	if !metav1.IsControlledBy(p, r.ms) || !q.observed(p) {
		q.recheck = r.now.Add(hashWatchFallback)
		return false, fmt.Errorf("pod-hash name %s occupied by unrelated Pod %s", name, p.UID)
	}
	return false, nil
}

// Only the disputed rank can reuse its original random name. The request
// is shared across ranks, so always clear the previous name first.
func (r *hashRound) preparePodHashRetry(req *plugins.HookRequest, ms *api.ModelServing, g *hashGroup, x *hashReplica, rank int, hash string) bool {
	req.RetryPodName = ""
	if q := r.retry; q != nil && q.kind == writeCreate && utils.PodHashEnabled(ms) {
		if q.gid != g.id || q.rid != x.id || q.role != x.role || q.rank != strconv.Itoa(rank) || q.value != x.revision || q.template != hash {
			return false
		}
		req.RetryPodName = q.name
	}
	return true
}
