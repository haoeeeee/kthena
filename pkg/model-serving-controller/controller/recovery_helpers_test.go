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
	"fmt"
	kubetesting "k8s.io/client-go/testing"

	"testing"

	"github.com/stretchr/testify/require"
	kthenafake "github.com/volcano-sh/kthena/client-go/clientset/versioned/fake"

	workloadv1alpha1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"

	"github.com/volcano-sh/kthena/pkg/model-serving-controller/utils"
	corev1 "k8s.io/api/core/v1"
	apiextfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	volcanofake "volcano.sh/apis/pkg/client/clientset/versioned/fake"
)

func recoveryFixture(policy workloadv1alpha1.RecoveryPolicy, workers int32) (*workloadv1alpha1.ModelServing, []*corev1.Pod) {
	ms := &workloadv1alpha1.ModelServing{ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "default", UID: "ms-uid"}, Spec: workloadv1alpha1.ModelServingSpec{
		Replicas: ptr.To[int32](1), RecoveryPolicy: policy, Template: workloadv1alpha1.ServingGroup{RestartGracePeriodSeconds: ptr.To[int64](0), Roles: []workloadv1alpha1.Role{{Name: "prefill", Replicas: ptr.To[int32](1), WorkerReplicas: workers}}},
	}}
	if workers > 0 {
		ms.Spec.Template.Roles[0].WorkerTemplate = &workloadv1alpha1.PodTemplateSpec{}
	}
	var pods []*corev1.Pod
	for i := 0; i <= int(workers); i++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: utils.GeneratePodName("ms-0", "prefill-0", i), Namespace: ms.Namespace, UID: types.UID(fmt.Sprintf("pod-%d", i)), ResourceVersion: "1",
			Labels:          map[string]string{workloadv1alpha1.ModelServingNameLabelKey: ms.Name, workloadv1alpha1.GroupNameLabelKey: "ms-0", workloadv1alpha1.RoleLabelKey: "prefill", workloadv1alpha1.RoleIDKey: "prefill-0", workloadv1alpha1.RevisionLabelKey: utils.ModelServingRevision(ms), workloadv1alpha1.RoleTemplateHashLabelKey: utils.CalRoleTemplateHash(ms.Spec.Template.Roles[0])},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ms, workloadv1alpha1.SchemeGroupVersion.WithKind("ModelServing"))}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
		pods = append(pods, pod)
	}
	return ms, pods
}

func recoveryController(t *testing.T, ms *workloadv1alpha1.ModelServing, pods ...*corev1.Pod) (*ModelServingController, *kubefake.Clientset) {
	t.Helper()
	objects := make([]runtime.Object, 0, len(pods))
	for _, pod := range pods {
		objects = append(objects, pod.DeepCopy())
	}
	kube := kubefake.NewSimpleClientset(objects...)
	c, err := NewModelServingController(kube, kthenafake.NewSimpleClientset(ms.DeepCopy()), volcanofake.NewSimpleClientset(), apiextfake.NewSimpleClientset())
	require.NoError(t, err)
	c.recorder = record.NewFakeRecorder(1000)
	_, err = utils.CreateControllerRevision(context.Background(), kube, ms, utils.ModelServingRevision(ms), ms.Spec.Template.Roles)
	require.NoError(t, err)
	require.NoError(t, c.modelServingsInformer.GetIndexer().Add(ms.DeepCopy()))
	for _, pod := range pods {
		require.NoError(t, c.podsInformer.GetIndexer().Add(pod.DeepCopy()))
		c.syncPodObservation(pod)
	}
	c.initialSync.Store(true)
	t.Cleanup(c.workqueue.ShutDown)
	return c, kube
}

// A failure/Ready transition is an API state change before its informer event.
func updateRecoveryPod(t *testing.T, c *ModelServingController, pod *corev1.Pod) {
	t.Helper()
	_, err := c.kubeClientSet.CoreV1().Pods(pod.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, c.podsInformer.GetIndexer().Update(pod))
}
func recoveryDeletedPods(kube *kubefake.Clientset) []string {
	var names []string
	for _, a := range kube.Actions() {
		if a.Matches("delete", "pods") {
			names = append(names, a.(kubetesting.DeleteAction).GetName())
		} else if a.Matches("delete-collection", "pods") {
			names = append(names, "collection:"+a.(kubetesting.DeleteCollectionAction).GetListRestrictions().Labels.String())
		}
	}
	return names
}

func TestRecoveryFailedPodCreationDoesNotBypassPolicy(t *testing.T) {
	for _, tc := range []struct {
		policy workloadv1alpha1.RecoveryPolicy
		grace  int64
	}{
		{workloadv1alpha1.NoneRestartPolicy, 30},
		{workloadv1alpha1.RoleRecreate, -1},
		{workloadv1alpha1.ServingGroupRecreate, -1},
		{workloadv1alpha1.RoleRecreate, 30},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.policy, tc.grace), func(t *testing.T) {
			ms, pods := recoveryFixture(tc.policy, 0)
			ms.Spec.Template.RestartGracePeriodSeconds = ptr.To(tc.grace)
			pods[0].Status.Phase = corev1.PodFailed
			pods[0].Status.Conditions[0].Status = corev1.ConditionFalse
			c, kube := recoveryController(t, ms, pods...)
			desired := pods[0].DeepCopy()
			desired.Status = corev1.PodStatus{}
			require.NoError(t, c.createPod(context.Background(), ms, "ms-0", "prefill", "prefill-0", &ms.Spec.Template.Roles[0], desired, true, nil, "entry"))
			for _, action := range kube.Actions() {
				require.False(t, action.Matches("delete", "pods"), "creation must not bypass failure recovery")
			}
		})
	}
}
