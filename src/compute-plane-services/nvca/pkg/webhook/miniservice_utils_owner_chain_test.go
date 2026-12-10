/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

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

package webhook

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"

	cmnnvcastorage "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/storage"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

const (
	appsAPIVersion        = "apps/v1"
	miniServiceAPIVersion = "nvca.nvcf.nvidia.io/v1alpha1"
)

func ownerCtrl(apiVersion, kind, name, uid string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: types.UID(uid),
		Controller: ptr.To(true)}
}

// utilsChain returns a genuine owner chain: MiniService, Deployment utils, ReplicaSet utils-h1.
func utilsChain() (*appsv1.Deployment, *appsv1.ReplicaSet) {
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "utils", Namespace: testNamespace, UID: "dep-uid",
		OwnerReferences: []metav1.OwnerReference{ownerCtrl(miniServiceAPIVersion, "MiniService", "ms1", "ms-uid")}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: testNamespace, UID: "rs-uid",
		OwnerReferences: []metav1.OwnerReference{ownerCtrl(appsAPIVersion, "Deployment", "utils", "dep-uid")}}}
	return dep, rs
}

func replicaPod(labeled bool, owner metav1.OwnerReference) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "utils-h1-", Namespace: testNamespace,
		OwnerReferences: []metav1.OwnerReference{owner}}}
	if labeled {
		p.Labels = replicaLabels()
		p.Annotations = map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"}
	}
	return p
}

// replicaLabels are the utils Deployment selector labels NVCA puts on every replica.
func replicaLabels() map[string]string {
	return map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils, nvcatypes.MiniserviceNameLabel: "ms1"}
}

func ownerChainWebhook(objs ...runtime.Object) *miniserviceMutatingWebhook {
	return &miniserviceMutatingWebhook{utilsOwners: kubeUtilsOwnerLookup{k8sfake.NewSimpleClientset(objs...)}}
}

func TestIsUtilsPodByOwnerChain(t *testing.T) {
	ctx := context.Background()
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Namespace: testNamespace}}
	dep, rs := utilsChain()
	rsOwner := ownerCtrl(appsAPIVersion, "ReplicaSet", "utils-h1", "rs-uid")
	podOwnedBy := func(apiVersion, kind, uid string) *corev1.Pod {
		return replicaPod(true, ownerCtrl(apiVersion, kind, "utils-h1", uid))
	}
	podOwnedByRS := func(rsName string) *corev1.Pod {
		return replicaPod(true, ownerCtrl(appsAPIVersion, "ReplicaSet", rsName, "rs-uid"))
	}

	t.Run("bare pod named utils", func(t *testing.T) {
		bare := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils"}}
		ok, resp := (&miniserviceMutatingWebhook{}).isUtilsPod(ctx, req, bare)
		assert.True(t, ok)
		assert.Nil(t, resp)
	})
	t.Run("replica of the utils Deployment", func(t *testing.T) {
		ok, resp := ownerChainWebhook(dep, rs).isUtilsPod(ctx, req, replicaPod(true, rsOwner))
		assert.True(t, ok)
		assert.Nil(t, resp)
	})

	otherDep := dep.DeepCopy()
	otherDep.OwnerReferences = []metav1.OwnerReference{ownerCtrl(appsAPIVersion, "Something", "x", "x-uid")}
	otherRS := rs.DeepCopy()
	otherRS.OwnerReferences = []metav1.OwnerReference{ownerCtrl(appsAPIVersion, "Deployment", "model", "dep-uid")}
	foreignMSDep := dep.DeepCopy()
	foreignMSDep.OwnerReferences = []metav1.OwnerReference{
		ownerCtrl("example.com/v1alpha1", "MiniService", "ms1", "ms-uid")}
	noGroupMSDep := dep.DeepCopy()
	noGroupMSDep.OwnerReferences = []metav1.OwnerReference{ownerCtrl("v1alpha1", "MiniService", "ms1", "ms-uid")}
	otherUIDDep := dep.DeepCopy()
	otherUIDDep.UID = "other-dep-uid"
	foreignDepRefRS := rs.DeepCopy()
	foreignDepRefRS.OwnerReferences = []metav1.OwnerReference{
		ownerCtrl("example.com/v1", "Deployment", "utils", "dep-uid")}
	chain := []runtime.Object{dep, rs}
	for name, tc := range map[string]struct {
		pod  *corev1.Pod
		objs []runtime.Object
	}{
		"no role label":                       {replicaPod(false, rsOwner), []runtime.Object{dep, rs}},
		"controller is not a ReplicaSet":      {podOwnedBy(appsAPIVersion, "StatefulSet", "rs-uid"), chain},
		"ReplicaSet not found":                {replicaPod(true, rsOwner), []runtime.Object{dep}},
		"ReplicaSet UID differs":              {podOwnedBy(appsAPIVersion, "ReplicaSet", "other"), chain},
		"ReplicaSet not owned by utils":       {replicaPod(true, rsOwner), []runtime.Object{dep, otherRS}},
		"Deployment not owned by MiniService": {replicaPod(true, rsOwner), []runtime.Object{otherDep, rs}},
		"Deployment not found":                {replicaPod(true, rsOwner), []runtime.Object{rs}},
		"MiniService of a foreign group":      {replicaPod(true, rsOwner), []runtime.Object{foreignMSDep, rs}},
		"MiniService of the core group":       {replicaPod(true, rsOwner), []runtime.Object{noGroupMSDep, rs}},
		"Deployment UID differs":              {replicaPod(true, rsOwner), []runtime.Object{otherUIDDep, rs}},
		"ReplicaSet ref not in apps":          {podOwnedBy("example.com/v1", "ReplicaSet", "rs-uid"), chain},
		"Deployment ref not in apps":          {replicaPod(true, rsOwner), []runtime.Object{dep, foreignDepRefRS}},
	} {
		t.Run(name, func(t *testing.T) {
			ok, resp := ownerChainWebhook(tc.objs...).isUtilsPod(ctx, req, tc.pod)
			assert.False(t, ok)
			assert.Nil(t, resp)
		})
	}

	t.Run("no lookup keeps the bare pod rule only", func(t *testing.T) {
		ok, resp := (&miniserviceMutatingWebhook{}).isUtilsPod(ctx, req, replicaPod(true, rsOwner))
		assert.False(t, ok)
		assert.Nil(t, resp)
	})

	t.Run("a pod that cannot be a utils replica is not looked up", func(t *testing.T) {
		noNameLabel := replicaPod(true, rsOwner)
		delete(noNameLabel.Labels, nvcatypes.MiniserviceNameLabel)
		chartPod := replicaPod(true, rsOwner)
		chartPod.Annotations = nil
		for name, pod := range map[string]*corev1.Pod{
			"ReplicaSet of another Deployment":                                    podOwnedByRS("model-h1"),
			"ReplicaSet named utils":                                              podOwnedByRS("utils"),
			"no MiniService name label":                                           noNameLabel,
			"chart pod of a Deployment named utils, without the infra annotation": chartPod,
		} {
			t.Run(name, func(t *testing.T) {
				client := k8sfake.NewSimpleClientset(dep, rs)
				lookups := 0
				client.PrependReactor("get", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
					lookups++
					return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
				})
				w := &miniserviceMutatingWebhook{utilsOwners: kubeUtilsOwnerLookup{client}}
				ok, resp := w.isUtilsPod(ctx, req, pod)
				assert.False(t, ok)
				assert.Nil(t, resp, "an ordinary chart pod is never refused")
				assert.Zero(t, lookups)
			})
		}
	})

	for _, resource := range []string{"replicasets", "deployments"} {
		t.Run("a failed "+resource+" lookup refuses so the request is retried", func(t *testing.T) {
			client := k8sfake.NewSimpleClientset(dep, rs)
			client.PrependReactor("get", resource, func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
			})
			w := &miniserviceMutatingWebhook{utilsOwners: kubeUtilsOwnerLookup{client}}
			logger, hook := logtest.NewNullLogger()
			ok, resp := w.isUtilsPod(core.WithLogger(ctx, logrus.NewEntry(logger)), req, replicaPod(true, rsOwner))
			assert.False(t, ok)
			require.NotNil(t, resp)
			assert.False(t, resp.Allowed)
			assert.EqualValues(t, http.StatusServiceUnavailable, resp.Result.Code)
			assert.Equal(t, metav1.StatusReasonServiceUnavailable, resp.Result.Reason)
			entry := hook.LastEntry()
			require.NotNil(t, entry, "the refusal is logged")
			assert.Equal(t, "utils-h1-", entry.Data["pod"], "a pod being created is named by its generateName")
			assert.Equal(t, "ms1", entry.Data["miniservice"])
		})
	}
}

// handleReplicaPod admits a labeled replica pod that requests the shared storage volumes.
func handleReplicaPod(t *testing.T, client *k8sfake.Clientset) (admission.Response, []byte) {
	t.Helper()
	return handleReplicaPodOp(t, client, admissionv1.Create)
}

func handleReplicaPodOp(t *testing.T, client *k8sfake.Clientset, op admissionv1.Operation) (admission.Response, []byte) {
	t.Helper()
	handler, err := newMiniserviceMutatingWebhook(t.Context(), client)
	require.NoError(t, err)
	pod := replicaPod(true, ownerCtrl(appsAPIVersion, "ReplicaSet", "utils-h1", "rs-uid"))
	pod.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	pod.Annotations = map[string]string{
		cmnnvcastorage.HelmWebhookSharedStorageKNSReadWritePVCNameAnnotationKey: "kns-pvc-rw",
		nvcatypes.InfraObjectAnnotationKey:                                      "true",
	}
	pod.Spec.Containers = []corev1.Container{{Name: "utils", Image: "app:latest"}}
	raw, err := json.Marshal(pod)
	require.NoError(t, err)
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: testNamespace, Operation: op,
		Kind:   metav1.GroupVersionKind{Version: "v1", Kind: "Pod"},
		Object: runtime.RawExtension{Raw: raw},
	}}
	return handler.(*miniserviceMutatingWebhook).Handle(core.WithDefaultLogger(context.Background()), req), raw
}

func TestMiniserviceOperatorWebhook_UtilsReplicaPod(t *testing.T) {
	t.Run("a replica of the utils Deployment gets the utils treatment", func(t *testing.T) {
		dep, rs := utilsChain()
		resp, raw := handleReplicaPod(t, k8sfake.NewSimpleClientset(testConfigMap(t, testNamespace), dep, rs))
		require.True(t, resp.Allowed, "expected Allowed, got: %v", resp.Result)

		var got corev1.Pod
		require.NoError(t, json.Unmarshal(applyPatches(t, raw, resp.Patches), &got))
		assert.Equal(t, replicaLabels(), got.Labels,
			"chart pod metadata must not be injected into a utils replica")
		assert.Empty(t, got.Spec.Containers[0].Env)
		assert.Equal(t, []string{"kns-data"}, volumeNames(got.Spec.Volumes))
	})

	t.Run("a transient owner lookup failure refuses the replica so it is retried", func(t *testing.T) {
		dep, rs := utilsChain()
		client := k8sfake.NewSimpleClientset(testConfigMap(t, testNamespace), dep, rs)
		client.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
		})
		resp, _ := handleReplicaPod(t, client)
		assert.False(t, resp.Allowed)
		require.NotNil(t, resp.Result)
		assert.EqualValues(t, http.StatusServiceUnavailable, resp.Result.Code)
		assert.Empty(t, resp.Patches)
	})

	t.Run("a failed owner lookup admits an update unchanged", func(t *testing.T) {
		for _, resource := range []string{"replicasets", "deployments"} {
			t.Run(resource, func(t *testing.T) {
				dep, rs := utilsChain()
				client := k8sfake.NewSimpleClientset(testConfigMap(t, testNamespace), dep, rs)
				lookups := 0
				client.PrependReactor("get", resource, func(k8stesting.Action) (bool, runtime.Object, error) {
					lookups++
					return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
				})
				resp, _ := handleReplicaPodOp(t, client, admissionv1.Update)
				assert.Equal(t, 1, lookups, "the failing lookup ran")
				assert.True(t, resp.Allowed, "an update is not refused, got: %v", resp.Result)
				assert.Empty(t, resp.Patches, "the update is admitted unchanged")
			})
		}
	})
}
