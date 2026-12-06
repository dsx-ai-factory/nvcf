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
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func ownerCtrl(kind, name, uid string) metav1.OwnerReference {
	return metav1.OwnerReference{Kind: kind, Name: name, UID: types.UID(uid), Controller: ptr.To(true)}
}

// utilsChain returns a genuine owner chain: MiniService, Deployment utils, ReplicaSet utils-h1.
func utilsChain() (*appsv1.Deployment, *appsv1.ReplicaSet) {
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "utils", Namespace: testNamespace, UID: "dep-uid",
		OwnerReferences: []metav1.OwnerReference{ownerCtrl("MiniService", "ms1", "ms-uid")}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: testNamespace, UID: "rs-uid",
		OwnerReferences: []metav1.OwnerReference{ownerCtrl("Deployment", "utils", "dep-uid")}}}
	return dep, rs
}

func replicaPod(labeled bool, owner metav1.OwnerReference) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "utils-h1-", Namespace: testNamespace,
		OwnerReferences: []metav1.OwnerReference{owner}}}
	if labeled {
		p.Labels = map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils}
	}
	return p
}

func ownerChainWebhook(objs ...runtime.Object) *miniserviceMutatingWebhook {
	return &miniserviceMutatingWebhook{utilsOwners: kubeUtilsOwnerLookup{k8sfake.NewSimpleClientset(objs...)}}
}

func TestIsUtilsPodByOwnerChain(t *testing.T) {
	ctx := context.Background()
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Namespace: testNamespace}}
	dep, rs := utilsChain()
	rsOwner := ownerCtrl("ReplicaSet", "utils-h1", "rs-uid")

	t.Run("bare pod named utils", func(t *testing.T) {
		ok, resp := (&miniserviceMutatingWebhook{}).isUtilsPod(ctx, req, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils"}})
		assert.True(t, ok)
		assert.Nil(t, resp)
	})
	t.Run("replica of the utils Deployment", func(t *testing.T) {
		ok, resp := ownerChainWebhook(dep, rs).isUtilsPod(ctx, req, replicaPod(true, rsOwner))
		assert.True(t, ok)
		assert.Nil(t, resp)
	})

	otherDep := dep.DeepCopy()
	otherDep.OwnerReferences = []metav1.OwnerReference{ownerCtrl("Something", "x", "x-uid")}
	otherRS := rs.DeepCopy()
	otherRS.OwnerReferences = []metav1.OwnerReference{ownerCtrl("Deployment", "model", "dep-uid")}
	for name, tc := range map[string]struct {
		pod  *corev1.Pod
		objs []runtime.Object
	}{
		"no role label":                       {replicaPod(false, rsOwner), []runtime.Object{dep, rs}},
		"controller is not a ReplicaSet":      {replicaPod(true, ownerCtrl("StatefulSet", "utils-h1", "rs-uid")), []runtime.Object{dep, rs}},
		"ReplicaSet not found":                {replicaPod(true, rsOwner), []runtime.Object{dep}},
		"ReplicaSet UID differs":              {replicaPod(true, ownerCtrl("ReplicaSet", "utils-h1", "other")), []runtime.Object{dep, rs}},
		"ReplicaSet not owned by utils":       {replicaPod(true, rsOwner), []runtime.Object{dep, otherRS}},
		"Deployment not owned by MiniService": {replicaPod(true, rsOwner), []runtime.Object{otherDep, rs}},
		"Deployment not found":                {replicaPod(true, rsOwner), []runtime.Object{rs}},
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

	t.Run("a failed lookup refuses so the request is retried", func(t *testing.T) {
		client := k8sfake.NewSimpleClientset(dep, rs)
		client.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, assert.AnError
		})
		w := &miniserviceMutatingWebhook{utilsOwners: kubeUtilsOwnerLookup{client}}
		ok, resp := w.isUtilsPod(ctx, req, replicaPod(true, rsOwner))
		assert.False(t, ok)
		require.NotNil(t, resp)
		assert.False(t, resp.Allowed)
		assert.EqualValues(t, http.StatusServiceUnavailable, resp.Result.Code)
	})
}
