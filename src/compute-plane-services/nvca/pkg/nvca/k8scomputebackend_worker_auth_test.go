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

package nvca

import (
	"context"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sinformers "k8s.io/client-go/informers"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/miniservice"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func newWorkerAuthBackend(t *testing.T, ctx context.Context, objs ...runtime.Object) K8sComputeBackend {
	k8sClient := &kubeclients.KubeClients{K8s: fakek8sclient.NewSimpleClientset(objs...)}
	f := k8sinformers.NewSharedInformerFactoryWithOptions(k8sClient.K8s, 0)
	pi := f.Core().V1().Pods()
	pinf := pi.Informer()
	f.Start(ctx.Done())
	require.True(t, cache.WaitForCacheSync(ctx.Done(), pinf.HasSynced))
	return K8sComputeBackend{
		clients: k8sClient,
		bk8s:    &BackendK8sCache{podLister: pi.Lister()},
	}
}

func TestMiniServiceWorkerAuth(t *testing.T) {
	const ns = "sr-req-1"
	workerSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: miniservice.WorkerServiceAccountName, Namespace: ns, UID: k8stypes.UID("sa-uid"),
	}}
	ms := &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "ms-1", UID: k8stypes.UID("ms-uid")},
		Spec:       v1alpha1.MiniServiceSpec{Namespace: ns},
	}
	utilsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: common.UtilsPodName, Namespace: ns, UID: k8stypes.UID("pod-uid"),
			Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
		},
		Spec: corev1.PodSpec{ServiceAccountName: miniservice.WorkerServiceAccountName},
	}

	t.Run("registers the NVCA utils pod", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, workerSA, utilsPod)

		auth := kc.miniServiceWorkerAuth(ctx, ms)
		require.NotNil(t, auth)
		assert.Equal(t, &nvcatypes.WorkerAuth{
			Sub:               "system:serviceaccount:sr-req-1:nvcf-worker",
			Namespace:         ns,
			SAuid:             "sa-uid",
			WorkerIdentifiers: []nvcatypes.WorkerIdentifier{{Name: common.UtilsPodName, UID: "pod-uid"}},
		}, auth)
	})

	t.Run("nil when the utils pod runs as the default SA (feature disabled)", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		legacyPod := utilsPod.DeepCopy()
		legacyPod.Spec.ServiceAccountName = "default"
		kc := newWorkerAuthBackend(t, ctx, workerSA, legacyPod)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
		for _, a := range kc.clients.K8s.(*fakek8sclient.Clientset).Actions() {
			assert.NotEqual(t, "serviceaccounts", a.GetResource().Resource,
				"a disabled feature does not look up the worker ServiceAccount: %s", a.GetVerb())
		}
	})

	t.Run("nil when the utils pod does not exist yet", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, workerSA)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
	})

	t.Run("nil when the worker SA is missing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, utilsPod)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
	})

	t.Run("nil when the utils pod lacks the NVCA infra annotation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		unowned := utilsPod.DeepCopy()
		unowned.Annotations = nil
		kc := newWorkerAuthBackend(t, ctx, workerSA, unowned)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
	})

	controller := func(kind, name string, uid k8stypes.UID) []metav1.OwnerReference {
		yes := true
		apiVersion := "apps/v1"
		if kind == "MiniService" {
			apiVersion = "nvca.nvcf.nvidia.io/v1alpha1"
		}
		return []metav1.OwnerReference{{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid, Controller: &yes}}
	}
	utilsDep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: "utils", Namespace: ns, UID: "dep-uid", OwnerReferences: controller("MiniService", ms.Name, ms.UID),
	}}
	utilsRS := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "utils-7d9f8", Namespace: ns, UID: "rs-uid", OwnerReferences: controller("Deployment", "utils", "dep-uid"),
	}}
	replica := func(name string, uid k8stypes.UID, phase corev1.PodPhase, owners []metav1.OwnerReference) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: ns, UID: uid, OwnerReferences: owners,
				Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
			},
			Spec:   corev1.PodSpec{ServiceAccountName: miniservice.WorkerServiceAccountName},
			Status: corev1.PodStatus{Phase: phase},
		}
	}
	rsOwned := controller("ReplicaSet", "utils-7d9f8", "rs-uid")
	serving := replica("utils-7d9f8-aaaaa", "uid-a", corev1.PodRunning, rsOwned)
	initializing := replica("utils-7d9f8-bbbbb", "uid-b", corev1.PodPending, rsOwned)
	finished := replica("utils-7d9f8-ccccc", "uid-c", corev1.PodFailed, rsOwned)
	forged := replica("utils-7d9f8-zzzzz", "uid-z", corev1.PodRunning, controller("ReplicaSet", "utils-7d9f8", "other-rs"))

	t.Run("HA: registers every live replica by owner UID, including one still initializing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, workerSA, utilsDep, utilsRS, serving, initializing, finished, forged)

		auth := kc.miniServiceWorkerAuth(ctx, ms)
		require.NotNil(t, auth)
		assert.Equal(t, "sa-uid", auth.SAuid)
		assert.ElementsMatch(t, []nvcatypes.WorkerIdentifier{
			{Name: "utils-7d9f8-aaaaa", UID: "uid-a"},
			{Name: "utils-7d9f8-bbbbb", UID: "uid-b"},
		}, auth.WorkerIdentifiers, "the finished replica and the pod of another ReplicaSet are not registered")
	})

	t.Run("HA: nothing registered without a utils Deployment", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, workerSA, utilsRS, serving)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
	})

	t.Run("HA: a utils Deployment the MiniService does not own registers nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		chartDep := utilsDep.DeepCopy()
		chartDep.OwnerReferences = nil
		kc := newWorkerAuthBackend(t, ctx, workerSA, chartDep, utilsRS, serving)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ms))
	})
}
