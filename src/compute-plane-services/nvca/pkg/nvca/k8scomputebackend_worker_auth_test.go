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
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sinformers "k8s.io/client-go/informers"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	nvcav2beta1listers "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/client/listers/nvca/v2beta1"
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

		auth := kc.miniServiceWorkerAuth(ctx, ns)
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

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ns))
	})

	t.Run("nil when the utils pod does not exist yet", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, workerSA)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ns))
	})

	t.Run("nil when the worker SA is missing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, utilsPod)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ns))
	})

	t.Run("nil when the utils pod lacks the NVCA infra annotation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		unowned := utilsPod.DeepCopy()
		unowned.Annotations = nil
		kc := newWorkerAuthBackend(t, ctx, workerSA, unowned)

		assert.Nil(t, kc.miniServiceWorkerAuth(ctx, ns))
	})
}

func TestGetICMSRequestUpdatesForMiniServiceRequest_StorageFailureDropsWorkerAuth(t *testing.T) {
	const ns = "sr-req-1"
	ctx, cancel := context.WithCancel(newTestContext())
	t.Cleanup(cancel)

	workerSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: miniservice.WorkerServiceAccountName, Namespace: ns, UID: k8stypes.UID("sa-uid"),
	}}
	utilsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: common.UtilsPodName, Namespace: ns, UID: k8stypes.UID("pod-uid"),
			Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
		},
		Spec: corev1.PodSpec{ServiceAccountName: miniservice.WorkerServiceAccountName},
	}
	kc := newWorkerAuthBackend(t, ctx, workerSA, utilsPod)
	kc.clients.HelmV2 = makeMockKubeClients().HelmV2

	ms := &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "inst-1"},
		Spec:       v1alpha1.MiniServiceSpec{Namespace: ns},
	}
	require.NoError(t, kc.clients.HelmV2.Create(ctx, ms))
	ms.Status.Phase = v1alpha1.MiniServiceRunning
	require.NoError(t, kc.clients.HelmV2.Status().Update(ctx, ms))

	storageIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, storageIndexer.Add(&nvcav2beta1.StorageRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: ns},
		Spec:       nvcav2beta1.StorageRequestSpec{Type: nvcav2beta1.SharedStorageRequest},
		Status:     nvcav2beta1.StorageRequestStatus{Phase: nvcav2beta1.StorageFailed},
	}))
	kc.bk8s.storageRequestLister = nvcav2beta1listers.NewStorageRequestLister(storageIndexer)

	// The last report was Running and recent, so the heartbeat gate is closed and the storage check runs.
	now := metav1.NewTime(time.Now())
	st := nvcav2beta1.InstanceStatus{
		ID: "inst-1", LastReportedStatus: string(nvcatypes.ICMSInstanceRunning), LastReportedTimestamp: &now,
	}
	up, err := kc.GetICMSRequestUpdatesForMiniServiceRequest(ctx, &nvcav2beta1.ICMSRequest{}, st)
	require.NoError(t, err)
	assert.Equal(t, nvcatypes.ICMSInstanceTerminated, up.Payload.InstanceState)
	assert.Equal(t, nvcatypes.ICMSInstanceSharedStorageFailure, up.Payload.TerminationCause)
	assert.Nil(t, up.Payload.WorkerAuth)
}
