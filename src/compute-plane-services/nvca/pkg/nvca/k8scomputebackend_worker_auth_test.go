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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sinformers "k8s.io/client-go/informers"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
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
	ms := &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "ms-1", UID: k8stypes.UID("ms-uid")},
		Spec:       v1alpha1.MiniServiceSpec{Namespace: ns},
	}
	workerContainer := corev1.Container{
		Name: common.UtilsContainerName,
		Env:  []corev1.EnvVar{{Name: k8sutil.InstanceIDEnvKey, Value: "inst-1"}},
	}
	utilsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: common.UtilsPodName, Namespace: ns, UID: k8stypes.UID("pod-uid"),
			Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: miniservice.WorkerServiceAccountName,
			Containers:         []corev1.Container{workerContainer},
		},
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

	t.Run("HA: a chart Pod named utils does not hide the replicas", func(t *testing.T) {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		// The second chart Pod imitates the infra worker container but has no infra annotation, which a chart
		// cannot set.
		for _, containers := range [][]corev1.Container{
			{{Name: "app"}},
			{{Name: common.UtilsPodName, Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "chart"}}}},
		} {
			chartPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: common.UtilsPodName, Namespace: ns, UID: "chart-uid"},
				Spec:       corev1.PodSpec{Containers: containers},
			}
			kc := newWorkerAuthBackend(t, ctx, workerSA, utilsDep, utilsRS, serving, chartPod)

			auth := kc.miniServiceWorkerAuth(ctx, ms)
			require.NotNil(t, auth, "chart Pod containers %s", containers[0].Name)
			assert.Equal(t, []nvcatypes.WorkerIdentifier{{Name: "utils-7d9f8-aaaaa", UID: "uid-a"}}, auth.WorkerIdentifiers)
		}
	})

	// apiCalls returns the API calls miniServiceWorkerAuth made, without the informer's own list and watch.
	apiCalls := func(t *testing.T, objs ...runtime.Object) []string {
		ctx, cancel := context.WithCancel(newTestContext())
		t.Cleanup(cancel)
		kc := newWorkerAuthBackend(t, ctx, objs...)
		cs := kc.clients.K8s.(*fakek8sclient.Clientset)
		cs.ClearActions()
		kc.miniServiceWorkerAuth(ctx, ms)
		var calls []string
		for _, a := range cs.Actions() {
			// The pod informer may still be starting its watch; miniServiceWorkerAuth reads pods only through the
			// lister, so pod list and watch calls are the informer's.
			if a.GetResource().Resource == "pods" && (a.GetVerb() == "list" || a.GetVerb() == "watch") {
				continue
			}
			calls = append(calls, a.GetVerb()+" "+a.GetResource().Resource)
		}
		return calls
	}
	defaultSA := func(p *corev1.Pod) *corev1.Pod {
		p = p.DeepCopy()
		p.Spec.ServiceAccountName = "default"
		return p
	}

	t.Run("API calls: none with worker identity off, bare pod or HA replicas", func(t *testing.T) {
		assert.Empty(t, apiCalls(t, defaultSA(utilsPod)))
		assert.Empty(t, apiCalls(t, utilsDep, utilsRS, defaultSA(serving), defaultSA(initializing)))
	})

	t.Run("API calls: none for an instance with no utils pod yet", func(t *testing.T) {
		assert.Empty(t, apiCalls(t, workerSA))
	})

	t.Run("API calls: a non-HA instance reads only the worker SA", func(t *testing.T) {
		assert.Equal(t, []string{"get serviceaccounts"}, apiCalls(t, workerSA, utilsPod))
	})

	t.Run("API calls: an HA instance reads the Deployment and ReplicaSets once", func(t *testing.T) {
		assert.Equal(t, []string{"get deployments", "list replicasets", "get serviceaccounts"},
			apiCalls(t, workerSA, utilsDep, utilsRS, serving))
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
		Spec: corev1.PodSpec{
			ServiceAccountName: miniservice.WorkerServiceAccountName,
			Containers: []corev1.Container{{
				Name: common.UtilsContainerName,
				Env:  []corev1.EnvVar{{Name: k8sutil.InstanceIDEnvKey, Value: "inst-1"}},
			}},
		},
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
