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

package mscontroller

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice/chartcache"
	nvcak8sutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/function"
)

const retainTestNamespace = "test-retain-ns"

// workerPod returns a utils pod started 2 hours ago whose worker container is named workerName.
// When notReadyFor is non-zero, the worker is running but has failed readiness for that long;
// otherwise it is ready.
func workerPod(workerName string, now time.Time, notReadyFor time.Duration) *corev1.Pod {
	ready := notReadyFor == 0
	readyStatus := corev1.ConditionTrue
	if !ready {
		readyStatus = corev1.ConditionFalse
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: common.UtilsPodName, Namespace: retainTestNamespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyAlways,
			Containers:    []corev1.Container{{Name: workerName}},
		},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &metav1.Time{Time: now.Add(-2 * time.Hour)},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: readyStatus},
				{
					Type:               corev1.PodReady,
					Status:             readyStatus,
					LastTransitionTime: metav1.Time{Time: now.Add(-notReadyFor)},
				},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  workerName,
				Ready: ready,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

func retainTestMiniService(phase v1alpha1.MiniServicePhase, flags map[string]bool, conds ...metav1.Condition) *v1alpha1.MiniService {
	return &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "retain-test-ms", UID: "retain-test-uid"},
		Spec: v1alpha1.MiniServiceSpec{
			Namespace:       retainTestNamespace,
			ICMSRequestName: "retain-test-icms",
			WorkloadConfig:  &v1alpha1.WorkloadConfig{FeatureFlags: flags},
		},
		Status: v1alpha1.MiniServiceStatus{Phase: phase, Conditions: conds},
	}
}

func doStatusWithPod(t *testing.T, ms *v1alpha1.MiniService, pod *corev1.Pod, now time.Time) (reconcile.Result, error) {
	t.Helper()
	ctx := newTestContext()
	icmsReq := &nvcav2beta1.ICMSRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "retain-test-icms", Namespace: "nvcf-backend"},
		Spec:       nvcav2beta1.ICMSRequestSpec{Action: common.RequestICMSInstances},
	}
	c, _ := newFakeClient(mgrScheme,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: retainTestNamespace}},
		pod,
	)
	cache := chartcache.New(t.TempDir())
	require.NoError(t, cache.Start(ctx))

	r := &Reconciler{
		ControllerOptions:     ControllerOptions{K8sTimeConfig: (&nvcak8sutil.TimeConfig{}).Complete()},
		Client:                c,
		Decoder:               serializer.NewCodecFactory(mgrScheme).UniversalDeserializer(),
		chartCache:            cache,
		newPermissionsChecker: newFakePermissionsChecker,
		now:                   func() time.Time { return now },
	}
	require.NoError(t, r.saveRenderedData(ctx, ms, []byte("[]")))
	return r.doStatus(ctx, ms, icmsReq)
}

var (
	sbwrOnly   = map[string]bool{featureflag.StatusByWorkerReadiness: true}
	sbwrRetain = map[string]bool{featureflag.StatusByWorkerReadiness: true, featureflag.RetainFailedInstances: true}
	retainOnly = map[string]bool{featureflag.RetainFailedInstances: true}

	readyOnce = metav1.Condition{
		Type:   v1alpha1.MiniServiceConditionWorkerReadyOnce,
		Status: metav1.ConditionTrue,
		Reason: "WorkerReady",
	}
)

func assertTerminal(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	assert.True(t, errors.Is(err, reconcile.TerminalError(nil)), "expected a terminal error")
}

func assertRetained(t *testing.T, ms *v1alpha1.MiniService, err error) {
	t.Helper()
	require.NoError(t, err)
	assert.Equal(t, v1alpha1.MiniServiceStarting, ms.Status.Phase)
	cond := meta.FindStatusCondition(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkersHealthy)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1alpha1.MiniServiceStatusReasonWorkerUnhealthyRetained, cond.Reason)
	assert.Contains(t, cond.Message, v1alpha1.MiniServiceStatusReasonDegradedWorker)
	assert.True(t, meta.IsStatusConditionTrue(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkerReadyOnce))
}

func TestDoStatusByWorkerReadiness_RetainFailedInstances(t *testing.T) {
	now := time.Now()
	degradedFor := 40 * time.Minute

	t.Run("degraded worker after running is retained", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceRunning, sbwrRetain)
		_, err := doStatusWithPod(t, ms, workerPod(common.UtilsContainerName, now, degradedFor), now)
		assertRetained(t, ms, err)
	})

	t.Run("degraded llm-worker after running is retained", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceRunning, sbwrRetain)
		_, err := doStatusWithPod(t, ms, workerPod(function.LLMWorkerContainerName, now, degradedFor), now)
		assertRetained(t, ms, err)
	})

	t.Run("retained instance stays retained after phase moves to Starting", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceRunning, sbwrRetain)
		pod := workerPod(common.UtilsContainerName, now, degradedFor)
		_, err := doStatusWithPod(t, ms, pod, now)
		assertRetained(t, ms, err)

		_, err = doStatusWithPod(t, ms, pod, now.Add(time.Minute))
		assertRetained(t, ms, err)
	})

	t.Run("worker that was never ready still fails", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceStarting, sbwrRetain)
		_, err := doStatusWithPod(t, ms, workerPod(common.UtilsContainerName, now, degradedFor), now)
		assertTerminal(t, err)
		assert.False(t, meta.IsStatusConditionTrue(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkerReadyOnce))
	})

	t.Run("without RetainFailedInstances a degraded worker fails", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceRunning, sbwrOnly)
		_, err := doStatusWithPod(t, ms, workerPod(common.UtilsContainerName, now, degradedFor), now)
		assertTerminal(t, err)
	})

	t.Run("without StatusByWorkerReadiness RetainFailedInstances has no effect", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceRunning, retainOnly)
		_, err := doStatusWithPod(t, ms, workerPod(common.UtilsContainerName, now, degradedFor), now)
		assertTerminal(t, err)
	})

	t.Run("pending timeout after running is retained", func(t *testing.T) {
		timeConfig := (&nvcak8sutil.TimeConfig{}).Complete()
		notReady := metav1.Condition{
			Type:               v1alpha1.MiniServiceConditionWorkersHealthy,
			Status:             metav1.ConditionFalse,
			Reason:             v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness,
			LastTransitionTime: metav1.NewTime(now.Add(-timeConfig.MaxRunningTimeout - time.Minute)),
		}
		// Not ready for less than the degradation timeout, so only the pending timeout applies.
		pod := workerPod(common.UtilsContainerName, now, time.Minute)

		ms := retainTestMiniService(v1alpha1.MiniServiceStarting, sbwrRetain, readyOnce, notReady)
		_, err := doStatusWithPod(t, ms, pod, now)
		require.NoError(t, err)

		ms = retainTestMiniService(v1alpha1.MiniServiceStarting, sbwrOnly, readyOnce, notReady)
		_, err = doStatusWithPod(t, ms, pod, now)
		assertTerminal(t, err)
		cond := meta.FindStatusCondition(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, cond)
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonPendingTimeout, cond.Reason)
	})

	t.Run("ready worker records WorkerReadyOnce and returns to Running", func(t *testing.T) {
		ms := retainTestMiniService(v1alpha1.MiniServiceStarting, sbwrRetain, readyOnce)
		_, err := doStatusWithPod(t, ms, workerPod(common.UtilsContainerName, now, 0), now)
		require.NoError(t, err)
		assert.Equal(t, v1alpha1.MiniServiceRunning, ms.Status.Phase)
		assert.True(t, meta.IsStatusConditionTrue(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkersHealthy))
		assert.True(t, meta.IsStatusConditionTrue(ms.Status.Conditions, v1alpha1.MiniServiceConditionWorkerReadyOnce))
	})
}
