/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package mscontroller

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice/chartcache"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
)

// A function's utils pod runs the worker that sends requests to the chart, so
// cleanup stops it first and removes the chart only once the pod is gone, or
// utilsPodStopSlack after the pod's deletion deadline.
func TestDoCleanup_FunctionStopsUtilsPodBeforeChart(t *testing.T) {
	const namespace = "ms-cleanup-ns"
	utilsPodKey := client.ObjectKey{Namespace: namespace, Name: common.UtilsPodName}
	chartKey := client.ObjectKey{Namespace: namespace, Name: "inference"}
	start := time.Now()

	setup := func(t *testing.T, mutateUtilsPod func(*corev1.Pod)) (*Reconciler, *v1alpha1.MiniService) {
		t.Helper()

		// The finalizer keeps the deleted pod, as the kubelet does while the worker drains.
		utilsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: common.UtilsPodName, Namespace: namespace,
				Finalizers: []string{"test.nvcf.nvidia.io/draining"},
			},
			Spec: corev1.PodSpec{TerminationGracePeriodSeconds: ptr.To[int64](120)},
		}
		if mutateUtilsPod != nil {
			mutateUtilsPod(utilsPod)
		}
		chart := &appsv1.Deployment{
			TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
			ObjectMeta: metav1.ObjectMeta{Name: chartKey.Name, Namespace: namespace},
		}
		c, _ := newFakeClient(mgrScheme, utilsPod, chart.DeepCopy(),
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
		r := &Reconciler{
			Client:     c,
			Decoder:    serializer.NewCodecFactory(mgrScheme).UniversalDeserializer(),
			chartCache: chartcache.New(t.TempDir()),
			now:        func() time.Time { return start },
		}
		ms := &v1alpha1.MiniService{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "ms-cleanup",
				Finalizers:        []string{finalizer},
				DeletionTimestamp: &metav1.Time{Time: start},
			},
			Spec: v1alpha1.MiniServiceSpec{Namespace: namespace, ICMSRequestName: "icms-request"},
		}
		ctx := newTestContext()
		require.NoError(t, r.chartCache.Start(ctx))
		rendered, err := json.Marshal([]any{chart})
		require.NoError(t, err)
		require.NoError(t, r.saveRenderedData(ctx, ms, rendered))
		return r, ms
	}

	chartRemoved := func(t *testing.T, r *Reconciler) bool {
		t.Helper()

		err := r.Client.Get(newTestContext(), chartKey, &appsv1.Deployment{})
		if apierrors.IsNotFound(err) {
			return true
		}
		require.NoError(t, err)
		return false
	}

	t.Run("chart waits until the utils pod is gone", func(t *testing.T) {
		r, ms := setup(t, nil)
		ctx := newTestContext()

		res, err := r.doCleanup(ctx, ms)
		require.NoError(t, err)
		assert.Equal(t, 120*time.Second+utilsPodStopSlack, res.RequeueAfter)
		utilsPod := &corev1.Pod{}
		require.NoError(t, r.Client.Get(ctx, utilsPodKey, utilsPod))
		assert.NotNil(t, utilsPod.DeletionTimestamp, "the utils pod must be stopping")
		assert.False(t, chartRemoved(t, r), "the chart must serve while the worker drains")

		res, err = r.doCleanup(ctx, ms)
		require.NoError(t, err)
		assert.Positive(t, res.RequeueAfter)
		assert.False(t, chartRemoved(t, r), "the chart must serve while the worker drains")

		utilsPod.Finalizers = nil
		require.NoError(t, r.Client.Update(ctx, utilsPod))
		_, err = r.doCleanup(ctx, ms)
		require.NoError(t, err)
		assert.True(t, chartRemoved(t, r))
		assert.NotContains(t, ms.Finalizers, finalizer)
	})

	// Once every container has exited, the kubelet deletes the pod again with a
	// zero grace period, which moves its deletion timestamp back to the request.
	t.Run("the kubelet's zero-grace delete ends the wait", func(t *testing.T) {
		r, ms := setup(t, func(p *corev1.Pod) {
			p.DeletionTimestamp = &metav1.Time{Time: start}
			p.DeletionGracePeriodSeconds = ptr.To[int64](0)
		})

		_, err := r.doCleanup(newTestContext(), ms)
		require.NoError(t, err)
		assert.True(t, chartRemoved(t, r), "the chart must not wait once the worker has exited")
	})

	t.Run("a utils pod past its deadline does not hold the chart", func(t *testing.T) {
		r, ms := setup(t, nil)
		ctx := newTestContext()

		_, err := r.doCleanup(ctx, ms)
		require.NoError(t, err)
		utilsPod := &corev1.Pod{}
		require.NoError(t, r.Client.Get(ctx, utilsPodKey, utilsPod))
		require.NotNil(t, utilsPod.DeletionTimestamp)
		deadline := utilsPod.DeletionTimestamp.Add(utilsPodStopSlack)

		r.now = func() time.Time { return deadline.Add(-time.Second) }
		_, err = r.doCleanup(ctx, ms)
		require.NoError(t, err)
		assert.False(t, chartRemoved(t, r), "the chart must wait until the deadline")

		r.now = func() time.Time { return deadline }
		_, err = r.doCleanup(ctx, ms)
		require.NoError(t, err)
		assert.True(t, chartRemoved(t, r), "a pod stuck past its deadline must not block cleanup")
		assert.NotContains(t, ms.Finalizers, finalizer)
	})
}
