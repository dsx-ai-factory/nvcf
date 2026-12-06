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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice/chartcache"
	nvcak8sutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/nvca/nvsnap"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// readyUtilsPod is a utils pod whose worker container is running and ready, so doStatus would
// move the MiniService to Running.
func readyUtilsPod(ns string, started time.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              common.UtilsPodName,
			Namespace:         ns,
			CreationTimestamp: metav1.NewTime(started),
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: common.UtilsContainerName}},
		},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &metav1.Time{Time: started},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  common.UtilsContainerName,
				Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
					StartedAt: metav1.NewTime(started),
				}},
			}},
		},
	}
}

func TestDoStatus_NvSnapCaptureInProgressGate(t *testing.T) {
	const ns = "test-nvsnap-capture-ns"
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	maxAge := (&nvcak8sutil.TimeConfig{}).Complete().NvSnapCaptureInProgressMaxAge
	errNamespaceRead := errors.New("namespace read failed")

	byWorkerReadiness := &v1alpha1.WorkloadConfig{
		FeatureFlags: map[string]bool{featureflag.StatusByWorkerReadiness: true},
	}

	tests := []struct {
		name string
		// annotation is the capture-in-progress value; empty means no annotation.
		annotation      string
		phase           v1alpha1.MiniServicePhase
		namespaceGetErr bool
		flagOff         bool
		wantHeld        bool
	}{
		{name: "no annotation runs as today", phase: v1alpha1.MiniServiceStarting},
		{name: "no annotation from Installed runs as today", phase: v1alpha1.MiniServiceInstalled},
		{name: "fresh annotation holds Starting", annotation: now.Add(-5 * time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceStarting, wantHeld: true},
		{name: "fresh annotation holds Installed", annotation: now.Add(-time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceInstalled, wantHeld: true},
		{name: "stale annotation fails open", annotation: now.Add(-maxAge - time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceStarting},
		{name: "malformed annotation fails open", annotation: "not-a-time", phase: v1alpha1.MiniServiceStarting},
		{name: "running instance is never reverted", annotation: now.Add(-time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceRunning},
		{name: "namespace read error fails open", annotation: now.Add(-time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceStarting, namespaceGetErr: true},
		{name: "feature flag off ignores annotation", annotation: now.Add(-time.Minute).Format(time.RFC3339),
			phase: v1alpha1.MiniServiceStarting, flagOff: true},
	}

	for _, path := range []struct {
		name           string
		workloadConfig *v1alpha1.WorkloadConfig
		condType       string
		readyReason    string
	}{
		{name: "aggressive", condType: v1alpha1.MiniServiceConditionObjectsHealthy, readyReason: "ObjectsReady"},
		{name: "byWorkerReadiness", workloadConfig: byWorkerReadiness,
			condType: v1alpha1.MiniServiceConditionWorkersHealthy, readyReason: "WorkersReady"},
	} {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				if tt.flagOff {
					require.NoError(t, (&featureflag.CLIFlag{}).Set("-"+featureflag.NvSnapCaptureInProgressGate.Key))
					t.Cleanup(func() {
						require.NoError(t, (&featureflag.CLIFlag{}).Set(featureflag.NvSnapCaptureInProgressGate.Key))
					})
				}
				ctx := newTestContext()

				namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
				if tt.annotation != "" {
					namespace.Annotations = map[string]string{nvsnap.CaptureInProgressAnnotation: tt.annotation}
				}

				ms := &v1alpha1.MiniService{
					ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-capture-ms", UID: "nvsnap-capture-uid"},
					Spec: v1alpha1.MiniServiceSpec{
						Namespace:       ns,
						ICMSRequestName: "nvsnap-capture-icms",
						WorkloadConfig:  path.workloadConfig,
					},
					Status: v1alpha1.MiniServiceStatus{Phase: tt.phase},
				}
				icmsReq := &nvcav2beta1.ICMSRequest{
					ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-capture-icms", Namespace: "nvcf-backend"},
					Spec:       nvcav2beta1.ICMSRequestSpec{Action: common.RequestICMSInstances},
				}

				funcs := interceptor.Funcs{}
				if tt.namespaceGetErr {
					funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
						opts ...client.GetOption) error {
						if _, ok := obj.(*corev1.Namespace); ok {
							return errNamespaceRead
						}
						return c.Get(ctx, key, obj, opts...)
					}
				}
				c, _ := newFakeClientWithInterceptors(mgrScheme, funcs, namespace, readyUtilsPod(ns, now.Add(-time.Hour)))

				cache := chartcache.New(t.TempDir())
				require.NoError(t, cache.Start(ctx))

				r := &Reconciler{
					ControllerOptions: ControllerOptions{
						K8sTimeConfig: (&nvcak8sutil.TimeConfig{}).Complete(),
					},
					Client:                c,
					Decoder:               serializer.NewCodecFactory(mgrScheme).UniversalDeserializer(),
					chartCache:            cache,
					newPermissionsChecker: newFakePermissionsChecker,
					now:                   func() time.Time { return now },
				}
				require.NoError(t, r.saveRenderedData(ctx, ms, []byte("[]")))

				res, err := r.doStatus(ctx, ms, icmsReq)
				require.NoError(t, err)

				cond := meta.FindStatusCondition(ms.Status.Conditions, path.condType)
				require.NotNil(t, cond, "expected condition %q", path.condType)

				if tt.wantHeld {
					assert.Equal(t, v1alpha1.MiniServiceStarting, ms.Status.Phase)
					assert.Equal(t, metav1.ConditionFalse, cond.Status)
					assert.Equal(t, v1alpha1.MiniServiceStatusReasonCaptureInProgress, cond.Reason)
					assert.Contains(t, cond.Message, nvsnap.CaptureInProgressAnnotation)
					assert.Equal(t, nvsnapCaptureRequeueInterval, res.RequeueAfter)
					return
				}
				assert.Equal(t, v1alpha1.MiniServiceRunning, ms.Status.Phase)
				assert.Equal(t, metav1.ConditionTrue, cond.Status)
				assert.Equal(t, path.readyReason, cond.Reason)
				assert.Zero(t, res.RequeueAfter)
			})
		}
	}
}

// TestDoStatus_PendingTimeoutAfterCaptureHold checks that time spent held by a capture does not count toward the
// pending-readiness timeout: when readiness is lost right after a long hold, the instance keeps waiting instead of
// failing at once. A condition already pending for longer than MaxRunningTimeout still times out.
func TestDoStatus_PendingTimeoutAfterCaptureHold(t *testing.T) {
	const ns = "test-nvsnap-hold-timeout-ns"
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	timeCfg := (&nvcak8sutil.TimeConfig{}).Complete()
	longAgo := now.Add(-2 * timeCfg.MaxRunningTimeout)

	notReadyPod := readyUtilsPod(ns, now.Add(-time.Minute))
	notReadyPod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		{Type: corev1.ContainersReady, Status: corev1.ConditionFalse},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse},
	}
	notReadyPod.Status.ContainerStatuses[0].Ready = false

	for _, path := range []struct {
		name           string
		workloadConfig *v1alpha1.WorkloadConfig
		condType       string
	}{
		{name: "aggressive", condType: v1alpha1.MiniServiceConditionObjectsHealthy},
		{name: "byWorkerReadiness", condType: v1alpha1.MiniServiceConditionWorkersHealthy,
			workloadConfig: &v1alpha1.WorkloadConfig{
				FeatureFlags: map[string]bool{featureflag.StatusByWorkerReadiness: true},
			}},
	} {
		for _, tt := range []struct {
			name         string
			priorReason  string
			wantTerminal bool
		}{
			{name: "readiness lost after capture hold keeps waiting",
				priorReason: v1alpha1.MiniServiceStatusReasonCaptureInProgress},
			{name: "pending past MaxRunningTimeout still times out",
				priorReason: v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, wantTerminal: true},
		} {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				ctx := newTestContext()
				ms := &v1alpha1.MiniService{
					ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-hold-ms", UID: "nvsnap-hold-uid"},
					Spec: v1alpha1.MiniServiceSpec{
						Namespace:       ns,
						ICMSRequestName: "nvsnap-hold-icms",
						WorkloadConfig:  path.workloadConfig,
					},
					Status: v1alpha1.MiniServiceStatus{
						Phase: v1alpha1.MiniServiceStarting,
						Conditions: []metav1.Condition{{
							Type:               path.condType,
							Status:             metav1.ConditionFalse,
							Reason:             tt.priorReason,
							LastTransitionTime: metav1.NewTime(longAgo),
						}},
					},
				}
				icmsReq := &nvcav2beta1.ICMSRequest{
					ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-hold-icms", Namespace: "nvcf-backend"},
					Spec:       nvcav2beta1.ICMSRequestSpec{Action: common.RequestICMSInstances},
				}
				c, _ := newFakeClient(mgrScheme, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, notReadyPod)

				cache := chartcache.New(t.TempDir())
				require.NoError(t, cache.Start(ctx))
				r := &Reconciler{
					ControllerOptions:     ControllerOptions{K8sTimeConfig: timeCfg},
					Client:                c,
					Decoder:               serializer.NewCodecFactory(mgrScheme).UniversalDeserializer(),
					chartCache:            cache,
					newPermissionsChecker: newFakePermissionsChecker,
					now:                   func() time.Time { return now },
				}
				require.NoError(t, r.saveRenderedData(ctx, ms, []byte("[]")))

				_, err := r.doStatus(ctx, ms, icmsReq)
				cond := meta.FindStatusCondition(ms.Status.Conditions, path.condType)
				require.NotNil(t, cond)
				if tt.wantTerminal {
					require.Error(t, err)
					assert.Equal(t, v1alpha1.MiniServiceStatusReasonPendingTimeout, cond.Reason)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, cond.Reason)
				assert.Equal(t, now, cond.LastTransitionTime.Time.UTC())
				assert.Equal(t, v1alpha1.MiniServiceStarting, ms.Status.Phase)
			})
		}
	}
}
