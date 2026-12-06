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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/nvca/nvsnap"
)

// nvsnapCaptureRequeueInterval is how often a MiniService held by an NvSnap capture is re-checked. Removing the
// annotation also triggers a reconcile through the Namespace watch, so this only bounds the delay if that event is
// missed.
const nvsnapCaptureRequeueInterval = 15 * time.Second

// nvsnapCaptureHold reports whether an NvSnap capture of the MiniService's namespace must keep the MiniService out of
// Running. It returns a condition message when it does.
//
// It only blocks the transition into Running: a MiniService already Running is never held. Every failure mode is
// fail-open: a namespace read error, an unparseable marker or a marker older than
// TimeConfig.NvSnapCaptureInProgressMaxAge lets the MiniService go Running as it would without NvSnap.
func (r *Reconciler) nvsnapCaptureHold(ctx context.Context, ms *v1alpha1.MiniService) (string, bool) {
	if ms.Status.Phase == v1alpha1.MiniServiceRunning || !featureflag.NvSnapCaptureInProgressGate.Enabled() {
		return "", false
	}
	log := logf.FromContext(ctx).WithValues("namespace", ms.Spec.Namespace,
		"annotation", nvsnap.CaptureInProgressAnnotation)

	ns := &corev1.Namespace{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: ms.Spec.Namespace}, ns); err != nil {
		log.Error(err, "nvsnap capture gate: failed to read namespace, not holding MiniService (fail-open)")
		return "", false
	}

	maxAge := r.K8sTimeConfig.NvSnapCaptureMaxAge()
	state, startedAt := nvsnap.EvaluateCaptureInProgress(ns.Annotations, r.now(), maxAge)
	value := ns.Annotations[nvsnap.CaptureInProgressAnnotation]
	switch state {
	case nvsnap.CaptureInProgress:
		log.Info("nvsnap capture gate: holding MiniService out of Running while NvSnap captures its namespace",
			"captureStartedAt", startedAt, "requeueAfter", nvsnapCaptureRequeueInterval)
		return fmt.Sprintf("Objects are ready; NvSnap is capturing namespace %s (annotation %s=%s), "+
			"waiting for the capture to finish before Running", ms.Spec.Namespace,
			nvsnap.CaptureInProgressAnnotation, value), true
	case nvsnap.CaptureMarkerStale:
		log.Error(nil, "nvsnap capture gate: ignoring stale capture marker (fail-open)",
			"captureStartedAt", startedAt, "maxAge", maxAge)
	case nvsnap.CaptureMarkerInvalid:
		log.Error(nil, "nvsnap capture gate: ignoring invalid capture marker, want an RFC3339 time no later than now "+
			"(fail-open)", "value", value)
	case nvsnap.CaptureNotInProgress:
	}
	return "", false
}

// restartPendingTimerAfterCaptureHold restarts the pending-timeout interval of condType when readiness is lost right
// after a capture hold. A hold keeps the condition False, and SetStatusCondition keeps LastTransitionTime while the
// status stays False, so without this the time spent held would count toward MaxRunningTimeout and a brief readiness
// loss after a long hold would fail the instance at once.
func (r *Reconciler) restartPendingTimerAfterCaptureHold(ms *v1alpha1.MiniService, condType string) {
	cond := meta.FindStatusCondition(ms.Status.Conditions, condType)
	if cond != nil && cond.Status == metav1.ConditionFalse &&
		cond.Reason == v1alpha1.MiniServiceStatusReasonCaptureInProgress {
		cond.LastTransitionTime = metav1.NewTime(r.now())
	}
}
