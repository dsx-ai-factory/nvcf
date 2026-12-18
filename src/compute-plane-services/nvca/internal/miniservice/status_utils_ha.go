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
	"fmt"
	"slices"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/sirupsen/logrus"

	nvcak8sutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// Instance health of an HA utils instance is derived from the live replicas only, found through the owner chain.

// utilsReplicasSummary is the health of the utils replicas of one instance.
type utilsReplicasSummary struct {
	// Desired is the recorded replica count, Total the replicas found through the ownership chain.
	Desired, Total int32
	// Serving replicas have a ready worker container. Failed replicas are terminally bad. Starting is the rest.
	Serving, Failed, Starting int32
	// Terminating replicas have a deletion timestamp. They never count as serving, even with a ready worker container:
	// they are on their way out and a client must not rely on them.
	Terminating int32
	// Status is the combined status the instance health logic consumes in place of a single utils pod status.
	Status ObjectStatus
	// WorkerStatusPresent is false while no replica has container statuses yet, so the caller waits for pod events.
	WorkerStatusPresent bool
}

// workerReady reports whether the worker container of pod is ready, and whether its status is present at all.
func workerReady(pod *corev1.Pod) (ready, present bool) {
	cs, present, err := getFunctionWorkerContainerStatus(pod)
	if err != nil || !present {
		return false, false
	}
	return cs.Ready, true
}

// summarizeUtilsReplicas combines per-replica pod statuses into the status of the utils replica set.
//
//   - At least one serving replica: the instance is healthy, whatever the others do. A failing replacement next to a
//     serving replica is reported in the message, not as an instance failure.
//   - No serving replica, every replica terminally bad, and at least Desired live replicas: terminal. This feeds the
//     existing failing-objects backoff and failure path, so the grace period is the existing
//     FailingObjectsBackoffTimeout. With fewer live replicas than Desired a replacement may still come up, possibly not
//     in the cache yet, so the set waits, bounded by MaxRunningTimeout.
//   - Otherwise the instance is still starting, or has lost its serving replicas and a replacement is coming.
//
// statuses is aligned with pods.
func summarizeUtilsReplicas(desired int32, pods []*corev1.Pod, statuses []ObjectStatus) utilsReplicasSummary {
	return summarizeUtilsReplicasFor(desired, pods, statuses, false)
}

// summarizeUtilsReplicasFor is summarizeUtilsReplicas for a status mode. byWorkerReadiness is the worker-readiness
// mode, where only the worker container decides health: a replica whose worker is ready serves even while a sidecar,
// such as the BYOO collector, is not ready.
func summarizeUtilsReplicasFor(desired int32, pods []*corev1.Pod, statuses []ObjectStatus,
	byWorkerReadiness bool) utilsReplicasSummary {
	s := utilsReplicasSummary{Desired: desired, Total: int32(len(pods))}
	var failed []ObjectStatus
	scheduling := false
	for i, p := range pods {
		st := statuses[i]
		if p.DeletionTimestamp != nil {
			s.Terminating++
			continue
		}
		_, present := workerReady(p)
		s.WorkerStatusPresent = s.WorkerStatusPresent || present
		ready := replicaServes(p, byWorkerReadiness)
		switch {
		case ready && byWorkerReadiness:
			// Only the worker decides in this mode: a degraded sidecar does not fail a replica whose worker serves.
			s.Serving++
		case st.TerminalBad:
			s.Failed++
			failed = append(failed, st)
		case ready:
			s.Serving++
		default:
			s.Starting++
			scheduling = scheduling || st.Scheduling
		}
	}

	combined := ObjectStatus{ChildObjects: statuses}
	if len(pods) > 0 {
		combined.Object = pods[0]
	}
	switch {
	case s.Serving > 0:
		combined.Status = statusRunning
		combined.Reason = fmt.Sprintf("%d of %d utils replicas serving", s.Serving, s.Total-s.Terminating)
		if s.Failed > 0 {
			combined.Reason += fmt.Sprintf(", %d failing", s.Failed)
		}
		if s.Terminating > 0 {
			combined.Reason += fmt.Sprintf(", %d terminating", s.Terminating)
		}
		// A replica that is not terminal but not serving yet is not pending the instance: it already serves.
	case s.Total-s.Terminating > 0 && s.Failed == s.Total-s.Terminating && s.Total-s.Terminating >= desired:
		combined.TerminalBad = true
		combined.Status = statusFailed
		combined.Reason = fmt.Sprintf("all %d utils replicas failed", s.Failed)
		allDegraded := true
		for _, f := range failed {
			allDegraded = allDegraded && f.Status == statusDegradedWorker
		}
		if allDegraded {
			combined.Status = statusDegradedWorker
		}
		combined.AdditionalPodStatus = mergeFailedReplicaDetails(failed)
	default:
		combined.Pending = true
		combined.Scheduling = scheduling || s.Total-s.Terminating == 0
		combined.Status = statusStarting
		combined.Reason = fmt.Sprintf("waiting for a utils replica (%d starting, %d failed, %d terminating of %d)",
			s.Starting, s.Failed, s.Terminating, s.Total)
	}
	s.Status = combined
	return s
}

// mergeFailedReplicaDetails collects the worker issue details of all failed replicas, so the worker issue reasons do
// not depend on the order the replicas are listed in. The container lists of all replicas are kept; the pod-level
// reason comes from the first replica that has one.
func mergeFailedReplicaDetails(failed []ObjectStatus) *AdditionalPodStatus {
	var merged AdditionalPodStatus
	found := false
	for _, f := range failed {
		aps := f.AdditionalPodStatus
		if aps == nil {
			continue
		}
		found = true
		if d := aps.Degraded; d != nil {
			if merged.Degraded == nil {
				merged.Degraded = &nvcak8sutil.PodDegraded{Reason: d.Reason}
			}
			merged.Degraded.Containers = append(merged.Degraded.Containers, d.Containers...)
		}
		if si := aps.StuckInitializing; si != nil {
			if merged.StuckInitializing == nil {
				merged.StuckInitializing = &nvcak8sutil.PodStuckInitializing{Reason: si.Reason}
			}
			merged.StuckInitializing.Containers = append(merged.StuckInitializing.Containers, si.Containers...)
		}
		merged.ImagePullIssues = append(merged.ImagePullIssues, aps.ImagePullIssues...)
	}
	if !found {
		return nil
	}
	return &merged
}

// haUtilsView is the live view of an HA instance's utils replicas.
type haUtilsView struct {
	pods    []*corev1.Pod
	summary utilsReplicasSummary
	// missing is set for a recorded HA instance whose utils Deployment is gone. The instance's utils infrastructure is
	// missing: a chart pod named utils must not stand in for it.
	missing bool
}

// leaseRenewalWait is the wait from now until a renewal pass is due by, at least podSchedulingRequeueSlack, or 0 when
// nothing needs a renewal.
func leaseRenewalWait(by, now time.Time) time.Duration {
	if by.IsZero() {
		return 0
	}
	return max(by.Sub(now), podSchedulingRequeueSlack)
}

// leaseRenewalQueue queues the renewal pass of an HA instance's metering grant into the controller's work queue,
// whatever the result of the pass that saw the grant. A pass that returns an error is retried with an exponential
// backoff that soon grows past the grant, and controller-runtime ignores its RequeueAfter. The queue keeps one entry
// per instance at the earliest time asked for, so repeated passes do not pile up, and a pass for a deleted instance
// finds nothing to do.
type leaseRenewalQueue struct {
	mu    sync.Mutex
	queue workqueue.TypedRateLimitingInterface[reconcile.Request]
}

// start is the controller source: it keeps the controller's work queue.
func (q *leaseRenewalQueue) start(_ context.Context,
	queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.queue = queue
	return nil
}

// renewBy queues a pass of ms due by the deadline by. A zero deadline, or a queue that is not started, queues nothing.
func (q *leaseRenewalQueue) renewBy(ms *v1alpha1.MiniService, by, now time.Time) {
	if q == nil || by.IsZero() {
		return
	}
	q.mu.Lock()
	queue := q.queue
	q.mu.Unlock()
	if queue == nil {
		return
	}
	queue.AddAfter(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ms.Namespace, Name: ms.Name}},
		leaseRenewalWait(by, now))
}

// haUtilsView returns the replica view when the instance is an HA instance, and nil when it is not. When only the
// metering leader or concurrency share write fails, it returns the view with the error, so the caller can still publish
// the observed health before it reports the error. A recorded HA instance
// whose Deployment is gone gets a view marked missing, never nil, so a pod named utils is not taken as its utils pod. An
// instance is HA
// when NVCA recorded it, or when its utils Deployment exists (NVCA may have been restarted between creating the
// Deployment and recording it). tryDeployment lets the caller ask the second question when the bare pod is missing.
// Replicas are found through the ownership chain by UID, never by label alone.
func (r *Reconciler) haUtilsView(ctx context.Context, ms *v1alpha1.MiniService, icmsReq *nvcav2beta1.ICMSRequest,
	tryDeployment bool) (*haUtilsView, error) {
	r.queueMeteringRenewal(ms)
	desired := recordedUtilsHAReplicas(ms)
	if desired == 0 && !tryDeployment {
		return nil, nil
	}
	dep, err := getOwnedUtilsDeployment(ctx, r.Client, ms)
	if err != nil {
		return nil, err
	}
	if dep == nil {
		if desired > 0 {
			// Recorded as HA but the Deployment is gone: no replica can serve. The existing paths decide the instance's
			// health; this keeps the degraded signal from showing a stale healthy state.
			logf.FromContext(ctx).V(1).Info("Utils Deployment of an HA instance not found", "desired", desired)
			summary := utilsReplicasSummary{Desired: desired}
			setUtilsReplicasDegraded(ms, summary, "utils Deployment not found")
			r.recordUtilsReplicaHealth(ctx, ms, summary, utilsReplicasServedBefore(ms))
			return &haUtilsView{summary: summary, missing: true}, nil
		}
		return nil, nil
	}
	pods, err := listReplicaPodsOf(ctx, r.Client, ms, dep)
	if err != nil {
		return nil, err
	}
	byWorkerReadiness := ms.Spec.WorkloadConfig.IsFeatureFlagEnabled(featureflag.StatusByWorkerReadiness)
	if byWorkerReadiness {
		if pods, err = r.withoutUnreachableSidecarException(ctx, pods); err != nil {
			return nil, err
		}
	}
	if desired == 0 && dep.Spec.Replicas != nil {
		desired = *dep.Spec.Replicas
	}
	statuses := make([]ObjectStatus, 0, len(pods))
	for _, p := range pods {
		st, err := r.checkPodStatus(ctx, p, icmsReq)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, st)
	}
	summary := summarizeUtilsReplicasFor(desired, pods, statuses, byWorkerReadiness)
	if summary.Serving < desired {
		// Capacity is reduced while a replica is lost or replaced. The serving count is the evidence that a replica on an
		// unreachable node no longer counts.
		logf.FromContext(ctx).V(1).Info("Utils replicas serving fewer than desired", "desired", desired, "serving", summary.Serving,
			"starting", summary.Starting, "failed", summary.Failed, "terminating", summary.Terminating)
	}
	// The observed health is published before the leader and share writes, so a failing write cannot hide it: the status
	// is saved even when this returns an error.
	setUtilsReplicasDegraded(ms, summary, "")
	r.recordUtilsReplicaHealth(ctx, ms, summary, servedBeforeNVCAStart(ms, dep))
	if summary.Serving > 0 || ms.Status.Phase == v1alpha1.MiniServiceRunning {
		setUtilsReplicasServed(ms)
	}
	view := &haUtilsView{pods: pods, summary: summary}
	// The share write does not depend on the leader write, so a failed leader write does not hold back a replacement's
	// share, as on the install path.
	leaderErr := r.ensureMeteringLeader(ctx, ms, pods, statuses, byWorkerReadiness)
	shareErr := r.ensureUtilsConcurrencyShares(ctx, dep, pods)
	logReaderErr := r.ensureLogReaders(ctx, dep, pods)
	return view, utilsHAWriteError(leaderErr, utilsHAWriteError(shareErr, logReaderErr))
}

// utilsHAWriteError combines the errors of two utils annotation writes (leader, share, log reader) so that a
// non-transient one surfaces even when the other write failed transiently.
func utilsHAWriteError(leaderErr, shareErr error) error {
	switch {
	case leaderErr == nil:
		return shareErr
	case shareErr == nil:
		return leaderErr
	case nvcak8sutil.IsTransientK8sError(leaderErr):
		return shareErr
	case nvcak8sutil.IsTransientK8sError(shareErr):
		return leaderErr
	default:
		return errors.Join(leaderErr, shareErr)
	}
}

// haUtilsViewErrorResult turns an error of haUtilsView (reading the Deployment or its replicas, writing a metering
// leader mark, a concurrency share or a log reader mark) into the reconcile result: a transient API error requeues
// silently, any other error surfaces.
func haUtilsViewErrorResult(ctx context.Context, err error) (reconcile.Result, error) {
	if nvcak8sutil.IsTransientK8sError(err) {
		logf.FromContext(ctx).V(1).Info("Transient error while checking the utils replicas, requeueing", "err", err.Error())
		return reconcile.Result{Requeue: true}, nil
	}
	return reconcile.Result{}, err
}

// replicaServes is the serving test of a replica, shared by health and the metering leader. A pod on an unreachable node
// keeps the last container status the kubelet reported, so its worker still looks ready. Serving needs positive
// evidence: the pod Ready condition must be true. False (set by the node controller), unknown and a missing condition
// all mean no. In worker-readiness mode a False condition that the kubelet set because another container is not ready
// still serves.
func replicaServes(p *corev1.Pod, byWorkerReadiness bool) bool {
	ready, _ := workerReady(p)
	return ready && (podReadyConditionTrue(p) || (byWorkerReadiness && podNotReadyByKubeletContainers(p)))
}

// podReadyConditionTrue reports whether the pod Ready condition is present and true.
func podReadyConditionTrue(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// podNotReadyByKubeletContainers reports whether the pod Ready condition is False because the kubelet found a container
// not ready (reason ContainersNotReady). The node controller marks the pods of an unreachable node not ready without
// that reason, so such a pod is not taken as reachable. A pod whose sidecar was already not ready when its node became
// unreachable keeps the reason until the pod is evicted; haUtilsView checks the node of such a pod
// (withoutUnreachableSidecarException).
func podNotReadyByKubeletContainers(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionFalse && c.Reason == "ContainersNotReady"
		}
	}
	return false
}

// nodeUnreachableReason replaces the Ready condition reason of a replica copy whose node is not reachable, so the
// ContainersNotReady exception of the worker-readiness mode no longer applies to it.
const nodeUnreachableReason = "NodeUnreachable"

// withoutUnreachableSidecarException returns pods with the replicas that would serve only through the worker-readiness
// exception (podNotReadyByKubeletContainers) replaced by copies that no longer qualify when their node is not
// reachable. A pod whose sidecar was already not ready when its node became unreachable keeps the kubelet reason, and
// its stale worker status still looks ready, so the pod condition alone cannot tell it from a reachable one. Only these
// candidates cost a Node read; the read bypasses the cache, so no cluster-wide Node informer is started. The pod list
// is not changed in place: it may be shared with the cache.
func (r *Reconciler) withoutUnreachableSidecarException(ctx context.Context, pods []*corev1.Pod) ([]*corev1.Pod,
	error) {
	out, copied := pods, false
	reachable := map[string]bool{}
	for i, p := range pods {
		if p.DeletionTimestamp != nil || podReadyConditionTrue(p) || !replicaServes(p, true) {
			continue
		}
		ok, seen := reachable[p.Spec.NodeName]
		if !seen {
			var err error
			if ok, err = r.nodeReachable(ctx, p.Spec.NodeName); err != nil {
				return nil, fmt.Errorf("read node %q of utils replica %s: %w", p.Spec.NodeName, p.Name, err)
			}
			reachable[p.Spec.NodeName] = ok
		}
		if ok {
			continue
		}
		logf.FromContext(ctx).V(1).Info(
			"Utils replica with a not-ready sidecar is on an unreachable node, it does not serve",
			"pod", p.Name, "node", p.Spec.NodeName)
		if !copied {
			out, copied = slices.Clone(pods), true
		}
		c := p.DeepCopy()
		for j := range c.Status.Conditions {
			if c.Status.Conditions[j].Type == corev1.PodReady {
				c.Status.Conditions[j].Reason = nodeUnreachableReason
			}
		}
		out[i] = c
	}
	return out, nil
}

// nodeReachable reports whether the node named name is reachable: it exists and its Ready condition is True. The node
// controller sets Ready Unknown when the kubelet stops reporting. A pod without a node is not reachable.
func (r *Reconciler) nodeReachable(ctx context.Context, name string) (bool, error) {
	if name == "" {
		return false, nil
	}
	node := &corev1.Node{}
	if err := r.uncachedReader().Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue, nil
		}
	}
	return false, nil
}

// ConditionUtilsReplicasDegraded is set on an HA utils instance while fewer replicas serve than desired. The instance
// stays healthy (WorkersHealthy True) while one replica serves, so without this condition a lost replica that is never
// replaced, for example one whose replacement cannot authenticate, is visible only in the NVCA log. The condition is
// added only once an instance degrades; it is set False with reason ReplicasServing when all desired replicas serve again.
const ConditionUtilsReplicasDegraded = "UtilsReplicasDegraded"

// setUtilsReplicasDegraded updates ConditionUtilsReplicasDegraded from summary and reports whether it changed.
// missingDeployment, when set, says why no replica was found (reason DeploymentMissing instead of ReplicasMissing).
func setUtilsReplicasDegraded(ms *v1alpha1.MiniService, s utilsReplicasSummary, missingDeployment string) bool {
	cond := metav1.Condition{Type: ConditionUtilsReplicasDegraded, ObservedGeneration: ms.Generation}
	switch {
	case missingDeployment != "":
		cond.Status, cond.Reason = metav1.ConditionTrue, "DeploymentMissing"
		cond.Message = fmt.Sprintf("%s: 0 of %d desired utils replicas serving", missingDeployment, s.Desired)
	case s.Serving < s.Desired:
		cond.Status, cond.Reason = metav1.ConditionTrue, "ReplicasMissing"
		cond.Message = fmt.Sprintf("%d of %d desired utils replicas serving (starting %d, failed %d, terminating %d)",
			s.Serving, s.Desired, s.Starting, s.Failed, s.Terminating)
	default:
		if meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsReplicasDegraded) == nil {
			// Do not add a False condition to instances that never degraded.
			return false
		}
		cond.Status, cond.Reason = metav1.ConditionFalse, "ReplicasServing"
		cond.Message = fmt.Sprintf("%d of %d desired utils replicas serving", s.Serving, s.Desired)
	}
	return meta.SetStatusCondition(&ms.Status.Conditions, cond)
}

// utilsReplicaHealth is the serving state of an HA utils instance, for the replica event logs.
type utilsReplicaHealth int

const (
	// utilsReplicasNotYetServing: no replica has served yet since NVCA started watching a new instance.
	utilsReplicasNotYetServing utilsReplicaHealth = iota
	// utilsReplicasStarting: some replicas serve and the rest are still starting; none was lost yet.
	utilsReplicasStarting
	utilsReplicasAllServing
	utilsReplicasSomeLost
	utilsReplicasAllLost
)

// utilsReplicaServing is what one status pass sees: all, some or none of the desired replicas serving.
type utilsReplicaServing int

const (
	utilsServingNone utilsReplicaServing = iota
	utilsServingSome
	utilsServingAll
)

func utilsReplicaServingOf(s utilsReplicasSummary) utilsReplicaServing {
	switch {
	case s.Serving >= s.Desired:
		return utilsServingAll
	case s.Serving == 0:
		return utilsServingNone
	default:
		return utilsServingSome
	}
}

// nextUtilsReplicaHealth moves an instance from state h on what one status pass sees. A new instance is not reported
// as lost while it starts, but once any replica has served, a drop is a loss. An instance that already existed when
// NVCA started (existing) has served before, so its first state is taken as it is.
func nextUtilsReplicaHealth(h utilsReplicaHealth, seen utilsReplicaServing, existing bool) utilsReplicaHealth {
	if h == utilsReplicasNotYetServing && existing {
		h = utilsReplicasAllServing
	}
	switch seen {
	case utilsServingAll:
		return utilsReplicasAllServing
	case utilsServingSome:
		switch h {
		case utilsReplicasNotYetServing, utilsReplicasStarting:
			return utilsReplicasStarting
		default:
			return utilsReplicasSomeLost
		}
	default:
		if h == utilsReplicasNotYetServing {
			return utilsReplicasNotYetServing
		}
		return utilsReplicasAllLost
	}
}

// recordUtilsReplicaHealth updates the degraded gauge and logs a change of the instance's serving state once:
// one replica lost at warn, all replicas lost at error, one serving again after all were lost at warn (still degraded),
// all serving again after a loss at info. existing is true when the saved status shows the instance served before
// (servedBeforeNVCAStart, utilsReplicasServedBefore).
func (r *Reconciler) recordUtilsReplicaHealth(ctx context.Context, ms *v1alpha1.MiniService, s utilsReplicasSummary, existing bool) {
	prev, cur, _ := r.utilsDegraded.observe(client.ObjectKeyFromObject(ms), utilsReplicaServingOf(s), existing,
		r.Metrics.SetUtilsReplicasDegradedInstances)
	if prev == cur {
		return
	}
	var level logrus.Level
	var msg string
	switch {
	case cur == utilsReplicasSomeLost && prev == utilsReplicasAllLost:
		// A recovery step, not a loss: the instance serves again, still on fewer replicas than desired.
		level, msg = logrus.WarnLevel, "Utils replica serving again, the instance serves on fewer replicas than desired"
	case cur == utilsReplicasSomeLost:
		level, msg = logrus.WarnLevel, "Utils replica lost, the instance serves on the remaining replicas"
	case cur == utilsReplicasAllLost:
		level, msg = logrus.ErrorLevel, "All utils replicas lost, the instance cannot serve requests"
	case cur == utilsReplicasAllServing && (prev == utilsReplicasSomeLost || prev == utilsReplicasAllLost):
		level, msg = logrus.InfoLevel, "All utils replicas serving again"
	default:
		return
	}
	fields := utilsReplicaLogFields(ms, s, r.ClusterID)
	if r.replicaEventLog != nil {
		r.replicaEventLog.WithFields(fields).Log(level, msg)
		return
	}
	kv := make([]any, 0, 2*len(fields)+2)
	kv = append(kv, "severity", level.String())
	for k, v := range fields {
		kv = append(kv, k, v)
	}
	if level == logrus.ErrorLevel {
		logf.FromContext(ctx).Error(nil, msg, kv...)
	} else {
		logf.FromContext(ctx).Info(msg, kv...)
	}
}

// ConditionUtilsReplicasServed records that a utils replica of an HA instance has served: status True, added the first
// time a replica serves and never removed. A workload update moves a running instance back to Installing and then
// Installed, so the phase alone loses that evidence; the condition keeps it across updates and NVCA restarts.
const ConditionUtilsReplicasServed = "UtilsReplicasServed"

// setUtilsReplicasServed adds ConditionUtilsReplicasServed once.
func setUtilsReplicasServed(ms *v1alpha1.MiniService) {
	if meta.IsStatusConditionTrue(ms.Status.Conditions, ConditionUtilsReplicasServed) {
		return
	}
	meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{Type: ConditionUtilsReplicasServed,
		Status: metav1.ConditionTrue, Reason: "ReplicaServed", ObservedGeneration: ms.Generation,
		Message: "a utils replica has served"})
}

// nvcaProcessStart separates instances that existed before this NVCA process from new ones. A variable for tests.
var nvcaProcessStart = time.Now()

// servedBeforeNVCAStart reports whether the instance served before this NVCA process started: its utils Deployment is
// older than the process and its saved status shows it served (utilsReplicasServedBefore).
func servedBeforeNVCAStart(ms *v1alpha1.MiniService, dep *appsv1.Deployment) bool {
	return dep != nil && dep.CreationTimestamp.Time.Before(nvcaProcessStart) && utilsReplicasServedBefore(ms)
}

// utilsReplicasServedBefore reports whether the instance has served before, from the saved status: the served
// condition, or a saved Running phase (instances that served before the condition existed). It seeds the replica event
// state of an instance this NVCA process has not seen yet, so a loss after an NVCA restart is logged, also while a
// workload update holds the instance in Installing or Installed, and an instance that never served stays quiet while it
// starts.
func utilsReplicasServedBefore(ms *v1alpha1.MiniService) bool {
	return meta.IsStatusConditionTrue(ms.Status.Conditions, ConditionUtilsReplicasServed) ||
		ms.Status.Phase == v1alpha1.MiniServiceRunning
}

// utilsReplicaLogFields are the identifiers the replica event logs carry, where the MiniService carries them.
func utilsReplicaLogFields(ms *v1alpha1.MiniService, s utilsReplicasSummary, clusterID string) logrus.Fields {
	f := logrus.Fields{
		"namespace": ms.Namespace, "name": ms.Name, "instance_namespace": ms.Spec.Namespace,
		"desired": s.Desired, "serving": s.Serving, "starting": s.Starting, "failed": s.Failed, "terminating": s.Terminating,
	}
	if clusterID != "" {
		f["cluster_id"] = clusterID
	}
	for field, label := range map[string]string{
		"request_id": nvcatypes.ICMSRequestIDKey, "function_id": nvcatypes.FunctionIDKey,
	} {
		if v := ms.Labels[label]; v != "" {
			f[field] = v
		}
	}
	// The annotation holds the raw NCA ID; the label holds its label form (nca-<id>-nca).
	if v := ms.Annotations[nvcatypes.NCAIDKey]; v != "" {
		f["nca_id"] = v
	} else if v, ok := nvcatypes.GetNCAIDLabelVal(ms.Labels); ok {
		f["nca_id"] = v
	}
	return f
}

// utilsDegradedTracker keeps the serving state of each HA instance. It feeds the cluster-level degraded gauge (no
// per-instance label) and the replica event logs. The zero value is ready to use.
type utilsDegradedTracker struct {
	mu     sync.Mutex
	health map[types.NamespacedName]utilsReplicaHealth
}

// observe moves key on what one status pass sees and returns the previous and new state and the number of degraded
// instances. publish, when set, receives that number while the lock is held, so concurrent passes publish their counts
// in the order they were computed.
func (t *utilsDegradedTracker) observe(key types.NamespacedName, seen utilsReplicaServing, existing bool,
	publish func(int)) (prev, cur utilsReplicaHealth, degraded int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.health == nil {
		t.health = map[types.NamespacedName]utilsReplicaHealth{}
	}
	prev = t.health[key]
	cur = nextUtilsReplicaHealth(prev, seen, existing)
	t.health[key] = cur
	degraded = t.degradedLocked()
	if publish != nil {
		publish(degraded)
	}
	return prev, cur, degraded
}

// forget drops key, for a deleted instance, and returns the number of degraded instances. publish is as for observe.
func (t *utilsDegradedTracker) forget(key types.NamespacedName, publish func(int)) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.health, key)
	degraded := t.degradedLocked()
	if publish != nil {
		publish(degraded)
	}
	return degraded
}

func (t *utilsDegradedTracker) degradedLocked() int {
	n := 0
	for _, h := range t.health {
		if h != utilsReplicasAllServing {
			n++
		}
	}
	return n
}
