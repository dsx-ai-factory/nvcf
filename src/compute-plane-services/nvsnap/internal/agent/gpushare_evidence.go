// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Evidence of a pod that did not start under the gpushare library. The
// agent deletes such a pod so its replacement starts without the library
// (considerGPUShareFailure), and with it go its events and its failed
// runs' logs: what was left of one (exit code 137, reason Error) could
// not tell a probe's kill from any other. Before the delete, the mark on
// the configuration's group record keeps the failed container's last
// termination, its probes and the pod's last events, and the agent's own
// log keeps where the failed run's log is and the failures it shows.
//
// Neither outlives what deletes it next: the namespace goes with the
// function, and the agent's log with its pod when the DaemonSet rolls. So
// the record also keeps a scan of each failed container's failed run's
// log (logScans: at most gpushareLogScanContainers containers): where the
// log is and the failures it shows. Policy engine events (Kyverno's
// PolicyViolation) are left out before the event cap: dozens of them per
// pod pushed out the kubelet's and the scheduler's.
//
// Every other failure the group record records keeps the same evidence
// of its pods (podsFailureEvidence), under its own key: a capture's
// (captureEvidence), a failed or not-run restore's, a group's or a lone
// pod's (restoreEvidence), and that of a pod admitted without the library
// that failed as well (fallbackEvidence). The NvsnapFunction's reason
// names them (fnstatus).
//
// None of it is tenant text (tenant_text.go): a termination, an event and
// a log keep their failure signatures, an event its message only when it
// is a kubelet template, a probe its shape. The record is a redact.Record
// (putEvidence is its only writer) of those typed shapes.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// groupGPUShareEvidenceKey holds the evidence on the group record.
	groupGPUShareEvidenceKey = "gpushareEvidence"
	// groupFallbackEvidenceKey holds the evidence of a pod admitted without
	// the library that failed as one with it did (clearGPUShare).
	groupFallbackEvidenceKey = "fallbackEvidence"
	// groupRestoreEvidenceKey holds the evidence of the instance of the
	// last group restore that failed or did not run (endGroup).
	groupRestoreEvidenceKey = "restoreEvidence"
	// groupCaptureEvidenceKey holds the evidence of the instance of a
	// failed capture (captureFailed).
	groupCaptureEvidenceKey = "captureEvidence"
	// gpushareEvidenceMax bounds it (the record is a ConfigMap, at most
	// 1 MiB in all); the oldest events go first, then the probes, then
	// the log scans.
	gpushareEvidenceMax = 16 << 10
	// evidenceErrorMax bounds an error the evidence keeps whole (the
	// events read's), so that one long error cannot take the bound from
	// the rest.
	evidenceErrorMax = 512
	// gpushareLogScanContainers is how many failed containers' logs it
	// scans: the GPU container first.
	gpushareLogScanContainers = 3
	// gpusharePolicyEventReason is the reason of a policy engine's (Kyverno)
	// events, left out of the evidence.
	gpusharePolicyEventReason = "PolicyViolation"
	// gpushareEvidenceEvents is how many of the pod's last events it keeps.
	gpushareEvidenceEvents = 20
)

// failureEvidenceBudget bounds all the reads of one failure's evidence
// (podsFailureEvidence, podEvidence; and, on a failed start under the
// library, with the agent's own log scan): a failure's pods are replaced,
// and their replacements start, only once it is read. Its reads run in
// parallel. A variable for tests.
var failureEvidenceBudget = 5 * time.Second

// gpushareEvidence is what the record keeps of a pod's failed starts. It
// holds no tenant text: its strings are tenant_text.go's derived types.
type gpushareEvidence struct {
	Namespace     kubeName          `json:"namespace"`
	Pod           kubeName          `json:"pod"`
	UID           types.UID         `json:"uid"`
	Container     kubeName          `json:"container"`
	RestartCount  int32             `json:"restartCount"`
	LastState     *terminationShape `json:"lastState,omitempty"`
	Probes        []probeShape      `json:"probes,omitempty"`
	GracePeriodS  *int64            `json:"terminationGracePeriodSeconds,omitempty"`
	Events        []eventShape      `json:"events,omitempty"`
	EventsDropped int               `json:"eventsDropped,omitempty"`
	// EventsError is why the pod's events could not be read: without it
	// a record with no events reads as a pod that had none.
	EventsError ourError `json:"eventsError,omitzero"`
	// PolicyEventsDropped counts the PolicyViolation events left out.
	PolicyEventsDropped int `json:"policyEventsDropped,omitempty"`
	// LogScans are the failed containers' failed runs' log scans.
	LogScans []logScan `json:"logScans,omitempty"`
	// LogScansDropped counts the log scans encode left out.
	LogScansDropped int `json:"logScansDropped,omitempty"`
}

// newGPUShareEvidence is the evidence of container of pod, failed in its
// last run t, with the pod's events evs (any order).
func newGPUShareEvidence(pod *corev1.Pod, container string, t *corev1.ContainerStateTerminated, evs []corev1.Event) gpushareEvidence {
	e := gpushareEvidence{Namespace: kubeNameOf(pod.Namespace), Pod: kubeNameOf(pod.Name), UID: pod.UID,
		Container: kubeNameOf(container), GracePeriodS: pod.Spec.TerminationGracePeriodSeconds}
	e.RestartCount, _ = containerRestartCount(pod, container)
	if t != nil {
		last := terminationShapeOf(t)
		e.LastState = &last
	}
	for i := range pod.Spec.Containers {
		if c := &pod.Spec.Containers[i]; c.Name == container {
			for _, p := range []struct {
				kind  word
				probe *corev1.Probe
			}{{probeLiveness, c.LivenessProbe}, {probeReadiness, c.ReadinessProbe}, {probeStartup, c.StartupProbe}} {
				if p.probe != nil {
					e.Probes = append(e.Probes, probeShapeOf(p.kind, p.probe))
				}
			}
		}
	}
	kept := make([]corev1.Event, 0, len(evs))
	for i := range evs {
		if evs[i].Reason == gpusharePolicyEventReason {
			e.PolicyEventsDropped++
			continue
		}
		kept = append(kept, evs[i])
	}
	sorted := sortedEvents(kept)
	if n := len(sorted); n > gpushareEvidenceEvents {
		e.EventsDropped = n - gpushareEvidenceEvents
		sorted = sorted[n-gpushareEvidenceEvents:]
	}
	for i := range sorted {
		e.Events = append(e.Events, eventShapeOf(&sorted[i]))
	}
	return e
}

// encode is the evidence as the record keeps it, within
// gpushareEvidenceMax: the oldest events go first, then the probes, then
// the log scans, the GPU container's last. The zero Record when it cannot
// be kept.
func (e gpushareEvidence) encode() redact.Record {
	for {
		r, err := tenantRecord(e)
		if err != nil {
			return redact.Record{}
		}
		switch {
		case len(r.String()) <= gpushareEvidenceMax:
			return r
		case len(e.Events) > 0:
			e.Events = e.Events[1:]
			e.EventsDropped++
		case len(e.Probes) > 0:
			e.Probes = nil
		case len(e.LogScans) > 0:
			e.LogScans = e.LogScans[:len(e.LogScans)-1]
			e.LogScansDropped++
		default:
			return redact.Record{}
		}
	}
}

// gpushareFailureEvidence reads the evidence of pod's failed container
// (lastFailure). Empty when it has none. A read that fails leaves out what
// it would have read.
func (a *Agent) gpushareFailureEvidence(ctx context.Context, pod *corev1.Pod, log *logrus.Entry) redact.Record {
	name, t, _ := lastFailure(pod)
	if name == "" || t == nil {
		return redact.Record{}
	}
	return a.podsFailureEvidence(ctx, []*corev1.Pod{pod}, log)
}

// podsFailureEvidence reads the evidence of a failure of pods, pods[0]
// leading (a capture's or a restore's instance, or one pod): the lead's
// GPU container's last failed termination when it has one, its probes and
// its events, and the log scans of logTargets(pods). Empty without a kube
// client or pods. pods' status is read again first (currentPods): a
// capture's members were read before their checkpoint, and a container
// that exited during it is the failure. Its reads run in parallel, all
// within failureEvidenceBudget; a read that fails or runs out of it
// leaves out what it would have read.
func (a *Agent) podsFailureEvidence(ctx context.Context, pods []*corev1.Pod, log *logrus.Entry) redact.Record {
	if a.kubeClient == nil || len(pods) == 0 || pods[0] == nil {
		return redact.Record{}
	}
	bctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
	bctx, span := evidenceSpan(bctx)
	defer span.End()
	return a.failureEvidence(bctx, a.currentPods(bctx, pods), log)
}

// currentPods is pods as the API server has them now, read in parallel
// within ctx's deadline: each pod still the same pod (its UID), else as
// it was given (gone, replaced, or unreadable).
func (a *Agent) currentPods(ctx context.Context, pods []*corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, len(pods))
	var wg sync.WaitGroup
	for i, p := range pods {
		out[i] = p
		if p == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cur, err := a.kubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{}); err == nil && cur.UID == p.UID {
				out[i] = cur
			}
		}()
	}
	wg.Wait()
	return out
}

// failureEvidence is podsFailureEvidence within ctx's deadline.
func (a *Agent) failureEvidence(ctx context.Context, pods []*corev1.Pod, log *logrus.Entry) redact.Record {
	if a.kubeClient == nil || len(pods) == 0 || pods[0] == nil {
		return redact.Record{}
	}
	lead := pods[0]
	name, t := failedTermination(lead)
	if name == "" {
		name = evidenceContainer(lead)
	}
	type events struct {
		items []corev1.Event
		err   error
	}
	evs := make(chan events, 1)
	go func() {
		items, err := a.podEvents(ctx, lead, log)
		evs <- events{items, err}
	}()
	scans := a.failedLogScans(ctx, logTargets(pods), log)
	read := <-evs
	e := newGPUShareEvidence(lead, name, t, read.items)
	if read.err != nil {
		e.EventsError = ourErr(errors.New(truncateMiddle(read.err.Error(), evidenceErrorMax)))
	}
	e.LogScans = scans
	return e.encode()
}

// withRestoreEvidence is change, keeping a failed restore's evidence on
// the record when change records the failure (empty: none read; an
// earlier one stays).
func withRestoreEvidence(evidence redact.Record, change func(map[string]string) bool) func(map[string]string) bool {
	return func(d map[string]string) bool {
		recorded := change(d)
		if recorded {
			putEvidence(d, groupRestoreEvidenceKey, evidence)
		}
		return recorded
	}
}

// failedTermination is pod's GPU container and its last failed run's
// termination (lastFailure's), whether or not pod is Ready now: a pod read
// again for its evidence (currentPods) may have come back since it failed,
// and its LastTerminationState still says how it failed. Nil when no run
// of it failed.
func failedTermination(pod *corev1.Pod) (string, *corev1.ContainerStateTerminated) {
	name := gpuContainer(pod)
	if name == "" {
		return "", nil
	}
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == name {
			if cur := cs.State.Terminated; failedRun(cur) {
				return name, cur
			}
			if last := cs.LastTerminationState.Terminated; failedRun(last) {
				return name, last
			}
		}
	}
	return name, nil
}

// podEvidence reads the evidence of pod ns/name (podsFailureEvidence),
// when it is still the pod uid, all within failureEvidenceBudget; empty
// otherwise.
func (a *Agent) podEvidence(ctx context.Context, ns, name string, uid types.UID, log *logrus.Entry) redact.Record {
	if a.kubeClient == nil {
		return redact.Record{}
	}
	bctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
	bctx, span := evidenceSpan(bctx)
	defer span.End()
	p, err := a.kubeClient.CoreV1().Pods(ns).Get(bctx, name, metav1.GetOptions{})
	if err != nil || p.UID != uid {
		if err != nil {
			span.RecordError(err)
		}
		log.WithError(err).Info("cannot read the failed pod; its evidence is not kept")
		return redact.Record{}
	}
	return a.failureEvidence(bctx, []*corev1.Pod{p}, log)
}

// evidenceSpan is the span of one failure's evidence: all its reads (the
// pods' status, their events, their logs) run under it.
func evidenceSpan(ctx context.Context) (context.Context, trace.Span) {
	return tracing.Tracer().Start(ctx, "gpushare.evidence", trace.WithSpanKind(trace.SpanKindClient))
}

// podEvents lists pod's events, within ctx's deadline; none, and why,
// when they cannot be read.
func (a *Agent) podEvents(ctx context.Context, pod *corev1.Pod, log *logrus.Entry) ([]corev1.Event, error) {
	ectx, span := tracing.Tracer().Start(ctx, "gpushare.evidence.events", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	list, err := a.kubeClient.CoreV1().Events(pod.Namespace).List(ectx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(pod.UID)})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "list the pod's events")
		log.WithError(err).Info("cannot read the failed pod's events; its evidence goes without them")
		return nil, err
	}
	return list.Items, nil
}

// logTarget is a container whose log the evidence scans.
type logTarget struct {
	pod       *corev1.Pod
	container string
}

// failedRun is whether t is a failed termination.
func failedRun(t *corev1.ContainerStateTerminated) bool {
	return t != nil && (t.ExitCode != 0 || t.Signal != 0)
}

// containerFailed is whether pod's container name has failed, in its last
// run or its current one.
func containerFailed(pod *corev1.Pod, name string) bool {
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == name {
			return failedRun(cs.State.Terminated) || failedRun(cs.LastTerminationState.Terminated)
		}
	}
	return false
}

// evidenceContainer is the container of pod whose log tells why it
// failed: its GPU container, else the one a restore restores into.
func evidenceContainer(pod *corev1.Pod) string {
	if c := gpuContainer(pod); c != "" {
		return c
	}
	return pod.Annotations[webhook.CRIURestoreContainerAnnotation]
}

// logTargets are the containers of pods (pods[0] leading) whose logs the
// evidence scans, at most gpushareLogScanContainers, in this order: the
// lead's evidenceContainer; the other pods' that failed; the lead's other
// failed containers; the other pods' evidenceContainer.
func logTargets(pods []*corev1.Pod) []logTarget {
	var out []logTarget
	seen := map[string]bool{}
	add := func(p *corev1.Pod, c string) {
		k := p.Namespace + "/" + p.Name + "/" + c
		if c == "" || seen[k] || len(out) >= gpushareLogScanContainers {
			return
		}
		seen[k] = true
		out = append(out, logTarget{p, c})
	}
	lead := pods[0]
	add(lead, evidenceContainer(lead))
	for _, p := range pods[1:] {
		if p != nil && containerFailed(p, evidenceContainer(p)) {
			add(p, evidenceContainer(p))
		}
	}
	for i := range lead.Status.ContainerStatuses {
		if n := lead.Status.ContainerStatuses[i].Name; containerFailed(lead, n) {
			add(lead, n)
		}
	}
	for _, p := range pods[1:] {
		if p != nil {
			add(p, evidenceContainer(p))
		}
	}
	return out
}

// failedLogScans scans each target's failed run's log (recordLogScan),
// all in parallel within ctx's deadline. A read that fails leaves its
// error in place of the signatures; the evidence is kept without them.
func (a *Agent) failedLogScans(ctx context.Context, targets []logTarget, log *logrus.Entry) []logScan {
	ctx, span := tracing.Tracer().Start(ctx, "gpushare.evidence.record_log_scans", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	scans := make([]logScan, len(targets))
	var wg sync.WaitGroup
	for i, tg := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scans[i] = a.recordLogScan(ctx, tg.pod, tg.container)
		}()
	}
	wg.Wait()
	for i := range scans {
		if !scans[i].Err.Empty() {
			span.SetStatus(codes.Error, "read a failed run's log")
			log.WithFields(scans[i].fields()).Info("cannot read a failed run's log; the record keeps its evidence without its signatures")
		}
	}
	return scans
}

// recordLogScan scans container's failed run's log: the run failedRunLog
// chooses, and when that is the previous run and its scan read no lines
// (an empty log, or a read that failed at once), the current one. A
// previous run read in part keeps its signatures and its error. A read that fails leaves its error. A
// container that restarted during the read has its run marked
// unverified.
func (a *Agent) recordLogScan(ctx context.Context, pod *corev1.Pod, container string) logScan {
	before, known := containerRestartCount(pod, container)
	run := failedRunLog(pod, container)
	s := a.scanTenantLog(ctx, pod, container, run)
	// A read cut short (a reset stream) or failed is read again, within
	// ctx, up to gpushareFirstLogTries reads: the crash's line is often
	// past the cut. Short of a whole read, the one with the most lines is
	// kept, with its error.
	for try := 1; try < gpushareFirstLogTries && !s.Err.Empty() && ctx.Err() == nil; try++ {
		if again := a.scanTenantLog(ctx, pod, container, run); (again.Err.Empty() && again.Lines > 0) || again.Lines > s.Lines ||
			(again.Lines == s.Lines && again.Err.Empty()) {
			s = again
		}
	}
	if run == runPrevious && s.Lines == 0 {
		cur := a.scanTenantLog(ctx, pod, container, runCurrent)
		switch {
		case cur.Err.Empty() && cur.Lines > 0:
			s = cur
		case !cur.Err.Empty() && !s.Err.Empty():
			s.Err = ourErr(fmt.Errorf("previous run: %s; current run: %s", s.Err, cur.Err))
		case !cur.Err.Empty():
			s = cur
		}
	}
	// A restart since pod was read moves "previous" and "current" to other
	// runs: the run read may not be the one that failed.
	if now, ok := a.liveRestartCount(ctx, pod, container); known && ok && now != before {
		s.Pointer.Unverified = true
	}
	return s
}

// runLogReads is what the reads of one failed run's log got so far: the
// best part read, the one with the most lines, of that run (verified).
type runLogReads struct {
	mu   sync.Mutex
	best logScan
}

// keep keeps s when it is the best part read so far.
func (r *runLogReads) keep(s logScan) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.Lines > r.best.Lines {
		r.best = s
	}
}

// logBest logs the best part read, as msg, at Warn, and reports whether
// there was one. It was read earlier (logReadEarlier): its pointer names
// the run at its logRestartCount, which may have moved since (a current
// run is then the previous one, or gone).
func (r *runLogReads) logBest(log *logrus.Entry, container, msg string) bool {
	r.mu.Lock()
	best := r.best
	r.mu.Unlock()
	if best.Lines == 0 {
		return false
	}
	log.WithField("container", container).WithFields(best.fields()).WithField("logReadEarlier", true).
		Warn(msg + " (part of it: no read was whole; the run is the one at logRestartCount, which may have moved since)")
	return true
}

// logFailedRunSignatures logs, as msg, where container's failed run's log
// is and the failures it shows (scanTenantLog): never a line of it.
//
// It reports whether it is done: the log was read whole, to its end, it
// is the run's (verified, not a later run's), and it was logged. A read
// cut short (a reset stream, the budget, the byte bound: Cut), empty
// (the kubelet may not have it yet), failed or unverified is not: a
// caller can read again, and
// nothing is logged as the run's until then, because the crash's line is
// often past the cut. A part read of the run is kept in reads. On the
// last try (last), or once ctx is done, the best part read is logged at
// Warn, and it is done.
func (a *Agent) logFailedRunSignatures(ctx context.Context, pod *corev1.Pod, container string, log *logrus.Entry, msg string, reads *runLogReads, last bool) bool {
	// Bounded by failureEvidenceBudget, so a stalled API server cannot hold
	// the pod informer's handler (the first failed run's path passes its
	// context); a caller's earlier deadline still holds.
	lctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
	lctx, span := tracing.Tracer().Start(lctx, "gpushare.evidence.log_scan", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	s := a.scanFailedRun(lctx, pod, container)
	l := log.WithField("container", container).WithFields(s.fields())
	if !s.Err.Empty() || s.Pointer.Unverified {
		span.SetStatus(codes.Error, "read the failed run's log")
	}
	ours := s.Lines > 0 && !s.Pointer.Unverified
	// Whole: read to the log's end. A read cut at its byte bound is a part
	// (the crash's line is past the cut), however it ended.
	if ours && s.Err.Empty() && !s.Cut {
		l.Warn(msg)
		return true
	}
	if ours {
		reads.keep(s)
	}
	switch {
	case s.Pointer.Unverified:
		l.Info("gpushare: the log read may be a later run's; it is read again later")
	case s.Cut:
		l.Info("gpushare: the failed run's log was cut at its byte bound; it is kept as a part, read again later")
	case s.Lines > 0:
		l.Info("gpushare: the failed run's log was cut short; it is read again later")
	case !s.Err.Empty():
		l.Info("gpushare: cannot read the failed run's log")
	default:
		l.Info("gpushare: the failed run's log is empty")
	}
	if !last && ctx.Err() == nil {
		return false
	}
	reads.logBest(log, container, msg)
	return true
}

// scanFailedRun scans the log of container's failed run: the run
// failedRunLog chose. A log read names no run, only the current or the
// previous one when the kubelet serves it; it is of the run the pod showed
// only if the container has not restarted since. If that run was the
// current one and the container restarted once, it is now the previous
// one: it is read again. A run that may be a later one is marked
// unverified.
func (a *Agent) scanFailedRun(ctx context.Context, pod *corev1.Pod, container string) logScan {
	run := failedRunLog(pod, container)
	want, _ := containerRestartCount(pod, container)
	s := a.scanTenantLog(ctx, pod, container, run)
	if !s.Err.Empty() && s.Lines == 0 {
		return s
	}
	now, ok := a.liveRestartCount(ctx, pod, container)
	if ok && now == want+1 && run == runCurrent {
		if again := a.scanTenantLog(ctx, pod, container, runPrevious); again.Err.Empty() {
			s, want = again, want+1
			s.Pointer.RestartCount = want
			now, ok = a.liveRestartCount(ctx, pod, container)
		}
	}
	if !ok || now != want {
		s.Pointer.Unverified = true
	}
	return s
}

// samePod is the pod named as pod is, read back, when it is still pod
// (its UID); an error otherwise.
func (a *Agent) samePod(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	live, err := a.kubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read the pod back: %w", err)
	}
	if live.UID != pod.UID {
		return nil, fmt.Errorf("the pod was replaced under its name (UID %s, now %s): its log is not this run's", pod.UID, live.UID)
	}
	return live, nil
}

// containerRestartCount is container's restart count in pod's status.
func containerRestartCount(pod *corev1.Pod, container string) (int32, bool) {
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			return cs.RestartCount, true
		}
	}
	return 0, false
}

// liveRestartCount is container's restart count in the pod's live status,
// if the pod is still the same one.
func (a *Agent) liveRestartCount(ctx context.Context, pod *corev1.Pod, container string) (int32, bool) {
	live, err := a.kubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || live.UID != pod.UID {
		return 0, false
	}
	return containerRestartCount(live, container)
}

// failedRunLog is the run lastFailure chose: the container's current run
// when that run has terminated with a failure (the kubelet has not
// restarted it), else its previous one.
func failedRunLog(pod *corev1.Pod, container string) word {
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			if cur := cs.State.Terminated; cur != nil && (cur.ExitCode != 0 || cur.Signal != 0) {
				return runCurrent
			}
		}
	}
	return runPrevious
}

// keepEvidence puts a failed pod's evidence on marked record data d; none
// leaves what an earlier pod's mark kept.
func keepEvidence(d map[string]string, evidence redact.Record) {
	putEvidence(d, groupGPUShareEvidenceKey, evidence)
}

// putEvidence is the only writer of evidence on a group record: it takes
// a redact.Record, so what it writes has been redacted. None leaves what
// the record kept. (redact_guard_test.go fails on any other write.)
func putEvidence(d map[string]string, key string, evidence redact.Record) {
	if !evidence.Empty() {
		d[key] = evidence.String()
	}
}

// recordText is s as a group record keeps a failure's text (its reason, a
// failure, a stall): its head, redacted (redactHead), to groupReasonMax.
// An error's text can name a signed URL; a failure, a workload's
// termination message. Only groupReasonMax and redactHead's margin of it
// are redacted, so a long text costs no more than a short one.
// (redact_guard_test.go fails on a record text bounded without it.)
func recordText(s string) string {
	return redactHead(s, groupReasonMax)
}
