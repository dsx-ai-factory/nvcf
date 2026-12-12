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
// None of it is tenant text (tenant_text.go): a termination, an event and
// a log keep their failure signatures, an event its message only when it
// is a kubelet template, a probe its shape. The record is a redact.Record
// (putEvidence is its only writer) of those typed shapes.

import (
	"context"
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
)

const (
	// groupGPUShareEvidenceKey holds the evidence on the group record.
	groupGPUShareEvidenceKey = "gpushareEvidence"
	// gpushareEvidenceMax bounds it; the oldest events go first.
	gpushareEvidenceMax = 16 << 10
	// gpushareEvidenceEvents is how many of the pod's last events it keeps.
	gpushareEvidenceEvents = 20
	// gpushareEvidenceTimeout bounds each read of the evidence.
	gpushareEvidenceTimeout = 5 * time.Second
)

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
	sorted := sortedEvents(evs)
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
// gpushareEvidenceMax: the oldest events go first, then the probes. The
// zero Record when it cannot be kept.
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
	if name == "" || t == nil || a.kubeClient == nil {
		return redact.Record{}
	}
	var evs []corev1.Event
	ectx, cancel := context.WithTimeout(ctx, gpushareEvidenceTimeout)
	ectx, span := tracing.Tracer().Start(ectx, "gpushare.evidence.events", trace.WithSpanKind(trace.SpanKindClient))
	list, err := a.kubeClient.CoreV1().Events(pod.Namespace).List(ectx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(pod.UID)})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "list the pod's events")
	}
	span.End()
	cancel()
	if err != nil {
		log.WithError(err).Info("gpushare: cannot read the failed pod's events; its evidence goes without them")
	} else {
		evs = list.Items
	}
	return newGPUShareEvidence(pod, name, t, evs).encode()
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
	lctx, cancel := context.WithTimeout(ctx, gpushareEvidenceTimeout)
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
// failure, a stall): redacted, then bounded to groupReasonMax. An error's
// text can name a signed URL; a failure, a workload's termination message.
// (redact_guard_test.go fails on a record text bounded without it.)
func recordText(s string) string {
	return truncate(redact.String(s), groupReasonMax)
}
