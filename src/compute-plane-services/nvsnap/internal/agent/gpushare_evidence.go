// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Evidence of a pod that did not start under the gpushare library. The
// agent deletes such a pod so its replacement starts without the library
// (considerGPUShareFailure), and with it go its events and its failed
// runs' logs: what was left of one (exit code 137, reason Error) could
// not tell a probe's kill from any other. Before the delete, the mark on
// the configuration's group record keeps the failed container's last
// termination, its probes and the pod's last events (their messages bounded; a termination message or a probe failure can quote the workload),
// and the agent's own log keeps the end of the failed run's log.
//
// Every sink of this evidence redacts it with internal/redact, the one
// redactor: the record's fields are redact.Text and the record a
// redact.Record (putEvidence is its only writer), the agent's logger
// redacts every entry (redact.NewLogger), and so does every Kubernetes
// event (Agent.event). redact_sinks_test.go plants secrets in each source
// and greps each sink; redact_guard_test.go fails the build when a sink is
// written around it.

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	// gpushareEventMessageMax bounds each event's message.
	gpushareEventMessageMax = 256
	// gpushareEvidenceFieldMax bounds each other field when the evidence
	// is still too large without events.
	gpushareEvidenceFieldMax = 1 << 10
	// gpushareLogTailLines and gpushareLogTailMax bound the failed run's
	// log the agent logs.
	gpushareLogTailLines = 200
	gpushareLogTailMax   = 16 << 10
	// gpushareLogTailReadMax bounds the read of those lines.
	gpushareLogTailReadMax = 4 << 20
	// gpushareEvidenceTimeout bounds each read of the evidence.
	gpushareEvidenceTimeout = 5 * time.Second
)

// gpushareEvidence is what the record keeps of a pod's failed starts. Its
// text is redact.Text: none of it reaches the record unredacted.
type gpushareEvidence struct {
	Pod           redact.Text   `json:"pod"`
	Container     redact.Text   `json:"container"`
	RestartCount  int32         `json:"restartCount"`
	LastState     redact.Text   `json:"lastState"`
	Probes        []redact.Text `json:"probes,omitempty"`
	GracePeriodS  *int64        `json:"terminationGracePeriodSeconds,omitempty"`
	Events        []redact.Text `json:"events,omitempty"`
	EventsDropped int           `json:"eventsDropped,omitempty"`
	// bounded: encode has cut the fields to gpushareEvidenceFieldMax.
	bounded bool
}

// newGPUShareEvidence is the evidence of container of pod, failed in its
// last run t, with the pod's events evs (any order).
func newGPUShareEvidence(pod *corev1.Pod, container string, t *corev1.ContainerStateTerminated, evs []corev1.Event) gpushareEvidence {
	e := gpushareEvidence{Pod: redact.Of(pod.Namespace + "/" + pod.Name), Container: redact.Of(container), GracePeriodS: pod.Spec.TerminationGracePeriodSeconds}
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			e.RestartCount = cs.RestartCount
		}
	}
	if t != nil {
		last := fmt.Sprintf("reason %s, exit code %d, signal %d, ran %s to %s", t.Reason, t.ExitCode, t.Signal,
			t.StartedAt.UTC().Format(time.RFC3339), t.FinishedAt.UTC().Format(time.RFC3339))
		// The termination message is the workload's own text: redacted
		// before it is cut, so no cut splits a secret past recognition.
		if m := strings.TrimSpace(redact.String(t.Message)); m != "" {
			last += ": " + truncateMiddle(m, terminationMessageMax)
		}
		e.LastState = redact.Of(last)
	}
	for i := range pod.Spec.Containers {
		if c := &pod.Spec.Containers[i]; c.Name == container {
			for _, p := range []struct {
				kind  string
				probe *corev1.Probe
			}{{"liveness", c.LivenessProbe}, {"readiness", c.ReadinessProbe}, {"startup", c.StartupProbe}} {
				if p.probe != nil {
					e.Probes = append(e.Probes, redact.Of(describeProbe(p.kind, p.probe)))
				}
			}
		}
	}
	sorted := append([]corev1.Event(nil), evs...)
	sort.SliceStable(sorted, func(i, j int) bool { return eventTime(&sorted[i]).Before(eventTime(&sorted[j])) })
	if n := len(sorted); n > gpushareEvidenceEvents {
		e.EventsDropped = n - gpushareEvidenceEvents
		sorted = sorted[n-gpushareEvidenceEvents:]
	}
	for i := range sorted {
		ev := &sorted[i]
		line := fmt.Sprintf("%s %s", eventTime(ev).UTC().Format(time.RFC3339), ev.Reason)
		if ev.Count > 1 {
			line += fmt.Sprintf(" (x%d)", ev.Count)
		}
		if ev.InvolvedObject.FieldPath != "" {
			line += " " + ev.InvolvedObject.FieldPath
		}
		e.Events = append(e.Events, redact.Of(line+": "+truncateMiddle(strings.TrimSpace(redact.String(ev.Message)), gpushareEventMessageMax)))
	}
	return e
}

// describeProbe is a probe's kind, handler and timing. An HTTP probe's
// path keeps only its path: its query (a token, a signature) is dropped.
func describeProbe(kind string, p *corev1.Probe) string {
	h := "unknown"
	switch {
	case p.HTTPGet != nil:
		h = fmt.Sprintf("http %s:%s", redact.URLPath(p.HTTPGet.Path), p.HTTPGet.Port.String())
	case p.TCPSocket != nil:
		h = "tcp :" + p.TCPSocket.Port.String()
	case p.GRPC != nil:
		h = fmt.Sprintf("grpc :%d", p.GRPC.Port)
	case p.Exec != nil:
		h = "exec"
	}
	return fmt.Sprintf("%s %s initialDelay=%ds period=%ds timeout=%ds failureThreshold=%d",
		kind, h, p.InitialDelaySeconds, p.PeriodSeconds, p.TimeoutSeconds, p.FailureThreshold)
}

// encode is the evidence as the record keeps it, within
// gpushareEvidenceMax: the oldest events go first, then every event; then
// the remaining fields are bounded (a probe's HTTP path has no limit), and
// last the probes go. Fields are cut, never the JSON, which stays valid.
// The zero Record when it cannot be kept.
func (e gpushareEvidence) encode() redact.Record {
	for {
		r, err := redact.JSON(e)
		if err != nil {
			return redact.Record{}
		}
		switch {
		case len(r.String()) <= gpushareEvidenceMax:
			return r
		case len(e.Events) > 0:
			e.Events = e.Events[1:]
			e.EventsDropped++
		case !e.bounded:
			e.bounded = true
			cut := func(s string) string { return truncateMiddle(s, gpushareEvidenceFieldMax) }
			e.Pod, e.Container, e.LastState = e.Pod.Map(cut), e.Container.Map(cut), e.LastState.Map(cut)
			e.Probes = append([]redact.Text(nil), e.Probes...)
			for i := range e.Probes {
				e.Probes[i] = e.Probes[i].Map(cut)
			}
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

// logFailedRunTail logs, as msg, the end of container's failed run's log: the
// workload's own output, kept in the agent's log (and its retention) only,
// never on the record. lastBytes cuts it at a line, drops a head the
// read's window left inside a structured value, and redacts what it keeps
// (a cut could split a secret past recognition); the agent's logger
// redacts it again.
//
// It reports whether it logged the tail: false when the log could not be
// read.
func (a *Agent) logFailedRunTail(ctx context.Context, pod *corev1.Pod, container string, log *logrus.Entry, msg string) bool {
	lctx, cancel := context.WithTimeout(ctx, gpushareEvidenceTimeout)
	defer cancel()
	lctx, span := tracing.Tracer().Start(lctx, "gpushare.evidence.log_tail", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	// The kubelet cuts LimitBytes from the start of the tail; the end, where
	// a failure says why, is kept here instead. The limit only bounds the
	// read.
	opts := failedRunLogOptions(pod, container)
	want, _ := containerRestartCount(pod, container)
	read := func() ([]byte, error) { return a.readPodLogs(lctx, pod, opts) }
	b, err := read()
	l := log.WithField("container", container)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "read the failed run's log")
		l.WithError(err).Info("gpushare: cannot read the failed run's log")
		return false
	}
	// A log read names no run, only the current or the previous one when
	// the kubelet serves it. It is of the run the pod showed only if the
	// container has not restarted since. If that run was the current one
	// and the container restarted once, it is now the previous one: read
	// it again.
	now, ok := a.liveRestartCount(lctx, pod, container)
	if ok && now == want+1 && !opts.Previous {
		opts.Previous = true
		if b2, err := read(); err == nil {
			b, want = b2, want+1
			now, ok = a.liveRestartCount(lctx, pod, container)
		}
	}
	if !ok || now != want {
		l = l.WithField("logRun", "unverified: the container restarted during the read; this tail may be a later run's")
	}
	l.WithField("logTail", lastBytes(string(b), gpushareLogTailMax)).Warn(msg)
	return true
}

// readPodLogs reads a container's log, pod's own: a log is read by the
// pod's name, and the pod under that name can be a replacement (a
// StatefulSet's, a restore's) by then, or become one during the read. A
// replacement's log, a healthy run's output, is not pod's: the pod's UID
// is checked before the read and after it. (redact_guard_test.go fails on
// any other reader of a pod's log.)
func (a *Agent) readPodLogs(ctx context.Context, pod *corev1.Pod, opts *corev1.PodLogOptions) ([]byte, error) {
	if err := a.samePod(ctx, pod); err != nil {
		return nil, err
	}
	b, err := a.kubeClient.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, opts).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	if err := a.samePod(ctx, pod); err != nil {
		return nil, err
	}
	return b, nil
}

// samePod is nil when the pod named as pod is is still pod (its UID).
func (a *Agent) samePod(ctx context.Context, pod *corev1.Pod) error {
	live, err := a.kubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read the pod back: %w", err)
	}
	if live.UID != pod.UID {
		return fmt.Errorf("the pod was replaced under its name (UID %s, now %s): its log is not this run's", pod.UID, live.UID)
	}
	return nil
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

// failedRunLogOptions reads the log of the run lastFailure chose: the
// container's current run when that run has terminated with a failure
// (the kubelet has not restarted it), else its previous one.
func failedRunLogOptions(pod *corev1.Pod, container string) *corev1.PodLogOptions {
	lines, limit := int64(gpushareLogTailLines), int64(gpushareLogTailReadMax)
	previous := true
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			if cur := cs.State.Terminated; cur != nil && (cur.ExitCode != 0 || cur.Signal != 0) {
				previous = false
			}
		}
	}
	return &corev1.PodLogOptions{Container: container, Previous: previous, TailLines: &lines, LimitBytes: &limit}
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

// lastBytes is the end of s, at most n bytes, redacted, marked when cut.
// A cut starts at a line (fromLineStart), so that no secret's end is kept
// without its key; and a head inside an array or object whose key the cut,
// or the log read's window, left out is dropped (redact.DropOrphanHead),
// so that no secret's entries are kept without it. Only what it keeps is
// redacted: s can be megabytes. Redaction can lengthen it: what is then
// longer than n is cut again, safely now.
func lastBytes(s string, n int) string {
	cut := len(s) > n
	if cut {
		s = fromLineStart(s[len(s)-n-1:])
	}
	if d := redact.DropOrphanHead(s); len(d) < len(s) {
		s, cut = d, true
	}
	s = redact.String(s)
	if len(s) > n {
		s, cut = s[len(s)-n:], true
	}
	if cut {
		return "… " + s
	}
	return s
}
