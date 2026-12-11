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
// Neither outlives what deletes it next: the namespace goes with the
// function, and the agent's log with its pod when the DaemonSet rolls. So
// the record also keeps the last lines of each failed container's failed
// run (logTails: at most gpushareLogTailContainers containers,
// gpushareRecordLogLines lines and gpushareRecordLogMax bytes each), with
// anything that looks like a secret redacted first (internal/redact). Policy
// engine events (Kyverno's PolicyViolation) are left out before the event
// cap: dozens of them per pod pushed out the kubelet's and the
// scheduler's.
//
// Every other failure the group record records keeps the same evidence
// of its pods (podsFailureEvidence), under its own key: a capture's
// (captureEvidence), a failed or not-run restore's, a group's or a lone
// pod's (restoreEvidence), and that of a pod admitted without the library
// that failed as well (fallbackEvidence). The NvsnapFunction's reason
// names them (fnstatus).
//
// Every sink of this evidence redacts it with internal/redact, the one
// redactor: the record's fields are redact.Text and the record a
// redact.Record (putEvidence is its only writer), the agent's logger
// redacts every entry (redact.NewLogger), and so does every Kubernetes
// event (Agent.event). redact_sinks_test.go plants secrets in each source
// and greps each sink; redact_guard_test.go fails the build when a sink is
// written around it.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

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
	// 1 MiB in all); the oldest events go first, then log lines.
	gpushareEvidenceMax = 48 << 10
	// gpushareLogTailContainers is how many failed containers' logs it
	// keeps: the GPU container first.
	gpushareLogTailContainers = 3
	// gpushareRecordLogLines and gpushareRecordLogMax bound each one.
	gpushareRecordLogLines = 50
	gpushareRecordLogMax   = 8 << 10
	// gpushareRecordLogFloor is as far as encode cuts a log before it
	// drops one.
	gpushareRecordLogFloor = 1 << 10
	// gpushareRecordLogReadMax bounds what is kept of the read of those
	// lines: its end.
	gpushareRecordLogReadMax = 1 << 20
	// gpusharePolicyEventReason is the reason of a policy engine's (Kyverno)
	// events, left out of the evidence.
	gpusharePolicyEventReason = "PolicyViolation"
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
	// gpushareLogTailReadMax bounds what is kept of the read of those
	// lines: its end.
	gpushareLogTailReadMax = 4 << 20
)

// failureEvidenceBudget bounds all the reads of one failure's evidence
// (podsFailureEvidence, podEvidence; and, on a failed start under the
// library, with the agent's own log tail): a failure's pods are replaced,
// and their replacements start, only once it is read. Its reads run in
// parallel. A variable for tests.
var failureEvidenceBudget = 5 * time.Second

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
	// EventsError is why the pod's events could not be read: without it
	// a record with no events reads as a pod that had none.
	EventsError redact.Text `json:"eventsError,omitempty"`
	// PolicyEventsDropped counts the PolicyViolation events left out.
	PolicyEventsDropped int `json:"policyEventsDropped,omitempty"`
	// LogTails are the ends of the failed containers' failed runs' logs.
	LogTails []containerLogTail `json:"logTails,omitempty"`
	// LogTailsDropped counts the log tails encode left out.
	LogTailsDropped int `json:"logTailsDropped,omitempty"`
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
	sorted := make([]corev1.Event, 0, len(evs))
	for i := range evs {
		if evs[i].Reason == gpusharePolicyEventReason {
			e.PolicyEventsDropped++
			continue
		}
		sorted = append(sorted, evs[i])
	}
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
// the longest log tail is halved, keeping its end, down to
// gpushareRecordLogFloor (JSON escapes a control byte in 6); then the
// remaining fields are bounded (a probe's HTTP path has no limit), the
// probes go, and last the log tails, the GPU container's last. Fields are
// cut, never the JSON, which stays valid. The zero Record when it cannot
// be kept.
func (e gpushareEvidence) encode() redact.Record {
	e.LogTails = append([]containerLogTail(nil), e.LogTails...)
	for {
		r, err := redact.JSON(e)
		if err != nil {
			return redact.Record{}
		}
		longest := -1
		for i := range e.LogTails {
			if n := len(e.LogTails[i].Lines.String()); n > gpushareRecordLogFloor && (longest < 0 || n > len(e.LogTails[longest].Lines.String())) {
				longest = i
			}
		}
		switch {
		case len(r.String()) <= gpushareEvidenceMax:
			return r
		case len(e.Events) > 0:
			e.Events = e.Events[1:]
			e.EventsDropped++
		case longest >= 0:
			t := &e.LogTails[longest]
			t.Lines = cutText(t.Lines, len(t.Lines.String())/2)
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
		case len(e.LogTails) > 0:
			e.LogTails = e.LogTails[:len(e.LogTails)-1]
			e.LogTailsDropped++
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
// its events, and the log tails of logTargets(pods). "" without a kube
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
	tails := a.failedLogTails(ctx, lead, logTargets(pods), log)
	read := <-evs
	e := newGPUShareEvidence(lead, name, t, read.items)
	if read.err != nil {
		e.EventsError = redact.Of(truncateMiddle(read.err.Error(), gpushareEventMessageMax))
	}
	e.LogTails = tails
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

// containerLogTail is the end of one container's failed run's log, its
// secrets redacted; or why it could not be read.
type containerLogTail struct {
	// Pod names the container's pod when it is not the evidence's.
	Pod       redact.Text `json:"pod,omitempty"`
	Container redact.Text `json:"container"`
	// Run is the run read: "previous" or "current".
	Run   redact.Text `json:"run,omitempty"`
	Lines redact.Text `json:"lines,omitempty"`
	Error redact.Text `json:"error,omitempty"`
}

// logTarget is a container whose log the evidence keeps.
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
// evidence keeps, at most gpushareLogTailContainers, in this order: the
// lead's evidenceContainer; the other pods' that failed; the lead's other
// failed containers; the other pods' evidenceContainer.
func logTargets(pods []*corev1.Pod) []logTarget {
	var out []logTarget
	seen := map[string]bool{}
	add := func(p *corev1.Pod, c string) {
		k := p.Namespace + "/" + p.Name + "/" + c
		if c == "" || seen[k] || len(out) >= gpushareLogTailContainers {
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

// failedLogTails reads the end of each target's failed run's log, all
// in parallel within ctx's deadline. A read that fails leaves its error in
// place of the lines; the evidence is kept without them.
func (a *Agent) failedLogTails(ctx context.Context, lead *corev1.Pod, targets []logTarget, log *logrus.Entry) []containerLogTail {
	ctx, span := tracing.Tracer().Start(ctx, "gpushare.evidence.record_log_tails", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	tails := make([]containerLogTail, len(targets))
	var wg sync.WaitGroup
	for i, tg := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tails[i] = a.recordLogTail(ctx, tg.pod, tg.container)
		}()
	}
	wg.Wait()
	for i, tg := range targets {
		if tg.pod.Namespace != lead.Namespace || tg.pod.Name != lead.Name {
			tails[i].Pod = redact.Of(tg.pod.Name)
		}
		if !tails[i].Error.Empty() {
			span.SetStatus(codes.Error, "read a failed run's log")
			log.WithFields(logrus.Fields{"pod": tg.pod.Namespace + "/" + tg.pod.Name, "container": tg.container, "error": tails[i].Error}).
				Info("cannot read a failed run's log; the record keeps its evidence without it")
		}
	}
	return tails
}

// recordLogTail reads the end of container's failed run's log: the run
// failedRunLogOptions chooses, and when that is the previous run and its
// log is empty or cannot be read, the current one. A read that fails
// leaves its error, naming its run when the current one was tried too. A
// container that restarted during the read has its run marked unverified.
func (a *Agent) recordLogTail(ctx context.Context, pod *corev1.Pod, container string) containerLogTail {
	before, known := containerRestartCount(pod, container)
	opts := failedRunLogOptions(pod, container)
	lines := int64(gpushareRecordLogLines)
	opts.TailLines = &lines
	b, err := a.readPodLogs(ctx, pod, opts, gpushareRecordLogReadMax)
	if opts.Previous && (err != nil || strings.TrimSpace(string(b)) == "") {
		cur := *opts
		cur.Previous = false
		cb, cerr := a.readPodLogs(ctx, pod, &cur, gpushareRecordLogReadMax)
		switch {
		case cerr == nil && strings.TrimSpace(string(cb)) != "":
			opts, b, err = &cur, cb, nil
		case cerr != nil && err != nil:
			err = fmt.Errorf("previous run: %w; current run: %w", err, cerr)
		case cerr != nil:
			opts, err = &cur, fmt.Errorf("current run: %w", cerr)
		}
	}
	run := "current"
	if opts.Previous {
		run = "previous"
	}
	// A restart since pod was read moves "previous" and "current" to other
	// runs: the run read may not be the one that failed.
	if now, ok := a.liveRestartCount(ctx, pod, container); known && ok && now != before {
		run += ", unverified: the container restarted during the read"
	}
	tail := containerLogTail{Container: redact.Of(container), Run: redact.Of(run)}
	if err != nil {
		tail.Error = redact.Of(truncateMiddle(err.Error(), gpushareEventMessageMax))
		return tail
	}
	tail.Lines = redact.Of(boundLogTail(string(b)))
	return tail
}

// boundLogTail is the end of log as the record keeps it: its last
// gpushareRecordLogLines lines within gpushareRecordLogMax bytes, cut and
// redacted by lastBytes, which redacts only what it keeps: a log read can
// be megabytes. log starts at a line (readTail cuts at one).
func boundLogTail(log string) string {
	lines := strings.Split(strings.TrimRight(log, "\n"), "\n")
	if len(lines) > gpushareRecordLogLines {
		lines = lines[len(lines)-gpushareRecordLogLines:]
	}
	return lastBytes(strings.Join(lines, "\n"), gpushareRecordLogMax-len(cutMark))
}

// cutText is t's end, at most n bytes past a cut mark it already leads
// with, marked when cut. t is redacted, so it is cut anywhere (at a rune
// boundary): no secret is left in it for a cut to hide; Map redacts what
// is kept again all the same.
func cutText(t redact.Text, n int) redact.Text {
	return t.Map(func(s string) string {
		s = strings.TrimPrefix(s, cutMark)
		if len(s) <= n {
			return s
		}
		return cutMark + s[runeStartFrom(s, len(s)-n):]
	})
}

// readPodLogs reads a container's log (podLogs in tests), pod's own,
// keeping its last max bytes. The server's LimitBytes would keep the first
// ones, and cut the end of the window, where a failure says why: the end
// is kept here instead, as the log streams.
//
// A log is read by the pod's name, and the pod under that name can be a
// replacement (a StatefulSet's, a restore's) by then, or become one during
// the read. A replacement's log, a healthy run's output, is not pod's: the
// pod's UID is checked before the read and after it. (redact_guard_test.go
// fails on any other reader of a pod's log.)
func (a *Agent) readPodLogs(ctx context.Context, pod *corev1.Pod, opts *corev1.PodLogOptions, max int) ([]byte, error) {
	read := func() ([]byte, error) {
		if a.podLogs != nil {
			b, err := a.podLogs(ctx, pod.Namespace, pod.Name, opts)
			if err != nil {
				return nil, err
			}
			return readTail(bytes.NewReader(b), max)
		}
		rc, err := a.kubeClient.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, opts).Stream(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = rc.Close() }()
		return readTail(rc, max)
	}
	if err := a.samePod(ctx, pod); err != nil {
		return nil, err
	}
	b, err := read()
	if err != nil {
		return nil, err
	}
	if err := a.samePod(ctx, pod); err != nil {
		return nil, err
	}
	return b, nil
}

// readTail reads r to its end, keeping its last max bytes; from a line's
// start when it cut r (fromLineStart, given the byte before the cut too).
func readTail(r io.Reader, max int) ([]byte, error) {
	buf := make([]byte, 0, min(max+1, 64<<10))
	chunk := make([]byte, 32<<10)
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if len(buf) > max+1 {
			buf = append(buf[:0], buf[len(buf)-max-1:]...)
		}
		if err != nil {
			if len(buf) > max {
				buf = fromLineStart(buf)
			}
			if err == io.EOF {
				return buf, nil
			}
			return buf, err
		}
	}
}

// logFailedRunTail logs, as msg, the end of container's failed run's log:
// more of the workload's own output than the record keeps, in the agent's
// log (and its retention). lastBytes cuts it at a line, drops a head the
// read's window left inside a structured value, and redacts what it keeps
// (a cut could split a secret past recognition); the agent's logger
// redacts it again.
//
// It reports whether it logged the tail: false when the log could not be
// read.
func (a *Agent) logFailedRunTail(ctx context.Context, pod *corev1.Pod, container string, log *logrus.Entry, msg string) bool {
	// Bounded by failureEvidenceBudget, so a stalled API server cannot hold
	// the pod informer's handler (the first failed run's path passes its
	// context); a caller's earlier deadline still holds.
	bctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
	lctx, span := tracing.Tracer().Start(bctx, "gpushare.evidence.log_tail", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	opts := failedRunLogOptions(pod, container)
	want, _ := containerRestartCount(pod, container)
	read := func() ([]byte, error) { return a.readPodLogs(lctx, pod, opts, gpushareLogTailReadMax) }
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
	lines := int64(gpushareLogTailLines)
	previous := true
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			if cur := cs.State.Terminated; cur != nil && (cur.ExitCode != 0 || cur.Signal != 0) {
				previous = false
			}
		}
	}
	return &corev1.PodLogOptions{Container: container, Previous: previous, TailLines: &lines}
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
// longer than n is cut again, safely now, forward to a rune boundary,
// never splitting one (the first cut, after a newline, is at one).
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
		s, cut = s[runeStartFrom(s, len(s)-n):], true
	}
	if cut {
		return cutMark + s
	}
	return s
}

// runeStartFrom is the first rune boundary of s at or after from (from at
// least 0).
func runeStartFrom(s string, from int) int {
	from = max(from, 0)
	for from < len(s) && !utf8.RuneStart(s[from]) {
		from++
	}
	return from
}

// cutMark leads what lastBytes cut.
const cutMark = "… "
