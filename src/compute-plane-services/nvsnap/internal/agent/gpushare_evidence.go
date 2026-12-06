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
// anything that looks like a secret redacted first (redactSecrets). Policy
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

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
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

// gpushareEvidence is what the record keeps of a pod's failed starts.
type gpushareEvidence struct {
	Pod           string   `json:"pod"`
	Container     string   `json:"container"`
	RestartCount  int32    `json:"restartCount"`
	LastState     string   `json:"lastState"`
	Probes        []string `json:"probes,omitempty"`
	GracePeriodS  *int64   `json:"terminationGracePeriodSeconds,omitempty"`
	Events        []string `json:"events,omitempty"`
	EventsDropped int      `json:"eventsDropped,omitempty"`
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
	e := gpushareEvidence{Pod: pod.Namespace + "/" + pod.Name, Container: container, GracePeriodS: pod.Spec.TerminationGracePeriodSeconds}
	for i := range pod.Status.ContainerStatuses {
		if cs := &pod.Status.ContainerStatuses[i]; cs.Name == container {
			e.RestartCount = cs.RestartCount
		}
	}
	if t != nil {
		e.LastState = fmt.Sprintf("reason %s, exit code %d, signal %d, ran %s to %s", t.Reason, t.ExitCode, t.Signal,
			t.StartedAt.UTC().Format(time.RFC3339), t.FinishedAt.UTC().Format(time.RFC3339))
		// The termination message is the workload's own text (the end of
		// its log, with FallbackToLogsOnError): redacted as its log is.
		if m := strings.TrimSpace(redactSecrets(t.Message)); m != "" {
			e.LastState += ": " + truncateMiddle(m, terminationMessageMax)
		}
	}
	for i := range pod.Spec.Containers {
		if c := &pod.Spec.Containers[i]; c.Name == container {
			for _, p := range []struct {
				kind  string
				probe *corev1.Probe
			}{{"liveness", c.LivenessProbe}, {"readiness", c.ReadinessProbe}, {"startup", c.StartupProbe}} {
				if p.probe != nil {
					e.Probes = append(e.Probes, describeProbe(p.kind, p.probe))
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
		e.Events = append(e.Events, line+": "+truncateMiddle(strings.TrimSpace(redactSecrets(ev.Message)), gpushareEventMessageMax))
	}
	return e
}

// describeProbe is a probe's kind, handler and timing.
func describeProbe(kind string, p *corev1.Probe) string {
	h := "unknown"
	switch {
	case p.HTTPGet != nil:
		h = fmt.Sprintf("http %s:%s", p.HTTPGet.Path, p.HTTPGet.Port.String())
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
// cut, never the JSON, which stays valid.
func (e gpushareEvidence) encode() string {
	e.LogTails = append([]containerLogTail(nil), e.LogTails...)
	for {
		b, err := json.Marshal(e)
		if err != nil {
			return ""
		}
		longest := -1
		for i := range e.LogTails {
			if n := len(e.LogTails[i].Lines); n > gpushareRecordLogFloor && (longest < 0 || n > len(e.LogTails[longest].Lines)) {
				longest = i
			}
		}
		switch {
		case len(b) <= gpushareEvidenceMax:
			return string(b)
		case len(e.Events) > 0:
			e.Events = e.Events[1:]
			e.EventsDropped++
		case longest >= 0:
			t := &e.LogTails[longest]
			t.Lines = lastBytes(strings.TrimPrefix(t.Lines, cutMark), len(t.Lines)/2)
		case !e.bounded:
			e.bounded = true
			e.Pod = truncateMiddle(e.Pod, gpushareEvidenceFieldMax)
			e.Container = truncateMiddle(e.Container, gpushareEvidenceFieldMax)
			e.LastState = truncateMiddle(e.LastState, gpushareEvidenceFieldMax)
			for i := range e.Probes {
				e.Probes[i] = truncateMiddle(e.Probes[i], gpushareEvidenceFieldMax)
			}
		case len(e.Probes) > 0:
			e.Probes = nil
		case len(e.LogTails) > 0:
			e.LogTails = e.LogTails[:len(e.LogTails)-1]
			e.LogTailsDropped++
		default:
			return ""
		}
	}
}

// gpushareFailureEvidence reads the evidence of pod's failed container
// (lastFailure). "" when it has none. A read that fails leaves out what it
// would have read.
func (a *Agent) gpushareFailureEvidence(ctx context.Context, pod *corev1.Pod, log *logrus.Entry) string {
	name, t, _ := lastFailure(pod)
	if name == "" || t == nil {
		return ""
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
func (a *Agent) podsFailureEvidence(ctx context.Context, pods []*corev1.Pod, log *logrus.Entry) string {
	if a.kubeClient == nil || len(pods) == 0 || pods[0] == nil {
		return ""
	}
	bctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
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
func (a *Agent) failureEvidence(ctx context.Context, pods []*corev1.Pod, log *logrus.Entry) string {
	if a.kubeClient == nil || len(pods) == 0 || pods[0] == nil {
		return ""
	}
	lead := pods[0]
	name, t := failedTermination(lead)
	if name == "" {
		name = evidenceContainer(lead)
	}
	evs := make(chan []corev1.Event, 1)
	go func() { evs <- a.podEvents(ctx, lead, log) }()
	tails := a.failedLogTails(ctx, lead, logTargets(pods), log)
	e := newGPUShareEvidence(lead, name, t, <-evs)
	e.LogTails = tails
	return e.encode()
}

// withRestoreEvidence is change, keeping a failed restore's evidence on
// the record when change records the failure ("": none read; an earlier
// one stays).
func withRestoreEvidence(evidence string, change func(map[string]string) bool) func(map[string]string) bool {
	return func(d map[string]string) bool {
		recorded := change(d)
		if recorded && evidence != "" {
			d[groupRestoreEvidenceKey] = evidence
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
// when it is still the pod uid, all within failureEvidenceBudget; ""
// otherwise.
func (a *Agent) podEvidence(ctx context.Context, ns, name string, uid types.UID, log *logrus.Entry) string {
	if a.kubeClient == nil {
		return ""
	}
	bctx, cancel := context.WithTimeout(ctx, failureEvidenceBudget)
	defer cancel()
	p, err := a.kubeClient.CoreV1().Pods(ns).Get(bctx, name, metav1.GetOptions{})
	if err != nil || p.UID != uid {
		log.WithError(err).Info("cannot read the failed pod; its evidence is not kept")
		return ""
	}
	return a.failureEvidence(bctx, []*corev1.Pod{p}, log)
}

// podEvents lists pod's events, within ctx's deadline; none when they
// cannot be read.
func (a *Agent) podEvents(ctx context.Context, pod *corev1.Pod, log *logrus.Entry) []corev1.Event {
	ectx, span := tracing.Tracer().Start(ctx, "gpushare.evidence.events", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	list, err := a.kubeClient.CoreV1().Events(pod.Namespace).List(ectx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(pod.UID)})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "list the pod's events")
		log.WithError(err).Info("cannot read the failed pod's events; its evidence goes without them")
		return nil
	}
	return list.Items
}

// containerLogTail is the end of one container's failed run's log, its
// secrets redacted; or why it could not be read.
type containerLogTail struct {
	// Pod names the container's pod when it is not the evidence's.
	Pod       string `json:"pod,omitempty"`
	Container string `json:"container"`
	// Run is the run read: "previous" or "current".
	Run   string `json:"run,omitempty"`
	Lines string `json:"lines,omitempty"`
	Error string `json:"error,omitempty"`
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
			tails[i].Pod = tg.pod.Name
		}
		if tails[i].Error != "" {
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
// leaves its error, naming its run when the current one was tried too.
func (a *Agent) recordLogTail(ctx context.Context, pod *corev1.Pod, container string) containerLogTail {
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
	tail := containerLogTail{Container: container, Run: "current"}
	if opts.Previous {
		tail.Run = "previous"
	}
	if err != nil {
		tail.Error = truncateMiddle(err.Error(), gpushareEventMessageMax)
		return tail
	}
	tail.Lines = boundLogTail(string(b))
	return tail
}

// boundLogTail is the end of log as the record keeps it: secrets redacted
// first, so no cut can split one past recognition, then its last
// gpushareRecordLogLines lines within gpushareRecordLogMax bytes.
func boundLogTail(log string) string {
	s := strings.TrimRight(redactSecrets(log), "\n")
	if lines := strings.Split(s, "\n"); len(lines) > gpushareRecordLogLines {
		s = strings.Join(lines[len(lines)-gpushareRecordLogLines:], "\n")
	}
	return lastBytes(s, gpushareRecordLogMax-len(cutMark))
}

// readPodLogs reads a container's log (podLogs in tests), keeping its
// last max bytes. The server's LimitBytes would keep the first ones, and
// cut the end of the window, where a failure says why: the end is kept
// here instead, as the log streams.
func (a *Agent) readPodLogs(ctx context.Context, pod *corev1.Pod, opts *corev1.PodLogOptions, max int) ([]byte, error) {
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

// readTail reads r to its end, keeping its last max bytes.
func readTail(r io.Reader, max int) ([]byte, error) {
	buf := make([]byte, 0, min(max, 64<<10))
	chunk := make([]byte, 32<<10)
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if len(buf) > max {
			buf = append(buf[:0], buf[len(buf)-max:]...)
		}
		if err == io.EOF {
			return buf, nil
		}
		if err != nil {
			return buf, err
		}
	}
}

// redacted replaces what redactSecrets finds.
const redacted = "[REDACTED]"

// urlUser and urlPassword are a URL userinfo's user and password.
const (
	urlUser     = `[^/\s:@]+`
	urlPassword = `[^/\s@]+`
)

// secretKeys is how the key of a secret ends.
const secretKeys = `(?:token|secret|passw(?:or)?d|pwd|api[_-]?key|access[_-]?key|private[_-]?key|credentials?|authorization|cookie)`

// secretPatterns are what redactSecrets replaces, in order; each keeps its
// first group, when it has one.
var secretPatterns = []struct {
	re   *regexp.Regexp
	with string
}{
	// A private key, to its end or the log's.
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`), redacted},
	// A PEM body line (64 base64 characters alone), as of a private key
	// whose BEGIN line the log's tail cut off.
	{regexp.MustCompile(`(?m)^[A-Za-z0-9+/]{64}\r?$`), redacted},
	// An HTTP credential, however short: "Bearer <token>", "Basic <base64>".
	{regexp.MustCompile(`(?i)\b((?:bearer|basic)\s+)[A-Za-z0-9._~+/=-]+`), "${1}" + redacted},
	// A URL's password: the userinfo's after its colon. (Built from parts:
	// whole, the pattern reads to secret scanners as a URL with a
	// password.)
	{regexp.MustCompile(`(://` + urlUser + `:)` + urlPassword + `@`), "${1}" + redacted + "@"},
	// A Cookie or Set-Cookie header: every cookie in it, to the line's end.
	{regexp.MustCompile(`(?im)\b((?:set-)?cookie\s*:\s*)[^\r\n]+`), "${1}" + redacted},
	// A key that names a secret, then its quoted value, whole: "…" or '…',
	// escaped characters (\" in JSON) included.
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `["']?\s*[:=]\s*)"(?:[^"\\\r\n]|\\.)*"`), "${1}\"" + redacted + "\""},
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `["']?\s*[:=]\s*)'(?:[^'\\\r\n]|\\.)*'`), "${1}'" + redacted + "'"},
	// A key that names a secret, then its value: HF_TOKEN=…, "password": "…",
	// api-key: …; not max_tokens=…, whose key does not end in one.
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `["']?\s*[:=]\s*["']?)[^\s"',;&}]+`), "${1}" + redacted},
	// Tokens by their shape: NGC, Hugging Face, GitHub, GitLab, Slack, AWS
	// access key IDs, OpenAI-style, JWTs.
	{regexp.MustCompile(`\b(?:nvapi-[\w-]{20,}|hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|xox[abposr]-[\w-]{10,}|(?:AKIA|ASIA)[0-9A-Z]{16}|sk-[\w-]{20,}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`), redacted},
}

// redactSecrets is s with anything that looks like a secret or a token
// replaced by [REDACTED]. A workload's log can print its environment or
// its configuration; the record is readable by whoever reads ConfigMaps
// in nvsnap-system.
func redactSecrets(s string) string {
	for _, p := range secretPatterns {
		s = p.re.ReplaceAllString(s, p.with)
	}
	return s
}

// logFailedRunTail logs the end of container's previous run's log, its
// secrets redacted: more of the workload's own output than the record
// keeps, in the agent's log (and its retention).
func (a *Agent) logFailedRunTail(ctx context.Context, pod *corev1.Pod, container string, log *logrus.Entry) {
	lctx, span := tracing.Tracer().Start(ctx, "gpushare.evidence.log_tail", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	b, err := a.readPodLogs(lctx, pod, failedRunLogOptions(pod, container), gpushareLogTailReadMax)
	l := log.WithField("container", container)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "read the failed run's log")
		l.WithError(err).Info("gpushare: cannot read the failed run's log")
		return
	}
	l.WithField("logTail", lastBytes(redactSecrets(string(b)), gpushareLogTailMax)).Warn("gpushare: the end of the failed run's log, before the pod is replaced")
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
func keepEvidence(d map[string]string, evidence string) {
	if evidence != "" {
		d[groupGPUShareEvidenceKey] = evidence
	}
}

// lastBytes is the end of s, at most n bytes, marked when cut; the cut
// moves forward to a rune boundary, never splitting one.
func lastBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	from := len(s) - n
	for from < len(s) && !utf8.RuneStart(s[from]) {
		from++
	}
	return cutMark + s[from:]
}

// cutMark leads what lastBytes cut.
const cutMark = "… "
