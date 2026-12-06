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

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
)

const (
	// groupGPUShareEvidenceKey holds the evidence on the group record.
	groupGPUShareEvidenceKey = "gpushareEvidence"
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
	// gpushareRecordLogReadMax bounds the read of those lines.
	gpushareRecordLogReadMax = 1 << 20
	// gpushareRecordLogsTimeout bounds every log read of one evidence.
	gpushareRecordLogsTimeout = 10 * time.Second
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
	// gpushareLogTailReadMax bounds the read of those lines.
	gpushareLogTailReadMax = 4 << 20
	// gpushareEvidenceTimeout bounds each read of the evidence.
	gpushareEvidenceTimeout = 5 * time.Second
)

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
		if m := strings.TrimSpace(t.Message); m != "" {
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
		e.Events = append(e.Events, line+": "+truncateMiddle(strings.TrimSpace(ev.Message), gpushareEventMessageMax))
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
	if name == "" || t == nil || a.kubeClient == nil {
		return ""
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
	e := newGPUShareEvidence(pod, name, t, evs)
	e.LogTails = a.failedLogTails(ctx, pod, failedContainers(pod, name), log)
	return e.encode()
}

// containerLogTail is the end of one container's failed run's log, its
// secrets redacted; or why it could not be read.
type containerLogTail struct {
	Container string `json:"container"`
	// Run is the run read: "previous" or "current".
	Run   string `json:"run,omitempty"`
	Lines string `json:"lines,omitempty"`
	Error string `json:"error,omitempty"`
}

// failedContainers is gpu, then the pod's other containers whose last or
// current run failed, at most gpushareLogTailContainers in all.
func failedContainers(pod *corev1.Pod, gpu string) []string {
	failed := func(t *corev1.ContainerStateTerminated) bool { return t != nil && (t.ExitCode != 0 || t.Signal != 0) }
	names := []string{gpu}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if len(names) >= gpushareLogTailContainers {
			break
		}
		if cs.Name != gpu && (failed(cs.State.Terminated) || failed(cs.LastTerminationState.Terminated)) {
			names = append(names, cs.Name)
		}
	}
	return names
}

// failedLogTails reads the end of each of containers' failed runs' logs,
// all reads within gpushareRecordLogsTimeout. A read that fails leaves its
// error in place of the lines; the evidence is kept without them.
func (a *Agent) failedLogTails(ctx context.Context, pod *corev1.Pod, containers []string, log *logrus.Entry) []containerLogTail {
	lctx, cancel := context.WithTimeout(ctx, gpushareRecordLogsTimeout)
	defer cancel()
	lctx, span := tracing.Tracer().Start(lctx, "gpushare.evidence.record_log_tails", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	var tails []containerLogTail
	for _, c := range containers {
		tail := a.recordLogTail(lctx, pod, c)
		if tail.Error != "" {
			span.SetStatus(codes.Error, "read a failed run's log")
			log.WithField("container", c).WithField("error", tail.Error).Info("gpushare: cannot read a failed run's log; the record keeps its evidence without it")
		}
		tails = append(tails, tail)
	}
	return tails
}

// recordLogTail reads the end of container's failed run's log: the run
// failedRunLogOptions chooses, and when that is the previous run and its
// log is empty or cannot be read, the current one.
func (a *Agent) recordLogTail(ctx context.Context, pod *corev1.Pod, container string) containerLogTail {
	opts := failedRunLogOptions(pod, container)
	lines, limit := int64(gpushareRecordLogLines), int64(gpushareRecordLogReadMax)
	opts.TailLines, opts.LimitBytes = &lines, &limit
	b, err := a.readPodLogs(ctx, pod, opts)
	if opts.Previous && (err != nil || strings.TrimSpace(string(b)) == "") {
		cur := *opts
		cur.Previous = false
		if cb, cerr := a.readPodLogs(ctx, pod, &cur); cerr == nil && strings.TrimSpace(string(cb)) != "" {
			opts, b, err = &cur, cb, nil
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

// readPodLogs reads a container's log (podLogs in tests).
func (a *Agent) readPodLogs(ctx context.Context, pod *corev1.Pod, opts *corev1.PodLogOptions) ([]byte, error) {
	if a.podLogs != nil {
		return a.podLogs(ctx, pod.Namespace, pod.Name, opts)
	}
	return a.kubeClient.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, opts).DoRaw(ctx)
}

// redacted replaces what redactSecrets finds.
const redacted = "[REDACTED]"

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
	// An HTTP credential: "Bearer <token>", "Basic <base64>".
	{regexp.MustCompile(`(?i)\b((?:bearer|basic)\s+)[A-Za-z0-9._~+/=-]{8,}`), "${1}" + redacted},
	// A URL's password: scheme://user:password@host.
	{regexp.MustCompile(`(://[^/\s:@]+:)[^/\s@]+@`), "${1}" + redacted + "@"},
	// A key that names a secret, then its value: HF_TOKEN=…, "password": "…",
	// api-key: …; not max_tokens=…, whose key does not end in one.
	{regexp.MustCompile(`(?i)([\w.-]*(?:token|secret|passw(?:or)?d|pwd|api[_-]?key|access[_-]?key|private[_-]?key|credentials?|authorization|cookie)["']?\s*[:=]\s*["']?)[^\s"',;&}]+`), "${1}" + redacted},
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
	lctx, cancel := context.WithTimeout(ctx, gpushareEvidenceTimeout)
	defer cancel()
	lctx, span := tracing.Tracer().Start(lctx, "gpushare.evidence.log_tail", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	// The kubelet cuts LimitBytes from the start of the tail; the end, where
	// a failure says why, is kept here instead. The limit only bounds the
	// read.
	b, err := a.readPodLogs(lctx, pod, failedRunLogOptions(pod, container))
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
