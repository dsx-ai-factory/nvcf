// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// A pod replaced after failing under the library leaves on its record
// what tells a probe's kill from another: the last termination, its probes
// and grace period, the pod's events, and the end of the failed run's log
// (which the agent's log keeps too).
func TestConsiderGPUShareFailure_KeepsTheEvidence(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	now := time.Now()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	term := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated
	term.StartedAt, term.FinishedAt = metav1.NewTime(now.Add(-time.Minute)), metav1.NewTime(now)
	grace := int64(30)
	pod.Spec.TerminationGracePeriodSeconds = &grace
	pod.Spec.Containers[0].LivenessProbe = &corev1.Probe{
		ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health", Port: intstr.FromInt32(8000)}},
		PeriodSeconds: 10, TimeoutSeconds: 1, FailureThreshold: 3,
	}
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CoreV1().Events("fn").Create(ctx, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "k", Namespace: "fn"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: "fn", Name: "engine-0", UID: "uid-0", FieldPath: "spec.containers{engine}"},
		Reason:         "Killing", Message: "Container engine failed liveness probe, will be restarted", LastTimestamp: metav1.NewTime(now),
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)

	raw := getRecord(t, a, criuGroupConfigMapName(fnKey(t, a)))[groupGPUShareEvidenceKey]
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatalf("evidence %q: %v", raw, err)
	}
	if e.Pod != "fn/engine-0" || e.Container != "engine" || e.RestartCount != 2 {
		t.Errorf("evidence names %s %s restarts %d", e.Pod, e.Container, e.RestartCount)
	}
	if !strings.Contains(e.LastState, "reason Error, exit code 137") {
		t.Errorf("lastState %q", e.LastState)
	}
	if len(e.Probes) != 1 || e.Probes[0] != "liveness http /health:8000 initialDelay=0s period=10s timeout=1s failureThreshold=3" {
		t.Errorf("probes %q", e.Probes)
	}
	if e.GracePeriodS == nil || *e.GracePeriodS != 30 {
		t.Errorf("grace period %v", e.GracePeriodS)
	}
	if len(e.Events) != 1 || !strings.Contains(e.Events[0], "Killing spec.containers{engine}: Container engine failed liveness probe") {
		t.Errorf("events %q", e.Events)
	}
	// The fake clientset answers every log read with "fake logs".
	if len(e.LogTails) != 1 || e.LogTails[0].Container != "engine" || e.LogTails[0].Run != "previous" || e.LogTails[0].Lines != "fake logs" {
		t.Errorf("log tails %+v", e.LogTails)
	}
	if !strings.Contains(agentLog.String(), "the end of the failed run's log") || !strings.Contains(agentLog.String(), "fake logs") {
		t.Errorf("the agent's log lacks the failed run's log tail:\n%s", agentLog.String())
	}
}

// A pod nothing would recreate is left as it is, its logs with it: the
// agent does not copy them.
func TestConsiderGPUShareFailure_NoLogTailForAPodItKeeps(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)
	if getRecord(t, a, criuGroupConfigMapName(fnKey(t, a)))[groupGPUShareEvidenceKey] == "" {
		t.Error("no evidence on the record")
	}
	if strings.Contains(agentLog.String(), "fake logs") {
		t.Error("the agent logged the log of a pod it leaves in place")
	}
}

// The record keeps the last gpushareEvidenceEvents events, oldest dropped
// first, each message bounded, and the whole within gpushareEvidenceMax.
func TestGPUShareEvidence_Bounded(t *testing.T) {
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	base := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	var evs []corev1.Event
	for i := 49; i >= 0; i-- { // newest first: the order must not matter
		evs = append(evs, corev1.Event{Reason: fmt.Sprintf("R%02d", i), Message: strings.Repeat("m", 4096),
			LastTimestamp: metav1.NewTime(base.Add(time.Duration(i) * time.Second))})
	}
	e := newGPUShareEvidence(pod, "engine", pod.Status.ContainerStatuses[0].LastTerminationState.Terminated, evs)
	if len(e.Events) != gpushareEvidenceEvents || e.EventsDropped != 50-gpushareEvidenceEvents {
		t.Fatalf("kept %d events, dropped %d", len(e.Events), e.EventsDropped)
	}
	if !strings.Contains(e.Events[0], " R30") || !strings.Contains(e.Events[len(e.Events)-1], " R49") {
		t.Errorf("kept %q … %q, want R30 … R49", e.Events[0], e.Events[len(e.Events)-1])
	}
	for _, line := range e.Events {
		if len(line) > gpushareEventMessageMax+64 {
			t.Fatalf("event line of %d bytes", len(line))
		}
	}

	// Past the byte bound, the oldest events go first.
	big := gpushareEvidence{Pod: "fn/p", Container: "c"}
	n := 2 * gpushareEvidenceMax / 200
	for i := 0; i < n; i++ {
		big.Events = append(big.Events, fmt.Sprintf("E%03d %s", i, strings.Repeat("x", 200)))
	}
	s := big.encode()
	if len(s) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, max %d", len(s), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(s), &back); err != nil {
		t.Fatal(err)
	}
	if last := fmt.Sprintf("E%03d", n-1); back.EventsDropped == 0 || !strings.HasPrefix(back.Events[len(back.Events)-1], last) {
		t.Errorf("dropped %d, last %q", back.EventsDropped, back.Events[len(back.Events)-1][:4])
	}
}

func TestDescribeProbe(t *testing.T) {
	for want, p := range map[string]*corev1.Probe{
		"startup tcp :8000 initialDelay=5s period=2s timeout=1s failureThreshold=600": {
			ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8000)}}, InitialDelaySeconds: 5, PeriodSeconds: 2, TimeoutSeconds: 1, FailureThreshold: 600},
		"startup grpc :9000 initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{GRPC: &corev1.GRPCAction{Port: 9000}}},
		"startup exec initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"secret-token"}}}},
	} {
		if got := describeProbe("startup", p); got != want {
			t.Errorf("describeProbe = %q, want %q", got, want)
		}
	}
}

// A probe path with no length limit, full of characters JSON escapes,
// still leaves valid JSON within the bound once every event is gone: the
// fields are cut, never the JSON.
func TestGPUShareEvidence_OversizedEscapedProbeStaysValidJSON(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "fn"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "inference",
		LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/" + strings.Repeat("<&>", 20000), Port: intstr.FromInt(8000)}}},
	}}}}
	enc := newGPUShareEvidence(pod, "inference", &corev1.ContainerStateTerminated{ExitCode: 137}, nil).encode()
	if enc == "" || len(enc) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, want 1..%d", len(enc), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(enc), &back); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if back.Pod != "fn/p" || len(back.Probes) != 1 {
		t.Errorf("decoded %+v", back)
	}
}

// The log read is of the run lastFailure chose: the current run when it
// has terminated with a failure, else the previous one.
func TestFailedRunLogOptions(t *testing.T) {
	status := func(cur *corev1.ContainerStateTerminated) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "inference", RestartCount: 1,
			State:                corev1.ContainerState{Terminated: cur},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}}}}
	}
	for name, tc := range map[string]struct {
		cur          *corev1.ContainerStateTerminated
		wantPrevious bool
	}{
		"current run failed":      {&corev1.ContainerStateTerminated{ExitCode: 137}, false},
		"current run running":     {nil, true},
		"current run exited zero": {&corev1.ContainerStateTerminated{ExitCode: 0}, true},
	} {
		o := failedRunLogOptions(status(tc.cur), "inference")
		if o.Previous != tc.wantPrevious {
			t.Errorf("%s: Previous %v, want %v", name, o.Previous, tc.wantPrevious)
		}
		if o.Container != "inference" || *o.TailLines != gpushareLogTailLines {
			t.Errorf("%s: options %+v", name, o)
		}
	}
}

// failedPod is a pod of configuration cache://cfg whose GPU container
// failed under the library twice, with more failed containers: sidecars
// named in failedSidecars.
func failedPod(t *testing.T, a *Agent, failedSidecars ...string) *corev1.Pod {
	t.Helper()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	for _, n := range failedSidecars {
		pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: n})
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: n, RestartCount: 1,
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}})
	}
	// A container that has not failed is not read.
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "healthy"})
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: "healthy",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
	if _, err := a.kubeClient.CoreV1().Pods("fn").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}

// recordEvidence is the evidence on configuration cache://cfg's record.
func recordEvidence(t *testing.T, a *Agent) (gpushareEvidence, string) {
	t.Helper()
	d := getRecord(t, a, criuGroupConfigMapName(fnKey(t, a)))
	if d["state"] != criuGroupStateGPUShareFailed {
		t.Errorf("record state %q, want %q", d["state"], criuGroupStateGPUShareFailed)
	}
	raw := d[groupGPUShareEvidenceKey]
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatalf("evidence %q: %v", raw, err)
	}
	return e, raw
}

// The record keeps the end of each failed container's failed run's log,
// the GPU container's first: at most gpushareLogTailContainers
// containers, each its last gpushareRecordLogLines lines within
// gpushareRecordLogMax bytes.
func TestConsiderGPUShareFailure_KeepsBoundedLogTails(t *testing.T) {
	a, _ := fallbackAgent(t)
	var reads []string
	a.podLogs = func(_ context.Context, ns, pod string, o *corev1.PodLogOptions) ([]byte, error) {
		reads = append(reads, o.Container)
		if o.TailLines == nil || *o.TailLines > 200 || !o.Previous {
			t.Errorf("read %s: options %+v", o.Container, o)
		}
		var b strings.Builder
		for i := 0; i < 500; i++ {
			fmt.Fprintf(&b, "%s line %03d %s\n", o.Container, i, strings.Repeat("x", 300))
		}
		return []byte(b.String()), nil
	}
	pod := failedPod(t, a, "sidecar-a", "sidecar-b", "sidecar-c")
	(&criuAutoRestorer{a: a}).considerFallback(context.Background(), pod)

	e, raw := recordEvidence(t, a)
	if len(raw) > gpushareEvidenceMax {
		t.Errorf("evidence of %d bytes, max %d", len(raw), gpushareEvidenceMax)
	}
	var names []string
	for _, tail := range e.LogTails {
		names = append(names, tail.Container)
		if len(tail.Lines) > gpushareRecordLogMax {
			t.Errorf("%s: %d bytes of log, max %d", tail.Container, len(tail.Lines), gpushareRecordLogMax)
		}
		if n := strings.Count(tail.Lines, "\n") + 1; n > gpushareRecordLogLines {
			t.Errorf("%s: %d lines of log, max %d", tail.Container, n, gpushareRecordLogLines)
		}
		if !strings.HasSuffix(tail.Lines, tail.Container+" line 499 "+strings.Repeat("x", 300)) {
			t.Errorf("%s: the log's end is not kept: …%q", tail.Container, tail.Lines[max(0, len(tail.Lines)-40):])
		}
		if tail.Run != "previous" || tail.Error != "" {
			t.Errorf("%s: run %q error %q", tail.Container, tail.Run, tail.Error)
		}
	}
	if strings.Join(names, ",") != "engine,sidecar-a,sidecar-b" {
		t.Errorf("log tails of %v, want engine,sidecar-a,sidecar-b", names)
	}
	for _, c := range reads {
		if c == "healthy" || c == "sidecar-c" {
			t.Errorf("read the log of %s", c)
		}
	}
}

// A previous run with an empty log falls back to the current run's.
func TestRecordLogTail_EmptyPreviousReadsCurrent(t *testing.T) {
	a, _ := fallbackAgent(t)
	a.podLogs = func(_ context.Context, _, _ string, o *corev1.PodLogOptions) ([]byte, error) {
		if o.Previous {
			return nil, nil
		}
		return []byte("current run: CUDA error\n"), nil
	}
	tail := a.recordLogTail(context.Background(), withLibrary(crashing(enginePod(0), 2, 137)), "engine")
	if tail.Run != "current" || tail.Lines != "current run: CUDA error" || tail.Error != "" {
		t.Errorf("tail %+v", tail)
	}
}

// A log that cannot be read leaves its error, and the record is written
// with the rest of the evidence.
func TestConsiderGPUShareFailure_LogReadFailureStillWritesRecord(t *testing.T) {
	a, _ := fallbackAgent(t)
	a.podLogs = func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		return nil, errors.New("namespaces \"fn\" not found")
	}
	pod := failedPod(t, a)
	(&criuAutoRestorer{a: a}).considerFallback(context.Background(), pod)

	e, _ := recordEvidence(t, a)
	if e.Container != "engine" || !strings.Contains(e.LastState, "exit code 137") {
		t.Errorf("evidence %+v", e)
	}
	if len(e.LogTails) != 1 || e.LogTails[0].Lines != "" || !strings.Contains(e.LogTails[0].Error, "not found") {
		t.Errorf("log tails %+v", e.LogTails)
	}
}

// A secret in the log reaches neither the record nor the agent's log.
func TestConsiderGPUShareFailure_RedactsTheLogTail(t *testing.T) {
	a, _ := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	const token = "hf_abcdefghijklmnopqrstuvwxyz0123"
	a.podLogs = func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		return []byte("env: HF_TOKEN=" + token + "\nRuntimeError: CUDA error\n"), nil
	}
	pod := failedPod(t, a)
	(&criuAutoRestorer{a: a}).considerFallback(context.Background(), pod)

	e, raw := recordEvidence(t, a)
	if strings.Contains(raw, token) {
		t.Fatalf("the record keeps the token: %s", raw)
	}
	if strings.Contains(agentLog.String(), token) || !strings.Contains(agentLog.String(), "HF_TOKEN=[REDACTED]") {
		t.Errorf("the agent's log tail is not redacted:\n%s", agentLog.String())
	}
	if len(e.LogTails) != 1 || e.LogTails[0].Lines != "env: HF_TOKEN=[REDACTED]\nRuntimeError: CUDA error" {
		t.Errorf("log tails %+v", e.LogTails)
	}
}

func TestRedactSecrets(t *testing.T) {
	for in, want := range map[string]string{
		"HF_TOKEN=hf_abcdefghijklmnopqrstuvwxyz0123":                                                       "HF_TOKEN=[REDACTED]",
		"NGC_API_KEY=nvapi-AbCdEfGhIjKlMnOpQrStUvWxYz012345":                                               "NGC_API_KEY=[REDACTED]",
		`{"password": "hunter2", "user": "me"}`:                                                            `{"password": "[REDACTED]", "user": "me"}`,
		"api-key: s3cr3tvalue":                                                                             "api-key: [REDACTED]",
		"Authorization: Bearer abcdef0123456789":                                                           "Authorization: [REDACTED] [REDACTED]",
		"calling with bearer abcdef0123456789xyz":                                                          "calling with bearer [REDACTED]",
		"fetch https://user:pa55word@registry.example.com/v2/":                                             "fetch https://user:[REDACTED]@registry.example.com/v2/",
		"leaked ghp_abcdefghijklmnopqrstuvwxyz0123 here":                                                   "leaked [REDACTED] here",
		"aws AKIAABCDEFGHIJKLMNOP key":                                                                     "aws [REDACTED] key",
		"jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U": "jwt [REDACTED]",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEow\nabc\n-----END RSA PRIVATE KEY-----\nnext":                "[REDACTED]\nnext",
		"-----BEGIN PRIVATE KEY-----\nMIIEow cut off":                                                      "[REDACTED]",
		"MIIEowIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AHB7MvBhN3x2nEYqkEaJ\n-----END RSA PRIVATE KEY-----":  "[REDACTED]\n-----END RSA PRIVATE KEY-----",
		// What an inference engine logs is left as it is.
		"max_num_batched_tokens=8192 max_tokens: 512":     "max_num_batched_tokens=8192 max_tokens: 512",
		"RuntimeError: CUDA error: out of memory":         "RuntimeError: CUDA error: out of memory",
		"INFO 12-03 10:00:00 Loading weights took 41.2 s": "INFO 12-03 10:00:00 Loading weights took 41.2 s",
	} {
		if got := redactSecrets(in); got != want {
			t.Errorf("redactSecrets(%q) = %q, want %q", in, got, want)
		}
	}
}

// Policy engine events do not count against the event cap: the kubelet's
// and the scheduler's are kept however many there are.
func TestGPUShareEvidence_DropsPolicyEvents(t *testing.T) {
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	base := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	evs := []corev1.Event{
		{Reason: "Scheduled", Message: "Successfully assigned fn/engine-0", LastTimestamp: metav1.NewTime(base)},
		{Reason: "Unhealthy", Message: "Startup probe failed", LastTimestamp: metav1.NewTime(base.Add(time.Minute))},
		{Reason: "BackOff", Message: "Back-off restarting failed container", LastTimestamp: metav1.NewTime(base.Add(2 * time.Minute))},
	}
	for i := 0; i < 100; i++ {
		evs = append(evs, corev1.Event{Reason: gpusharePolicyEventReason, Message: "policy require-labels fail",
			LastTimestamp: metav1.NewTime(base.Add(time.Hour + time.Duration(i)*time.Second))})
	}
	e := newGPUShareEvidence(pod, "engine", pod.Status.ContainerStatuses[0].LastTerminationState.Terminated, evs)
	if e.PolicyEventsDropped != 100 || e.EventsDropped != 0 {
		t.Errorf("dropped %d policy events and %d others, want 100 and 0", e.PolicyEventsDropped, e.EventsDropped)
	}
	if len(e.Events) != 3 || !strings.Contains(e.Events[0], " Scheduled") || !strings.Contains(e.Events[2], " BackOff") {
		t.Errorf("events %q", e.Events)
	}
}

// Log tails that JSON escapes many times over still encode within the
// bound: the longest is cut first, and the GPU container's tail is the
// last kept.
func TestGPUShareEvidence_EscapedLogTailsStayBounded(t *testing.T) {
	ctl := strings.Repeat("\x01", gpushareRecordLogMax) // 6 bytes each in JSON
	e := gpushareEvidence{Pod: "fn/p", Container: "engine", LogTails: []containerLogTail{
		{Container: "engine", Lines: "start " + ctl + " engine end"},
		{Container: "a", Lines: ctl + " a end"},
		{Container: "b", Lines: ctl + " b end"},
	}}
	enc := e.encode()
	if enc == "" || len(enc) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, want 1..%d", len(enc), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(enc), &back); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if len(back.LogTails) == 0 || back.LogTails[0].Container != "engine" || !strings.HasSuffix(back.LogTails[0].Lines, " engine end") {
		t.Errorf("the GPU container's log end is not kept: %d tails", len(back.LogTails))
	}
	if len(e.LogTails[0].Lines) != len("start "+ctl+" engine end") {
		t.Error("encode cut the caller's log tails")
	}
}
