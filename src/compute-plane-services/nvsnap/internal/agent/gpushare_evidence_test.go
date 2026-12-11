// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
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
	if e.Pod.String() != "fn/engine-0" || e.Container.String() != "engine" || e.RestartCount != 2 {
		t.Errorf("evidence names %s %s restarts %d", e.Pod.String(), e.Container.String(), e.RestartCount)
	}
	if !strings.Contains(e.LastState.String(), "reason Error, exit code 137") {
		t.Errorf("lastState %q", e.LastState.String())
	}
	if len(e.Probes) != 1 || e.Probes[0].String() != "liveness http /health:8000 initialDelay=0s period=10s timeout=1s failureThreshold=3" {
		t.Errorf("probes %q", e.Probes)
	}
	if e.GracePeriodS == nil || *e.GracePeriodS != 30 {
		t.Errorf("grace period %v", e.GracePeriodS)
	}
	if len(e.Events) != 1 || !strings.Contains(e.Events[0].String(), "Killing spec.containers{engine}: Container engine failed liveness probe") {
		t.Errorf("events %q", e.Events)
	}
	// The fake clientset answers every log read with "fake logs".
	if len(e.LogTails) != 1 || e.LogTails[0].Container.String() != "engine" || e.LogTails[0].Run.String() != "previous" || e.LogTails[0].Lines.String() != "fake logs" {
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
	if !strings.Contains(e.Events[0].String(), " R30") || !strings.Contains(e.Events[len(e.Events)-1].String(), " R49") {
		t.Errorf("kept %q … %q, want R30 … R49", e.Events[0].String(), e.Events[len(e.Events)-1].String())
	}
	for _, line := range e.Events {
		if len(line.String()) > gpushareEventMessageMax+64 {
			t.Fatalf("event line of %d bytes", len(line.String()))
		}
	}

	// Past the byte bound, the oldest events go first.
	big := gpushareEvidence{Pod: redact.Of("fn/p"), Container: redact.Of("c")}
	n := 2 * gpushareEvidenceMax / 200
	for i := 0; i < n; i++ {
		big.Events = append(big.Events, redact.Of(fmt.Sprintf("E%03d %s", i, strings.Repeat("x", 200))))
	}
	s := big.encode().String()
	if len(s) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, max %d", len(s), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(s), &back); err != nil {
		t.Fatal(err)
	}
	if last := fmt.Sprintf("E%03d", n-1); back.EventsDropped == 0 || !strings.HasPrefix(back.Events[len(back.Events)-1].String(), last) {
		t.Errorf("dropped %d, last %q", back.EventsDropped, back.Events[len(back.Events)-1].String()[:4])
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
		// An HTTP probe keeps its path only: its query and fragment go.
		"startup http /health:8000 initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health?token=t0k&sig=s1g#frag", Port: intstr.FromInt32(8000)}}},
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
	enc := newGPUShareEvidence(pod, "inference", &corev1.ContainerStateTerminated{ExitCode: 137}, nil).encode().String()
	if enc == "" || len(enc) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, want 1..%d", len(enc), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(enc), &back); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if back.Pod.String() != "fn/p" || len(back.Probes) != 1 {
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
	var (
		mu    sync.Mutex // the reads run in parallel
		reads []string
	)
	a.podLogs = func(_ context.Context, ns, pod string, o *corev1.PodLogOptions) ([]byte, error) {
		mu.Lock()
		reads = append(reads, o.Container)
		mu.Unlock()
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
		names = append(names, tail.Container.String())
		if len(tail.Lines.String()) > gpushareRecordLogMax {
			t.Errorf("%s: %d bytes of log, max %d", tail.Container.String(), len(tail.Lines.String()), gpushareRecordLogMax)
		}
		if n := strings.Count(tail.Lines.String(), "\n") + 1; n > gpushareRecordLogLines {
			t.Errorf("%s: %d lines of log, max %d", tail.Container.String(), n, gpushareRecordLogLines)
		}
		if !strings.HasSuffix(tail.Lines.String(), tail.Container.String()+" line 499 "+strings.Repeat("x", 300)) {
			t.Errorf("%s: the log's end is not kept: …%q", tail.Container.String(), tail.Lines.String()[max(0, len(tail.Lines.String())-40):])
		}
		if tail.Run.String() != "previous" || tail.Error.String() != "" {
			t.Errorf("%s: run %q error %q", tail.Container.String(), tail.Run.String(), tail.Error.String())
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
	a, cs := fallbackAgent(t)
	a.podLogs = func(_ context.Context, _, _ string, o *corev1.PodLogOptions) ([]byte, error) {
		if o.Previous {
			return nil, nil
		}
		return []byte("current run: CUDA error\n"), nil
	}
	tail := a.recordLogTail(context.Background(), createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137))), "engine")
	if tail.Run.String() != "current" || tail.Lines.String() != "current run: CUDA error" || tail.Error.String() != "" {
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
	if e.Container.String() != "engine" || !strings.Contains(e.LastState.String(), "exit code 137") {
		t.Errorf("evidence %+v", e)
	}
	if len(e.LogTails) != 1 || e.LogTails[0].Lines.String() != "" || !strings.Contains(e.LogTails[0].Error.String(), "not found") {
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
	token := fakeSecret("hf_", "abcdefghijklmnopqrstuvwxyz0123")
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
	if len(e.LogTails) != 1 || e.LogTails[0].Lines.String() != "env: HF_TOKEN=[REDACTED]\nRuntimeError: CUDA error" {
		t.Errorf("log tails %+v", e.LogTails)
	}
}

func TestRedactSecrets(t *testing.T) {
	for in, want := range map[string]string{
		"HF_TOKEN=" + fakeSecret("hf_", "abcdefghijklmnopqrstuvwxyz0123"):         "HF_TOKEN=[REDACTED]",
		"NGC_API_KEY=" + fakeSecret("nvapi-", "AbCdEfGhIjKlMnOpQrStUvWxYz012345"): "NGC_API_KEY=[REDACTED]",
		`{"password": "hunter2", "user": "me"}`:                                   `{"password": "[REDACTED]", "user": "me"}`,
		"api-key: s3cr3tvalue":                                                    "api-key: [REDACTED]",
		"Authorization: Bearer abcdef0123456789":                                  "Authorization: [REDACTED]",
		"calling with bearer abcdef0123456789xyz":                                 "calling with bearer [REDACTED]",
		// Short HTTP credentials, whole.
		"Authorization: Bearer abc123": "Authorization: [REDACTED]",
		"auth Basic abc123 sent":       "auth Basic [REDACTED] sent",
		// A quoted value with an escaped quote in it, whole.
		`{"password":"alpha\"BETA12345","user":"me"}`:                                      `{"password":"[REDACTED]","user":"me"}`,
		`password='alpha\'BETA12345' next`:                                                 `password='[REDACTED]' next`,
		fakeSecret("fetch https", "://user:", "pa55", "word", "@registry.example.com/v2/"): fakeSecret("fetch https", "://", redact.Mark, "@registry.example.com/v2/"),
		// A Cookie header, every cookie in it.
		"Cookie: route=node1; sessionid=opaque-session-value": "Cookie: [REDACTED]",
		"set-cookie: sid=abc, Path=/; HttpOnly":               "set-cookie: [REDACTED]",
		// A quoted value whole, spaces and commas in it.
		`{"api_key": "alpha beta, gamma", "user": "me"}`:                           `{"api_key": "[REDACTED]", "user": "me"}`,
		`password='one two,three' next`:                                            `password='[REDACTED]' next`,
		"leaked " + fakeSecret("ghp_", "abcdefghijklmnopqrstuvwxyz0123") + " here": "leaked [REDACTED] here",
		"aws " + fakeSecret("AKIA", "ABCDEFGHIJKLMNOP") + " key":                   "aws [REDACTED] key",
		"jwt " + fakeSecret("eyJ", "hbGciOiJIUzI1NiJ9", ".eyJ", "zdWIiOiIxMjM0NTY3ODkwIn0", ".dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"): "jwt [REDACTED]",
		fakeSecret("-----BEGIN RSA PRIVATE", " KEY-----\nMIIEow\nabc\n-----END RSA PRIVATE KEY-----\nnext"):                                 "[REDACTED]\nnext",
		fakeSecret("-----BEGIN PRIVATE", " KEY-----\nMIIEow cut off"):                                                                       "[REDACTED]",
		fakeSecret("MIIEowIBAAKCAQEA0Z3VS5JJcds3xfn/", "ygWyF8PbnGy0AHB7MvBhN3x2nEYqkEaJ\n-----END RSA PRIVATE KEY-----"):                   "[REDACTED]\n-----END RSA PRIVATE KEY-----",
		// What an inference engine logs is left as it is.
		"max_num_batched_tokens=8192 max_tokens: 512":     "max_num_batched_tokens=8192 max_tokens: 512",
		"RuntimeError: CUDA error: out of memory":         "RuntimeError: CUDA error: out of memory",
		"INFO 12-03 10:00:00 Loading weights took 41.2 s": "INFO 12-03 10:00:00 Loading weights took 41.2 s",
	} {
		if got := redact.String(in); got != want {
			t.Errorf("redact.String(%q) = %q, want %q", in, got, want)
		}
	}
}

// The termination message (the end of the workload's log, under
// FallbackToLogsOnError) and the events' messages are redacted as the
// log tails are.
func TestGPUShareEvidence_RedactsTerminationAndEvents(t *testing.T) {
	secret := fakeSecret("hf_", "terminationsecretterminat03")
	pod := withLibrary(crashing(enginePod(0), 1, 1))
	pod.Status.ContainerStatuses[0].LastTerminationState.Terminated.Message = "HF_TOKEN=" + secret + "\nRuntimeError: CUDA error"
	evs := []corev1.Event{{Reason: "Failed", Message: "exec failed: HF_TOKEN=" + secret}}
	e := newGPUShareEvidence(pod, "engine", pod.Status.ContainerStatuses[0].LastTerminationState.Terminated, evs)
	raw := e.encode().String()
	if strings.Contains(raw, secret) {
		t.Errorf("the evidence keeps the secret: %s", raw)
	}
	if !strings.Contains(e.LastState.String(), "HF_TOKEN=[REDACTED]") || !strings.Contains(e.LastState.String(), "RuntimeError: CUDA error") {
		t.Errorf("last state %q", e.LastState.String())
	}
	if len(e.Events) != 1 || !strings.HasSuffix(e.Events[0].String(), "exec failed: HF_TOKEN=[REDACTED]") {
		t.Errorf("events %q", e.Events)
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
	if len(e.Events) != 3 || !strings.Contains(e.Events[0].String(), " Scheduled") || !strings.Contains(e.Events[2].String(), " BackOff") {
		t.Errorf("events %q", e.Events)
	}
}

// Log tails that JSON escapes many times over still encode within the
// bound: the longest is cut first, and the GPU container's tail is the
// last kept.
func TestGPUShareEvidence_EscapedLogTailsStayBounded(t *testing.T) {
	ctl := strings.Repeat("\x01", gpushareRecordLogMax) // 6 bytes each in JSON
	e := gpushareEvidence{Pod: redact.Of("fn/p"), Container: redact.Of("engine"), LogTails: []containerLogTail{
		{Container: redact.Of("engine"), Lines: redact.Of("start " + ctl + " engine end")},
		{Container: redact.Of("a"), Lines: redact.Of(ctl + " a end")},
		{Container: redact.Of("b"), Lines: redact.Of(ctl + " b end")},
	}}
	enc := e.encode().String()
	if enc == "" || len(enc) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, want 1..%d", len(enc), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(enc), &back); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if len(back.LogTails) == 0 || back.LogTails[0].Container.String() != "engine" || !strings.HasSuffix(back.LogTails[0].Lines.String(), " engine end") {
		t.Errorf("the GPU container's log end is not kept: %d tails", len(back.LogTails))
	}
	if len(e.LogTails[0].Lines.String()) != len("start "+ctl+" engine end") {
		t.Error("encode cut the caller's log tails")
	}
}

// fakeSecret joins parts into a fake secret at run time, so that no
// secret scanner takes the test's source for a leaked one.
func fakeSecret(parts ...string) string { return strings.Join(parts, "") }

// logsWithSecret answers every log read with the pod's and container's
// name and a secret, and records what it read. The reads run in
// parallel; reads is safe to look at once they have returned.
func logsWithSecret(secret string, reads *[]string) func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
	var mu sync.Mutex
	return func(_ context.Context, _, pod string, o *corev1.PodLogOptions) ([]byte, error) {
		mu.Lock()
		*reads = append(*reads, pod+"/"+o.Container)
		mu.Unlock()
		return []byte(pod + "/" + o.Container + " ran\nHF_TOKEN=" + secret + "\nRuntimeError: CUDA error\n"), nil
	}
}

// policyNoise creates n PolicyViolation events and one kubelet event on
// pod ns/name.
func policyNoise(t *testing.T, a *Agent, ns, name string, uid types.UID, n int) {
	t.Helper()
	base := time.Now()
	for i := 0; i <= n; i++ {
		ev := &corev1.Event{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d", name, i), Namespace: ns},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: ns, Name: name, UID: uid},
			Reason:         gpusharePolicyEventReason, Message: "policy require-labels fail", LastTimestamp: metav1.NewTime(base.Add(time.Duration(i) * time.Second))}
		if i == 0 {
			ev.Reason, ev.Message, ev.LastTimestamp = "BackOff", "Back-off restarting failed container", metav1.NewTime(base.Add(-time.Minute))
		}
		if _, err := a.kubeClient.CoreV1().Events(ns).Create(context.Background(), ev, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// checkEvidence decodes evidence raw and checks what every failure path
// keeps: the lead pod's kubelet event, none of the policy noise, and the
// log tails of wantTails ("pod/container"), redacted.
func checkEvidence(t *testing.T, what, raw, secret string, wantTails ...string) {
	t.Helper()
	if raw == "" {
		t.Fatalf("%s: no evidence on the record", what)
	}
	if len(raw) > gpushareEvidenceMax {
		t.Errorf("%s: evidence of %d bytes, max %d", what, len(raw), gpushareEvidenceMax)
	}
	if strings.Contains(raw, secret) {
		t.Errorf("%s: the evidence keeps the secret", what)
	}
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatalf("%s: evidence %q: %v", what, raw, err)
	}
	if e.PolicyEventsDropped != 30 || len(e.Events) == 0 || !strings.Contains(e.Events[0].String(), " BackOff") || strings.Contains(fmt.Sprint(e.Events), gpusharePolicyEventReason) {
		t.Errorf("%s: events %q, %d policy events dropped; want the BackOff first, no policy event, 30 dropped", what, e.Events, e.PolicyEventsDropped)
	}
	var got []string
	for _, tail := range e.LogTails {
		pod := tail.Pod.String()
		if pod == "" {
			_, pod, _ = strings.Cut(e.Pod.String(), "/")
		}
		got = append(got, pod+"/"+tail.Container.String())
		if !strings.HasPrefix(tail.Lines.String(), pod+"/"+tail.Container.String()+" ran\nHF_TOKEN=[REDACTED]") {
			t.Errorf("%s: tail of %s/%s: %q", what, pod, tail.Container.String(), tail.Lines.String())
		}
	}
	if strings.Join(got, ",") != strings.Join(wantTails, ",") {
		t.Errorf("%s: log tails of %v, want %v", what, got, wantTails)
	}
}

// Every way a group restore ends on the record keeps the instance's
// evidence: a failure counted against a verified capture
// (lastRestoreFailure), one that fails it (restore-failed), a restore that
// did not run (a stall), and one on a faulty GPU.
func TestFailGroup_KeepsRestoreEvidence(t *testing.T) {
	secret := fakeSecret("hf_", "restoresecretrestoresecret01")
	for _, tc := range []struct {
		name          string
		fields        map[string]string
		restoreFailed bool
		cause         error
		wantField     string
	}{
		{"failure counted", nil, true, errors.New("criu restore: exit status 1"), groupLastRestoreFailureKey},
		{"capture failed", map[string]string{groupRestoreFailuresKey: strconv.Itoa(criuGroupMaxRestoreFailures - 1)}, true, errors.New("criu restore: exit status 1"), "reason"},
		{"did not run", nil, false, errors.New("placeholders not running"), "lastStall"},
		{"faulty GPU", nil, true, &gpuFaultError{Faults: []gpuFault{{UUID: "GPU-a", Step: "context", Error: "Xid 79"}}, cause: errors.New("criu restore")}, "gpuFaults"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, kc, leader := groupFixture(t)
			ctx := context.Background()
			if tc.fields != nil {
				setRecord(t, kc, tc.fields)
			}
			var reads []string
			c.a.podLogs = logsWithSecret(secret, &reads)
			policyNoise(t, c.a, "fn", leader.Name, leader.UID, 30)
			c.failGroup(ctx, leader, "k1", tc.restoreFailed, tc.cause, logrus.NewEntry(logrus.New()))
			cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
			if cm.Data[tc.wantField] == "" {
				t.Fatalf("record %v: no %s; the failure was not recorded", cm.Data, tc.wantField)
			}
			checkEvidence(t, tc.name, cm.Data[groupRestoreEvidenceKey], secret, "kimi-0/engine", "kimi-1/engine")
		})
	}
}

// A pod admitted without the library that fails as it did with it clears
// the mark, and the record keeps that pod's evidence too.
func TestConsiderGPUShareFailure_WithoutLibraryKeepsFallbackEvidence(t *testing.T) {
	a, cs := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 2, 1))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)

	secret := fakeSecret("hf_", "fallbacksecretfallbacksecret")
	var reads []string
	a.podLogs = logsWithSecret(secret, &reads)
	next := crashing(enginePod(0), 2, 1)
	next.Name, next.UID = "engine-next", "uid-next"
	next.Annotations[webhook.FallbackReasonAnnotation] = webhook.FallbackGPUShareFailed
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, next, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	policyNoise(t, a, "fn", next.Name, next.UID, 30)
	c.considerFallback(ctx, next)
	d := getRecord(t, a, criuGroupConfigMapName(fnKey(t, a)))
	if d["state"] != criuGroupStateFailed || !strings.Contains(d[groupGPUShareFailureKey], "without the library too") {
		t.Fatalf("not cleared: %v", d)
	}
	checkEvidence(t, "without the library", d[groupFallbackEvidenceKey], secret, "engine-next/engine")
	if d[groupGPUShareEvidenceKey] == "" || strings.Contains(d[groupGPUShareEvidenceKey], "engine-next") {
		t.Error("the evidence of the pod under the library is gone or overwritten")
	}
}

// A capture that fails keeps its instance's evidence: the ranks' log
// tails, the leader's first.
func TestCaptureFailed_KeepsEvidence(t *testing.T) {
	c, _, leader := groupFixture(t)
	secret := fakeSecret("hf_", "capturesecretcapturesecret01")
	var reads []string
	c.a.podLogs = logsWithSecret(secret, &reads)
	policyNoise(t, c.a, "fn", leader.Name, leader.UID, 30)
	other, err := c.a.kubeClient.CoreV1().Pods("fn").Get(context.Background(), "kimi-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateCapturing}
	c.captureFailed(context.Background(), data, []*corev1.Pod{leader, other}, errors.New("checkpoint kimi-1: criu dump: exit status 1"), logrus.NewEntry(logrus.New()))
	if data["state"] != criuGroupStateFailed || !strings.Contains(data["reason"], "criu dump") {
		t.Errorf("record %v", data)
	}
	checkEvidence(t, "capture", data[groupCaptureEvidenceKey], secret, "kimi-0/engine", "kimi-1/engine")
}

// A capture whose leader's GPU container exits during the checkpoint
// keeps that exit, read when the capture fails, not the leader as it was
// (Ready) when the capture chose it.
func TestCaptureFailed_ReadsTheLeadersCurrentStatus(t *testing.T) {
	c, _, leader := groupFixture(t)
	var reads []string
	c.a.podLogs = logsWithSecret(fakeSecret("hf_", "capturesecretcapturesecret02"), &reads)
	ctx := context.Background()
	cur := leader.DeepCopy()
	gpu := gpuContainer(cur)
	if gpu == "" {
		t.Fatal("the leader has no GPU container")
	}
	cur.Status.Conditions = nil
	cur.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: gpu, RestartCount: 1,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}},
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}}
	if _, err := c.a.kubeClient.CoreV1().Pods("fn").UpdateStatus(ctx, cur, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateCapturing}
	c.captureFailed(ctx, data, []*corev1.Pod{leader}, errors.New("checkpoint kimi-0: criu dump: exit status 1"), logrus.NewEntry(logrus.New()))
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(data[groupCaptureEvidenceKey]), &e); err != nil {
		t.Fatalf("evidence %q: %v", data[groupCaptureEvidenceKey], err)
	}
	if e.RestartCount != 1 || !strings.Contains(e.LastState.String(), "exit code 137") {
		t.Errorf("restarts %d, last state %q: want the exit during the checkpoint", e.RestartCount, e.LastState.String())
	}
	if len(e.LogTails) != 1 || e.LogTails[0].Run.String() != "previous" {
		t.Errorf("log tails %+v, want the failed run's", e.LogTails)
	}
}

// A failed pod that is Ready again when its evidence is read (the
// kubelet restarted it and it came up) keeps the failed run's
// termination: the Ready guard of lastFailure is for startup failures, not
// for evidence.
func TestCaptureFailed_RefreshedReadyPodKeepsTheFailure(t *testing.T) {
	c, _, leader := groupFixture(t)
	var reads []string
	c.a.podLogs = logsWithSecret(fakeSecret("hf_", "capturesecretcapturesecret04"), &reads)
	ctx := context.Background()
	gpu := gpuContainer(leader)
	cur := leader.DeepCopy()
	cur.Status.Phase = corev1.PodRunning
	cur.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	cur.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: gpu, RestartCount: 1, Ready: true,
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}},
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
	if _, err := c.a.kubeClient.CoreV1().Pods("fn").UpdateStatus(ctx, cur, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateCapturing}
	c.captureFailed(ctx, data, []*corev1.Pod{leader}, errors.New("checkpoint kimi-0: criu dump: exit status 1"), logrus.NewEntry(logrus.New()))
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(data[groupCaptureEvidenceKey]), &e); err != nil {
		t.Fatalf("evidence %q: %v", data[groupCaptureEvidenceKey], err)
	}
	if e.RestartCount != 1 || !strings.Contains(e.LastState.String(), "exit code 137") {
		t.Errorf("restarts %d, last state %q: want the failed run's termination", e.RestartCount, e.LastState.String())
	}
}

// Many failed members keep at most gpushareLogTailContainers tails: the
// lead's GPU container, then members whose GPU container failed, before
// members that did not.
func TestLogTargets_FailedMembersFirst(t *testing.T) {
	lead := withLibrary(enginePod(0))
	var pods []*corev1.Pod
	pods = append(pods, lead)
	for i := 1; i <= 4; i++ {
		p := enginePod(i)
		if i == 3 || i == 4 {
			p = crashing(p, 1, 1)
		}
		pods = append(pods, p)
	}
	var got []string
	for _, tg := range logTargets(pods) {
		got = append(got, tg.pod.Name+"/"+tg.container)
	}
	if want := "engine-0/engine,engine-3/engine,engine-4/engine"; strings.Join(got, ",") != want {
		t.Errorf("targets %v, want %s", got, want)
	}
}

// loneRestoreFixture is a placeholder of a lone restore of checkpoint id
// under group record k1, with an agent whose log reads carry secret.
func loneRestoreFixture(t *testing.T, secret string) (*criuAutoRestorer, *fake.Clientset, *corev1.Pod, string) {
	t.Helper()
	pod := placeholderPod(ownedBy("ReplicaSet", true))
	pod.Annotations[webhook.CRIUGroupAnnotation] = "k1"
	id := pod.Annotations[webhook.CRIURestoreAnnotation]
	rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("k1"), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": "complete", "size": "1", "captures": "1", "checkpoint.0": id}}
	kc := fake.NewSimpleClientset(pod, rec)
	a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{CheckpointDir: t.TempDir()}}
	var reads []string
	a.podLogs = logsWithSecret(secret, &reads)
	policyNoise(t, a, pod.Namespace, pod.Name, pod.UID, 30)
	return a.criuRestorer(), kc, pod, id
}

// A lone restore that fails keeps its pod's evidence on its group record.
func TestCRIUAutoRestore_LoneFailureKeepsRestoreEvidence(t *testing.T) {
	secret := fakeSecret("hf_", "lonerestoresecretlonerestore")
	c, kc, pod, id := loneRestoreFixture(t, secret)
	prev := restoreForRequest
	restoreForRequest = func(*Agent, context.Context, RestoreRequest) (*RestoreResult, error) {
		return nil, errors.New("criu restore: exit status 1")
	}
	t.Cleanup(func() { restoreForRequest = prev })
	ctx := context.Background()
	c.restore(ctx, pod.Namespace, pod.Name, pod.UID, id, "inference", "k1", false)
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data[groupLastRestoreFailureKey] == "" {
		t.Fatalf("record %v: the failure was not recorded", cm.Data)
	}
	checkEvidence(t, "lone restore", cm.Data[groupRestoreEvidenceKey], secret, pod.Name+"/inference")
}

// A lone restored pod whose engine died keeps its evidence on its group
// record.
func TestFailRestored_LoneKeepsRestoreEvidence(t *testing.T) {
	secret := fakeSecret("hf_", "restoredsecretrestoredsecret")
	c, kc, pod, id := loneRestoreFixture(t, secret)
	ctx := context.Background()
	if err := c.recordRestore(pod.UID, restoreRecord{Checkpoint: id, Container: "inference", Namespace: pod.Namespace, Pod: pod.Name}); err != nil {
		t.Fatal(err)
	}
	pod.Annotations[webhook.CRIURestoredAnnotation] = time.Now().UTC().Format(time.RFC3339)
	ref, ok, err := c.restoredBy(ctx, pod)
	if err != nil || !ok {
		t.Fatalf("restoredBy = %v, %v", ok, err)
	}
	c.failRestored(ctx, pod, ref, errors.New("the restored engine is gone"))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data[groupLastRestoreFailureKey] == "" {
		t.Fatalf("record %v: the failure was not recorded", cm.Data)
	}
	checkEvidence(t, "restored pod", cm.Data[groupRestoreEvidenceKey], secret, pod.Name+"/inference")
}

// serverLogs answers a log read as the API server does: the last
// TailLines lines of log, then at most LimitBytes bytes of their start.
func serverLogs(log string) func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
	return func(_ context.Context, _, _ string, o *corev1.PodLogOptions) ([]byte, error) {
		lines := strings.SplitAfter(log, "\n")
		if o.TailLines != nil && int64(len(lines)) > *o.TailLines {
			lines = lines[int64(len(lines))-*o.TailLines:]
		}
		out := strings.Join(lines, "")
		if o.LimitBytes != nil && int64(len(out)) > *o.LimitBytes {
			out = out[:*o.LimitBytes]
		}
		return []byte(out), nil
	}
}

// A 50-line window larger than the read bound keeps its end, where the
// fatal error is, in the record and in the agent's log.
func TestRecordLogTail_KeepsTheEndOfALongWindow(t *testing.T) {
	a, cs := fallbackAgent(t)
	var b strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&b, "line %d %s\n", i, strings.Repeat("x", 200<<10))
	}
	b.WriteString("FATAL: CUDA error: an illegal memory access\n")
	a.podLogs = serverLogs(b.String())
	tail := a.recordLogTail(context.Background(), createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137))), "engine")
	if !strings.HasSuffix(tail.Lines.String(), "FATAL: CUDA error: an illegal memory access") || len(tail.Lines.String()) > gpushareRecordLogMax {
		t.Errorf("tail of %d bytes ends %q", len(tail.Lines.String()), tail.Lines.String()[max(0, len(tail.Lines.String())-60):])
	}
}

func TestReadTail(t *testing.T) {
	src := strings.Repeat("a", 100<<10) + "\nTHE END"
	got, err := readTail(strings.NewReader(src), 1<<10)
	if err != nil || string(got) != "THE END" {
		t.Errorf("readTail = %d bytes ending %q, %v", len(got), got[max(0, len(got)-10):], err)
	}
	// Inside one line there is no line start: nothing of it is kept.
	if got, _ := readTail(strings.NewReader(strings.Repeat("a", 100<<10)+"token="+"Zq9LmT4vRw2"), 1<<10); len(got) != 0 {
		t.Errorf("readTail inside one line = %d bytes, want none", len(got))
	}
	// A cut exactly at a line's start keeps that line.
	edge := "old\nFATAL: engine died\ncleanup\n"
	if got, _ := readTail(strings.NewReader(edge), len("FATAL: engine died\ncleanup\n")); string(got) != "FATAL: engine died\ncleanup\n" {
		t.Errorf("readTail cut at a line's start = %q, want that line kept", got)
	}
	if got, _ := readTail(strings.NewReader("short"), 1<<10); string(got) != "short" {
		t.Errorf("readTail = %q", got)
	}
	// A cut inside a line drops that line's end: it can be a secret whose
	// key the cut left behind, which nothing can redact.
	secret := "Zq9" + "LmT4vRw2Xs8Kp"
	log := strings.Repeat("step ok\n", 1000) + "worker: token=" + secret + "\nfinal line\n"
	if got, _ := readTail(strings.NewReader(log), len(secret[3:]+"\nfinal line\n")); string(got) != "final line\n" {
		t.Errorf("readTail cut inside a line = %q, want the next whole line", got)
	}
}

// boundLogTail redacts only the lines it keeps: a log read can be
// megabytes, and redacting one whole takes seconds.
func TestBoundLogTail_RedactsOnlyWhatItKeeps(t *testing.T) {
	var b strings.Builder
	for i := 0; b.Len() < 4<<20; i++ {
		fmt.Fprintf(&b, "step %d ok\n", i)
	}
	b.WriteString("worker: Authorization: Bearer " + "Zq9LmT4vRw2Xs8Kp\nFATAL: boom\n")
	start := time.Now()
	got := boundLogTail(b.String())
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("boundLogTail of a 4 MiB log took %v", d)
	}
	if strings.Contains(got, "Zq9LmT4vRw2Xs8Kp") || !strings.HasSuffix(got, "FATAL: boom") {
		t.Errorf("boundLogTail = …%q", got[max(0, len(got)-120):])
	}
}

// A previous run with an empty log and a current run whose read fails
// leave the current run's error.
func TestRecordLogTail_KeepsTheCurrentRunsError(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137)))
	a.podLogs = func(_ context.Context, _, _ string, o *corev1.PodLogOptions) ([]byte, error) {
		if o.Previous {
			return nil, nil
		}
		return nil, errors.New("container not found")
	}
	tail := a.recordLogTail(context.Background(), pod, "engine")
	if tail.Run.String() != "current" || !strings.Contains(tail.Error.String(), "current run: container not found") {
		t.Errorf("tail %+v", tail)
	}
	a.podLogs = func(_ context.Context, _, _ string, o *corev1.PodLogOptions) ([]byte, error) {
		if o.Previous {
			return nil, errors.New("previous terminated container not found")
		}
		return nil, errors.New("container not found")
	}
	tail = a.recordLogTail(context.Background(), pod, "engine")
	if !strings.Contains(tail.Error.String(), "previous run: previous terminated container not found") || !strings.Contains(tail.Error.String(), "current run: container not found") {
		t.Errorf("tail %+v", tail)
	}
}

// createdPod is pod, created in cs: a log is read only of a pod the API
// server still has (readPodLogs checks its UID).
func createdPod(t *testing.T, cs *fake.Clientset, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	if _, err := cs.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}

// withBudget sets failureEvidenceBudget for a test.
func withBudget(t *testing.T, d time.Duration) {
	t.Helper()
	saved := failureEvidenceBudget
	failureEvidenceBudget = d
	t.Cleanup(func() { failureEvidenceBudget = saved })
}

// failedMembers marks the GPU container of every pod of the group fixture
// failed, so each has a log to read.
func failedMembers(t *testing.T, kc *fake.Clientset) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	var leader *corev1.Pod
	for _, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{
			{Name: "engine", RestartCount: 1, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}},
			{Name: "utils", RestartCount: 1, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}}},
		}
		if p, err = kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if name == "kimi-0" {
			leader = p
		}
	}
	return leader
}

// Log reads that hang do not hold a failed restore past
// failureEvidenceBudget: it is recorded with the reads' errors and its
// pods replaced, so their cold start is not delayed.
func TestFailGroup_EvidenceBudgetHoldsWhenLogReadsHang(t *testing.T) {
	withBudget(t, 300*time.Millisecond)
	c, kc, _ := groupFixture(t)
	leader := failedMembers(t, kc)
	c.a.podLogs = func(ctx context.Context, _, _ string, _ *corev1.PodLogOptions) ([]byte, error) {
		// The watchdog ends a read the budget never cancels, with an error
		// the asserts below do not take for the budget's.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Second):
			return nil, errors.New("watchdog: the read was never cancelled")
		}
	}
	t0 := time.Now()
	c.failGroup(context.Background(), leader, "k1", true, errors.New("criu restore: exit status 1"), logrus.NewEntry(logrus.New()))
	if took := time.Since(t0); took > failureEvidenceBudget+time.Second {
		t.Errorf("the failed restore took %s, budget %s", took, failureEvidenceBudget)
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("k1"), metav1.GetOptions{})
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(cm.Data[groupRestoreEvidenceKey]), &e); err != nil {
		t.Fatalf("evidence %q: %v", cm.Data[groupRestoreEvidenceKey], err)
	}
	if len(e.LogTails) != gpushareLogTailContainers {
		t.Fatalf("log tails %+v", e.LogTails)
	}
	for _, tail := range e.LogTails {
		if !strings.Contains(tail.Error.String(), "deadline exceeded") {
			t.Errorf("tail %+v, want the budget's deadline", tail)
		}
	}
	if left := remainingPods(t, kc); len(left) != 1 {
		t.Errorf("pods left %v, want the instance's replaced", left)
	}
}

// The containers' logs are read in parallel: three slow reads that each
// fit the budget all fit it together.
func TestFailGroup_EvidenceReadsContainersInParallel(t *testing.T) {
	// No timing assumption on the reads themselves: each waits at a barrier
	// that opens once every container's read has started. A serial reader
	// never opens it; the watchdog then fails its reads (and releases them).
	withBudget(t, 30*time.Second)
	c, kc, _ := groupFixture(t)
	leader := failedMembers(t, kc)
	var mu sync.Mutex
	started := map[string]bool{}
	open := make(chan struct{})
	watchdog := make(chan struct{}) // closed: every blocked read sees it
	timer := time.AfterFunc(10*time.Second, func() { close(watchdog) })
	t.Cleanup(func() { timer.Stop() })
	c.a.podLogs = func(ctx context.Context, _, pod string, o *corev1.PodLogOptions) ([]byte, error) {
		mu.Lock()
		started[pod+"/"+o.Container] = true
		if len(started) == gpushareLogTailContainers {
			select {
			case <-open:
			default:
				close(open)
			}
		}
		mu.Unlock()
		select {
		case <-open:
			return []byte(pod + "/" + o.Container + " ran\n"), nil
		case <-watchdog:
			return nil, errors.New("the reads did not run in parallel")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c.failGroup(context.Background(), leader, "k1", true, errors.New("criu restore: exit status 1"), logrus.NewEntry(logrus.New()))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("k1"), metav1.GetOptions{})
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(cm.Data[groupRestoreEvidenceKey]), &e); err != nil {
		t.Fatalf("evidence %q: %v", cm.Data[groupRestoreEvidenceKey], err)
	}
	if len(e.LogTails) != gpushareLogTailContainers {
		t.Fatalf("log tails %+v", e.LogTails)
	}
	for _, tail := range e.LogTails {
		if tail.Error.String() != "" || tail.Lines.String() == "" {
			t.Errorf("tail %+v, want every log read within the budget", tail)
		}
	}
}

func TestFailureEvidenceBudget(t *testing.T) {
	if failureEvidenceBudget != 5*time.Second {
		t.Errorf("budget %s, want 5s", failureEvidenceBudget)
	}
}

// The first failed run under the library is the one that says why: by the
// time the pod is replaced the kubelet keeps only the last run's log, and
// in a gang that run often fails only because a peer restarted. Its log
// tail goes to the agent's log at the first failure, once per pod.
func TestConsiderGPUShareFailure_LogsTheFirstFailedRun(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 1, 1))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)
	c.considerFallback(ctx, pod) // the pod's next event: not logged again
	if n := strings.Count(agentLog.String(), "the first failed run's log under the library"); n != 1 {
		t.Fatalf("first failed run logged %d times, want 1:\n%s", n, agentLog.String())
	}
	if !strings.Contains(agentLog.String(), "fake logs") {
		t.Errorf("no log tail:\n%s", agentLog.String())
	}
	if cm, err := cs.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(fnKey(t, a)), metav1.GetOptions{}); err == nil && cm.Data[groupGPUShareEvidenceKey] != "" {
		t.Error("one failure marked the configuration")
	}
	if _, err := cs.CoreV1().Pods("fn").Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
		t.Errorf("one failure replaced the pod: %v", err)
	}
}

// A pod without the library is not the library's: its first failure is
// not logged.
func TestConsiderGPUShareFailure_NoFirstRunLogWithoutTheLibrary(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := crashing(enginePod(0), 1, 1)
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)
	if strings.Contains(agentLog.String(), "first failed run") {
		t.Errorf("logged a pod without the library:\n%s", agentLog.String())
	}
}

// The first failed run is the first run that failed, not the first
// restart: a run that failed after one that exited zero is still the first
// failure. Any second failure is not.
func TestFirstFailedRun(t *testing.T) {
	failed := &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}
	exitedZero := &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}
	waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	for name, tc := range map[string]struct {
		restarts  int32
		last, cur *corev1.ContainerStateTerminated
		want      bool
	}{
		"failed once, restarted":              {1, failed, nil, true},
		"failed once, not restarted":          {0, nil, failed, true},
		"failed after a run that exited zero": {1, exitedZero, failed, true},
		"failed twice":                        {1, failed, failed, false},
		"failed after two restarts":           {2, failed, nil, false},
		"failed after an unknown earlier run": {1, nil, failed, false},
		"failed third run after a zero exit":  {2, exitedZero, failed, false},
		"only exited zero":                    {1, exitedZero, nil, false},
	} {
		pod := enginePod(0)
		st := corev1.ContainerStatus{Name: "engine", RestartCount: tc.restarts, State: waiting}
		if tc.last != nil {
			st.LastTerminationState = corev1.ContainerState{Terminated: tc.last}
		}
		if tc.cur != nil {
			st.State = corev1.ContainerState{Terminated: tc.cur}
		}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{st}
		if _, _, got := firstFailedRun(pod); got != tc.want {
			t.Errorf("%s: firstFailedRun = %v, want %v", name, got, tc.want)
		}
	}
}

// logReads records the options of every log read on cs and, on the first
// one, sets the engine container's restart count to restartTo (when >= 0):
// the kubelet restarting it while the agent reads.
func logReads(t *testing.T, cs *fake.Clientset, restartTo int32) *[]corev1.PodLogOptions {
	t.Helper()
	var reads []corev1.PodLogOptions
	cs.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ga, ok := action.(k8stesting.GenericAction)
		if !ok || action.GetSubresource() != "log" {
			return false, nil, nil
		}
		reads = append(reads, *ga.GetValue().(*corev1.PodLogOptions))
		if len(reads) == 1 && restartTo >= 0 {
			gvr := corev1.SchemeGroupVersion.WithResource("pods")
			obj, err := cs.Tracker().Get(gvr, "fn", "engine-0")
			if err != nil {
				t.Fatal(err)
			}
			p := obj.(*corev1.Pod).DeepCopy()
			p.Status.ContainerStatuses[0].RestartCount = restartTo
			p.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
			if err := cs.Tracker().Update(gvr, p, "fn"); err != nil {
				t.Fatal(err)
			}
		}
		return false, nil, nil
	})
	return &reads
}

// A log read names no run. When the failed run was the current one and the
// container restarts during the read, that run is now the previous one: it
// is read again, so the tail logged is the run's the pod showed.
func TestLogFailedRunTail_RereadsAfterARestart(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	ctx := context.Background()
	pod := enginePod(0)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reads := logReads(t, cs, 1)
	// Each run's log is its own: the tail logged must be the reread's.
	a.kubeClient = plantedLogs{Interface: cs, body: "the-current-run-tail", previous: "the-previous-run-tail"}
	a.logFailedRunTail(ctx, pod, "engine", logrus.NewEntry(l), "tail")
	if len(*reads) != 2 || (*reads)[0].Previous || !(*reads)[1].Previous {
		t.Fatalf("reads %+v, want current then previous", *reads)
	}
	if strings.Contains(agentLog.String(), "unverified") || !strings.Contains(agentLog.String(), "the-previous-run-tail") ||
		strings.Contains(agentLog.String(), "the-current-run-tail") {
		t.Errorf("want the previous run's tail only; agent log:\n%s", agentLog.String())
	}
}

// When the run read cannot be the one the pod showed (it was the previous
// run and the container restarted again), the tail says so.
func TestLogFailedRunTail_FlagsALaterRun(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	ctx := context.Background()
	pod := crashing(enginePod(0), 1, 1)
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reads := logReads(t, cs, 2)
	a.logFailedRunTail(ctx, pod, "engine", logrus.NewEntry(l), "tail")
	if len(*reads) != 1 || !(*reads)[0].Previous {
		t.Fatalf("reads %+v, want one of the previous run", *reads)
	}
	if !strings.Contains(agentLog.String(), "may be a later run") {
		t.Errorf("a later run's tail not flagged:\n%s", agentLog.String())
	}
}

// With no restart during the read, the tail is logged once and unflagged.
func TestLogFailedRunTail_NoRestartReadsOnce(t *testing.T) {
	a, cs := fallbackAgent(t)
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	ctx := context.Background()
	pod := crashing(enginePod(0), 1, 1)
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reads := logReads(t, cs, -1)
	a.logFailedRunTail(ctx, pod, "engine", logrus.NewEntry(l), "tail")
	if len(*reads) != 1 || strings.Contains(agentLog.String(), "unverified") {
		t.Errorf("reads %+v, agent log:\n%s", *reads, agentLog.String())
	}
}

// An events read that fails is named in the evidence, redacted: without
// it a record with no events reads as a pod that had none.
func TestFailureEvidence_KeepsTheEventsReadError(t *testing.T) {
	a, cs := fallbackAgent(t)
	secret := fakeSecret("hf_", "eventsreaderrorsecretev04")
	cs.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("events is forbidden: HF_TOKEN=" + secret)
	})
	a.podLogs = func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		return []byte("CUDA error\n"), nil
	}
	pod := createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137)))
	rec := a.failureEvidence(context.Background(), []*corev1.Pod{pod}, logrus.NewEntry(logrus.New()))
	if strings.Contains(rec.String(), secret) {
		t.Fatalf("the evidence keeps the secret: %s", rec.String())
	}
	var e gpushareEvidence
	if err := json.Unmarshal([]byte(rec.String()), &e); err != nil {
		t.Fatalf("evidence %q: %v", rec.String(), err)
	}
	if !strings.Contains(e.EventsError.String(), "events is forbidden: HF_TOKEN=[REDACTED]") || len(e.Events) != 0 {
		t.Errorf("events %q, events error %q", e.Events, e.EventsError.String())
	}
}

// A container that restarts while its log is read may have had its run
// replaced under the read: the tail says its run is unverified. One that
// does not keeps its run plain.
func TestRecordLogTail_MarksARunThatRestartedDuringTheRead(t *testing.T) {
	for _, restart := range []bool{false, true} {
		a, cs := fallbackAgent(t)
		pod := createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137)))
		a.podLogs = func(ctx context.Context, ns, name string, _ *corev1.PodLogOptions) ([]byte, error) {
			if restart {
				live, err := cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					return nil, err
				}
				live.Status.ContainerStatuses[0].RestartCount++
				if _, err := cs.CoreV1().Pods(ns).Update(ctx, live, metav1.UpdateOptions{}); err != nil {
					return nil, err
				}
			}
			return []byte("CUDA error\n"), nil
		}
		tail := a.recordLogTail(context.Background(), pod, "engine")
		want := "previous"
		if restart {
			want = "previous, unverified: the container restarted during the read"
		}
		if tail.Run.String() != want || tail.Lines.String() != "CUDA error" {
			t.Errorf("restart %v: tail %+v, want run %q", restart, tail, want)
		}
	}
}

// A failure's evidence is read under one span, so every read of it (the
// pods' status, their events, their logs) is traced, under the caller's.
func TestFailureEvidence_OneSpanCoversItsReads(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	defer otel.SetTracerProvider(noop.NewTracerProvider())
	a, cs := fallbackAgent(t)
	a.podLogs = func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		return []byte("CUDA error\n"), nil
	}
	pod := createdPod(t, cs, withLibrary(crashing(enginePod(0), 2, 137)))
	log := logrus.NewEntry(logrus.New())
	for name, read := range map[string]func(context.Context){
		"podsFailureEvidence": func(ctx context.Context) { a.podsFailureEvidence(ctx, []*corev1.Pod{pod}, log) },
		"podEvidence":         func(ctx context.Context) { a.podEvidence(ctx, pod.Namespace, pod.Name, pod.UID, log) },
	} {
		ctx, caller := otel.Tracer("test").Start(context.Background(), "caller")
		before := len(rec.Ended())
		read(ctx)
		caller.End()
		spans := rec.Ended()[before:]
		var evidence sdktrace.ReadOnlySpan
		for _, s := range spans {
			if s.Name() == "gpushare.evidence" {
				evidence = s
			}
		}
		if evidence == nil || evidence.Parent().SpanID() != caller.SpanContext().SpanID() {
			t.Errorf("%s: no evidence span under the caller's in %d spans", name, len(spans))
			continue
		}
		for _, s := range spans {
			if strings.HasPrefix(s.Name(), "gpushare.evidence.") && s.Parent().SpanID() != evidence.SpanContext().SpanID() {
				t.Errorf("%s: span %s is not under the evidence span", name, s.Name())
			}
		}
	}
}
