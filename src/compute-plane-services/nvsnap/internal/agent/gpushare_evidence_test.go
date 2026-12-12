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
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A pod replaced after failing under the library leaves on its record
// what tells a probe's kill from another: the last termination, its probes'
// shapes and grace period, and the pod's events. Of its workload's log,
// the agent's log keeps where it is and its signatures; the record, none.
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
	if e.Namespace != "fn" || e.Pod != "engine-0" || e.UID != "uid-0" || e.Container != "engine" || e.RestartCount != 2 {
		t.Errorf("evidence names %s/%s %s %s restarts %d", e.Namespace, e.Pod, e.UID, e.Container, e.RestartCount)
	}
	if e.LastState == nil || e.LastState.Reason != "Error" || e.LastState.ExitCode != 137 || !e.LastState.FinishedAt.Equal(term.FinishedAt.Time) {
		t.Errorf("lastState %+v", e.LastState)
	}
	if len(e.Probes) != 1 || e.Probes[0].String() != "liveness http :8000 initialDelay=0s period=10s timeout=1s failureThreshold=3" {
		t.Errorf("probes %v", e.Probes)
	}
	if e.GracePeriodS == nil || *e.GracePeriodS != 30 {
		t.Errorf("grace period %v", e.GracePeriodS)
	}
	if len(e.Events) != 1 || e.Events[0].Reason != "Killing" || e.Events[0].Container != "engine" ||
		strings.Contains(raw, "will be restarted") {
		t.Errorf("events %+v, or the record keeps an event's message", e.Events)
	}
	// The fake clientset answers every log read with "fake logs".
	if strings.Contains(raw, "fake logs") {
		t.Error("the record keeps the workload's log")
	}
	if !strings.Contains(agentLog.String(), "the failed run's log, before the pod is replaced") || !strings.Contains(agentLog.String(), "logSignatures") ||
		strings.Contains(agentLog.String(), "fake logs") {
		t.Errorf("the agent's log lacks the failed run's pointer, or keeps its text:\n%s", agentLog.String())
	}
}

// A replaced pod's failed run whose log read a stream reset cuts after
// the startup banner is read again before the pod goes: the OOM past the
// cut is logged, once.
func TestConsiderGPUShareFailure_RereadsALogCutShort(t *testing.T) {
	a, cs := fallbackAgent(t)
	reads := 0
	a.kubeClient = plantedLogs{Interface: cs,
		read: func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
			reads++
			if reads == 1 {
				return []byte("INFO starting engine\n"), nil
			}
			return []byte("INFO starting engine\n" + oomLine + "\n"), nil
		},
		failAfter: func(*corev1.PodLogOptions) error {
			if reads == 1 {
				return errors.New("stream error: stream ID 3; INTERNAL_ERROR")
			}
			return nil
		}}
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	a.log = l
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	(&criuAutoRestorer{a: a}).considerFallback(ctx, pod)
	out := agentLog.String()
	if n := strings.Count(out, "before the pod is replaced"); n != 1 || !strings.Contains(out, "cuda.oom") || strings.Contains(out, "part of it") {
		t.Errorf("want the whole run's OOM logged once (%d logged, %d reads):\n%s", n, reads, out)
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
	if strings.Contains(agentLog.String(), "before the pod is replaced") {
		t.Error("the agent read the log of a pod it leaves in place")
	}
}

// The record keeps the last gpushareEvidenceEvents events, oldest dropped
// first, and the whole within gpushareEvidenceMax.
func TestGPUShareEvidence_Bounded(t *testing.T) {
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	base := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	var evs []corev1.Event
	for i := 49; i >= 0; i-- { // newest first: the order must not matter
		evs = append(evs, corev1.Event{Reason: fmt.Sprintf("R%c", 'A'+i%26), Message: strings.Repeat("m", 4096),
			LastTimestamp: metav1.NewTime(base.Add(time.Duration(i) * time.Second))})
	}
	e := newGPUShareEvidence(pod, "engine", pod.Status.ContainerStatuses[0].LastTerminationState.Terminated, evs)
	if len(e.Events) != gpushareEvidenceEvents || e.EventsDropped != 50-gpushareEvidenceEvents {
		t.Fatalf("kept %d events, dropped %d", len(e.Events), e.EventsDropped)
	}
	if !e.Events[0].At.Equal(base.Add(30*time.Second)) || !e.Events[len(e.Events)-1].At.Equal(base.Add(49*time.Second)) {
		t.Errorf("kept %v … %v, want the last 20", e.Events[0].At, e.Events[len(e.Events)-1].At)
	}

	// Past the byte bound, the oldest events go first.
	big := gpushareEvidence{Pod: "p", Container: "c"}
	for i := range 400 {
		big.Events = append(big.Events, eventShape{At: base.Add(time.Duration(i) * time.Second), Reason: "Unhealthy", Type: "Warning",
			Container: "engine", Signatures: []signature{{"probe.liveness_failed", 1}, {"py.RuntimeError", 3}}})
	}
	s := big.encode().String()
	if s == "" || len(s) > gpushareEvidenceMax {
		t.Fatalf("encoded %d bytes, max %d", len(s), gpushareEvidenceMax)
	}
	var back gpushareEvidence
	if err := json.Unmarshal([]byte(s), &back); err != nil {
		t.Fatal(err)
	}
	if back.EventsDropped == 0 || !back.Events[len(back.Events)-1].At.Equal(base.Add(399*time.Second)) {
		t.Errorf("dropped %d, last %v", back.EventsDropped, back.Events[len(back.Events)-1].At)
	}
}

// A probe keeps its shape: never its path, command or headers.
func TestProbeShape(t *testing.T) {
	for want, p := range map[string]*corev1.Probe{
		"startup tcp :8000 initialDelay=5s period=2s timeout=1s failureThreshold=600": {
			ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8000)}}, InitialDelaySeconds: 5, PeriodSeconds: 2, TimeoutSeconds: 1, FailureThreshold: 600},
		"startup grpc :9000 initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{GRPC: &corev1.GRPCAction{Port: 9000}}},
		"startup exec initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"secret-token"}}}},
		"startup http :8000 initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health?token=t0k&sig=s1g#frag", Port: intstr.FromInt32(8000),
				HTTPHeaders: []corev1.HTTPHeader{{Name: "Authorization", Value: "Bearer t0k"}}}}},
		"startup http :http-api initialDelay=0s period=0s timeout=0s failureThreshold=0": {
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/" + strings.Repeat("<&>", 20000), Port: intstr.FromString("http-api")}}},
	} {
		if got := probeShapeOf(probeStartup, p).String(); got != want {
			t.Errorf("probe shape = %q, want %q", got, want)
		}
	}
}

// The log read is of the run lastFailure chose: the current run when it
// has terminated with a failure, else the previous one.
func TestFailedRunLog(t *testing.T) {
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
		if got := failedRunLog(status(tc.cur), "inference"); (got == runPrevious) != tc.wantPrevious {
			t.Errorf("%s: run %s, want previous %v", name, got, tc.wantPrevious)
		}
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
	if !strings.Contains(agentLog.String(), "logSignatures") || strings.Contains(agentLog.String(), "fake logs") {
		t.Errorf("no log pointer, or the log's text:\n%s", agentLog.String())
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
func TestLogFailedRunSignatures_RereadsAfterARestart(t *testing.T) {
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
	// Each run's log is its own: the signatures logged must be the reread's.
	a.kubeClient = plantedLogs{Interface: cs, body: "Segmentation fault\n", previous: oomLine + "\n"}
	a.logFailedRunSignatures(ctx, pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	if len(*reads) != 2 || (*reads)[0].Previous || !(*reads)[1].Previous {
		t.Fatalf("reads %+v, want current then previous", *reads)
	}
	if strings.Contains(agentLog.String(), "Unverified") || !strings.Contains(agentLog.String(), "cuda.oom") ||
		strings.Contains(agentLog.String(), "proc.segfault") || !strings.Contains(agentLog.String(), "logRun=previous") {
		t.Errorf("want the previous run's signatures only; agent log:\n%s", agentLog.String())
	}
}

// When the run read cannot be the one the pod showed (it was the previous
// run and the container restarted again), the tail says so.
func TestLogFailedRunSignatures_FlagsALaterRun(t *testing.T) {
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
	a.logFailedRunSignatures(ctx, pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	if len(*reads) != 1 || !(*reads)[0].Previous {
		t.Fatalf("reads %+v, want one of the previous run", *reads)
	}
	if !strings.Contains(agentLog.String(), "may be a later one") {
		t.Errorf("a later run's tail not flagged:\n%s", agentLog.String())
	}
}

// With no restart during the read, the tail is logged once and unflagged.
func TestLogFailedRunSignatures_NoRestartReadsOnce(t *testing.T) {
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
	a.logFailedRunSignatures(ctx, pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	if len(*reads) != 1 || strings.Contains(agentLog.String(), "Unverified") {
		t.Errorf("reads %+v, agent log:\n%s", *reads, agentLog.String())
	}
}

// scanPod is a pod whose GPU container failed once, created in cs.
func scanPod(t *testing.T, cs *fake.Clientset) *corev1.Pod {
	t.Helper()
	pod := enginePod(0)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}
	if _, err := cs.CoreV1().Pods("fn").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}

// prevScanPod is a pod whose GPU container failed once and waits to
// restart: its failed run is its previous one. Created in cs.
func prevScanPod(t *testing.T, cs *fake.Clientset) *corev1.Pod {
	t.Helper()
	pod := enginePod(0)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", RestartCount: 1,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", ContainerID: "containerd://c0"}}}}
	if _, err := cs.CoreV1().Pods("fn").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pod
}

// waitStarts waits for n reads to start, failing the test after 10 s: a
// regression that runs fewer at once must not hang it.
func (h *heldReads) waitStarts(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-h.started:
		case <-time.After(10 * time.Second):
			t.Fatalf("only some of %d reads started in 10 s", n)
		}
	}
}

// heldReads answers each log read only once release is closed, and counts
// the reads in flight and their most.
type heldReads struct {
	mu            sync.Mutex
	inFlight, max int
	started       chan struct{}
	release       chan struct{}
	once          sync.Once
}

// done answers every read held, and every later one at once.
func (h *heldReads) done() { h.once.Do(func() { close(h.release) }) }

func newHeldReads() *heldReads {
	return &heldReads{started: make(chan struct{}, 64), release: make(chan struct{})}
}

func (h *heldReads) read(ctx context.Context, _, _ string, _ *corev1.PodLogOptions) ([]byte, error) {
	h.mu.Lock()
	h.inFlight++
	h.max = max(h.max, h.inFlight)
	h.mu.Unlock()
	h.started <- struct{}{}
	defer func() {
		h.mu.Lock()
		h.inFlight--
		h.mu.Unlock()
	}()
	select {
	case <-h.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return []byte(oomLine + "\n"), nil
}

// An agent scans at most tenantLogScans tenant logs at once: a burst of
// failures queues behind them instead of scanning all at once.
func TestScanTenantLog_AtMostTwoAtOnce(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := scanPod(t, cs)
	h := newHeldReads()
	defer h.done()
	a.kubeClient = plantedLogs{Interface: cs, read: h.read}
	const n = 5
	var wg sync.WaitGroup
	defer func() { h.done(); wg.Wait() }() // on every exit: no read left held
	scans := make([]logScan, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scans[i] = a.scanTenantLog(context.Background(), pod, "engine", runCurrent)
		}()
	}
	h.waitStarts(t, tenantLogScans)
	select {
	case <-h.started:
		t.Fatalf("a read past the cap of %d started", tenantLogScans)
	case <-time.After(100 * time.Millisecond):
	}
	h.done()
	wg.Wait()
	if h.max != tenantLogScans || tenantLogScans != 2 {
		t.Errorf("at most %d reads at once, want 2", h.max)
	}
	for i, s := range scans {
		if !s.Err.Empty() || len(s.Signatures) == 0 {
			t.Errorf("scan %d: %+v, want the log scanned once a slot was free", i, s)
		}
	}
}

// A scan that waits for a slot past its deadline reads nothing and says
// why.
func TestScanTenantLog_SkippedWhenBusy(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := scanPod(t, cs)
	h := newHeldReads()
	defer h.done()
	a.kubeClient = plantedLogs{Interface: cs, read: h.read}
	var wg sync.WaitGroup
	defer func() { h.done(); wg.Wait() }() // on every exit: no read left held
	for range tenantLogScans {
		wg.Add(1)
		go func() { defer wg.Done(); a.scanTenantLog(context.Background(), pod, "engine", runCurrent) }()
	}
	h.waitStarts(t, tenantLogScans)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	s := a.scanTenantLog(ctx, pod, "engine", runCurrent)
	h.done()
	wg.Wait()
	if s.Err.String() != "scan skipped: busy" || s.Lines != 0 || h.max != tenantLogScans {
		t.Errorf("scan %+v, %d reads at once; want it skipped as busy, unread", s, h.max)
	}
}

// The first-failure log and the evidence of the same failed run share one
// scan of its log: the second asks for it and reads nothing.
func TestLogFailedRunSignatures_OneScanPerRun(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := prevScanPod(t, cs)
	reads := 0
	a.kubeClient = plantedLogs{Interface: cs, body: oomLine + "\n", onRead: func() { reads++ }}
	var agentLog bytes.Buffer
	l := logrus.New()
	l.SetOutput(&agentLog)
	for range 2 {
		if !a.logFailedRunSignatures(context.Background(), pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false) {
			t.Fatal("not logged")
		}
	}
	if reads != 1 || strings.Count(agentLog.String(), "cuda.oom") != 2 {
		t.Errorf("%d reads, want 1; agent log:\n%s", reads, agentLog.String())
	}
	// A later run of the container is another run: it is read.
	pod.Status.ContainerStatuses[0].RestartCount = 2
	if _, err := cs.CoreV1().Pods("fn").Update(context.Background(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	a.logFailedRunSignatures(context.Background(), pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	if reads < 2 {
		t.Errorf("%d reads, want a later run read again", reads)
	}
}

// A current run's scan is not kept: a running run's log grows, and the
// kubelet picks the current run's log by its own status, which a restart
// can change before the API shows it.
func TestScanTenantLog_CurrentRunNotKept(t *testing.T) {
	for name, state := range map[string]corev1.ContainerState{
		"running":    {Running: &corev1.ContainerStateRunning{}},
		"terminated": {Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", ContainerID: "containerd://c1"}},
	} {
		t.Run(name, func(t *testing.T) {
			a, cs := fallbackAgent(t)
			pod := enginePod(0)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", State: state}}
			if _, err := cs.CoreV1().Pods("fn").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			reads := 0
			a.kubeClient = plantedLogs{Interface: cs, body: oomLine + "\n", onRead: func() { reads++ }}
			for range 2 {
				if s := a.scanTenantLog(context.Background(), pod, "engine", runCurrent); !s.Err.Empty() || len(s.Signatures) == 0 {
					t.Fatalf("scan %+v", s)
				}
			}
			if reads != 2 {
				t.Errorf("%d reads of a current run, want each read", reads)
			}
		})
	}
}

// A current run that ended with no container ID: the kubelet can serve an
// earlier run's log for it, so the scan says the run is unverified.
func TestScanTenantLog_CurrentRunWithoutContainerIDUnverified(t *testing.T) {
	for id, want := range map[string]bool{"": true, "containerd://c1": false} {
		a, cs := fallbackAgent(t)
		pod := enginePod(0)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", ContainerID: id}}}}
		if _, err := cs.CoreV1().Pods("fn").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		a.kubeClient = plantedLogs{Interface: cs, body: oomLine + "\n"}
		if s := a.scanTenantLog(context.Background(), pod, "engine", runCurrent); s.Pointer.Unverified != want {
			t.Errorf("container ID %q: unverified %v, want %v", id, s.Pointer.Unverified, want)
		}
	}
}

// An empty log is not kept: the kubelet may not have it yet, and the next
// reader reads it again.
func TestScanTenantLog_EmptyLogNotKept(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := prevScanPod(t, cs)
	reads := 0
	a.kubeClient = plantedLogs{Interface: cs, read: func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		reads++
		if reads == 1 {
			return nil, nil
		}
		return []byte(oomLine + "\n"), nil
	}}
	first := a.scanTenantLog(context.Background(), pod, "engine", runPrevious)
	second := a.scanTenantLog(context.Background(), pod, "engine", runPrevious)
	if first.Lines != 0 || second.Lines != 1 || reads != 2 {
		t.Errorf("scans %d then %d lines after %d reads; want an empty log read again", first.Lines, second.Lines, reads)
	}
}

// A scan that failed is not kept: the next one reads again.
func TestLogFailedRunSignatures_FailedScanNotKept(t *testing.T) {
	a, cs := fallbackAgent(t)
	pod := prevScanPod(t, cs)
	reads := 0
	a.kubeClient = plantedLogs{Interface: cs, read: func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error) {
		reads++
		if reads == 1 {
			return nil, fmt.Errorf("synthetic read failure")
		}
		return []byte(oomLine + "\n"), nil
	}}
	l := logrus.New()
	l.SetOutput(&bytes.Buffer{})
	first := a.logFailedRunSignatures(context.Background(), pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	second := a.logFailedRunSignatures(context.Background(), pod, "engine", logrus.NewEntry(l), "tail", &runLogReads{}, false)
	if first || !second || reads != 2 {
		t.Errorf("logged %v then %v after %d reads; want a failed read retried", first, second, reads)
	}
}
