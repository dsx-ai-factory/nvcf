// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
)

// A pod replaced after failing under the library leaves on its record
// what tells a probe's kill from another: the last termination, its probes
// and grace period, and the pod's events. Its workload's log goes to the
// agent's log only, never to the record.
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
		t.Errorf("evidence names %s %s restarts %d", e.Pod, e.Container, e.RestartCount)
	}
	if !strings.Contains(e.LastState.String(), "reason Error, exit code 137") {
		t.Errorf("lastState %q", e.LastState)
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
	if strings.Contains(raw, "fake logs") {
		t.Error("the record keeps the workload's log")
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
		t.Errorf("kept %q … %q, want R30 … R49", e.Events[0], e.Events[len(e.Events)-1])
	}
	for _, line := range e.Events {
		if len(line.String()) > gpushareEventMessageMax+64 {
			t.Fatalf("event line of %d bytes", len(line.String()))
		}
	}

	// Past the byte bound, the oldest events go first.
	big := gpushareEvidence{Pod: redact.Of("fn/p"), Container: redact.Of("c")}
	for i := 0; i < 200; i++ {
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
	if back.EventsDropped == 0 || !strings.HasPrefix(back.Events[len(back.Events)-1].String(), "E199") {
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
