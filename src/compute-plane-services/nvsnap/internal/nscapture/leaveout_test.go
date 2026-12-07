// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
)

// A member that is broken on its own (a CPU-only side pod crash-looping on
// its own configuration) is left out of the capture; it never blocks the
// rest of the namespace.

// crashLooping makes the pod's first container crash-loop: Running, the
// container restarted restarts times and waiting in CrashLoopBackOff,
// nothing ready.
func crashLooping(restarts int32) podOpt {
	return func(p *corev1.Pod) {
		no := false
		p.Status.Phase = corev1.PodRunning
		p.Status.PodIP = "10.0.99." + string(rune('0'+restarts))
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name, Started: &no, Ready: false, RestartCount: restarts,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff",
				Message: "back-off 1m20s restarting failed container"}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}
		p.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(t0)},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(t0)},
		}
	}
}

// alloy is a CPU-only telemetry collector of a Deployment, its own
// configuration broken: it crash-loops.
func alloy(ns, suffix string, opts ...podOpt) *corev1.Pod {
	base := []podOpt{ownedBy("apps/v1", "ReplicaSet", "grafana-alloy-6c9d"), label("pod-template-hash", "6c9d"),
		label("app", "grafana-alloy"), image("registry.example/grafana/alloy:1.5"), stamped(), crashLooping(4)}
	return newPod(ns, "grafana-alloy-6c9d-"+suffix, append(base, opts...)...)
}

// groveWithAlloy is the Grove shape with a crash-looping collector.
var groveWithAlloy = shape{name: "Grove+alloy", members: 5, pods: func(ns, salt string) []corev1.Pod {
	return append(shapes[1].pods(ns, salt), *alloy(ns, "xk2p9"+salt))
}}

// alloyBed is groveWithAlloy with its frontend as the edge.
func alloyBed(t *testing.T, sh shape) *captureBed {
	t.Helper()
	b := newCaptureBed(t, sh, "sr-a")
	b.cap.Config.EdgeServiceSelector = "nvsnap-test/edge=true"
	b.eng.svcs = []corev1.Service{{ObjectMeta: metav1.ObjectMeta{Name: "frontend", Labels: map[string]string{"nvsnap-test/edge": "true"}},
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "frontend"}, ClusterIP: "172.20.0.10"}}}
	return b
}

func podNamed(b *captureBed, prefix string) *corev1.Pod {
	for i := range b.eng.pods {
		if strings.HasPrefix(b.eng.pods[i].Name, prefix) {
			return &b.eng.pods[i]
		}
	}
	return nil
}

// The disaggregated pattern: a crash-looping CPU-only collector, no edge,
// its whole controller broken. The rest is captured; the collector is left
// out, recorded with why, never dumped and never deleted.
func TestCaptureLeavesOutACrashLoopingCPUMember(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureCaptured || res.Members != 4 {
		t.Fatalf("want captured with 4 members, got %+v", res)
	}
	if len(res.LeftOut) != 1 || !strings.Contains(res.LeftOut[0], "grafana-alloy-6c9d-xk2p91 is not Ready (CrashLoopBackOff, 4 restarts): left out; it starts fresh") {
		t.Fatalf("left out %q", res.LeftOut)
	}
	rec := b.eng.records[res.Key]
	if len(rec.Slots) != 4 || len(rec.LeftOut) != 1 || rec.LeftOut[0].Controller != "apps/ReplicaSet/grafana-alloy" ||
		!strings.Contains(rec.LeftOut[0].Why, "CrashLoopBackOff, 4 restarts") {
		t.Fatalf("record slots %v left out %+v", DescribeSlots(rec.Slots), rec.LeftOut)
	}
	if _, ok := rec.Controllers["apps/ReplicaSet/grafana-alloy"]; ok {
		t.Fatalf("the left-out controller is one of the capture's: %v", rec.Controllers)
	}
	for _, n := range b.eng.checkpoints[0] {
		if strings.HasPrefix(n, "grafana-alloy") {
			t.Fatalf("left-out member dumped: %v", b.eng.checkpoints)
		}
	}
	for _, n := range b.eng.deleted {
		if strings.HasPrefix(n, "grafana-alloy") {
			t.Fatalf("left-out member deleted: %v", b.eng.deleted)
		}
	}
	if len(b.eng.deleted) != 4 || podNamed(b, "grafana-alloy") == nil {
		t.Fatalf("deleted %v", b.eng.deleted)
	}
	// Its address is not a member's: the captured members' connections
	// to it are closed before the dump.
	for _, a := range b.eng.keepPeers[0] {
		if strings.HasPrefix(a, "10.0.99.") {
			t.Fatalf("left-out member's address kept: %v", b.eng.keepPeers[0])
		}
	}
	// The record says so, and reads back the same.
	d := map[string]string{}
	rec.Encode(d)
	back, ok, err := DecodeRecord(rec.Key, d)
	if !ok || err != nil || len(back.LeftOut) != 1 || back.LeftOut[0] != rec.LeftOut[0] {
		t.Fatalf("decoded %+v %v %v", back.LeftOut, ok, err)
	}
}

// A GPU member that restarted is never left out: the instance is not warm.
func TestCaptureCrashLoopingGPUMemberIsRefused(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	crashLooping(2)(podNamed(b, "dsv-0-decode-q2w8"))
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal.Reason != ReasonNotWarm || !strings.Contains(res.Detail, "dsv-0-decode-q2w8") {
		t.Fatalf("want refused not-warm on the decode pod, got %+v", res)
	}
	if len(b.eng.checkpoints) != 0 || len(b.eng.deleted) != 0 {
		t.Fatalf("checkpoints %v deleted %v", b.eng.checkpoints, b.eng.deleted)
	}
}

// An edge pod that is not Ready is never left out, even a CPU-only one:
// crash-looping, it is refused; not Ready without a restart, the capture
// waits, as before.
func TestCaptureEdgeNotReadyIsNotLeftOut(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	crashLooping(3)(podNamed(b, "dsv-0-frontend"))
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal.Reason != ReasonNotWarm || !strings.Contains(res.Detail, "dsv-0-frontend") {
		t.Fatalf("crash-looping edge: want refused not-warm, got %+v", res)
	}
	if len(b.eng.checkpoints) != 0 || len(b.eng.deleted) != 0 {
		t.Fatalf("checkpoints %v deleted %v", b.eng.checkpoints, b.eng.deleted)
	}

	b = alloyBed(t, groveWithAlloy)
	fe := podNamed(b, "dsv-0-frontend")
	fe.Status.ContainerStatuses[0].Ready = false
	fe.Status.Conditions[0].Status = corev1.ConditionFalse
	res = b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureWait || len(b.eng.checkpoints) != 0 || strings.Contains(strings.Join(res.LeftOut, ";"), "frontend") {
		t.Fatalf("edge not Ready: want wait, the edge not left out, got %+v", res)
	}
}

// A CPU member that restarted but is Ready again is not crash-looping: the
// instance restarted under the capture, refused as before.
func TestCaptureRestartedReadyCPUMemberIsRefused(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	a := podNamed(b, "grafana-alloy")
	warmSince(t0.Add(4*time.Minute), true)(a)
	a.Status.ContainerStatuses[0].RestartCount = 4
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal.Reason != ReasonNotWarm || !strings.Contains(res.Detail, "grafana-alloy") {
		t.Fatalf("want refused not-warm, got %+v", res)
	}
}

// A CPU member that is not Ready but never restarted may still be coming
// up (or wait on the held edge): it is not left out, and is decided as
// before (edge-dependency once the edge has been held past its wait).
func TestCaptureNotReadyUnrestartedCPUMemberIsNotLeftOut(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	a := podNamed(b, "grafana-alloy")
	a.Status.ContainerStatuses[0].RestartCount = 0
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome == CaptureCaptured || len(res.LeftOut) != 0 || len(b.eng.checkpoints) != 0 ||
		res.Refusal == nil || res.Refusal.Reason != ReasonEdgeDepends {
		t.Fatalf("want edge-dependency, nothing left out, got %+v", res)
	}
}

// One crash-looping pod of a controller whose other pods serve is not left
// out: its controller's count and the restore's slots would disagree. The
// instance is refused as before.
func TestCaptureCrashLoopingPodOfAServingControllerIsRefused(t *testing.T) {
	sh := shape{name: "Grove+alloy x2", pods: func(ns, salt string) []corev1.Pod {
		return append(shapes[1].pods(ns, salt), *alloy(ns, "xk2p9"+salt), *alloy(ns, "m3n4b"+salt, warmSince(t0.Add(4*time.Minute), true)))
	}}
	b := alloyBed(t, sh)
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal.Reason != ReasonNotWarm || len(res.LeftOut) != 0 {
		t.Fatalf("want refused not-warm, got %+v", res)
	}
}

// The restore of a capture with a member left out: placeholders cover only
// the captured members, the left-out pod's controller makes it cold (the
// session is not ended for it), and the restore goes on.
func TestRestoreWithALeftOutMember(t *testing.T) {
	ctx := context.Background()
	b := alloyBed(t, groveWithAlloy)
	res := b.cap.Attempt(ctx, "sr-a")
	if res.Outcome != CaptureCaptured {
		t.Fatalf("capture %+v", res)
	}
	rec := b.eng.records[res.Key]
	rec.State, rec.SourceNamespace = StateComplete, ""

	// A new deploy: the collector's controller makes its pod first.
	var live []corev1.Pod
	coldPods := 0
	for _, p := range groveWithAlloy.pods("sr-b", "2") {
		sub := submitted(p, "sr-b")
		a, err := b.sessions.Admit(ctx, sub, rec, live)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(p.Name, "grafana-alloy") {
			if a.Restore || !strings.Contains(a.Reason, "left out of the capture") {
				t.Fatalf("left-out pod admitted %+v", a)
			}
			coldPods++
			live = append(live, *sub)
			continue
		}
		if !a.Restore {
			t.Fatalf("member %s cold: %s", p.Name, a.Reason)
		}
		live = append(live, admitted(sub, rec.Key, a.Slot, p.Name))
	}
	if coldPods != 1 {
		t.Fatalf("cold pods %d", coldPods)
	}
	if s, _ := b.sessions.Get(ctx, "sr-b"); s == nil || s.State != SessionPending {
		t.Fatalf("session %+v", s)
	}
	ph, waiting, err := Placeholders(live, rec, func(*corev1.Pod) bool { return true })
	if err != nil || waiting != "" || len(ph) != 4 {
		t.Fatalf("placeholders %d waiting %q err %v", len(ph), waiting, err)
	}
	eng, _ := driveRestore(t, b.sessions, "sr-b", rec, live)
	if len(eng.restored) != 1 || len(eng.restored[0]) != 4 || len(eng.deleted) != 0 {
		t.Fatalf("restored %v deleted %v", eng.restored, eng.deleted)
	}
	for _, n := range eng.restored[0] {
		if strings.HasPrefix(n, "grafana-alloy") {
			t.Fatalf("left-out pod restored: %v", eng.restored)
		}
	}
}

// A left-out member admitted with the capture readiness gate (held as if
// at the edge) is released: nothing holds a pod outside the capture.
func TestCaptureReleasesALeftOutMembersGate(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	a := podNamed(b, "grafana-alloy")
	a.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: capturehold.Condition}}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureCaptured {
		t.Fatalf("%+v", res)
	}
	if len(b.eng.released) != 1 || !strings.Contains(b.eng.released[0], "grafana-alloy") || capturehold.Held(podNamed(b, "grafana-alloy")) {
		t.Fatalf("released %v", b.eng.released)
	}
}
