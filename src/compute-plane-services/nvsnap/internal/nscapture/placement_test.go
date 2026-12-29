// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// cpuFirst is the Deployment shape (two CPU frontends, a GPU engine,
// etcd) with the frontends' ReplicaSet named to sort before the engine's,
// as a Deployment's CPU pod (a frontend, a telemetry collector) sorts
// before a StatefulSet's, Grove's or LeaderWorkerSet's GPU workers.
var cpuFirst = func() shape {
	sh := shapes[2]
	pods := sh.pods
	sh.pods = func(ns, salt string) []corev1.Pod {
		ps := pods(ns, salt)
		for i := range ps {
			for j := range ps[i].OwnerReferences {
				if o := &ps[i].OwnerReferences[j]; strings.HasPrefix(o.Name, "frontend-") {
					o.Name = "a" + o.Name
				}
			}
		}
		return ps
	}
	return sh
}()

// placementBed puts each member on a node of its own; the nodes of the
// members that hold no GPU are outside the agent's placement, as a CPU
// node is.
func placementBed(t *testing.T) *captureBed {
	t.Helper()
	b := newCaptureBed(t, cpuFirst, "sr-a")
	b.eng.unplaced = map[string]bool{}
	for i := range b.eng.pods {
		p := &b.eng.pods[i]
		p.Spec.NodeName = "node-" + p.Name
		if !MayHoldGPU(p) {
			b.eng.unplaced[p.Spec.NodeName] = true
		}
	}
	return b
}

// slotOrder is the plan's members, in slot order.
func slotOrder(t *testing.T, b *captureBed) []*corev1.Pod {
	t.Helper()
	plan, err := b.cap.Config.Plan("sr-a", b.eng.nsLabels, b.eng.pods, b.eng.svcs)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	return plan.Pods()
}

// others attempts the namespace from every member's node but leader
// (leader "" for every node), and fails unless each is not the leader.
func others(t *testing.T, b *captureBed, leader string) {
	t.Helper()
	for i := range b.eng.pods {
		n := b.eng.pods[i].Spec.NodeName
		if n == "" || n == leader {
			continue
		}
		b.cap.Node = n
		if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureNotLeader {
			t.Fatalf("node %s decided (%+v); want only %q to", n, res, leader)
		}
	}
}

// The first member on a node where no agent runs is passed over as the
// leader: else nothing would ever decide the namespace, its edge held.
// The node of the first member where agents run decides, and refuses
// before the warm wait, the edge released at once: no agent can capture
// the member where none runs.
func TestNoAgentMemberIsPassedOverAndRefusedBeforeTheWarmWait(t *testing.T) {
	b := placementBed(t)
	ms := slotOrder(t, b)
	if MayHoldGPU(ms[0]) || !b.eng.unplaced[ms[0].Spec.NodeName] {
		t.Fatalf("precondition: the first member %s should be a CPU pod where no agent runs", ms[0].Name)
	}
	var want string
	for _, m := range ms {
		if !b.eng.unplaced[m.Spec.NodeName] {
			want = m.Spec.NodeName
			break
		}
	}
	b.now = t0.Add(time.Minute) // nothing is warm yet
	others(t, b, want)
	b.cap.Node = want
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal == nil || res.Refusal.Reason != ReasonNoNodeAgent || res.Refusal.Class() != Transient ||
		!strings.Contains(res.Detail, "where no nvsnap agent runs") {
		t.Fatalf("node %s: want refused (no-node-agent, transient) before the warm wait, got %+v", want, res)
	}
	if len(b.eng.released) != 1 || len(b.eng.checkpoints) != 0 || len(b.eng.refusals) != 0 {
		t.Fatalf("edge releases %v checkpoints %v refusals %v; want the edge released once, nothing captured or recorded", b.eng.released, b.eng.checkpoints, b.eng.refusals)
	}
}

// An agent that starts on the passed-over member's node during the
// attempt may already lead the namespace's capture there: the attempt
// does not refuse on what it read at its start (that refusal clears every
// worker hold of the namespace, that capture's too). It reads the node
// again before refusing, and, finding an agent, decides nothing: the next
// attempt picks the leader again.
func TestNoAgentRefusalRereadsTheNodeBeforeRefusing(t *testing.T) {
	b := placementBed(t)
	ms := slotOrder(t, b)
	off := ms[0].Spec.NodeName
	var leader string
	for _, m := range ms {
		if !b.eng.unplaced[m.Spec.NodeName] {
			leader = m.Spec.NodeName
			break
		}
	}
	b.eng.onPlaced = func(node string) {
		if node == off {
			delete(b.eng.unplaced, off) // its agent starts once read
		}
	}
	b.now = t0.Add(time.Minute)
	b.cap.Node = leader
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureWait || !strings.Contains(res.Detail, off) {
		t.Fatalf("node %s: want wait (an agent started on %s during the attempt), got %+v", leader, off, res)
	}
	if len(b.eng.releasedWorkers) != 0 || len(b.eng.released) != 0 || len(b.eng.checkpoints) != 0 {
		t.Fatalf("worker releases %v edge releases %v checkpoints %v; want none", b.eng.releasedWorkers, b.eng.released, b.eng.checkpoints)
	}
	// The next attempt reads the node's agent from the start: the
	// member there leads, this node does not.
	b.eng.onPlaced = nil
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureNotLeader {
		t.Fatalf("node %s next attempt: want not leader (%s's agent leads), got %+v", leader, off, res)
	}
}

// A member not scheduled yet ahead of the first placed one leaves the
// leader open: nothing decides until it is placed, so the leader does
// not move once chosen.
func TestUnscheduledMemberAheadLeavesTheLeaderOpen(t *testing.T) {
	b := placementBed(t)
	first := slotOrder(t, b)[0].Name
	for i := range b.eng.pods {
		if b.eng.pods[i].Name == first {
			b.eng.pods[i].Spec.NodeName = ""
		}
	}
	others(t, b, "")
}

// Whether an agent runs on a member's node that cannot be read is
// waited, never guessed.
func TestPlacementUnreadableWaits(t *testing.T) {
	b := placementBed(t)
	b.eng.placementErr = errors.New("nodes is forbidden")
	for i := range b.eng.pods {
		b.cap.Node = b.eng.pods[i].Spec.NodeName
		if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureWait || !strings.Contains(res.Detail, "forbidden") {
			t.Fatalf("node %s: want wait on the placement error, got %+v", b.cap.Node, res)
		}
	}
	if len(b.eng.released) != 0 || len(b.eng.checkpoints) != 0 {
		t.Fatalf("released %v checkpoints %v", b.eng.released, b.eng.checkpoints)
	}
}

// Every member where agents run: the first member leads and captures,
// as before.
func TestEveryMemberPlacedCapturesAsBefore(t *testing.T) {
	b := placementBed(t)
	b.eng.unplaced = nil
	first := slotOrder(t, b)[0].Spec.NodeName
	others(t, b, first)
	b.cap.Node = first
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureCaptured {
		t.Fatalf("node %s: want captured, got %+v", first, res)
	}
}

// A namespace that cannot be planned is refused by the leader too, over
// its members by name: here the first by name (the engine, then etcd) is
// on a node without an agent, so the first frontend's node refuses it.
func TestUnplannableNamespaceIsRefusedByThePlacedLeader(t *testing.T) {
	b := placementBed(t)
	b.eng.unplaced = map[string]bool{}
	var want string
	for i := range b.eng.pods {
		p := &b.eng.pods[i]
		switch {
		case strings.HasPrefix(p.Name, "engine-"), p.Name == "etcd-0":
			b.eng.unplaced[p.Spec.NodeName] = true
		case want == "" || p.Spec.NodeName < want:
			want = p.Spec.NodeName // the frontend first by name
		}
		if p.Name == "etcd-0" {
			delete(p.Annotations, FingerprintAnnotation)
		}
	}
	others(t, b, want)
	b.cap.Node = want
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureRefused || res.Refusal == nil || res.Refusal.Reason != ReasonNoFingerprint {
		t.Fatalf("node %s: want refused (no-fingerprint), got %+v", want, res)
	}
}

// A member left out of the capture (a crash-looping CPU collector) is not
// captured anyway: on a node without an agent, it does not refuse the
// rest, which is captured.
func TestLeftOutMemberWithoutAgentDoesNotRefuse(t *testing.T) {
	b := alloyBed(t, groveWithAlloy)
	b.eng.unplaced = map[string]bool{"cpu-1": true}
	podNamed(b, "grafana-alloy-").Spec.NodeName = "cpu-1"
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureCaptured || len(res.LeftOut) != 1 {
		t.Fatalf("want captured with the collector left out, got %+v", res)
	}
}

// A member not scheduled yet is not where no agent runs: the check goes
// on to the members after it.
func TestUnscheduledMemberDoesNotHideOneWithoutAgent(t *testing.T) {
	b := placementBed(t)
	b.eng.unplaced = map[string]bool{"node-etcd-0": true}
	ms := slotOrder(t, b)
	if ms[len(ms)-1].Name != "etcd-0" {
		t.Fatalf("precondition: etcd-0 should be the last member, order %v", ms)
	}
	leader := ms[0].Spec.NodeName
	for i := range b.eng.pods {
		if b.eng.pods[i].Name == ms[1].Name {
			b.eng.pods[i].Spec.NodeName = ""
		}
	}
	b.now = t0.Add(time.Minute)
	b.cap.Node = leader
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.Refusal == nil || res.Refusal.Reason != ReasonNoNodeAgent || !strings.Contains(res.Detail, "etcd-0") {
		t.Fatalf("want refused (no-node-agent, etcd-0) past the unscheduled %s, got %+v", ms[1].Name, res)
	}
}

// A member where no agent runs that may yet be left out (a collector that
// restarted, or one whose reach by the kept members cannot be read) is
// waited on as any settling member is, not refused at once: left out by
// the next attempt, the rest is captured without it. Still not left out
// past the transient bound, the namespace is refused not-warm, as before.
func TestSettlingMemberWhereNoAgentRunsIsWaitedOn(t *testing.T) {
	collector := shape{name: "Deployment+alloy", members: 5, pods: func(ns, salt string) []corev1.Pod {
		return append(shapes[2].pods(ns, salt), *alloy(ns, "xk2p9"+salt))
	}}
	for _, tc := range []struct {
		name string
		// first sets the collector's state at the first attempt; then at
		// the next, at minute 11 (or past the bound when expired).
		first, then func(b *captureBed, p *corev1.Pod)
		expired     bool
	}{
		{name: "reach unreadable", first: func(b *captureBed, _ *corev1.Pod) { b.eng.inboundErr = errTest },
			then: func(b *captureBed, _ *corev1.Pod) { b.eng.inboundErr = nil }},
		{name: "restarted, not crash-looping yet", first: func(b *captureBed, p *corev1.Pod) { probelessRestart(b.now, 8)(p) },
			then: func(_ *captureBed, p *corev1.Pod) { crashLooping(8)(p) }},
		{name: "reach unreadable past the bound", first: func(b *captureBed, _ *corev1.Pod) { b.eng.inboundErr = errTest },
			then: func(*captureBed, *corev1.Pod) {}, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := alloyBed(t, collector)
			b.eng.unplaced = map[string]bool{"cpu-1": true}
			p := podNamed(b, "grafana-alloy")
			p.Spec.NodeName = "cpu-1"
			b.now = t0.Add(10 * time.Minute)
			tc.first(b, p)
			res := b.cap.Attempt(context.Background(), "sr-a")
			if res.Outcome != CaptureDeferred || res.Refusal == nil || res.Refusal.Reason != ReasonMemberSettling {
				t.Fatalf("first attempt: want deferred while the collector settles, got %+v", res)
			}
			tc.then(b, p)
			b.now = t0.Add(11 * time.Minute)
			if tc.expired {
				b.now = res.RetryAt.Add(time.Minute)
			}
			res = b.cap.Attempt(context.Background(), "sr-a")
			if tc.expired {
				if res.Outcome != CaptureRefused || res.Refusal.Reason != ReasonNotWarm || len(b.eng.checkpoints) != 0 {
					t.Fatalf("past the bound: want refused not-warm, got %+v", res)
				}
				return
			}
			if res.Outcome != CaptureCaptured || len(res.LeftOut) != 1 || res.Members != 4 {
				t.Fatalf("next attempt: want the rest captured without the collector, got %+v", res)
			}
		})
	}
}
