// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
)

// peerDuring runs peer's attempt at the namespace while the leader claims
// the record and again while it checkpoints. The peer also takes the
// lead: in "placement" it reads the leader's node as one without an
// agent (and refuses), in "edge-fallback" it runs on the leader's node
// and cannot read the workers' state (and falls back to the edge hold).
// Neither sees the leader's live claim (a record it keys under another
// driver major, or read just before the claim).
type peerDuring struct {
	*fakeEngine
	peer     func(ctx context.Context, at string)
	departed bool
	fallback bool
}

func (e *peerDuring) AgentPlaced(_ context.Context, node string) (bool, error) {
	return !(node == "node-b" && e.departed), nil
}

func (e *peerDuring) WorkerState(ctx context.Context, p *corev1.Pod, w string) (WorkerState, bool, error) {
	if e.fallback {
		return WorkerState{}, false, errors.New("worker state unreadable")
	}
	return e.fakeEngine.WorkerState(ctx, p, w)
}

func (e *peerDuring) ClaimRecord(ctx context.Context, key string, p *Plan) (bool, string, error) {
	e.peer(ctx, "claim")
	return e.fakeEngine.ClaimRecord(ctx, key, p)
}

func (e *peerDuring) Checkpoint(ctx context.Context, p *Plan) ([]MemberResult, bool, error) {
	e.peer(ctx, "checkpoint")
	return e.fakeEngine.Checkpoint(ctx, p)
}

// Two agents that both take the lead never overlap: the one that holds
// the namespace's lock captures, and the other, at any point of that
// capture, waits and removes no hold or mark, whatever it read of the
// record. The holder's own decision still clears the holds, once.
func TestReleaseLeavesTheHoldsOfTheLockHolder(t *testing.T) {
	for _, mode := range []string{"placement", "edge-fallback"} {
		t.Run(mode, func(t *testing.T) {
			b := newCaptureBed(t, shapes[2], "sr-a")
			b.now = t0.Add(20 * time.Minute)
			for i := range b.eng.pods {
				if p := &b.eng.pods[i]; IsGPUPod(p) {
					p.Spec.NodeName = "node-b"
				}
			}
			ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
			peer := *b.cap
			b.cap.Node, peer.Node = "node-b", "node-a"
			hook := &peerDuring{fakeEngine: b.eng}
			peerEng := &peerDuring{fakeEngine: b.eng, peer: func(context.Context, string) {}}
			if mode == "edge-fallback" {
				peer.Node, peerEng.fallback = "node-b", true
			} else {
				peerEng.departed = true
			}
			peer.Engine = peerEng
			var ran []string
			hook.peer = func(ctx context.Context, at string) {
				ran = append(ran, at)
				marks, unmarks, refusals := b.eng.marks, b.eng.unmarks, len(b.eng.refusals)
				res := peer.Attempt(ctx, "sr-a")
				if res.Outcome != CaptureWait {
					t.Errorf("peer during the leader's %s: want it to wait on the lock, got %+v", at, res)
				}
				if len(b.eng.releasedWorkers) != 0 {
					t.Errorf("peer during the leader's %s cleared the worker holds (%v)", at, b.eng.releasedWorkers)
				}
				if b.eng.marks != marks || b.eng.unmarks != unmarks || len(b.eng.refusals) != refusals {
					t.Errorf("peer during the leader's %s changed the edge or the record: marks %d->%d unmarks %d->%d refusals %d->%d",
						at, marks, b.eng.marks, unmarks, b.eng.unmarks, refusals, len(b.eng.refusals))
				}
				for i := range b.eng.pods {
					if p := &b.eng.pods[i]; IsGPUPod(p) && p.Annotations[HoldAnnotation] == "" {
						t.Errorf("worker %s: hold cleared during the leader's %s", p.Name, at)
					}
				}
			}
			b.cap.Engine = hook
			res := b.cap.Attempt(context.Background(), "sr-a")
			if strings.Join(ran, ",") != "claim,checkpoint" || res.Outcome != CaptureCaptured || res.HoldMode != HoldModeWorker {
				t.Fatalf("fixture: the peer must run during the leader's claim and checkpoint (ran %v): %+v", ran, res)
			}
			if len(b.eng.releasedWorkers) != 1 {
				t.Fatalf("leader: its own decision must clear the holds once (released %v)", b.eng.releasedWorkers)
			}
			if h := b.eng.locks["sr-a"]; h != "" {
				t.Fatalf("the lock is still held by %q after the attempt", h)
			}
		})
	}
}

// An agent that leads while another holds the namespace's lock (the other
// releasing, refusing or capturing it) waits: it marks, claims and
// releases nothing. Once the lock is free it decides.
func TestLeaderWaitsWhileAnotherHoldsTheLock(t *testing.T) {
	b := newCaptureBed(t, shapes[2], "sr-a")
	b.now = t0.Add(20 * time.Minute)
	ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
	b.eng.locks = map[string]string{"sr-a": "another agent"}
	b.eng.lost = map[string]chan struct{}{"sr-a": make(chan struct{})}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureWait || !strings.Contains(res.Detail, "another agent") {
		t.Fatalf("want a wait naming the holder, got %+v", res)
	}
	if b.eng.claims != 0 || b.eng.marks != 0 || len(b.eng.releasedWorkers) != 0 || len(b.eng.checkpoints) != 0 {
		t.Fatalf("acted without the lock: claims %d marks %d released %v checkpoints %v", b.eng.claims, b.eng.marks, b.eng.releasedWorkers, b.eng.checkpoints)
	}
	b.eng.UnlockNamespace(context.Background(), "sr-a", "another agent")
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureCaptured {
		t.Fatalf("lock free: want the capture, got %+v", res)
	}

	// A lock that cannot be read is waited on too.
	b = newCaptureBed(t, shapes[2], "sr-a")
	b.now = t0.Add(20 * time.Minute)
	ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
	b.eng.lockErr = errors.New("leases is forbidden")
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureWait || b.eng.claims != 0 || len(b.eng.releasedWorkers) != 0 {
		t.Fatalf("lock unreadable: want a wait and nothing done, got %+v claims %d released %v", res, b.eng.claims, b.eng.releasedWorkers)
	}
}

// A decision made without leading (the namespace is not applicable) takes
// the lock before it releases what is held: under another's lock it
// releases nothing and is decided again (ReleaseErr).
func TestDecisionWithoutTheLeadTakesTheLockToRelease(t *testing.T) {
	b := newCaptureBed(t, shapes[0], "sr-a")
	heldWorkers(b)
	b.eng.nsLabels = map[string]string{}
	b.eng.locks = map[string]string{"sr-a": "another agent"}
	b.eng.lost = map[string]chan struct{}{"sr-a": make(chan struct{})}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureNotApplicable || res.ReleaseErr == "" || len(b.eng.releasedWorkers) != 0 {
		t.Fatalf("under another's lock: want no release and a decision made again, got %+v released %v", res, b.eng.releasedWorkers)
	}
	b.eng.UnlockNamespace(context.Background(), "sr-a", "another agent")
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureNotApplicable || res.ReleaseErr != "" || len(b.eng.releasedWorkers) != 1 {
		t.Fatalf("lock free: want the release, got %+v released %v", res, b.eng.releasedWorkers)
	}
	if h := b.eng.locks["sr-a"]; h != "" {
		t.Fatalf("the lock is still held by %q after the attempt", h)
	}
}

// lockLostDuringCheckpoint loses the namespace's lock while the members
// are dumped, as a holder whose renewals fail past their bound does.
type lockLostDuringCheckpoint struct{ *fakeEngine }

func (e *lockLostDuringCheckpoint) Checkpoint(ctx context.Context, p *Plan) ([]MemberResult, bool, error) {
	e.loseLock(p.Namespace)
	return e.fakeEngine.Checkpoint(ctx, p)
}

// A capture whose attempt lost the namespace's lock may have been dumped
// while another agent decided the namespace (and released its holds): it
// is committed failed, never offered for a restore, and the attempt
// releases nothing after the loss. Its stopped members are deleted (they
// never resume), as for any capture that failed after the stop.
func TestCaptureThatLosesTheLockIsNotRestored(t *testing.T) {
	b := newCaptureBed(t, shapes[2], "sr-a")
	b.now = t0.Add(20 * time.Minute)
	ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
	b.eng.ckStoppedOK = true
	b.cap.Engine = &lockLostDuringCheckpoint{b.eng}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureFailed {
		t.Fatalf("want the capture failed, got %+v", res)
	}
	for k, r := range b.eng.records {
		if r.State != StateFailed {
			t.Fatalf("record %s committed %s; want failed", k, r.State)
		}
	}
	if len(b.eng.resets) != 0 {
		t.Fatalf("a restore session was opened for a capture made without the lock: %v", b.eng.resets)
	}
	if len(b.eng.releasedWorkers) != 0 {
		t.Fatalf("holds released after the lock was lost: %v", b.eng.releasedWorkers)
	}
}

// loseBeforeStop loses the namespace's lock while its quiesce runs, and
// the checkpoint fails before the stop: the attempt, without the lock,
// may not unmark the edge it marked.
type loseBeforeStop struct{ *fakeEngine }

func (e *loseBeforeStop) Checkpoint(_ context.Context, p *Plan) ([]MemberResult, bool, error) {
	e.loseLock(p.Namespace)
	return nil, false, errors.New("context canceled (the quiesce ended before the stop)")
}

// The attempt that next takes the namespace's lock ends the capturing
// marks no live capture backs (an attempt that lost the lock, or whose
// agent died, left them): its decision releases the edge. Marks a capture
// of the namespace that still runs (under another claim) are left to it.
func TestNextHolderClearsMarksNoLiveCaptureBacks(t *testing.T) {
	for _, live := range []bool{false, true} {
		b := newCaptureBed(t, shapes[0], "sr-a")
		gateAll(b)
		b.cap.Engine = &loseBeforeStop{b.eng}
		if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureFailed || b.eng.unmarks != 0 {
			t.Fatalf("fixture: the first attempt must fail after losing the lock, leaving its marks: %+v unmarks %d", res, b.eng.unmarks)
		}
		b.cap.Engine = b.eng
		b.eng.blocks = "the record is failed"
		if live {
			b.eng.liveNS, b.eng.liveClaim = "sr-a", "another-claim"
		}
		res := b.cap.Attempt(context.Background(), "sr-a")
		for i := range b.eng.pods {
			p := &b.eng.pods[i]
			if !capturehold.HasGate(p) {
				continue
			}
			if live && !capturing(p) {
				t.Errorf("live capture: pod %s unmarked under a capture that runs", p.Name)
			}
			if !live && capturehold.Held(p) {
				t.Errorf("pod %s still held (capturing=%v) after the next decision %s", p.Name, capturing(p), res.Outcome)
			}
		}
	}
}

// staleWrite: the lock's renewals stall (a paused process, an API server
// that does not answer) during the checkpoint: its validity runs out,
// though its loss is not signalled yet.
type staleWrite struct{ *fakeEngine }

func (e *staleWrite) Checkpoint(ctx context.Context, p *Plan) ([]MemberResult, bool, error) {
	e.expireLock(p.Namespace)
	return e.fakeEngine.Checkpoint(ctx, p)
}

// Every write is checked against the lock's validity when it is made, not
// only against its loss once signalled: a capture whose lock ran out
// during the dump is not restored, and nothing is released after.
func TestWritesStopOnceTheLockRunsOutBeforeItsLossIsSignalled(t *testing.T) {
	b := newCaptureBed(t, shapes[2], "sr-a")
	b.now = t0.Add(20 * time.Minute)
	ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
	b.cap.Engine = &staleWrite{b.eng}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureFailed || len(b.eng.resets) != 0 || len(b.eng.releasedWorkers) != 0 {
		t.Fatalf("want the capture failed, no session, nothing released; got %+v resets %v released %v", res, b.eng.resets, b.eng.releasedWorkers)
	}
}

// keyedRecords answers LiveClaims from records kept per record key, as
// the agent's record ConfigMaps are: a capture is found by its namespace
// whichever key it writes.
type keyedRecords struct {
	*fakeEngine
	records map[string][2]string // key -> namespace, claim
	during  func()
}

func (e *keyedRecords) LiveClaims(_ context.Context, ns string) ([]string, error) {
	var claims []string
	for _, r := range e.records {
		if r[0] == ns {
			claims = append(claims, r[1])
		}
	}
	return claims, nil
}

func (e *keyedRecords) Checkpoint(ctx context.Context, p *Plan) ([]MemberResult, bool, error) {
	if e.during != nil {
		e.during()
	}
	return e.fakeEngine.Checkpoint(ctx, p)
}

// The lock holder (driver 610) loses its lock while its dump runs. The
// next holder reads another driver major (the dying agent was the last to
// report 610), so it computes another record key: it must still find the
// running capture, leave its marks, and release nothing under it.
func TestNextHolderUnderAnotherRecordKeyLeavesARunningCapturesMarks(t *testing.T) {
	b := newCaptureBed(t, shapes[0], "sr-a")
	gateAll(b)
	b.cap.Driver = 610
	peer := *b.cap
	peer.Driver = 0
	scope, _ := b.cap.Config.Scope(b.eng.nsLabels)
	leaderKey, peerKey := RecordKey(scope, 610), RecordKey(scope, 0)
	if leaderKey == peerKey {
		t.Fatalf("the driver major must change the record key: %s", leaderKey)
	}
	eng := &keyedRecords{fakeEngine: b.eng, records: map[string][2]string{}}
	b.cap.Engine, peer.Engine = eng, eng
	var during []string
	var peerRes CaptureResult
	ran := false
	eng.during = func() {
		ran = true
		eng.records[leaderKey] = [2]string{"sr-a", "started-1"} // the leader's claim, under its key
		b.eng.loseLock("sr-a")                                  // its renewals failed: another may take the lock
		b.eng.blocks = "the record is failed"                   // the peer's key: a decision that releases
		eng.during = nil
		peerRes = peer.Attempt(context.Background(), "sr-a")
		b.eng.blocks = ""
		for i := range b.eng.pods {
			p := &b.eng.pods[i]
			if capturehold.HasGate(p) && (!capturing(p) || !capturehold.Held(p)) {
				during = append(during, p.Name)
			}
		}
	}
	res := b.cap.Attempt(context.Background(), "sr-a")
	if !ran {
		t.Fatalf("fixture: the peer must run during the leader's checkpoint (leader %s %q)", res.Outcome, res.Detail)
	}
	if peerRes.Outcome == CaptureCaptured || peerRes.Outcome == "" {
		t.Errorf("the next holder: %s %q, want it not to capture", peerRes.Outcome, peerRes.Detail)
	}
	if len(during) > 0 {
		t.Errorf("the next holder (%s %q) unmarked or released %v while the capture under %s ran", peerRes.Outcome, peerRes.Detail, during, leaderKey)
	}
	if res.Outcome == CaptureCaptured {
		t.Errorf("the leader that lost its lock was captured")
	}
}

// Once the lock ran out, the attempt counts it lost for good: a renewal
// that gets through late (ValidUntil moves on) does not let writes resume.
func TestLockThatRanOutStaysLost(t *testing.T) {
	b := newCaptureBed(t, shapes[0], "sr-a")
	ctx, release := b.cap.withLock(context.Background(), "sr-a")
	defer release()
	ctx, r, ok := b.cap.lead(ctx, "", b.eng.pods)
	if !ok {
		t.Fatalf("lead: %s %q", r.Outcome, r.Detail)
	}
	if !b.cap.mayWrite(ctx) {
		t.Fatal("the holder may not write")
	}
	b.eng.expireLock("sr-a")
	if b.cap.mayWrite(ctx) {
		t.Fatal("the holder may write after its lock ran out")
	}
	b.eng.mu.Lock()
	delete(b.eng.expired, "sr-a") // the late renewal
	b.eng.mu.Unlock()
	if b.cap.mayWrite(ctx) || !lockLost(ctx) {
		t.Fatal("a late renewal let the holder write again")
	}
}

// The next lock holder reads another driver major, and its own key's
// record does not block (claimed, not claimed, or its checkpoint refused
// busy). A capture of the namespace still runs under the lost holder's
// key: the next holder waits on it, and neither marks, claims, dumps nor
// unmarks the running capture's edge.
func TestNextHolderStartsNoCaptureOverOneUnderAnotherRecordKey(t *testing.T) {
	for _, mode := range []string{"claim-ok", "not-claimed", "ck-busy"} {
		notClaimed := mode == "not-claimed"
		b := newCaptureBed(t, shapes[0], "sr-a")
		gateAll(b)
		b.cap.Driver = 610
		peer := *b.cap
		peer.Driver = 0
		scope, _ := b.cap.Config.Scope(b.eng.nsLabels)
		leaderKey := RecordKey(scope, 610)
		eng := &keyedRecords{fakeEngine: b.eng, records: map[string][2]string{}}
		b.cap.Engine, peer.Engine = eng, eng
		var peerRes CaptureResult
		var claimsBefore, ckBefore, unmarksBefore, claimsDuring, ckDuring, unmarksDuring int
		var unmarkedDuring []string
		ran := false
		eng.during = func() {
			ran = true
			eng.records[leaderKey] = [2]string{"sr-a", "started-1"}
			b.eng.loseLock("sr-a")
			eng.during = nil
			b.eng.notClaimed = notClaimed
			if mode == "ck-busy" {
				b.eng.ckErr = errors.New("peer agent busy: a checkpoint of the pod runs")
			}
			claimsBefore, ckBefore, unmarksBefore = b.eng.claims, len(b.eng.checkpoints), b.eng.unmarks
			peerRes = peer.Attempt(context.Background(), "sr-a")
			claimsDuring, ckDuring, unmarksDuring = b.eng.claims-claimsBefore, len(b.eng.checkpoints)-ckBefore, b.eng.unmarks-unmarksBefore
			b.eng.notClaimed = false
			b.eng.ckErr = nil
			for i := range b.eng.pods {
				p := &b.eng.pods[i]
				if capturehold.HasGate(p) && !capturing(p) {
					unmarkedDuring = append(unmarkedDuring, fmt.Sprintf("%s(held=%v)", p.Name, capturehold.Held(p)))
				}
			}
		}
		lres := b.cap.Attempt(context.Background(), "sr-a")
		if !ran {
			t.Fatalf("mode=%s fixture: the peer must run during the leader's checkpoint (leader %s %q)", mode, lres.Outcome, lres.Detail)
		}
		if peerRes.Outcome != CaptureRefused && peerRes.Outcome != CaptureDeferred {
			t.Errorf("mode=%s: the next holder: %s %q, want refused or deferred as a busy record", mode, peerRes.Outcome, peerRes.Detail)
		}
		t.Logf("mode=%s notClaimed=%v peer: outcome=%s detail=%q claims=%d checkpoints=%d unmarks=%d unmarkedPods=%v deleted=%v",
			mode, notClaimed, peerRes.Outcome, peerRes.Detail, claimsDuring, ckDuring, unmarksDuring, unmarkedDuring, b.eng.deleted)
		if claimsDuring > 0 || ckDuring > 0 {
			t.Errorf("notClaimed=%v: the peer claimed (%d) / dumped (%d) the namespace while the leader's capture under %s still ran", notClaimed, claimsDuring, ckDuring, leaderKey)
		}
		if unmarksDuring > 0 || len(unmarkedDuring) > 0 {
			t.Errorf("notClaimed=%v: the peer unmarked the running capture's edge (%d unmarks, pods %v)", notClaimed, unmarksDuring, unmarkedDuring)
		}
	}
}

type countingLive struct {
	*fakeEngine
	live, locks int
}

func (e *countingLive) LiveClaims(ctx context.Context, ns string) ([]string, error) {
	e.live++
	return e.fakeEngine.LiveClaims(ctx, ns)
}

func (e *countingLive) LockNamespace(ctx context.Context, ns, owner string) (NamespaceLock, string, error) {
	e.locks++
	return e.fakeEngine.LockNamespace(ctx, ns, owner)
}

// A not-applicable namespace (no GPU member) with nothing held or marked
// is attempted by every agent hosting one of its pods, every recheck: it
// takes no lock and lists no records, and an attempt while another holds
// the lock reports nothing to release.
func TestIdleNotApplicableNamespaceTakesNoLock(t *testing.T) {
	b := newCaptureBed(t, shapes[0], "sr-a")
	for i := range b.eng.pods {
		for j := range b.eng.pods[i].Spec.Containers {
			c := &b.eng.pods[i].Spec.Containers[j]
			delete(c.Resources.Limits, GPUResource)
			delete(c.Resources.Requests, GPUResource)
		}
	}
	eng := &countingLive{fakeEngine: b.eng}
	b.cap.Engine = eng
	res := b.cap.Attempt(context.Background(), "sr-a")
	t.Logf("idle not-applicable attempt: outcome=%s locks=%d liveClaimsLists=%d reads=%d releaseErr=%q", res.Outcome, eng.locks, eng.live, b.eng.reads, res.ReleaseErr)
	// another node's agent holds the lock for the same not-applicable namespace
	if b.eng.locks == nil {
		b.eng.locks, b.eng.lost = map[string]string{}, map[string]chan struct{}{}
	}
	b.eng.locks["sr-a"] = "node-b#7"
	res = b.cap.Attempt(context.Background(), "sr-a")
	t.Logf("while another node's not-applicable attempt holds the lock: outcome=%s releaseErr=%q", res.Outcome, res.ReleaseErr)
	if eng.live > 0 || eng.locks > 0 || res.ReleaseErr != "" {
		t.Errorf("an idle not-applicable namespace (nothing held, nothing marked) took the lock %d times, listed the records %d times; contended attempt ReleaseErr=%q", eng.locks, eng.live, res.ReleaseErr)
	}
}

// A live claim found under the lock is waited out as a busy record is,
// never longer: past TransientWait from warm the namespace is refused and
// every unmarked held pod released, whether the claim is one this
// attempt's key also blocks on (its own record left capturing) or one
// under another record key only. Nothing dumps and no pod is marked, so
// nothing stays held.
func TestLiveCaptureIsWaitedOutAsABusyRecord(t *testing.T) {
	for _, ownKey := range []bool{true, false} {
		b := newCaptureBed(t, shapes[0], "sr-a")
		gateAll(b)
		if ownKey {
			b.eng.blocks, b.eng.busy = "the record is capturing", true
		}
		b.eng.liveNS, b.eng.liveClaim = "sr-a", "started-0"
		b.now = t0.Add(5 * time.Minute)
		res := b.cap.Attempt(context.Background(), "sr-a")
		if (res.Outcome != CaptureDeferred && res.Outcome != CaptureWait) || res.RetryAt.IsZero() || b.eng.claims != 0 || b.eng.marks != 0 {
			t.Fatalf("ownKey=%v, before TransientWait: want a wait with a retry time, no claim or mark; got %+v claims=%d marks=%d", ownKey, res, b.eng.claims, b.eng.marks)
		}
		b.now = t0.Add(time.Hour)
		res = b.cap.Attempt(context.Background(), "sr-a")
		if res.Outcome != CaptureRefused || res.Refusal == nil || res.Refusal.Reason != ReasonRecordBusy {
			t.Fatalf("ownKey=%v, past TransientWait: want refused record-busy, got %+v", ownKey, res)
		}
		for i := range b.eng.pods {
			if capturehold.Held(&b.eng.pods[i]) {
				t.Errorf("ownKey=%v: pod %s still held after the refusal", ownKey, b.eng.pods[i].Name)
			}
		}
		if b.eng.claims != 0 || b.eng.marks != 0 || len(b.eng.checkpoints) != 0 {
			t.Errorf("ownKey=%v: claimed %d, marked %d, dumped %d over a running capture", ownKey, b.eng.claims, b.eng.marks, len(b.eng.checkpoints))
		}
	}
}

// pendingRelease's worker release does not succeed: "failed" returns a
// transport error (the request may have reached the API server),
// "deadline" outlives its context (the lock's validity) before it
// returns; either may still be applied after the attempt ends.
// "refused" gets the API server's answer that it applied nothing (a pod
// gone, a hold changed since its read): nothing is left to land.
type pendingRelease struct {
	*fakeEngine
	mode string
}

func (e *pendingRelease) ReleaseWorkers(ctx context.Context, ns string) error {
	switch e.mode {
	case "failed":
		return errors.New("connection reset by peer")
	case "deadline":
		<-ctx.Done()
		return nil // as if sent and its answer lost
	case "refused":
		_ = e.fakeEngine.ReleaseWorkers(ctx, ns)
		return errors.Join(
			fmt.Errorf("pod w-0: %w", apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "w-0")),
			fmt.Errorf("pod w-1: %w", apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "w-1", nil)))
	}
	return e.fakeEngine.ReleaseWorkers(ctx, ns)
}

// A write made under the lock that did not succeed may still be applied
// (the API server serves a request it received after the client gave up
// on it). The attempt must not give the lock up then: it leaves it to
// expire, so no other attempt takes it (and starts a capture whose holds
// that late release would clear) before the write was applied or
// dropped (an attempt waits on a held lock:
// TestLeaderWaitsWhileAnotherHoldsTheLock). A release that succeeds
// still gives the lock up at once.
func TestWriteThatMayStillLandLeavesTheLockToExpire(t *testing.T) {
	for _, mode := range []string{"failed", "deadline", "refused", "succeeded"} {
		t.Run(mode, func(t *testing.T) {
			b := newCaptureBed(t, shapes[2], "sr-a")
			b.now = t0.Add(20 * time.Minute)
			ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
			if mode == "deadline" {
				b.eng.validFor = 50 * time.Millisecond
			}
			b.cap.Engine = &pendingRelease{fakeEngine: b.eng, mode: mode}
			res := b.cap.Attempt(context.Background(), "sr-a")
			if res.Outcome != CaptureCaptured {
				t.Fatalf("fixture: want the capture made, got %+v", res)
			}
			held, left := b.eng.locks["sr-a"], strings.Join(b.eng.left, ",")
			if mode == "succeeded" || mode == "refused" {
				if held != "" || left != "" {
					t.Fatalf("a release that %s must give the lock up: held by %q, left %q", mode, held, left)
				}
				return
			}
			if held == "" || left != "sr-a" {
				t.Fatalf("a release that may still land must leave the lock to expire: held by %q, left %q", held, left)
			}
		})
	}
}

// A lock that ran out during the attempt is left to expire too: writes
// sent before it ran out may still be in flight.
func TestLockThatRanOutIsLeftNotGivenUp(t *testing.T) {
	b := newCaptureBed(t, shapes[2], "sr-a")
	b.now = t0.Add(20 * time.Minute)
	ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
	b.cap.Engine = &staleWrite{b.eng}
	if res := b.cap.Attempt(context.Background(), "sr-a"); res.Outcome != CaptureFailed {
		t.Fatalf("fixture: want the capture failed, got %+v", res)
	}
	if held, left := b.eng.locks["sr-a"], strings.Join(b.eng.left, ","); held == "" || left != "sr-a" {
		t.Fatalf("a lock that ran out must be left to expire: held by %q, left %q", held, left)
	}
}

// Only the API server's answer that it applied nothing makes a failed
// write one that cannot land later: a refusal (4xx) but its request
// timeout, for every error joined. A transport error, a context that
// ended, a server error or timeout, or an error of the engine's own may
// still be applied.
func TestMayHaveLanded(t *testing.T) {
	pods := schema.GroupResource{Resource: "pods"}
	transport := &url.Error{Op: "Patch", URL: "https://api/pods/w-0", Err: errors.New("connection reset by peer")}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"none", nil, false},
		{"conflict", apierrors.NewConflict(pods, "w-0", errors.New("changed")), false},
		{"not found, wrapped", fmt.Errorf("pod w-0: %w", apierrors.NewNotFound(pods, "w-0")), false},
		{"patch test failed", apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "w-0", nil), false},
		{"too many requests", apierrors.NewTooManyRequests("slow down", 1), false},
		{"all joined refused", errors.Join(apierrors.NewNotFound(pods, "a"), apierrors.NewConflict(pods, "b", nil)), false},
		{"request timeout 408", apierrors.NewTimeoutError("timed out", 1), true},
		{"server timeout 504", apierrors.NewServerTimeout(pods, "patch", 1), true},
		{"internal error", apierrors.NewInternalError(errors.New("etcd")), true},
		{"transport", transport, true},
		{"deadline", fmt.Errorf("patch: %w", context.DeadlineExceeded), true},
		{"engine's own", errors.New("member replaced"), true},
		{"one joined may land", errors.Join(apierrors.NewNotFound(pods, "a"), transport), true},
	} {
		if got := mayHaveLanded(tc.err); got != tc.want {
			t.Errorf("%s: mayHaveLanded(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// pendingRuleRefusal records the context its rule-recapture refusal is
// written under, and fails it as a transport error would.
type pendingRuleRefusal struct {
	*fakeEngine
	deadline time.Time
	bounded  bool
}

func (e *pendingRuleRefusal) RefusedBeforeClaim(ctx context.Context, _ string, _ NamespaceAdmission, _ *Refusal) error {
	e.deadline, e.bounded = ctx.Deadline()
	return errors.New("connection reset by peer")
}

// The refusal told to the rule recapture is a write under the lock like
// any other: bounded by the lock's validity, and one that may still land
// leaves the lock to expire.
func TestRuleRecaptureRefusalIsWrittenUnderTheLock(t *testing.T) {
	b := newCaptureBed(t, shapes[0], "sr-a")
	eng := &pendingRuleRefusal{fakeEngine: b.eng}
	b.cap.Engine = eng
	b.eng.preflight = refuse(ReasonTransport, "process 7 holds RDMA devices")
	b.eng.validFor = time.Minute
	start := time.Now()
	res := b.cap.Attempt(context.Background(), "sr-a")
	if res.Outcome != CaptureRefused || res.RuleRecaptureErr == "" {
		t.Fatalf("fixture: want a refusal told to the rule recapture, got %+v", res)
	}
	if !eng.bounded || eng.deadline.Before(start) || eng.deadline.After(time.Now().Add(time.Minute)) {
		t.Fatalf("the rule-recapture refusal was not bounded by the lock's validity (deadline %v, bounded %v)", eng.deadline, eng.bounded)
	}
	if held, left := b.eng.locks["sr-a"], strings.Join(b.eng.left, ","); held == "" || left != "sr-a" {
		t.Fatalf("a rule-recapture refusal that may still land must leave the lock to expire: held by %q, left %q", held, left)
	}
}

// pendingEdge fails its edge writes as a transport error would (the
// request may have reached the API server): the edge release, or the
// unmark after a mark the API server refused (a conflict: not applied).
type pendingEdge struct {
	*fakeEngine
	release, unmark error
	markErr         error
}

func (e *pendingEdge) ReleaseEdge(ctx context.Context, edge []*corev1.Pod, reason, message string) error {
	_ = e.fakeEngine.ReleaseEdge(ctx, edge, reason, message)
	return e.release
}

func (e *pendingEdge) MarkCapturing(ctx context.Context, edge []*corev1.Pod) (string, error) {
	if e.markErr != nil {
		return "", e.markErr
	}
	return e.fakeEngine.MarkCapturing(ctx, edge)
}

func (e *pendingEdge) UnmarkCapturing(ctx context.Context, edge []*corev1.Pod) error {
	_ = e.fakeEngine.UnmarkCapturing(ctx, edge)
	return e.unmark
}

// An edge release or unmark that may still land leaves the lock to
// expire, as a worker release does: a late release could let the next
// capture's edge serve. One refused by the API server (a conflict) or
// that succeeded gives the lock up.
func TestEdgeWriteThatMayStillLandLeavesTheLockToExpire(t *testing.T) {
	reset := errors.New("connection reset by peer")
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "a", errors.New("changed"))
	release := func(err error) func(*fakeEngine) *pendingEdge {
		return func(f *fakeEngine) *pendingEdge { return &pendingEdge{fakeEngine: f, release: err} }
	}
	refused := func(b *captureBed) { b.eng.preflight = refuse(ReasonTransport, "process 7 holds RDMA devices") }
	for _, tc := range []struct {
		name   string
		eng    func(*fakeEngine) *pendingEdge
		set    func(b *captureBed)
		leaves bool
	}{
		{"release fails", release(reset), refused, true},
		{"release refused", release(conflict), refused, false},
		{"release conflict then reset", release(errors.Join(conflict, reset)), refused, true},
		{"release reset then conflict", release(errors.Join(reset, conflict)), refused, true},
		{"release all conflicts", release(errors.Join(conflict, conflict)), refused, false},
		{"unmark fails", func(f *fakeEngine) *pendingEdge {
			return &pendingEdge{fakeEngine: f, markErr: conflict, unmark: reset}
		}, func(b *captureBed) {
			b.now = t0.Add(20 * time.Minute)
			ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
		}, true},
		{"unmark lands", func(f *fakeEngine) *pendingEdge { return &pendingEdge{fakeEngine: f, markErr: conflict} },
			func(b *captureBed) {
				b.now = t0.Add(20 * time.Minute)
				ack(b, heldWorkers(b), b.now.Add(-4*time.Minute))
			}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testShape := shapes[0]
			if strings.HasPrefix(tc.name, "unmark") {
				testShape = shapes[2]
			}
			b := newCaptureBed(t, testShape, "sr-a")
			tc.set(b)
			eng := tc.eng(b.eng)
			b.cap.Engine = eng
			res := b.cap.Attempt(context.Background(), "sr-a")
			if strings.HasPrefix(tc.name, "unmark") && b.eng.unmarks == 0 {
				t.Fatalf("fixture: want the mark refused and undone, got %+v", res)
			}
			if strings.HasPrefix(tc.name, "release") && len(b.eng.released) == 0 {
				t.Fatalf("fixture: want the edge released, got %+v", res)
			}
			held, left := b.eng.locks["sr-a"], strings.Join(b.eng.left, ",")
			if tc.leaves && (held == "" || left != "sr-a") {
				t.Fatalf("an edge write that may still land must leave the lock to expire: held by %q, left %q (%+v)", held, left, res)
			}
			if !tc.leaves && (held != "" || left != "") {
				t.Fatalf("an edge write refused or applied must give the lock up: held by %q, left %q (%+v)", held, left, res)
			}
		})
	}
}
