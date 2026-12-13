// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The lease as another node's agent sees it (restore_claim.go), from the
// review of caadf4167 (rev4187p): a reader times a lease value on its own
// clock, the running attempt stops before its lease can look expired, a
// pod being deleted is never marked, and a record in use is never retired.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// otherAgent is the agent of another node on the same API: it runs no
// attempt and has seen no lease yet.
func otherAgent(f *publishFixture) *criuAutoRestorer { return &criuAutoRestorer{a: f.c.a} }

// sweepAs runs the claim sweep on pod name as agent c, past its throttle,
// on a node that runs no pod of the fixture.
func sweepAs(t *testing.T, c *criuAutoRestorer, f *publishFixture, name string) {
	t.Helper()
	p := trackedPod(t, f.kc, name)
	node := c.a.config.NodeName
	c.a.config.NodeName = "another-node"
	defer func() { c.a.config.NodeName = node }()
	c.claimSweptAt.Delete(p.UID)
	c.considerRestoringClaim(context.Background(), p)
}

// gracefulDelete makes a delete of pod name what the API server does for
// a pod with a grace period: the pod stays, same UID, with a
// DeletionTimestamp. It returns the count of such deletes.
func gracefulDelete(t *testing.T, f *publishFixture, name string) *int {
	t.Helper()
	n := 0
	f.kc.PrependReactor("delete", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		d := act.(k8stesting.DeleteAction)
		if d.GetName() != name {
			return false, nil, nil
		}
		o, err := f.kc.Tracker().Get(podsGVR, d.GetNamespace(), name)
		if err != nil {
			return false, nil, nil
		}
		p := o.(*corev1.Pod).DeepCopy()
		if pc := d.GetDeleteOptions().Preconditions; pc != nil && pc.ResourceVersion != nil && *pc.ResourceVersion != p.ResourceVersion {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), name, errors.New("Precondition failed: ResourceVersion"))
		}
		n++
		now := metav1.Now()
		p.DeletionTimestamp = &now
		p.ResourceVersion += "d"
		_ = f.kc.Tracker().Update(podsGVR, p, d.GetNamespace())
		return true, nil, nil
	})
	return &n
}

func captureLogs(f *publishFixture) *strings.Builder {
	var logs strings.Builder
	lg := logrus.New()
	lg.SetOutput(&logs)
	f.c.a.log = lg
	return &logs
}

// While the attempt runs and renews its lease, the follower's own agent
// keeps the restoring pod.
func TestRestoreClaim_AnotherNodesSweepKeepsALiveAttemptsRestoringPod(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	dels := gracefulDelete(t, f, "kimi-1")
	other := otherAgent(f)
	swept := false
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		token := attemptToken(groupData(t, f.kc)[groupAttemptKey(f.leader)])
		if got := trackedPod(t, f.kc, "kimi-1").Annotations[restoreClaimAnnotation]; got != claimRestoring+" "+token {
			t.Errorf("follower claim %q, want this attempt's restoring claim", got)
		}
		sweepAs(t, other, f, "kimi-1")
		swept = true
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if !swept {
		t.Fatal("the restore never ran: the case proves nothing")
	}
	if *dels != 0 {
		t.Errorf("the follower's agent deleted the restoring pod of a live attempt (deletes=%d)", *dels)
	}
}

// P2 (rev4187p). No renewal lands for a TTL while the attempt runs: the
// follower's agent, which saw the lease unchanged for the TTL, deletes the
// restoring pod. The attempt has stopped by then (its last renewal is
// older than the TTL less the margin): it marks nothing, publishes no
// route and is never observed restored.
func TestRestoreClaim_ALapsedLeaseIsNeverObservedRestoredOnATerminatingRank(t *testing.T) {
	shortLease(t, time.Hour, 30*time.Millisecond) // no renewal lands within the TTL
	f := newPublishFixture(t, nil, nil)
	dels := gracefulDelete(t, f, "kimi-1")
	logs := captureLogs(f)
	other := otherAgent(f)
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		sweepAs(t, other, f, "kimi-1") // sees the lease: live
		time.Sleep(2 * claimLeaseTTL)
		sweepAs(t, other, f, "kimi-1") // the same value a TTL on: expired
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	p := trackedPod(t, f.kc, "kimi-1")
	if *dels == 0 {
		t.Fatal("the follower's agent did not delete the pod of a lapsed lease: the case below proves nothing")
	}
	if strings.Contains(logs.String(), "outcome=restored") {
		t.Errorf("observed restored with rank kimi-1 deleted mid-restore (terminating %v, mark %q, record restoredPods %q)",
			p.DeletionTimestamp != nil, p.Annotations[webhook.CRIURestoredAnnotation], groupData(t, f.kc)[groupRestoredPodsKey])
	}
	if p.Annotations[webhook.CRIURestoredAnnotation] != "" {
		t.Errorf("mark %q on a rank being deleted", p.Annotations[webhook.CRIURestoredAnnotation])
	}
	if slices.Contains(f.routesLeft(t), "kimi-1") {
		t.Error("a route left for a rank being deleted")
	}
}

// The running attempt checks its own renewals: with none landing for the
// TTL less the margin, it publishes nothing more and is not restored,
// whether or not any reader acted.
func TestRestoreClaim_AnAttemptWhoseLeaseLapsedStops(t *testing.T) {
	shortLease(t, time.Hour, 40*time.Millisecond)
	f := newPublishFixture(t, nil, nil)
	logs := captureLogs(f)
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		time.Sleep(claimLeaseTTL)
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if strings.Contains(logs.String(), "outcome=restored") {
		t.Error("observed restored although its lease lapsed")
	}
	if !strings.Contains(logs.String(), errLeaseLapsed.Error()) {
		t.Errorf("the attempt did not end on its lapsed lease:\n%s", logs.String())
	}
}

// A renewing attempt is never stopped by its own lease check.
func TestRestoreClaim_ARenewedLeaseNeverStopsTheAttempt(t *testing.T) {
	shortLease(t, 5*time.Millisecond, 200*time.Millisecond)
	f := newPublishFixture(t, nil, nil)
	logs := captureLogs(f)
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		time.Sleep(3 * claimLeaseTTL)
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if !strings.Contains(logs.String(), "outcome=restored") {
		t.Errorf("a restore whose lease was renewed was not restored:\n%s", logs.String())
	}
}

// No clock skew: a lease is judged by when this agent saw its value
// change, never by the time the value names. A value naming a time long
// past is live when first seen; a value naming a time ahead of this
// agent's clock is expired once seen unchanged for the TTL; a renewal
// (a new value) is live again. pruneLeases follows the same rule.
func TestRestoreClaim_ALeaseIsJudgedByWhenItWasSeenNotByTheTimeItNames(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	ctx := context.Background()
	const tok = "fn/kimi-0@2026-12-12T00:00:00Z#a"
	setClaim(t, f.kc, "kimi-1", claimRestoring+" "+tok)
	live := func() bool {
		t.Helper()
		ok, err := f.c.claimLive(ctx, trackedPod(t, f.kc, "kimi-1"), tok)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	setLease(t, f.kc, tok, time.Now().Add(-24*time.Hour)) // a writer whose clock is a day behind
	if !live() {
		t.Error("a lease first seen now was taken as expired by the time it names")
	}
	setLease(t, f.kc, tok, time.Now().Add(24*time.Hour)) // a writer a day ahead
	seenUnchanged(t, f, tok, 2*claimLeaseTTL)
	if live() {
		t.Error("a lease seen unchanged for two TTLs was taken as live by the time it names")
	}
	setLease(t, f.kc, tok, time.Now().Add(24*time.Hour).Add(time.Second)) // renewed
	if !live() {
		t.Error("a renewed lease was not live")
	}
	d := map[string]string{leaseKey("x"): time.Now().Add(-24 * time.Hour).Format(time.RFC3339Nano), leaseKey("y"): "ahead"}
	f.c.leaseSeen.Store("k1\x00"+leaseKey("y"), leaseSighting{v: "ahead", at: time.Now().Add(-2 * claimLeaseTTL)})
	f.c.pruneLeases("k1", d)
	if _, ok := d[leaseKey("x")]; !ok {
		t.Error("pruned a lease first seen now")
	}
	if _, ok := d[leaseKey("y")]; ok {
		t.Error("kept a lease seen unchanged for two TTLs")
	}
}

// P3 (rev4187p). The group record goes while the attempt runs: the
// follower's agent keeps the restoring pod while the attempt's driver is
// there, and the attempt, which cannot tell whether it is current, is
// never observed restored on a terminating rank.
func TestRestoreClaim_ARecordGoneMidRestoreLeavesTheRestoringPodToTheAttempt(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	dels := gracefulDelete(t, f, "kimi-1")
	logs := captureLogs(f)
	other := otherAgent(f)
	byOther := -1
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		if err := f.kc.CoreV1().ConfigMaps("nvsnap-system").Delete(context.Background(), criuGroupConfigMapName("k1"), metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		before := *dels
		sweepAs(t, other, f, "kimi-1")
		byOther = *dels - before
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if byOther < 0 {
		t.Fatal("the record was never deleted: the case proves nothing")
	}
	if byOther != 0 {
		t.Error("the follower's agent deleted a live attempt's restoring pod once the record was gone")
	}
	if strings.Contains(logs.String(), "outcome=restored") {
		t.Error("observed restored although its record went mid-restore")
	}
}

// With the record gone, the driver's own node's agent, which runs no such
// attempt (an agent restart ended it), ends the restoring pods; another
// node's agent keeps them while the driver is there.
func TestRestoreClaim_ARecordGoneIsEndedByTheDriversOwnAgent(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	uidDeleteKube(f.kc)
	tok := newAttemptHead(f.leader)
	if err := f.kc.CoreV1().ConfigMaps("nvsnap-system").Delete(context.Background(), criuGroupConfigMapName("k1"), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	setClaim(t, f.kc, "kimi-1", claimRestoring+" "+tok)
	sweepAs(t, otherAgent(f), f, "kimi-1")
	if f.deletes["kimi-1"] != 0 {
		t.Fatal("another node's agent deleted a restoring pod whose driver is there")
	}
	f.c.a.config.NodeName = trackedPod(t, f.kc, f.leader.Name).Spec.NodeName
	sweep(t, f, "kimi-1")
	if f.deletes["kimi-1"] == 0 {
		t.Error("the driver's own agent, running no such attempt, kept its restoring pod")
	}
}

// With the record gone and the attempt's driver gone too, the restoring
// pod has an exit: the sweep deletes it. A pod only claimed is released.
func TestRestoreClaim_ARecordGoneWithItsDriverEndsTheRestoringPod(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	uidDeleteKube(f.kc)
	const tok = "fn/gone-driver@2026-12-12T00:00:00Z#a"
	if err := f.kc.CoreV1().ConfigMaps("nvsnap-system").Delete(context.Background(), criuGroupConfigMapName("k1"), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	setClaim(t, f.kc, "kimi-1", claimRestoring+" "+tok)
	sweepAs(t, otherAgent(f), f, "kimi-1")
	if f.deletes["kimi-1"] == 0 {
		t.Error("a restoring pod of an attempt with no record and no driver was kept")
	}
	setClaim(t, f.kc, "kimi-0", claimChosen+" fn/"+string(f.leader.UID)+"@2026-12-12T00:00:00Z#b")
	sweepAs(t, otherAgent(f), f, "kimi-0")
	if v, ok := trackedPod(t, f.kc, "kimi-0").Annotations[restoreClaimAnnotation]; ok {
		t.Errorf("claim %q: a pod only claimed, with no record, was not released", v)
	}
	if f.deletes["kimi-0"] != 0 {
		t.Error("a pod only claimed was deleted")
	}
}

// P4 (rev4187p). Idle retirement takes a record a restore runs under as in
// use: a complete record last captured eight days ago, with a fresh
// attempt and lease, is kept.
func TestRetireIdleRecords_ARecordARestoreRunsUnderIsInUse(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	ctx := context.Background()
	ok, token, err := f.c.beginAttemptToken(ctx, "k1", f.leader)
	if err != nil || !ok {
		t.Fatalf("beginAttemptToken = %v, %v", ok, err)
	}
	cm, err := f.kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cm.Data["state"] = criuGroupStateComplete
	cm.Data["startedAt"] = time.Now().Add(-8 * 24 * time.Hour).UTC().Format(time.RFC3339)
	cm.CreationTimestamp = metav1.NewTime(time.Now().Add(-9 * 24 * time.Hour))
	if cm, err = f.kc.CoreV1().ConfigMaps("nvsnap-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if cm.Data[leaseKey(token)] == "" {
		t.Fatal("no lease: the case proves nothing")
	}
	f.c.a.retireIdleRecords(ctx, []corev1.ConfigMap{*cm}, time.Now())
	if _, err := f.kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{}); apierrors.IsNotFound(err) {
		t.Error("a record with a live attempt (entry and fresh lease) was retired as idle")
	}
}

// recordLastUse counts a lease renewal and an attempt's start as use, and
// both age: a record whose last attempt and lease are older than
// idleRecordAge is idle again.
func TestRecordLastUse_CountsAttemptsAndLeases(t *testing.T) {
	old := time.Now().Add(-9 * 24 * time.Hour).UTC()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(old)}, Data: map[string]string{
		"startedAt": old.Format(time.RFC3339),
	}}
	if got := recordLastUse(cm); !got.Equal(old.Truncate(time.Second)) && !got.Equal(old) {
		t.Fatalf("lastUse %v, want the creation %v", got, old)
	}
	lease := time.Now().Add(-time.Minute).UTC()
	cm.Data[leaseKey("t")] = lease.Format(time.RFC3339Nano) + "#ab"
	if got := recordLastUse(cm); !got.Equal(lease) {
		t.Errorf("lastUse %v, want the lease renewal %v", got, lease)
	}
	delete(cm.Data, leaseKey("t"))
	start := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	cm.Data[groupAttemptPrefix+"x"] = "fn/u@" + start.Format(time.RFC3339) + "#n;u,v"
	if got := recordLastUse(cm); !got.Equal(start) {
		t.Errorf("lastUse %v, want the attempt's start %v", got, start)
	}
}

// P5 (rev4187p). The ended claim of a marked rank, written with the
// resourceVersion of endGroup's List, meets a conflict (a status write in
// between): it is read again and written, so a delete that then fails
// leaves the rank an exit.
func TestRestoreClaim_TheEndedClaimIsWrittenAgainAfterAConflict(t *testing.T) {
	setDeleteRetry(t, time.Millisecond, 2*time.Millisecond, 10*time.Millisecond)
	var f *publishFixture
	f = newPublishFixture(t, nil, func(n int) {
		if n == 2 {
			f.supersede(t, false)
		}
	})
	f.kc.PrependReactor("delete", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.(k8stesting.DeleteAction).GetName() == "kimi-1" {
			return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
		}
		return false, nil, nil
	})
	conflicts := 0
	f.kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if p := act.(k8stesting.PatchAction); p.GetName() == "kimi-1" && strings.Contains(string(p.GetPatch()), endedTokenTag) && conflicts == 0 {
			conflicts++
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), "kimi-1", errors.New("the object has been modified"))
		}
		return false, nil, nil
	})
	uidDeleteKube(f.kc)
	f.run(t)
	p := trackedPod(t, f.kc, "kimi-1")
	if conflicts == 0 || p.Annotations[webhook.CRIURestoredAnnotation] == "" {
		t.Fatalf("conflicts=%d mark=%q: the case below proves nothing", conflicts, p.Annotations[webhook.CRIURestoredAnnotation])
	}
	if phase, token := podClaim(p); phase != claimRestoring || !strings.Contains(token, endedTokenTag) {
		t.Errorf("claim %q after a conflict on the ended-claim write and a failed delete: the marked restored rank has no exit", p.Annotations[restoreClaimAnnotation])
	}
}

// endedRun runs an attempt superseded after its marks, whose delete of
// kimi-1 fails, with change applied to kimi-1 on the first conflict of its
// ended-claim write. It returns kimi-1 after the run.
func endedRun(t *testing.T, change func(p *corev1.Pod)) *corev1.Pod {
	t.Helper()
	setDeleteRetry(t, time.Millisecond, 2*time.Millisecond, 10*time.Millisecond)
	var f *publishFixture
	f = newPublishFixture(t, nil, func(n int) {
		if n == 2 {
			f.supersede(t, false)
		}
	})
	f.kc.PrependReactor("delete", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.(k8stesting.DeleteAction).GetName() == "kimi-1" {
			return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
		}
		return false, nil, nil
	})
	conflicts := 0
	f.kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if p := act.(k8stesting.PatchAction); p.GetName() == "kimi-1" && strings.Contains(string(p.GetPatch()), endedTokenTag) && conflicts == 0 {
			conflicts++
			cur := trackedPod(t, f.kc, "kimi-1")
			change(cur)
			cur.ResourceVersion += "c"
			if err := f.kc.Tracker().Update(podsGVR, cur, "fn"); err != nil {
				t.Fatal(err)
			}
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), "kimi-1", errors.New("the object has been modified"))
		}
		return false, nil, nil
	})
	uidDeleteKube(f.kc)
	f.run(t)
	if conflicts == 0 {
		t.Fatal("no ended-claim write: the case proves nothing")
	}
	return trackedPod(t, f.kc, "kimi-1")
}

// The ended claim, read again after a conflict, is not written over a
// claim the pod got since (that claim has its own exit), nor on a pod
// being deleted since.
func TestRestoreClaim_TheEndedClaimLeavesAPodChangedSince(t *testing.T) {
	const other = claimChosen + " fn/other@2026-12-12T00:00:00Z#o"
	p := endedRun(t, func(p *corev1.Pod) { p.Annotations[restoreClaimAnnotation] = other })
	if got := p.Annotations[restoreClaimAnnotation]; got != other {
		t.Errorf("claim %q: the ended claim was written over a claim the pod got since", got)
	}
	p = endedRun(t, func(p *corev1.Pod) {
		now := metav1.Now()
		p.DeletionTimestamp = &now
	})
	if _, token := podClaim(p); strings.Contains(token, endedTokenTag) {
		t.Errorf("claim %q written on a pod being deleted since", p.Annotations[restoreClaimAnnotation])
	}
}

// A pod being deleted is never marked restored: markRestoredConfirmed
// reports it not marked, and writes nothing.
func TestMarkRestoredConfirmed_APodBeingDeletedIsNotMarked(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	p := trackedPod(t, f.kc, "kimi-1")
	now := metav1.Now()
	p.DeletionTimestamp = &now
	if err := f.kc.Tracker().Update(podsGVR, p, "fn"); err != nil {
		t.Fatal(err)
	}
	err := f.c.a.markRestoredConfirmed(context.Background(), "fn", "kimi-1", p.UID, time.Now(), logrus.NewEntry(logrus.New()))
	if !errors.Is(err, errRankNotMarked) {
		t.Errorf("err = %v, want errRankNotMarked", err)
	}
	if v := trackedPod(t, f.kc, "kimi-1").Annotations[webhook.CRIURestoredAnnotation]; v != "" {
		t.Errorf("mark %q written on a pod being deleted", v)
	}
}

// A pod whose delete starts between markRestoredConfirmed's read and its
// write is not marked either: the pod as written is being deleted.
func TestMarkRestoredConfirmed_APodDeletedDuringTheMarkIsNotMarked(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	p := trackedPod(t, f.kc, "kimi-1")
	f.kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.(k8stesting.PatchAction).GetName() == "kimi-1" {
			cur := trackedPod(t, f.kc, "kimi-1")
			if cur.DeletionTimestamp == nil {
				now := metav1.Now()
				cur.DeletionTimestamp = &now
				if err := f.kc.Tracker().Update(podsGVR, cur, "fn"); err != nil {
					t.Fatal(err)
				}
			}
		}
		return false, nil, nil
	})
	err := f.c.a.markRestoredConfirmed(context.Background(), "fn", "kimi-1", p.UID, time.Now(), logrus.NewEntry(logrus.New()))
	if trackedPod(t, f.kc, "kimi-1").DeletionTimestamp == nil {
		t.Fatal("the delete never started: the case proves nothing")
	}
	if !errors.Is(err, errRankNotMarked) {
		t.Errorf("err = %v, want errRankNotMarked: a pod being deleted was reported marked", err)
	}
	if c := trackedPod(t, f.kc, "kimi-1"); restoredConditionTrue(c) {
		t.Error("the restored condition was set on a pod being deleted")
	}
}

// slowRecordWrites makes every write of group record k1 land, then answer
// after delay; it returns a snapshot of the times the writes landed.
func slowRecordWrites(t *testing.T, f *publishFixture, delay time.Duration) func() []time.Time {
	t.Helper()
	var mu sync.Mutex
	var landed []time.Time
	cms := corev1.SchemeGroupVersion.WithResource("configmaps")
	f.kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		u := act.(k8stesting.UpdateAction)
		if u.GetObject().(metav1.Object).GetName() != criuGroupConfigMapName("k1") {
			return false, nil, nil
		}
		if err := f.kc.Tracker().Update(cms, u.GetObject(), u.GetNamespace()); err != nil {
			return true, nil, err
		}
		mu.Lock()
		landed = append(landed, time.Now())
		mu.Unlock()
		time.Sleep(delay)
		return true, u.GetObject(), nil
	})
	return func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(landed)
	}
}

// A renewal, and the first lease write, are timed from before the write
// is sent, not from when its answer comes: a reader may have seen the
// value since it landed.
func TestRestoreClaim_ALeaseWriteIsTimedFromBeforeItIsSent(t *testing.T) {
	shortLease(t, 5*time.Millisecond, time.Hour)
	f := newPublishFixture(t, nil, nil)
	landed := slowRecordWrites(t, f, 40*time.Millisecond)
	ok, token, err := f.c.beginAttemptToken(context.Background(), "k1", f.leader)
	if err != nil || !ok || len(landed()) != 1 {
		t.Fatalf("beginAttemptToken = %v, %v; writes %d", ok, err, len(landed()))
	}
	at := func() time.Time {
		o, _ := f.c.leaseRenewed.Load(f.leader.UID)
		return o.(leaseRenewal).at
	}
	if first := landed()[0]; at().After(first) {
		t.Errorf("first lease timed %v after it landed", at().Sub(first))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.c.renewLease(ctx, "k1", f.leader, token, logrus.NewEntry(logrus.New())) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(landed()) < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if w := landed(); len(w) < 2 || at().After(w[len(w)-1]) {
		t.Errorf("renewal timed after the write landed (writes %d)", len(w))
	}
}

// A lapse is final: the attempt's renewal stops without writing, and a
// renewal recorded later does not revive the token.
func TestRestoreClaim_ALapsedLeaseIsNeverRenewedAgain(t *testing.T) {
	shortLease(t, 5*time.Millisecond, time.Second)
	f := newPublishFixture(t, nil, nil)
	ok, token, err := f.c.beginAttemptToken(context.Background(), "k1", f.leader)
	if err != nil || !ok {
		t.Fatalf("beginAttemptToken = %v, %v", ok, err)
	}
	f.c.leaseRenewed.Store(f.leader.UID, leaseRenewal{token: token, at: time.Now().Add(-claimLeaseTTL)})
	before := groupData(t, f.kc)[leaseKey(token)]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f.c.renewLease(ctx, "k1", f.leader, token, logrus.NewEntry(logrus.New()))
	if ctx.Err() != nil {
		t.Fatal("the renewal of a lapsed lease never stopped")
	}
	if got := groupData(t, f.kc)[leaseKey(token)]; got != before {
		t.Errorf("lease %q renewed to %q after it lapsed", before, got)
	}
	f.c.renewed(f.leader.UID, token, time.Now())
	if !f.c.leaseLapsed(f.leader.UID) {
		t.Error("a later renewal revived a lapsed token")
	}
}

// The attempt's end waits for a renewal in flight: no lease is written
// after the attempt drops it, and no renewal is recorded after it. The
// renewal is held at its write until after the restore returned.
func TestRestoreClaim_NoRenewalLandsAfterTheAttemptEnds(t *testing.T) {
	shortLease(t, 2*time.Millisecond, time.Hour)
	f := newPublishFixture(t, nil, nil)
	var hold atomicBool
	entered, release, landed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	cms := corev1.SchemeGroupVersion.WithResource("configmaps")
	f.kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		u := act.(k8stesting.UpdateAction)
		if !hold.get() || u.GetObject().(metav1.Object).GetName() != criuGroupConfigMapName("k1") ||
			!slices.ContainsFunc(mapKeys(u.GetObject().(*corev1.ConfigMap).Data), func(k string) bool { return strings.HasPrefix(k, claimLeasePrefix) }) {
			return false, nil, nil
		}
		first := false
		once.Do(func() { first = true })
		if !first {
			return false, nil, nil
		}
		close(entered)
		<-release
		err := f.kc.Tracker().Update(cms, u.GetObject(), u.GetNamespace())
		close(landed)
		if err != nil {
			return true, nil, err
		}
		return true, u.GetObject(), nil
	})
	var token string
	ran := false
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		ran = true
		token = attemptToken(groupData(t, f.kc)[groupAttemptKey(f.leader)])
		hold.set(true)
		select {
		case <-entered: // a renewal is at its write
		case <-time.After(5 * time.Second):
			t.Error("no renewal reached its write")
		}
		return &GroupRestoreResult{}, nil
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-entered:
		case <-stop: // the test ended without a renewal at its write
			return
		}
		// After the restore returned: its end either waits for this
		// write (joined) or has already dropped the lease.
		time.Sleep(50 * time.Millisecond)
		close(release)
	}()
	t.Cleanup(func() { close(stop); <-stopped })
	f.run(t)
	if !ran {
		t.Fatal("the restore never ran: the case proves nothing")
	}
	select {
	case <-landed:
	case <-time.After(5 * time.Second):
		t.Fatal("the held renewal never landed")
	}
	if v, ok := groupData(t, f.kc)[leaseKey(token)]; ok {
		t.Errorf("lease %q written after the attempt ended", v)
	}
	if _, ok := f.c.leaseRenewed.Load(f.leader.UID); ok {
		t.Error("a renewal recorded after the attempt ended")
	}
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) set(v bool) { b.mu.Lock(); b.v = v; b.mu.Unlock() }
func (b *atomicBool) get() bool  { b.mu.Lock(); defer b.mu.Unlock(); return b.v }

func mapKeys(d map[string]string) []string {
	ks := make([]string, 0, len(d))
	for k := range d {
		ks = append(ks, k)
	}
	return ks
}
