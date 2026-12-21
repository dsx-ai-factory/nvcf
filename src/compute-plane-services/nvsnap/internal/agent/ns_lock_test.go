// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

func lockTimes(t *testing.T, dur, renew, lostAfter time.Duration) {
	t.Helper()
	d, r, l := nsLockDuration, nsLockRenewEvery, nsLockLostAfter
	nsLockDuration, nsLockRenewEvery, nsLockLostAfter = dur, renew, lostAfter
	t.Cleanup(func() { nsLockDuration, nsLockRenewEvery, nsLockLostAfter = d, r, l })
}

func lockAgent(t *testing.T, kc *fake.Clientset, node string) *nsEngine {
	t.Helper()
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{CheckpointDir: t.TempDir(), NodeName: node}}
	n := a.namespaceCapture()
	if n == nil {
		t.Fatal("no namespace capture")
	}
	return &nsEngine{n: n, log: quietEntry()}
}

// unlockAtCleanup ends e's lock of ns at the test's end, so no renewer
// outlives the test (it runs before lockTimes restores the timings).
func unlockAtCleanup(t *testing.T, e *nsEngine, ns, owner string) {
	t.Cleanup(func() { e.UnlockNamespace(context.Background(), ns, owner) })
}

func lockHolder(t *testing.T, kc *fake.Clientset, ns string) string {
	t.Helper()
	l, err := kc.CoordinationV1().Leases("nvsnap-system").Get(context.Background(), nsLockName(ns), metav1.GetOptions{})
	if err != nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

// One attempt at a time holds a namespace's lock, whichever agent: a
// second waits, naming the holder, while the first renews it; the
// holder's unlock deletes it, and the next takes it at once.
func TestNamespaceLockIsExclusive(t *testing.T) {
	lockTimes(t, 300*time.Millisecond, 20*time.Millisecond, 150*time.Millisecond)
	ctx := t.Context()
	kc := fake.NewSimpleClientset()
	a, b := lockAgent(t, kc, "node-a"), lockAgent(t, kc, "node-b")
	lost, holder, err := a.LockNamespace(ctx, "sr-a", "1")
	if err != nil || lost == nil || holder != "" {
		t.Fatalf("first: lost=%v holder=%q err=%v", lost, holder, err)
	}
	unlockAtCleanup(t, a, "sr-a", "1")
	for i := 0; i < 5; i++ { // past the Lease's duration: the holder renews it
		time.Sleep(100 * time.Millisecond)
		if l, h, err := b.LockNamespace(ctx, "sr-a", "2"); err != nil || l != nil || h != lockHolder(t, kc, "sr-a") {
			t.Fatalf("second while the first renews: lost=%v holder=%q err=%v", l, h, err)
		}
	}
	select {
	case <-lost.Lost():
		t.Fatal("the holder lost a lock it renews")
	default:
	}
	a.UnlockNamespace(ctx, "sr-a", "1")
	if h := lockHolder(t, kc, "sr-a"); h != "" {
		t.Fatalf("unlock left the lock held by %q", h)
	}
	unlockAtCleanup(t, b, "sr-a", "2")
	if l, _, err := b.LockNamespace(ctx, "sr-a", "2"); err != nil || l == nil {
		t.Fatalf("after unlock: lost=%v err=%v", l, err)
	}
	b.UnlockNamespace(ctx, "sr-a", "2")
}

// A lock whose holder stopped renewing it (its agent died) is taken over,
// but only once this agent has seen its renew time stand still for the
// Lease's duration; the holder of a lock taken over finds it lost.
func TestNamespaceLockTakenOverOnlyOnceExpired(t *testing.T) {
	lockTimes(t, 200*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond)
	ctx := t.Context()
	kc := fake.NewSimpleClientset()
	a, b := lockAgent(t, kc, "node-a"), lockAgent(t, kc, "node-b")
	lost, _, err := a.LockNamespace(ctx, "sr-a", "1")
	if err != nil || lost == nil {
		t.Fatal(lost, err)
	}
	close(a.lock.stop) // the agent dies: no more renewals, no unlock
	<-a.lock.done
	a.lock = nil
	start := time.Now()
	var took nscapture.NamespaceLock
	for took == nil && time.Since(start) < 2*time.Second {
		if took, _, err = b.LockNamespace(ctx, "sr-a", "2"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	unlockAtCleanup(t, b, "sr-a", "2")
	if took == nil {
		t.Fatal("an expired lock was never taken over")
	}
	if waited := time.Since(start); waited < nsLockDuration {
		t.Fatalf("taken over after %s, before the Lease's duration (%s)", waited, nsLockDuration)
	}
	b.UnlockNamespace(ctx, "sr-a", "2")

	// A holder whose lock another took over finds it lost at its next
	// renewal.
	c := lockAgent(t, kc, "node-c")
	lost, _, err = c.LockNamespace(ctx, "sr-b", "3")
	if err != nil || lost == nil {
		t.Fatal(lost, err)
	}
	unlockAtCleanup(t, c, "sr-b", "3")
	l, err := kc.CoordinationV1().Leases("nvsnap-system").Get(ctx, nsLockName("sr-b"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	other := "node-d/x/4"
	l.Spec.HolderIdentity = &other
	if _, err := kc.CoordinationV1().Leases("nvsnap-system").Update(ctx, l, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("the holder never found its lock taken over")
	}
	c.UnlockNamespace(ctx, "sr-b", "3")
	if h := lockHolder(t, kc, "sr-b"); h != other {
		t.Fatalf("an unlock deleted another's lock (holder now %q)", h)
	}
}

// A lock left to expire (a write made under it may still be in flight)
// stays in place unrenewed: it is not deleted, and another agent takes it
// only once it has seen it stand still for the Lease's duration, the same
// wait as for a holder that died, by when the write was applied or
// dropped.
func TestLeftNamespaceLockIsTakenOverOnlyOnceExpired(t *testing.T) {
	lockTimes(t, 300*time.Millisecond, 20*time.Millisecond, 150*time.Millisecond)
	ctx := t.Context()
	kc := fake.NewSimpleClientset()
	a, b := lockAgent(t, kc, "node-a"), lockAgent(t, kc, "node-b")
	if l, _, err := a.LockNamespace(ctx, "sr-a", "1"); err != nil || l == nil {
		t.Fatal(l, err)
	}
	time.Sleep(60 * time.Millisecond) // a renewal or two
	held := lockHolder(t, kc, "sr-a")
	a.LeaveNamespace("sr-a", "1")
	if a.lock != nil {
		t.Fatal("the engine still keeps the lock it left")
	}
	before, err := kc.CoordinationV1().Leases("nvsnap-system").Get(ctx, nsLockName("sr-a"), metav1.GetOptions{})
	if err != nil || before.Spec.HolderIdentity == nil || *before.Spec.HolderIdentity != held {
		t.Fatalf("leaving must keep the Lease, held by its holder: %v %v", before, err)
	}
	start := time.Now()
	var took nscapture.NamespaceLock
	for took == nil && time.Since(start) < 3*time.Second {
		if took, _, err = b.LockNamespace(ctx, "sr-a", "2"); err != nil {
			t.Fatal(err)
		}
		if took == nil {
			l, err := kc.CoordinationV1().Leases("nvsnap-system").Get(ctx, nsLockName("sr-a"), metav1.GetOptions{})
			if err != nil || !l.Spec.RenewTime.Equal(before.Spec.RenewTime) {
				t.Fatalf("a left lock was renewed or deleted: %v %v", l, err)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	unlockAtCleanup(t, b, "sr-a", "2")
	if took == nil {
		t.Fatal("a left lock was never taken over")
	}
	if waited := time.Since(start); waited < nsLockDuration {
		t.Fatalf("a left lock was taken over after %s, before the Lease's duration (%s)", waited, nsLockDuration)
	}
	b.UnlockNamespace(ctx, "sr-a", "2")
}

// A held lock is valid for nsLockLostAfter past its last renewal, and
// each renewal moves that on; a holder that cannot renew it (the Lease
// deleted, the API server unreachable) sees its validity run out, and
// counts it lost.
func TestNamespaceLockLostWhenItCannotBeRenewed(t *testing.T) {
	lockTimes(t, 300*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond)
	ctx := t.Context()
	kc := fake.NewSimpleClientset()
	a := lockAgent(t, kc, "node-a")
	lost, _, err := a.LockNamespace(ctx, "sr-a", "1")
	if err != nil || lost == nil {
		t.Fatal(lost, err)
	}
	unlockAtCleanup(t, a, "sr-a", "1")
	first := lost.ValidUntil()
	if until := time.Until(first); until <= 0 || until > nsLockLostAfter {
		t.Fatalf("valid for %s after taking it; want within (0, %s]", until, nsLockLostAfter)
	}
	time.Sleep(5 * nsLockRenewEvery)
	renewed := lost.ValidUntil()
	if !renewed.After(first) {
		t.Fatalf("renewals did not move the validity on (%v, then %v)", first, renewed)
	}
	if err := kc.CoordinationV1().Leases("nvsnap-system").Delete(ctx, nsLockName("sr-a"), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("a lock that cannot be renewed was never counted lost")
	}
	if v := lost.ValidUntil(); v.After(renewed.Add(2 * nsLockRenewEvery)) {
		t.Fatalf("a lock that was not renewed had its validity moved on to %v", v)
	}
	a.UnlockNamespace(ctx, "sr-a", "1")
}

// A renewal that only gets through after the lock ran out (the API server
// stalled past nsLockLostAfter) counts the lock lost: writes in the gap
// were already refused, and the lock must not turn valid again.
func TestNamespaceLockThatRanOutStaysLost(t *testing.T) {
	lockTimes(t, 300*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond)
	ctx := t.Context()
	kc := fake.NewSimpleClientset()
	var gets atomic.Int32
	kc.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if gets.Add(1) == 3 {
			time.Sleep(3 * nsLockLostAfter / 2) // the stall
		}
		return false, nil, nil
	})
	a := lockAgent(t, kc, "node-a")
	lk, _, err := a.LockNamespace(ctx, "sr-a", "1")
	if err != nil || lk == nil {
		t.Fatal(lk, err)
	}
	defer a.UnlockNamespace(ctx, "sr-a", "1")
	select {
	case <-lk.Lost():
	case <-time.After(2 * time.Second):
		t.Fatalf("the lock ran out (valid until %v) and was renewed after: never counted lost", lk.ValidUntil())
	}
	if time.Now().Before(lk.ValidUntil()) {
		t.Fatalf("a lock that ran out is valid again until %v", lk.ValidUntil())
	}
}

// The sweep deletes a lock only once this agent has seen it unchanged for
// nsLockStaleAfter on its own clock: a lock still renewed stays whatever
// its renew time reads (the holder's clock may lag this one's by more than
// nsLockStaleAfter), a lock seen for the first time stays, and so does
// any other Lease.
func TestSweepDeletesOnlyLocksSeenUnchangedForTheirStaleTime(t *testing.T) {
	ctx := t.Context()
	was, every := nsLockStaleAfter, nsLockSweepEvery
	nsLockStaleAfter, nsLockSweepEvery = 100*time.Millisecond, 0
	t.Cleanup(func() { nsLockStaleAfter, nsLockSweepEvery = was, every })
	// Every renew time is far in the past on this agent's clock: a
	// holder whose clock lags reads so, though it renews.
	old := metav1.NewMicroTime(time.Now().Add(-time.Hour))
	lease := func(name, component string) *coordv1.Lease {
		h := "x"
		return &coordv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "nvsnap-system", Labels: map[string]string{"app.kubernetes.io/component": component}},
			Spec: coordv1.LeaseSpec{HolderIdentity: &h, RenewTime: &old}}
	}
	kc := fake.NewSimpleClientset(lease(nsLockName("gone"), nsLockComponent), lease(nsLockName("live"), nsLockComponent),
		lease("nvsnap-model-dl-k", modelCacheComponent))
	e := lockAgent(t, kc, "node-a")
	leases := kc.CoordinationV1().Leases("nvsnap-system")
	have := func() map[string]bool {
		got := map[string]bool{}
		list, _ := leases.List(ctx, metav1.ListOptions{})
		for _, l := range list.Items {
			got[l.Name] = true
		}
		return got
	}
	e.n.sweepLocks(ctx)
	if got := have(); !got[nsLockName("gone")] || !got[nsLockName("live")] {
		t.Fatalf("first sight deleted a lock: %v", got)
	}
	time.Sleep(150 * time.Millisecond)
	// "live" is renewed (its renew time still reads old to this clock).
	l, err := leases.Get(ctx, nsLockName("live"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	l.Annotations = map[string]string{"renewed": "1"}
	l.ResourceVersion = "2" // the API server's on a renewal (the fake keeps it)
	if _, err := leases.Update(ctx, l, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	e.n.sweepLocks(ctx)
	if got := have(); got[nsLockName("gone")] || !got[nsLockName("live")] || !got["nvsnap-model-dl-k"] {
		t.Fatalf("after the stale time: %v; want gone deleted, live and the other Lease kept", got)
	}
}

// A release the holder sent before its lock ran out cannot land after
// another agent took the lock over: the takeover waits longer than the
// holder's validity plus the longest the API server serves a request.
func TestNamespaceLockTakeoverOutlastsTheHoldersLastWrite(t *testing.T) {
	if nsLockDuration <= nsLockLostAfter+apiserverRequestTimeout {
		t.Fatalf("takeover after %s; a write sent up to %s after the last renewal can be served for %s more", nsLockDuration, nsLockLostAfter, apiserverRequestTimeout)
	}
}

// A peer whose record key differs from the capturing leader's (the last
// GPU agent that reported the driver major is terminating, so the peer
// keys the namespace with driver 0) misses the leader's live claim; the
// namespace lock, keyed by the namespace alone, still keeps it from
// clearing the hold of the worker the leader captures.
func TestPeerWithAnotherRecordKeyLeavesTheLockHoldersHold(t *testing.T) {
	ctx := t.Context()
	ctrl := true
	const ns = "sr-a"
	gpu := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "engine", UID: "engine",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "engine", UID: "engine-rs", Controller: &ctrl}}},
		Spec: corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "main", Image: "example/engine", Command: []string{"serve"},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	edge := gpu.DeepCopy()
	edge.Name, edge.UID, edge.Spec.NodeName = "frontend", "frontend", "cpu"
	edge.OwnerReferences[0].Name, edge.OwnerReferences[0].UID = "frontend", "frontend-rs"
	edge.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
	edge.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: capturehold.Condition}}
	edge.Annotations = map[string]string{nscapture.FingerprintAnnotation: nscapture.Fingerprint(&edge.Spec, ns)}
	gpu.Spec.Containers = append(gpu.Spec.Containers, corev1.Container{Name: "utils", Image: "worker", Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i"}}})
	gpu.Annotations = map[string]string{nscapture.FingerprintAnnotation: nscapture.Fingerprint(&gpu.Spec, ns),
		nscapture.HoldAnnotation: nscapture.FormatHold(time.Now().Add(nscapture.HoldLease))}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"placement": "yes"}},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}
	cpu := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu", Labels: map[string]string{"placement": "yes"}}}
	fn := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, UID: "ns-uid", Labels: map[string]string{"function-version-id": "version"}}}
	kc := fake.NewSimpleClientset(gpu, edge, node, cpu, fn)
	local := func(name string) *Agent {
		a := &Agent{kubeClient: kc, log: quietLog(), config: Config{CheckpointDir: t.TempDir(), NodeName: name}}
		a.config.Webhook.AgentPlacement = `{"nodeSelector":{"placement":"yes"}}`
		return a
	}
	leader := local("n1")
	leader.ownDriver.Store(610)
	agentOn := func(name, stamp string) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: leader.criuFailedNamespace(), Name: "agent-" + name,
			Labels: map[string]string{"app": "nvsnap-agent"}, Annotations: map[string]string{DriverMajorAnnotation: stamp}},
			Spec: corev1.PodSpec{NodeName: name}, Status: corev1.PodStatus{Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
		if _, err := kc.CoreV1().Pods(p.Namespace).Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		return p
	}
	leaderPod := agentOn("n1", "610")
	agentOn("cpu", DriverNoGPU)
	n := leader.namespaceCapture()
	first := &nsEngine{n: n, log: quietEntry()}
	plan, err := n.cfg.Plan(ns, fn.Labels, []corev1.Pod{*gpu, *edge}, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := nscapture.RecordKey(plan.Scope, leader.keyDriver(ctx))
	// The leader's attempt: the lock first, then the mark and the claim.
	if lost, h, err := first.LockNamespace(ctx, ns, "leader"); err != nil || lost == nil {
		t.Fatalf("leader lock: holder %q err %v", h, err)
	}
	defer first.UnlockNamespace(context.Background(), ns, "leader")
	if serving, err := first.MarkCapturing(ctx, plan.Edge); err != nil || serving != "" {
		t.Fatalf("mark: %v %s", err, serving)
	}
	if ok, _, err := first.ClaimRecord(ctx, key, plan); !ok || err != nil {
		t.Fatalf("claim: %v %v", ok, err)
	}
	// The leader's agent now terminates (its GPU node lost the
	// DaemonSet's label): the only 610 report goes.
	node.Labels = nil
	if _, err := kc.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	leaderPod.DeletionTimestamp, leaderPod.Finalizers = &now, []string{"pending"}
	if _, err := kc.CoreV1().Pods(leaderPod.Namespace).Update(ctx, leaderPod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	peer := local("cpu")
	if pk := nscapture.RecordKey(plan.Scope, peer.keyDriver(ctx)); pk == key {
		t.Fatalf("fixture: the peer must key the namespace differently (both %s)", key)
	}
	peer.namespaceCapture().attempt(ctx, ns)
	if _, held := holdOf(t, kc, gpu.Name); !held {
		t.Fatal("the peer released the worker the lock holder captures")
	}
}
