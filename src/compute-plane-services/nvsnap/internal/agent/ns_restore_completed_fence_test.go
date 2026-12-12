package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A Complete whose registration write keeps failing never removes
// registrations itself: they may be another driver's, of a completed,
// serving session. Undoing a Complete is the rollback's: the session ends
// cold first (EndRestored refuses a completed one), then its pods, and
// with them the registrations they own, are deleted. Review R5-1: removed
// the serving registrations on fe2f28269.
func TestNSRestoreAFailedCompleteNeverRemovesRegistrations(t *testing.T) {
	old := registrationRetry
	registrationRetry.total, registrationRetry.first, registrationRetry.most = 300*time.Millisecond, 10*time.Millisecond, 20*time.Millisecond
	defer func() { registrationRetry = old }()
	b := newCrossBed(t)
	view, ph, _ := b.collisionBed(t, "10.1.0.6")
	n := &nsCapture{a: b.a, c: b.c, cfg: nscapture.DefaultConfig()}
	ctx := context.Background()
	yes := func(context.Context) (bool, error) { return true, nil }
	if err := (&nsRestoreEngine{n: n, log: quietEntry()}).Complete(ctx, view, ph, time.Time{}, yes); err != nil {
		t.Fatalf("first Complete: %v", err)
	}
	api := b.a.dynClient.Resource(dynamoWorkerMetadata).Namespace("a")
	l, _ := api.List(ctx, metav1.ListOptions{})
	before := len(l.Items)
	b.a.dynClient.(*dynamicfake.FakeDynamicClient).PrependReactor("update", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewTooManyRequests("slow down", 1)
	})
	err := (&nsRestoreEngine{n: n, log: quietEntry()}).Complete(ctx, view, ph, time.Time{}, yes)
	l, _ = api.List(ctx, metav1.ListOptions{})
	if before == 0 || len(l.Items) != before || err == nil {
		t.Fatalf("registrations %d before, %d after a second Complete whose writes failed (err %v)", before, len(l.Items), err)
	}
}

// A Complete whose engine did not run the restore marks the pods with
// the session's restored time, not now: a container restart since the
// session became restored is then seen as one after the restore.
func TestNSRestoreCompleteMarksWithTheSessionsRestoredTime(t *testing.T) {
	ctx := context.Background()
	p0 := gatedPlaceholder("p0", false)
	p0.Namespace = "fn"
	p0.Annotations[nscapture.SlotAnnotation] = "0"
	kc := k8sfake.NewSimpleClientset(p0)
	e := &nsRestoreEngine{n: &nsCapture{a: &Agent{kubeClient: kc, log: logrus.New()}}, log: quietEntry()}
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := e.Complete(ctx, nscapture.Record{Slots: make([]nscapture.Slot, 1)}, []*corev1.Pod{p0}, at, func(context.Context) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	got, _ := kc.CoreV1().Pods("fn").Get(ctx, "p0", metav1.GetOptions{})
	if v := got.Annotations[webhook.CRIURestoredAnnotation]; v != at.Format(time.RFC3339) {
		t.Fatalf("mark %q, want the session's restored time %s", v, at.Format(time.RFC3339))
	}
}

// Complete checks the session before its first registration write: lost
// by then, no registration is written (writeRestoredRegistrationsWhile
// gets Complete's own check).
func TestNSRestoreCompleteChecksTheSessionBeforeTheRegistrations(t *testing.T) {
	b := newCrossBed(t)
	view, ph, _ := b.collisionBed(t, "10.1.0.6")
	n := &nsCapture{a: b.a, c: b.c, cfg: nscapture.DefaultConfig()}
	ctx := context.Background()
	reads := 0
	// The first read, at the start, and the second, before the batch,
	// say yes; the one before the first registration says no.
	err := (&nsRestoreEngine{n: n, log: quietEntry()}).Complete(ctx, view, ph, time.Time{}, func(context.Context) (bool, error) {
		reads++
		return reads <= 2, nil
	})
	l, _ := b.a.dynClient.Resource(dynamoWorkerMetadata).Namespace("a").List(ctx, metav1.ListOptions{})
	if !errors.Is(err, errLostSession) || len(l.Items) != 0 {
		t.Fatalf("err %v (reads %d); %d registrations written after the session was lost", err, reads, len(l.Items))
	}
}

// A restore session no placeholder drives any more (no record names it,
// no pod is left to run a driver) ends cold past its bound at the agents'
// periodic sweep; one within its bound is left alone. Review R5 P3-b.
func TestSweepEndsStrandedRestoreSessions(t *testing.T) {
	b := newAbandonBed(t, "GB300-stranded-session")
	ctx := context.Background()
	now := time.Now()
	b.n.sessions.Now = func() time.Time { return now.Add(-2 * time.Hour) }
	if err := b.n.sessions.Reset(ctx, "sr-stranded", "no-record", bedClaim); err != nil {
		t.Fatal(err)
	}
	b.n.sessions.Now = nil
	if err := b.n.sessions.Reset(ctx, "sr-fresh", "no-record-2", bedClaim); err != nil {
		t.Fatal(err)
	}
	b.c.resolveAbandonedVerifies(ctx, now)
	if s, err := b.n.sessions.Get(ctx, "sr-stranded"); err != nil || s.State != nscapture.SessionCold {
		t.Fatalf("a stranded session past its bound was not ended: %+v %v", s, err)
	}
	if s, err := b.n.sessions.Get(ctx, "sr-fresh"); err != nil || s.State != nscapture.SessionPending {
		t.Fatalf("a session within its bound was ended: %+v %v", s, err)
	}
}
