package nscapture

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"
)

// Review probes, kept as regression tests.

// F2 (stale success writes marks after it lost the namespace).
// The attempt's session is ended cold (past its bound) by another driver
// while its Engine.Restore still runs; the restore then marks its pods
// restored (agent markRestored has no session check, only a UID bind).
// Nothing then disposes of those pods: the stale driver returns
// "restored" without touching them, and every later driver's
// deletePlaceholders skips Restored pods. The namespace is cold by
// decision, with restored pods serving in it.
func TestProbeStaleSuccessLeavesRestoredPodsInAColdSession(t *testing.T) {
	const ns = "sr-new"
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	eng.done = map[string]bool{}
	eng.onRestore = func() {
		if ok, err := b.s.FlipCold(context.Background(), ns, "the restore started 71m ago, past its bound 1h10m0s: its driver stopped"); err != nil || !ok {
			t.Fatalf("flip: %v %v", ok, err)
		}
		for _, p := range *pods { // markRestored of the stale attempt lands
			eng.done[p.Name] = true
		}
	}
	out, detail, err := d.Drive(context.Background(), ns, b.rec)
	t.Logf("stale driver: %s %q %v", out, detail, err)
	od := &RestoreDriver{Sessions: b.s, Engine: eng, Poll: time.Millisecond, Pods: d.Pods}
	out2, detail2, err2 := od.Drive(context.Background(), ns, b.rec)
	t.Logf("next driver: %s %q %v", out2, detail2, err2)
	s, _ := b.s.Get(context.Background(), ns)
	_, deletes := eng.counts()
	if s.State == SessionCold && deletes == 0 {
		t.Errorf("PROBE F2: session %s, %d placeholders restored and left serving, %d deleted", s.State, len(*pods), deletes)
	}
}

// F3 (driver side): any error from Engine.Restore that is not a
// ReplacePlaceholders ends the session cold for good, a throttled read
// included (the agent's Engine.Restore returns its pre-restore API read
// errors as is: restoreRefusal, the Services list, registrations).
func TestProbeOne429InEngineRestoreEndsTheSessionCold(t *testing.T) {
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, "sr-new", pods)
	eng.errs = []error{apierrors.NewTooManyRequests("slow down", 1)}
	out, detail, err := d.Drive(context.Background(), "sr-new", b.rec)
	restores, deletes := eng.counts()
	if out == OutcomeCold {
		t.Errorf("PROBE F3: one 429 inside the restore: %s %q %v; %d restores, %d placeholders deleted", out, detail, err, restores, deletes)
	}
}

// A session reset since admission claimed a slot in it is not ended cold
// by that admission (FlipColdIn): the newer session decides for itself.
func TestFlipColdInEndsOnlyTheSessionItNames(t *testing.T) {
	const ns = "sr-new"
	ctx := context.Background()
	b, _, _, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	older := (*pods)[0].Annotations[SessionIDAnnotation]
	if older == "" {
		t.Fatal("fixture: the placeholder has no session id")
	}
	if err := b.s.Reset(ctx, ns, b.rec.Key, "claim-newer"); err != nil {
		t.Fatal(err)
	}
	if flipped, err := b.s.FlipColdIn(ctx, ns, older, "a placeholder could not be prepared"); err != nil || flipped {
		t.Fatalf("flipped %v %v: an older session's admission ended the newer one", flipped, err)
	}
	cur, _ := b.s.Get(ctx, ns)
	if cur.State != SessionPending {
		t.Fatalf("newer session %s", cur.State)
	}
	if flipped, err := b.s.FlipColdIn(ctx, ns, SessionID(cur), "a placeholder could not be prepared"); err != nil || !flipped {
		t.Fatalf("flipped %v %v: its own admission must end it", flipped, err)
	}
}

// A decision taken on a view of one session (FlipColdSeen) never ends a
// session reset since, in the same state.
func TestFlipColdSeenEndsOnlyTheSessionItSaw(t *testing.T) {
	const ns = "sr-new"
	ctx := context.Background()
	b, _, _, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	seen := seenSession(t, b, ns)
	if err := b.s.Reset(ctx, ns, b.rec.Key, "claim-newer"); err != nil {
		t.Fatal(err)
	}
	if flipped, err := b.s.FlipColdSeen(ctx, ns, seen, "decided on the older session", false); err != nil || flipped {
		t.Fatalf("flipped %v %v", flipped, err)
	}
	if cur, _ := b.s.Get(ctx, ns); cur.State != SessionPending || cur.Claim != "claim-newer" {
		t.Fatalf("newer session %s %q", cur.State, cur.Claim)
	}
}

// Placeholders an earlier session of the record admitted, still live,
// hold no slot of the current one: admission gives the current session's
// pods every slot, and its driver restores into those only.
func TestAnEarlierSessionsPlaceholdersHoldNothing(t *testing.T) {
	const ns = "sr-new"
	ctx := context.Background()
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	var earlier []corev1.Pod
	for _, p := range *pods {
		q := *p.DeepCopy()
		q.Name, q.UID = "earlier-"+q.Name, types.UID("earlier-"+string(q.UID))
		earlier = append(earlier, q)
	}
	if err := b.s.Reset(ctx, ns, b.rec.Key, "claim-newer"); err != nil {
		t.Fatal(err)
	}
	*pods = earlier
	admitAll(t, b, ns, pods) // fails here when earlier pods hold the slots
	out, detail, err := d.Drive(ctx, ns, b.rec)
	if err != nil || out != OutcomeRestored || len(eng.restored) != 1 {
		t.Fatalf("%s %q %v; restores %v", out, detail, err, eng.restored)
	}
	for _, name := range eng.restored[0] {
		if strings.HasPrefix(name, "earlier-") {
			t.Fatalf("restored into an earlier session's placeholder: %v", eng.restored[0])
		}
	}
}

// A restore that ran but whose pods cannot be made to serve (Complete
// fails) ends the session cold and deletes its pods, restored ones too.
func TestDriveCompleteFailureEndsColdAndDeletesItsPods(t *testing.T) {
	const ns = "sr-new"
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	eng.done = map[string]bool{(*pods)[0].Name: true} // one mark landed
	eng.completeErr = errors.New("mark pod restored: forbidden")
	out, detail, err := d.Drive(context.Background(), ns, b.rec)
	_, deletes := eng.counts()
	s, _ := b.s.Get(context.Background(), ns)
	if err != nil || out != OutcomeCold || s.State != SessionCold || deletes != len(*pods) || eng.recorded != 0 {
		t.Fatalf("%s %q %v; session %s, %d of %d deleted, recorded %d", out, detail, err, s.State, deletes, len(*pods), eng.recorded)
	}
}

func TestTransientAPIError(t *testing.T) {
	gr := schema.GroupResource{Resource: "configmaps"}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{apierrors.NewTooManyRequests("slow down", 1), true},
		{apierrors.NewServiceUnavailable("etcd"), true},
		{apierrors.NewInternalError(errors.New("boom")), true},
		{apierrors.NewServerTimeout(gr, "get", 1), true},
		{apierrors.NewTimeoutError("slow", 1), true},
		{fmt.Errorf("the record: %w", apierrors.NewTooManyRequests("slow down", 1)), true},
		{fmt.Errorf("read: %w", syscall.ECONNRESET), true},
		{apierrors.NewNotFound(gr, "x"), false},
		{apierrors.NewForbidden(gr, "x", errors.New("no")), false},
		{apierrors.NewConflict(gr, "x", errors.New("no")), false},
		{context.DeadlineExceeded, false},
		{context.Canceled, false},
		{errors.New("the restore failed"), false},
		{nil, false},
	} {
		if got := TransientAPIError(tc.err); got != tc.want {
			t.Errorf("TransientAPIError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// A Complete that fails deletes the attempt's pods, restored ones too,
// even when the session cannot then be marked cold: no restored pod is
// left beside cold replacements.
func TestDriveCompleteFailureDeletesItsPodsWhenTheSessionWriteFails(t *testing.T) {
	const ns = "sr-new"
	b, d, eng, pods := driverBed(t)
	admitAll(t, b, ns, pods)
	eng.done = map[string]bool{(*pods)[0].Name: true}
	eng.completeErr = errors.New("mark pod restored: forbidden")
	failing := false
	b.kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		cm, _ := act.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if cm != nil && cm.Data["state"] == SessionRestored {
			failing = true // restored: the next state write fails
			return false, nil, nil
		}
		if failing && cm != nil && cm.Data["state"] == SessionCold {
			return true, nil, apierrors.NewServiceUnavailable("etcd")
		}
		return false, nil, nil
	})
	out, detail, _ := d.Drive(context.Background(), ns, b.rec)
	if _, deletes := eng.counts(); deletes != len(*pods) {
		t.Fatalf("%s %q; %d of %d deleted: a restored pod is left when the session write fails", out, detail, deletes, len(*pods))
	}
}
