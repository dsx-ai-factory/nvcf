package agent

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// Review probe, kept as a regression test.

// F3 (agent side): one 429 on the record read inside
// nsRestoreEngine.Restore (restoreRefusal -> nsRestoreRefusal) is
// returned as a plain error, which the driver ends cold (coldMine).
func TestProbeOne429OnTheRecordReadFailsTheRestore(t *testing.T) {
	b := newCrossBed(t)
	view, ph, _ := b.collisionBed(t, "10.1.0.6")
	n := &nsCapture{a: b.a, c: b.c, cfg: nscapture.DefaultConfig()}
	name := criuGroupConfigMapName(view.Key)
	throttled := false
	b.kc.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if g, ok := act.(k8stesting.GetAction); ok && g.GetName() == name && !throttled {
			throttled = true
			return true, nil, apierrors.NewTooManyRequests("slow down", 1)
		}
		return false, nil, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := (&nsRestoreEngine{n: n, log: quietEntry()}).Restore(ctx, view, ph)
	var rp *nscapture.ReplacePlaceholders
	if throttled && err != nil && !errors.As(err, &rp) {
		t.Errorf("PROBE F3: one 429 on the record read fails the namespace restore (the driver ends it cold): %v", err)
	}
}

// A placeholder the driver deletes (nsRestoreEngine.Delete) is deleted
// bound to its UID: a pod of the same name that replaced it since is a
// newer pod, never deleted for the older one. The fake API server here
// enforces the delete's UID precondition, as a real one does.
func TestNSRestoreDeleteIsBoundToTheUID(t *testing.T) {
	ctx := context.Background()
	kc := fake.NewSimpleClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn", Name: "ph-0", UID: "uid-newer"}})
	kc.PrependReactor("delete", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		da := act.(k8stesting.DeleteActionImpl)
		cur, err := kc.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), da.Namespace, da.Name)
		if err != nil {
			return false, nil, nil
		}
		if pre := da.DeleteOptions.Preconditions; pre != nil && pre.UID != nil && *pre.UID != cur.(*corev1.Pod).UID {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, da.Name, errors.New("the UID precondition failed"))
		}
		return false, nil, nil
	})
	a := &Agent{kubeClient: kc, log: logrus.New()}
	e := &nsRestoreEngine{n: &nsCapture{a: a}, log: quietEntry()}
	older := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn", Name: "ph-0", UID: "uid-older"}}
	if err := e.Delete(ctx, older); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if left := remainingPods(t, kc); len(left) != 1 {
		t.Fatalf("pods left %v: the older placeholder's delete removed the newer pod of its name", left)
	}
}

// Complete writes nothing, registration or mark, once the session is no
// longer its attempt's: each write is preceded by owns.
func TestNSRestoreCompleteWritesNothingOnceItLostTheSession(t *testing.T) {
	ctx := context.Background()
	pod := gatedPlaceholder("p", false)
	pod.Namespace = "fn"
	kc := fake.NewSimpleClientset(pod)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	e := &nsRestoreEngine{n: &nsCapture{a: a}, log: quietEntry(), later: []pendingRegistration{{}}}
	err := e.Complete(ctx, nscapture.Record{}, []*corev1.Pod{pod}, func(context.Context) (bool, error) { return false, nil })
	if !errors.Is(err, errLostSession) {
		t.Fatalf("complete: %v", err)
	}
	for _, act := range kc.Actions() {
		if act.GetVerb() != "get" && act.GetVerb() != "list" {
			t.Fatalf("a write after the session was lost: %s %s", act.GetVerb(), act.GetResource().Resource)
		}
	}
}

// An error of a restore that ran is never taken for one the driver tries
// again, whatever API error it holds.
func TestRestoreRanIsNotTransient(t *testing.T) {
	inner := fmt.Errorf("member 0: %w", apierrors.NewTooManyRequests("slow down", 1))
	if !nscapture.TransientAPIError(inner) {
		t.Fatal("fixture: the inner error must read as transient")
	}
	if nscapture.TransientAPIError(&restoreRan{msg: inner.Error()}) {
		t.Fatal("a restore that ran reads as one that may be tried again")
	}
}
