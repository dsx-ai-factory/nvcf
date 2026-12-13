// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// homedOnItsAttemptRecord sets up attempt token of leader homed on its
// attempt record (beginAttemptToken), with a group record holding the
// counters a committed restore clears.
func homedOnItsAttemptRecord(t *testing.T) (*criuAutoRestorer, *k8sfake.Clientset, *corev1.Pod, string, string) {
	t.Helper()
	c, kc, leader := groupFixture(t)
	setRecord(t, kc, map[string]string{"stalls": "2", "replacements": "1", groupNodeRefusalsKey: "3"})
	token := newAttemptHead(leader)
	home := attemptRecordName("k1")
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: home, Namespace: "nvsnap-system"},
		Data:       map[string]string{groupAttemptKey(leader): token},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.begun.Store(token, attemptBegun{home: home})
	return c, kc, leader, token, home
}

// rev4187 review F1. An attempt homed on its attempt record commits on
// that record alone. A commit refused there (a takeover just before its
// compare-and-swap) leaves the group record exactly as it was: no
// restored pods, no history, the counters that stop a failing restore
// untouched. Nothing of the group record is written before the commit.
func TestRestorePublish_AFailedCommitLeavesTheGroupRecordAlone(t *testing.T) {
	c, kc, leader, token, home := homedOnItsAttemptRecord(t)
	before := recordData(kc, criuGroupConfigMapName("k1"))
	// Reactors run last-prepended first: this check runs after the hook
	// below, so the update the hook raced conflicts.
	apiPreconditions(kc)
	var once sync.Once
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).Name != home {
			return false, nil, nil
		}
		once.Do(func() {
			// Another leader of the instance takes it over on the home
			// record just before this compare-and-swap.
			o, _ := kc.Tracker().Get(gvr, "nvsnap-system", home)
			x := o.(*corev1.ConfigMap).DeepCopy()
			x.Data[groupAttemptKey(leader)] = "fn/uid-newer@" + time.Now().UTC().Format(time.RFC3339) + "#9"
			x.ResourceVersion = "takeover"
			_ = kc.Tracker().Update(gvr, x, "nvsnap-system")
		})
		return false, nil, nil
	})
	apiPreconditions(kc) // ahead of the hook: the first try's own check passes
	err := c.commitGroupRestore(context.Background(), "k1", leader, token, "c0", "uid-r0/engine,uid-r1/engine", leader.UID, time.Second, time.Now())
	if !errors.Is(err, errAttemptSuperseded) {
		t.Fatalf("commit = %v, want superseded", err)
	}
	if d := recordChanged(before, recordData(kc, criuGroupConfigMapName("k1"))); len(d) != 0 {
		t.Errorf("an uncommitted restore changed the group record: %v", d)
	}
}

// After a commit on the attempt record, the group record names the pods
// and records the history, as bookkeeping. A takeover seen there then
// does not undo the committed restore: it is logged, and the group
// record is left to the newer attempt.
func TestRestorePublish_TheGroupRecordIsBookkeepingAfterACommitOnTheAttemptRecord(t *testing.T) {
	ctx := context.Background()
	t.Run("written", func(t *testing.T) {
		c, kc, leader, token, _ := homedOnItsAttemptRecord(t)
		now := time.Now()
		if err := c.commitGroupRestore(ctx, "k1", leader, token, "c0", "uid-r0/engine", leader.UID, time.Second, now); err != nil {
			t.Fatal(err)
		}
		if d := recordData(kc, criuGroupConfigMapName("k1")); d[groupRestoredPodsKey] != "" || d["stalls"] != "2" {
			t.Fatalf("the commit wrote the group record: %v", d)
		}
		c.recordGroupRestore(ctx, "k1", leader, token, "c0", "uid-r0/engine", leader.UID, time.Second, now, logrus.NewEntry(logrus.New()))
		d := recordData(kc, criuGroupConfigMapName("k1"))
		if d[groupRestoredPodsKey] != "uid-r0/engine" || d[groupRestoresKey] == "" || d["stalls"] != "" {
			t.Errorf("after the commit the group record holds restoredPods=%q restores=%q stalls=%q; want the pods, a history entry, no stalls",
				d[groupRestoredPodsKey], d[groupRestoresKey], d["stalls"])
		}
	})
	t.Run("taken over since", func(t *testing.T) {
		c, kc, leader, token, _ := homedOnItsAttemptRecord(t)
		now := time.Now()
		if err := c.commitGroupRestore(ctx, "k1", leader, token, "c0", "uid-r0/engine", leader.UID, time.Second, now); err != nil {
			t.Fatal(err)
		}
		setRecord(t, kc, map[string]string{groupAttemptKey(leader): "fn/uid-newer@" + now.UTC().Format(time.RFC3339) + "#9"})
		before := recordData(kc, criuGroupConfigMapName("k1"))
		lg := logrus.New()
		buf := &syncBuffer{}
		lg.SetOutput(buf)
		c.recordGroupRestore(ctx, "k1", leader, token, "c0", "uid-r0/engine", leader.UID, time.Second, now, logrus.NewEntry(lg))
		if d := recordChanged(before, recordData(kc, criuGroupConfigMapName("k1"))); len(d) != 0 {
			t.Errorf("a group record taken over since was written: %v", d)
		}
		if !strings.Contains(buf.String(), "another restore of the instance holds the capture's record") {
			t.Errorf("the takeover was not logged: %s", buf.String())
		}
	})
}

// rev4187 review F1b. A lone restore whose commit (the mark) fails after
// its group record step landed leaves no history and no cleared counter:
// the step wrote only restoredPods, and its undo put that back.
func TestRestorePublish_AnUndoneLoneRestoreLeavesNoHistory(t *testing.T) {
	base := runLoneSweep(t, 0, faultError)
	mark := nthWrite(base.writes, isMark)
	r := runLoneSweep(t, mark, faultError)
	if observedRestored(r.logs) {
		t.Fatal("observed restored although its mark failed")
	}
	if r.group[groupRestoresKey] != "" || r.group[groupRestoredPodsKey] != "" {
		t.Errorf("an undone lone restore left restores=%q restoredPods=%q on the group record", r.group[groupRestoresKey], r.group[groupRestoredPodsKey])
	}
	if d := recordChanged(r.before, r.group); len(d) != 0 {
		t.Errorf("an undone lone restore changed the group record: %v", d)
	}
}

// An undo that panics does not stop the others nor the restore's end:
// each undo runs under its own recover, and the panic does not escape the
// publication's failure path.
func TestRestorePublish_EachUndoRunsUnderItsOwnRecover(t *testing.T) {
	c := &criuAutoRestorer{a: &Agent{}}
	var ran []string
	var failedWith error
	pub := c.beginPublish(context.Background(), publishEnd{failed: func(cause error) { failedWith = cause }}, logrus.NewEntry(logrus.New()))
	_ = pub.step(func() error { return nil }, func() { ran = append(ran, "first") })
	_ = pub.step(func() error { return nil }, func() { ran = append(ran, "second"); panic("undo fault") })
	_ = pub.step(func() error { return errors.New("third refused") }, func() { ran = append(ran, "third") })
	escaped := func() (v any) {
		defer func() { v = recover() }()
		pub.undoUnlessCommitted()
		return nil
	}()
	if escaped != nil {
		t.Fatalf("an undo's panic escaped the failure path: %v", escaped)
	}
	if want := []string{"third", "second", "first"}; !slices.Equal(ran, want) {
		t.Errorf("undos ran %v, want %v", ran, want)
	}
	if failedWith == nil || failedWith.Error() != "third refused" {
		t.Errorf("the restore ended with %v, want the step's error", failedWith)
	}
}
