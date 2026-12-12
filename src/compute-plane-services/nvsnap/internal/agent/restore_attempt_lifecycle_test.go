// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// One attempt lifecycle (pass 18): a superseded restore ends every rank
// it owns that the current attempt does not hold, marked or not, by UID,
// so none is left a running restored engine that looks like a placeholder
// (criuRestoreTarget); a rank the current attempt holds is left to it.

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func restoreTargetsLeft(t *testing.T, f *publishFixture) []string {
	t.Helper()
	var left []string
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, err := f.kc.CoreV1().Pods("fn").Get(context.Background(), n, metav1.GetOptions{})
		if err != nil {
			continue
		}
		if _, _, ready := criuRestoreTarget(p); ready && f.deletes[n] == 0 {
			left = append(left, n)
		}
	}
	return left
}

// Superseded during the leader's (first) mark: the follower, restored
// but never marked, ends with the attempt.
func TestRestoreAttempt_SupersededDuringTheFirstMarkEndsTheUnmarkedFollower(t *testing.T) {
	var f *publishFixture
	f = newPublishFixture(t, nil, func(n int) {
		if n == 1 {
			f.supersede(t, false)
		}
	})
	uidDeleteKube(f.kc)
	f.run(t)
	if left := restoreTargetsLeft(t, f); len(left) != 0 {
		t.Errorf("%v: restored by the superseded restore, unmarked, undeleted, and a restore target for the newer one", left)
	}
}

// Superseded during the routes (before any mark): every rank is
// restored and none marked; each ends with the attempt.
func TestRestoreAttempt_SupersededDuringTheRoutesEndsEveryRank(t *testing.T) {
	var f *publishFixture
	f = newPublishFixture(t, func(n int) {
		if n == 1 {
			f.supersede(t, false)
		}
	}, nil)
	uidDeleteKube(f.kc)
	f.run(t)
	if left := restoreTargetsLeft(t, f); len(left) != 0 {
		t.Errorf("%v: restored by the superseded restore, unmarked, undeleted, and a restore target for the newer one", left)
	}
}

// The newer attempt took the follower as one of its own ranks and
// recorded it on its attempt entry: the superseded restore's end leaves
// it to that attempt (a UID alone does not make it the superseded
// restore's).
func TestRestoreAttempt_SupersededSparesARankTheCurrentAttemptHolds(t *testing.T) {
	var f *publishFixture
	f = newPublishFixture(t, nil, func(n int) {
		if n == 2 {
			b := f.supersede(t, false)
			gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
			o, err := f.kc.Tracker().Get(gvr, "nvsnap-system", criuGroupConfigMapName("k1"))
			if err != nil {
				t.Fatal(err)
			}
			cm := o.(*corev1.ConfigMap).DeepCopy()
			k := groupAttemptKey(b)
			p1, err := f.kc.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), "fn", "kimi-1")
			if err != nil {
				t.Fatal(err)
			}
			cm.Data[k] = cm.Data[k] + ";" + string(b.UID) + "," + string(p1.(*corev1.Pod).UID)
			if err := f.kc.Tracker().Update(gvr, cm, "nvsnap-system"); err != nil {
				t.Fatal(err)
			}
		}
	})
	uidDeleteKube(f.kc)
	f.run(t)
	_, _, ranks := parseAttempt(groupData(t, f.kc)[groupAttemptKey(f.leader)])
	if len(ranks) == 0 {
		t.Fatalf("the current attempt holds no ranks: %v", ranks)
	}
	if f.deletes["kimi-1"] != 0 {
		t.Errorf("the superseded restore deleted kimi-1, a rank the current attempt records as its own")
	}
	if !slices.Contains(f.routesLeft(t), "kimi-1") {
		t.Errorf("routes=%v: the superseded restore removed the route of a rank the current attempt holds", f.routesLeft(t))
	}
}

// Superseded between the check after the last mark and the fenced record
// write: the write finds it superseded, so the restore is neither recorded
// nor observed restored (RestoreRestored comes only after that write), and
// it ends through endGroup like any superseded attempt.
func TestRestoreAttempt_SupersededAtTheRecordWriteIsNotObservedRestored(t *testing.T) {
	var f *publishFixture
	f = newPublishFixture(t, nil, nil)
	uidDeleteKube(f.kc)
	var logs strings.Builder
	lg := logrus.New()
	lg.SetOutput(&logs)
	f.c.a.log = lg
	reads, superseded := 0, false
	f.kc.PrependReactor("get", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if superseded || len(f.marks) < 2 || act.(k8stesting.GetAction).GetName() != criuGroupConfigMapName("k1") {
			return false, nil, nil
		}
		// The first read after the last mark is its check; the next is
		// the record write's.
		if reads++; reads == 2 {
			superseded = true
			f.supersede(t, false)
		}
		return false, nil, nil
	})
	before := groupData(t, f.kc)[groupRestoredPodsKey]
	f.run(t)
	if !superseded {
		t.Fatal("never superseded at the record write")
	}
	if strings.Contains(logs.String(), "outcome=restored") {
		t.Error("observed restored, though the fenced record write found the restore superseded")
	}
	if d := groupData(t, f.kc)[groupRestoredPodsKey]; d != before {
		t.Errorf("restoredPods=%q: recorded restored", d)
	}
	f.assertSupersededEnded(t)
}

// Superseded before it restored anything (at the record of its ranks): it
// ends there, restoring nothing and deleting nothing; its ranks are plain
// placeholders, the newer attempt's to choose.
func TestRestoreAttempt_SupersededBeforeTheRestoreRestoresNothing(t *testing.T) {
	f := newPublishFixture(t, nil, nil)
	uidDeleteKube(f.kc)
	ran := false
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		ran = true
		return &GroupRestoreResult{}, nil
	}
	saved := restoreSharedReason
	t.Cleanup(func() { restoreSharedReason = saved })
	calls := 0
	restoreSharedReason = func(*criuAutoRestorer, context.Context, *corev1.Pod, string) (string, error) {
		if calls++; calls == 1 {
			// After beginAttempt, before the ranks are recorded: another
			// restore's entry, its leader left running so the ranks are
			// chosen as before.
			recordNewerAttempt(t, f.kc, f.leader, "b-kimi-0")
		}
		return "", nil
	}
	f.run(t)
	if ran {
		t.Error("a restore superseded before it restored anything ran the restore")
	}
	if len(f.deletes) != 0 || len(f.creates) != 0 || len(f.marks) != 0 {
		t.Errorf("deletes=%v creates=%v marks=%v: it wrote or deleted", f.deletes, f.creates, f.marks)
	}
}
