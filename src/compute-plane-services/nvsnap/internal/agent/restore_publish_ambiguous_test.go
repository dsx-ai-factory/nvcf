// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	goruntime "runtime"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

// onStack reports whether the calling goroutine's stack names fn.
func onStack(fn string) bool {
	b := make([]byte, 1<<16)
	b = b[:goruntime.Stack(b, false)]
	return bytes.Contains(b, []byte(fn))
}

// ambiguousCommitRun is one group restore (homed on the group record)
// whose commit's update lands but whose reply is lost, the API server
// then not answering the commit for the rest of its retries. readable
// lets the commit's read-back through.
type ambiguousCommitRun struct {
	logs          string
	before, after map[string]string
	routes        []string
	deletes       int
}

func runAmbiguousCommit(t *testing.T, readable bool) ambiguousCommitRun {
	t.Helper()
	shortPublishRetries(t)
	f := newPublishFixture(t, nil, nil)
	uidDeleteKube(f.kc)
	logs := loggedTo(f.c.a)
	setRecord(t, f.kc, map[string]string{"stalls": "2", "replacements": "1"})
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	var mu sync.Mutex
	landed := false
	unavailable := apierrors.NewServiceUnavailable("reply lost")
	f.kc.PrependReactor("*", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		if !onStack("commitGroupRestore") {
			return false, nil, nil
		}
		switch a.GetVerb() {
		case "update":
			if !landed {
				landed = true
				o := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
				if err := f.kc.Tracker().Update(gvr, o, o.Namespace); err != nil {
					t.Errorf("land the commit: %v", err)
				}
			}
			return true, nil, unavailable
		case "get":
			if landed && !(readable && onStack("writeLanded")) {
				return true, nil, unavailable
			}
		}
		return false, nil, nil
	})
	var run ambiguousCommitRun
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		run.before = recordData(f.kc, criuGroupConfigMapName("k1"))
		return &GroupRestoreResult{}, nil
	}
	f.run(t)
	if !landed {
		t.Fatal("the commit never sent its update")
	}
	run.after = recordData(f.kc, criuGroupConfigMapName("k1"))
	run.logs = logs.String()
	run.routes = f.routesLeft(t)
	run.deletes = len(f.deletes)
	return run
}

// rev4187 review R2 (TestReview4187b_AmbiguousCommit). A commit whose
// update landed but whose reply was lost is decided by reading its write
// token back. Not readable: the restore is undone, and the group record
// holds nothing of it (no pods, no history, counters as they were): the
// commit wrote the fence alone. Readable and there: the restore is
// committed, not undone, and its bookkeeping names the pods.
func TestRestorePublish_AnAmbiguousCommitIsDecidedByReadingItBack(t *testing.T) {
	t.Run("not readable", func(t *testing.T) {
		r := runAmbiguousCommit(t, false)
		if observedRestored(r.logs) {
			t.Fatal("observed restored although its commit could not be confirmed")
		}
		if len(r.routes) != 0 || r.deletes == 0 {
			t.Errorf("not undone: routes left %v, %d rank deletes", r.routes, r.deletes)
		}
		if d := recordChanged(r.before, r.after); len(d) != 0 {
			t.Errorf("an undone restore left itself on the group record: %v", d)
		}
		// The failed restore counts as one more stall; nothing is cleared.
		if r.after["stalls"] != "3" || r.after["replacements"] != "1" {
			t.Errorf("an undone restore's counters: stalls=%q replacements=%q, want 3 (2 and its own) and 1", r.after["stalls"], r.after["replacements"])
		}
	})
	t.Run("landed", func(t *testing.T) {
		r := runAmbiguousCommit(t, true)
		if !observedRestored(r.logs) {
			t.Fatalf("a commit that landed was not observed restored: %s", r.logs)
		}
		if len(r.routes) == 0 || r.deletes != 0 {
			t.Errorf("a committed restore was undone: routes %v, %d rank deletes", r.routes, r.deletes)
		}
		if r.after[groupRestoredPodsKey] == "" || r.after[groupRestoresKey] == "" {
			t.Errorf("a committed restore's bookkeeping did not name its pods and history: %v", r.after)
		}
	})
}
