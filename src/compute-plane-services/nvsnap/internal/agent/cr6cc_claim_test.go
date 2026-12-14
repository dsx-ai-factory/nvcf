// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
)

// A capture's end names its own claim. The rank was claimed by capture A
// of this node, A went stale, and capture B of the same node claimed it
// again. A's delayed end, complete or released, is not B's: it is judged
// another's and writes nothing, and B's claim is kept capturing for B.
func TestCachedirDelayedEndNeverWritesThroughALaterClaim(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(map[bool]string{true: "complete", false: "release"}[complete], func(t *testing.T) {
			a, _ := fallbackAgent(t)
			c := &criuAutoRestorer{a: a}
			ctx := context.Background()
			now := time.Now()
			first := mustClaimRank(t, c, ctx, "k", 0, now.Add(-2*cachedirCaptureStale))
			second := mustClaimRank(t, c, ctx, "k", 0, now)
			if first == second {
				t.Fatal("two claims share a token")
			}
			before := getRecord(t, a, cachedirRecordName("k"))
			out, err := c.endCachedirRank(ctx, "k", 0, first, 5, "gA", complete)
			if err != nil || out != cachedirOther {
				t.Errorf("the delayed end of the first claim: %v %v, want %v", out, err, cachedirOther)
			}
			after := getRecord(t, a, cachedirRecordName("k"))
			for _, f := range []string{"rank.0", "node.0", "claim.0", "gen.0", "bytes.0", "format.0", "startedAt.0"} {
				if before[f] != after[f] {
					t.Errorf("%s changed under the later claim: %q -> %q", f, before[f], after[f])
				}
			}
			if after["claim.0"] != second || after["rank.0"] != cachedirCapturing {
				t.Fatalf("the later claim is not kept: %v", after)
			}
			// The later claim still ends its own capture.
			if out, err := c.endCachedirRank(ctx, "k", 0, second, 7, "gB", true); err != nil || out != cachedirLanded {
				t.Fatalf("the later claim's end: %v %v", out, err)
			}
			if d := getRecord(t, a, cachedirRecordName("k")); d["rank.0"] != cachedirComplete || d["gen.0"] != "gB" {
				t.Fatalf("record %v", d)
			}
		})
	}
}

// The last write a claim's conflict budget allows is committed and
// answered with a conflict (client-go's retry of a PUT answered 5xx
// meets its own first commit). The claim reads the record once more
// before calling the write contended: its token is there, so the claim
// is this capture's. Asked again instead, the next claim would carry a
// new token, find the rank capturing under the first, and leave it to
// go stale. With no write committed, the claim is still contended and
// asked again. With another node's claim committed last, the rank is
// that node's: not this claim's, and not asked again.
func TestCachedirLastConflictCommittedIsOurs(t *testing.T) {
	for _, last := range []string{"ours", "none", "another's"} {
		t.Run(last, func(t *testing.T) {
			fastRecordWrites(t)
			cw := cachedirConflictWait
			t.Cleanup(func() { cachedirConflictWait = cw })
			cachedirConflictWait = 0
			a, cs := fallbackAgent(t, record(cachedirRecordName("k"), map[string]string{"rank.1": cachedirComplete, "node.1": "n1"}))
			writes := 0
			cs.PrependReactor("*", "configmaps", recordWrites("k", func(cm *corev1.ConfigMap) (bool, runtime.Object, error) {
				if writes++; writes == cachedirConflictAttempts && last != "none" {
					c := cm.DeepCopy()
					if last == "another's" {
						c.Data["node.0"], c.Data["claim.0"] = "n1", "n1-claim"
					}
					if err := cs.Tracker().Update(configMapsGVR, c, a.criuFailedNamespace()); err != nil {
						t.Fatalf("commit: %v", err)
					}
				}
				return true, nil, apierrors.NewConflict(configMapsGVR.GroupResource(), cachedirRecordName("k"), errors.New("another rank wrote"))
			}))
			tok, err := (&criuAutoRestorer{a: a}).claimCachedirRank(context.Background(), "k", 0, time.Now())
			if writes != cachedirConflictAttempts {
				t.Fatalf("%d writes, want %d", writes, cachedirConflictAttempts)
			}
			d := getRecord(t, a, cachedirRecordName("k"))
			switch last {
			case "none":
				if tok != "" || !cachedirClaimAgain(err) || d["rank.0"] != "" {
					t.Fatalf("no write committed: %q %v, record %v; want contended and asked again", tok, err, d)
				}
			case "another's":
				if tok != "" || err != nil || d["claim.0"] != "n1-claim" {
					t.Fatalf("another node's claim committed: %q %v, record %v; want not claimed, no error", tok, err, d)
				}
			default:
				if err != nil || tok == "" || d["claim.0"] != tok || d["rank.0"] != cachedirCapturing {
					t.Fatalf("the committed claim: %q %v, record %v; want it this capture's", tok, err, d)
				}
			}
		})
	}
}

// A capture recorded complete whose ready marker cannot be written is
// released for a recapture, and the pod is asked again: once the marker
// can be written, a later event of the same pod captures the rank.
func TestCachedirUnmarkableCaptureIsAskedAgain(t *testing.T) {
	fastRecordWrites(t)
	a, _, c, pod, key, id := captureAt(t)
	ready := a.cachedirReadyDir(id)
	// Written once the capture is, before its record: the marker's
	// directory cannot be made.
	defer func(g func(string) error) { beforeCachedirRecord = g }(beforeCachedirRecord)
	beforeCachedirRecord = func(string) error {
		if err := os.MkdirAll(filepath.Dir(ready), 0o755); err != nil {
			t.Fatal(err)
		}
		return os.WriteFile(ready, []byte("in the way"), 0o644)
	}
	again, err := c.captureFallbackRank(context.Background(), pod)
	if err == nil || !again {
		t.Fatalf("an unmarkable capture: again=%v err=%v, want asked again", again, err)
	}
	if d := getRecord(t, a, cachedirRecordName(key)); d["rank.1"] != "" {
		t.Fatalf("an unmarkable capture kept its rank: %v", d)
	}
	beforeCachedirRecord = func(string) error { return nil }
	if err := os.Remove(ready); err != nil {
		t.Fatal(err)
	}
	if again, err := c.captureFallbackRank(context.Background(), pod); again || err != nil {
		t.Fatalf("asked again: again=%v err=%v", again, err)
	}
	assertCaptured(t, a, key, id)
}
