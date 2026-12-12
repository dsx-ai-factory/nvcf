// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// bundleLayouts stage the node bundle so that the agent's bundle is
// unknown (currentBundle() == ""): the legacy tree only (<root>/nvsnap,
// no current-bundle), a current-bundle naming a version never staged, and
// one that names no valid version.
var bundleLayouts = map[string]func(t *testing.T, a *Agent){
	"legacy tree": func(t *testing.T, a *Agent) {
		setBundle(t, a, "")
		if err := os.MkdirAll(filepath.Join(a.bundleRoot(), "nvsnap", "lib"), 0o755); err != nil {
			t.Fatal(err)
		}
	},
	"unstaged version": func(t *testing.T, a *Agent) {
		if err := os.WriteFile(filepath.Join(a.bundleRoot(), "current-bundle"), []byte("0123456789abcdef\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	},
	"invalid id": func(t *testing.T, a *Agent) {
		if err := os.WriteFile(filepath.Join(a.bundleRoot(), "current-bundle"), []byte("../x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	},
}

// settledRecords are records CRIU will not capture again under an agent
// of unknown bundle: each must make the configuration fall back there.
func settledRecords() map[string]map[string]string {
	long := time.Now().Add(-criuGroupCaptureTimeout - time.Hour).UTC().Format(time.RFC3339)
	limit := strconv.Itoa(criuGroupMaxCaptures)
	return map[string]map[string]string{
		"abandoned claim at the limit":                   {"state": criuGroupStateCapturing, "captures": limit, "startedAt": long, groupAgentBundleKey: "older"},
		"failed at the limit":                            {"state": criuGroupStateFailed, "captures": limit, groupAgentBundleKey: "older"},
		"gpushare-failed at the limit":                   {"state": criuGroupStateGPUShareFailed, "captures": limit, groupAgentBundleKey: "older"},
		"restore-failed at the limit":                    {"state": criuGroupStateRestoreFailed, "captures": limit, groupAgentBundleKey: "older"},
		"failed under the unknown bundle, attempts left": {"state": criuGroupStateFailed, "captures": "1", groupAgentBundleKey: ""},
	}
}

// The reviewer's case and its class: on a node whose bundle is staged so
// that the agent's is unknown (the legacy tree, or a current-bundle that
// names no staged version), a record CRIU will not capture again (a claim
// abandoned with no attempt left, a failure at the limit, a failure
// recorded under that same unknown bundle) must not block both exits. The
// configuration falls back to the cachedir at admission, as it does under
// a known bundle.
func TestUnknownBundleSettledRecordFallsBack(t *testing.T) {
	for layout, stage := range bundleLayouts {
		for name, rec := range settledRecords() {
			t.Run(layout+"/"+name, func(t *testing.T) {
				a, key := refusalAgent(t, record("", rec))
				stage(t, a)
				if b := a.currentBundle(); b != "" {
					t.Fatalf("bundle %q is known: the test proves nothing", b)
				}
				ctx := context.Background()
				c := &criuAutoRestorer{a: a}
				d := getRecord(t, a, criuGroupConfigMapName(key))
				again, err := c.groupRecaptures(ctx, d, pfrOld)
				if err != nil {
					t.Fatal(err)
				}
				fb, falls := a.criuFallbackFor(ctx, pfrOld, "cache://cfg", 0, "")
				if !again && !falls {
					t.Errorf("neither captured again nor falling back: the configuration starts cold for good (record %v)", d)
				}
				if again {
					t.Errorf("captured again with no attempt left under this bundle (record %v)", d)
				}
				if falls && fb.Reason != rec["state"] && !(rec["state"] == criuGroupStateCapturing && fb.Reason == criuGroupStateFailed) {
					t.Errorf("falls back with reason %q", fb.Reason)
				}
			})
		}
	}
}

// The invariant over every record a capture or a restore can leave (not
// a claim still within its time, not a capture being verified) and every
// agent bundle, an unknown one included: the configuration has exactly one
// exit. Either CRIU captures it again (criuGroupRecaptures, bounded by
// criuGroupMaxCaptures) or it falls back (criuFallbackReason), never
// neither and never both.
func TestSettledRecordHasExactlyOneExit(t *testing.T) {
	long := time.Now().Add(-criuGroupCaptureTimeout - time.Hour).UTC().Format(time.RFC3339)
	bundles := []string{"", fbBundle, "older"}
	for _, state := range []string{criuGroupStateFailed, criuGroupStateGPUShareFailed, criuGroupStateRestoreFailed, criuGroupStateCapturing} {
		for n := 0; n <= criuGroupMaxCaptures; n++ {
			for _, recBundle := range bundles {
				for _, bundle := range bundles {
					d := map[string]string{"state": state, "captures": strconv.Itoa(n), groupAgentBundleKey: recBundle}
					if state == criuGroupStateCapturing {
						d["startedAt"] = long
					}
					again := criuGroupRecaptures(d, time.Now(), bundle)
					falls := criuFallbackReason(d, time.Now(), bundle, "") != ""
					if again == falls {
						t.Errorf("%s, %d captures, record bundle %q, agent bundle %q: captured again %v, falls back %v",
							state, n, recBundle, bundle, again, falls)
					}
				}
			}
		}
	}
}

// A refusal recorded under the unknown bundle and the claim abandoned at
// the limit after it: whichever the record now holds, the refused
// namespace falls back, under the unknown bundle as under a known one.
func TestUnknownBundleAbandonedClaimAfterRefusalFallsBack(t *testing.T) {
	long := time.Now().Add(-criuGroupCaptureTimeout - time.Hour).UTC().Format(time.RFC3339)
	rec := map[string]string{"state": criuGroupStateCapturing, "captures": strconv.Itoa(criuGroupMaxCaptures), "startedAt": long,
		groupAgentBundleKey: "", refusalKeyPrefix + pfrOldUID: "/n1-x"}
	a, _ := refusalAgent(t, record("", rec))
	bundleLayouts["legacy tree"](t, a)
	if fb, ok := a.criuFallbackFor(context.Background(), pfrOld, "cache://cfg", 0, ""); !ok || fb.Reason != criuGroupStateFailed {
		t.Errorf("an abandoned claim at the limit under the unknown bundle: fallback %+v %v, want failed", fb, ok)
	}
	if fb, ok := a.criuFallbackFor(context.Background(), pfrNew, "cache://cfg", 0, ""); !ok {
		t.Errorf("another namespace: an abandoned claim at the limit has no attempt for its capture either: %+v %v", fb, ok)
	}
}
