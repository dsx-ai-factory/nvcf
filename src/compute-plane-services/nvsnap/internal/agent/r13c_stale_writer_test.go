// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// External review of 13c2799fb (P2): writer A's claim answer is delayed
// until the claim is stale; writer B of the same node claims the rank,
// captures it and completes it. A then resumes. A withdraws nothing: it
// judges its claim under the directory lock before any withdrawal, and
// B's marker, manifest and tree stay.
func TestCachedirStaleWriterLeavesTheWinnersCapture(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	now := time.Now()
	first := mustClaimRank(t, c, ctx, "k", 0, now.Add(-2*cachedirCaptureStale))
	second := mustClaimRank(t, c, ctx, "k", 0, now)
	id := webhook.FallbackCaptureID("k", 0)
	held := func(token string) func() error {
		return func() error { return c.cachedirClaimHeld(ctx, "k", 0, token) }
	}
	srcB := cacheTree(t)
	plant(t, filepath.Join(srcB, "cache", "torchinductor", "b.py"), "B")
	man, err := a.writeCachedirCapture(srcB, srcB, id, held(second))
	if err != nil {
		t.Fatalf("B's capture: %v", err)
	}
	if err := a.publishCachedirOf(id, man.Gen); err != nil {
		t.Fatal(err)
	}
	if out, err := c.endCachedirRank(ctx, "k", 0, second, man.Bytes, man.Gen, true); err != nil || out != cachedirLanded {
		t.Fatalf("B's complete: %v %v", out, err)
	}
	srcA := cacheTree(t)
	plant(t, filepath.Join(srcA, "cache", "torchinductor", "a.py"), "A")
	if _, err := a.writeCachedirCapture(srcA, srcA, id, held(first)); err == nil {
		t.Error("A wrote under a claim taken over")
	}
	assertPublishedWhole(t, a, id)
	if b, err := os.ReadFile(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", "torchinductor", "b.py")); err != nil || string(b) != "B" {
		t.Errorf("B's capture: %q %v", b, err)
	}
}
