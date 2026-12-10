// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"testing"
)

// A tree holding another generation's bytes under this generation's
// manifest (the agent refilled it while the seed copied) is never
// seeded, and the helper's failure is reported once: its retry starts the
// engine cold.
func TestSeedNeverSeedsAMixedTree(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	put(t, filepath.Join(c.tree, "cache", "torchinductor", "b.so"), "g2-b")
	dst := t.TempDir()
	if err := seedCmd(seedArgs(c, dst)[1:]); err == nil {
		t.Error("a mixed tree seeded without an error")
	}
	oneGenerationOrCold(t, dst, nil, nil)
	if err := seedCmd(seedArgs(c, dst)[1:]); err != nil {
		t.Errorf("the retry: %v, want a cold start", err)
	}
	oneGenerationOrCold(t, dst, nil, nil)
}

// The current generation, whole and verified, is seeded with its links.
func TestSeedAVerifiedGeneration(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	dst := t.TempDir()
	if err := seedCmd(seedArgs(c, dst)[1:]); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "cache", "torchinductor", "cur")); err != nil || string(b) != "g1-a" {
		t.Errorf("cur: %q %v", b, err)
	}
	oneGenerationOrCold(t, dst, filesG1, linksG1)
}
