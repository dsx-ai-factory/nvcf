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

// Without --fail-once (a pod that never restarts its init), a seed that
// fails verification leaves the cachedir empty and succeeds: the engine
// starts cold at once.
func TestSeedWithoutFailOnceStartsColdAtOnce(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	put(t, filepath.Join(c.tree, "cache", "torchinductor", "b.so"), "g2-b")
	dst := t.TempDir()
	args := seedArgs(c, dst)
	if err := seedCmd(args[1 : len(args)-1]); err != nil {
		t.Errorf("seed: %v, want a cold start", err)
	}
	oneGenerationOrCold(t, dst, nil, nil)
}

// A v1 pod offered a cold namespace capture (one rank slot) waits for the
// plain marker: the capture, verified, still seeds it.
func TestSeedOfAColdCaptureForAV1Pod(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	plain := filepath.Join(filepath.Dir(c.marker), "ready")
	put(t, plain, "")
	c.marker = plain
	dst := t.TempDir()
	if err := seedCmd(seedArgs(c, dst)[1:]); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "cache", "torchinductor", "b.so")); err != nil || string(b) != "g1-b" {
		t.Errorf("b.so: %q %v", b, err)
	}
}

// An attempt interrupted mid-publication leaves files in the cachedir (an
// emptyDir outlives the init); a retry whose marker never comes back
// starts the engine with none of them.
func TestSeedRetryClearsAnInterruptedAttempt(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	dst := t.TempDir()
	put(t, filepath.Join(dst, "cache", "torchinductor", "a.py"), "g1-a")
	put(t, filepath.Join(dst, ".nvsnap-staging-"+g1, "cache", "torchinductor", "b.so"), "g1")
	if err := os.Remove(c.marker); err != nil {
		t.Fatal(err)
	}
	args := seedArgs(c, dst)
	for i, a := range args {
		if a == "--deadline" {
			args[i+1] = "0"
		}
	}
	if err := seedCmd(args[1:]); err != nil {
		t.Fatal(err)
	}
	oneGenerationOrCold(t, dst, nil, nil)
	if ents, _ := os.ReadDir(dst); len(ents) > 1 {
		t.Errorf("left in the cachedir: %v", ents)
	}
}

// CodeRabbit (#4140): a pod waiting for a generation whose capture was
// rewritten as v1 (no generation) during its wait is not seeded from the
// unverified v1 tree.
func TestSeedOfAGenerationNeverTakesAV1Rewrite(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	put(t, c.manifest, `{"files":[{"path":"cache/torchinductor/a.py","size":4}]}`)
	dst := t.TempDir()
	args := seedArgs(c, dst)
	_ = seedCmd(args[1 : len(args)-1])
	oneGenerationOrCold(t, dst, nil, nil)
}
