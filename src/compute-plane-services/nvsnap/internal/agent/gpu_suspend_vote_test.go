// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// The fabric session directory belongs to the workload's user, and the tool
// that votes in it runs as root: a symlink the workload leaves at the
// vote's temporary name must not redirect the write.
func TestGPUSuspendVoteDoesNotFollowSymlinks(t *testing.T) {
	tool := buildVoteTool(t)
	var err error
	session := t.TempDir()
	target := filepath.Join(t.TempDir(), "protected")
	if err = os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(target, filepath.Join(session, "q.tmp")); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(session, "d"), []byte("1 go\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runErr := exec.CommandContext(t.Context(), tool, session).Run() //nolint:gosec // the tool built above
	var exitErr *exec.ExitError
	if !errors.As(runErr, &exitErr) || exitErr.ExitCode() != 11 {
		t.Fatalf("vote: %v, want exit 11 (go)", runErr)
	}
	if got, _ := os.ReadFile(target); string(got) != "keep\n" {
		t.Fatalf("the symlink's target was written: %q", got)
	}
	vote, err := os.Lstat(filepath.Join(session, "q"))
	if err != nil || !vote.Mode().IsRegular() {
		t.Fatalf("the vote must be a regular file: %v, %v", vote, err)
	}
	if got, _ := os.ReadFile(filepath.Join(session, "q")); string(got) != "1 ok\n" {
		t.Fatalf("vote = %q, want \"1 ok\\n\"", got)
	}
}

// The session's owner can replace the vote's temporary file between its
// write and its rename. The vote then does not count: the tool fails the
// vote rather than publish a file it did not write.
func TestGPUSuspendVoteRefusesASwappedVote(t *testing.T) {
	tool := buildVoteTool(t)
	session := t.TempDir()
	if err := os.WriteFile(filepath.Join(session, "d"), []byte("1 go\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), tool, session) //nolint:gosec // the tool built above
	cmd.Env = append(os.Environ(), "VOTE_SWAP=1")
	var exitErr *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exitErr) || exitErr.ExitCode() != 9 {
		t.Fatalf("vote with a swapped file: %v, want exit 9 (failed)", err)
	}
}

// buildVoteTool compiles the vote harness, or skips without a C compiler
// or CUDA headers.
func buildVoteTool(t *testing.T) string {
	t.Helper()
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("no C compiler")
	}
	srcDir := "../../docker/agent/gpushare"
	if _, serr := os.Stat(filepath.Join(srcDir, "nvsnap-gpu-suspend.c")); serr != nil {
		t.Skip("tool source not in the test's tree")
	}
	inc := os.Getenv("CUDA_INC")
	if inc == "" {
		inc = "/usr/local/cuda/include"
	}
	if _, serr := os.Stat(filepath.Join(inc, "cuda.h")); serr != nil { //nolint:gosec // the developer's own CUDA_INC
		t.Skip("no cuda.h (set CUDA_INC)")
	}
	tool := filepath.Join(t.TempDir(), "vote")
	args := []string{"-O2", "-Wall", "-Wextra", "-Werror", "-Wno-unused-function", "-I", srcDir, "-I", inc,
		"-o", tool, "testdata/vote_session_dir.c", "-ldl", "-lpthread"}
	if out, cerr := exec.CommandContext(t.Context(), cc, args...).CombinedOutput(); cerr != nil { //nolint:gosec // the C compiler on this tree's sources
		t.Fatalf("compile: %v\n%s", cerr, out)
	}

	return tool
}
