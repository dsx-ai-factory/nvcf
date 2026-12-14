// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// External review of 6cc251d25 (P1, the mode part): a seed keeps the
// mode the file had in the capture. A 0600 credential the leader's engine
// wrote into its compile cache was seeded 0644, readable by every user
// of the follower.
func TestSeedKeepsTheSourceModeOfAFile(t *testing.T) {
	t.Run("merge", func(t *testing.T) {
		src, dst := t.TempDir(), filepath.Join(t.TempDir(), "cache")
		writeTree(t, src, map[string]string{"hf/token": "secret", "triton/k.so": "kernel"})
		for p, m := range map[string]os.FileMode{"hf/token": 0o600, "triton/k.so": 0o755} {
			if err := os.Chmod(filepath.Join(src, p), m); err != nil {
				t.Fatal(err)
			}
		}
		quiet(t, func() { seedMerge(src, dst, "rank 0", ".nvsnap-seeded", false) })
		for p, want := range map[string]os.FileMode{"hf/token": 0o600, "triton/k.so": 0o755} {
			if fi, err := os.Stat(filepath.Join(dst, p)); err != nil || fi.Mode().Perm() != want {
				t.Errorf("seeded %s: %v (%v), want %v", p, fi.Mode().Perm(), err, want)
			}
		}
	})
	t.Run("generation", func(t *testing.T) {
		c := newCapture(t, map[string]string{ti + "/hf/token": "secret"}, nil)
		if err := os.Chmod(filepath.Join(c.tree, ti, "hf", "token"), 0o600); err != nil {
			t.Fatal(err)
		}
		dst := t.TempDir()
		quiet(t, func() { seedCmd(c.args(dst)) })
		got, _ := filepath.Glob(filepath.Join(dst, genRootName, genPrefix+"*", genTree, ti, "hf", "token"))
		if len(got) != 1 {
			t.Fatalf("seeded token: %v, want one generation's", got)
		}
		if fi, err := os.Stat(got[0]); err != nil || fi.Mode().Perm() != 0o600 {
			t.Errorf("seeded token: %v (%v), want 0600", fi.Mode().Perm(), err)
		}
	})
}

// External review of 6cc251d25 (P2): the seed's file is removed after
// its copy and another file takes its inode number; the seed never
// changes the mode of that unrelated file. Modes are given through the
// descriptor of the copy, never to an entry found by name after it.
func TestSeedLeavesTheModeOfAFileThatReusedTheInodeOfACopy(t *testing.T) {
	defer func(f func(string, int, string)) { atWriterCheck = f }(atWriterCheck)
	src, dst := t.TempDir(), filepath.Join(t.TempDir(), "cache")
	writeTree(t, src, map[string]string{"a.py": "a", "triton/k.so": "kernel", "triton/sub/m.so": "m"})
	var ino uint64
	reused := false
	other := filepath.Join(dst, "other")
	atWriterCheck = func(p string, dir int, entry string) {
		if p != "copy-file-placed" {
			return
		}
		var st unix.Stat_t
		switch entry {
		case "a.py":
			if unix.Fstatat(dir, entry, &st, unix.AT_SYMLINK_NOFOLLOW) == nil {
				ino = st.Ino
			}
		case "m.so": // the last copy: a.py is placed and counted the seed's
			_ = os.Remove(filepath.Join(dst, "a.py"))
			for i := 0; i < 64 && !reused; i++ {
				_ = os.Remove(other)
				if err := os.WriteFile(other, []byte("unrelated"), 0o600); err != nil {
					t.Error(err)
					return
				}
				_ = os.Chmod(other, 0o600)
				reused = unix.Stat(other, &st) == nil && st.Ino == ino
			}
		}
	}
	quiet(t, func() { seedMerge(src, dst, "rank 0", ".nvsnap-seeded", false) })
	if !reused {
		t.Skip("the filesystem gave the removed copy's inode to no new file")
	}
	if fi, err := os.Stat(other); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the file that reused the copy's inode: %v (%v), want 0600", fi.Mode().Perm(), err)
	}
}
