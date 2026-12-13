// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package toollog

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// dirFiles is name -> content of the regular files in dir.
func dirFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = string(b)
	}
	return out
}

// A run kept twice, and two files whose names flatten to one, keep every
// file under a name of its own; a file kept again with the same content
// is the one already there, not a second copy. Nothing is dropped
// silently: what could not be kept is counted.
func TestKeepFailed_NeverDropsForAName(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(Configure(root, "n0"))
	isLog := func(n string) bool { return strings.HasSuffix(n, ".log") }
	write := func(dir, rel, body string) {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	first, second := t.TempDir(), t.TempDir()
	write(first, "dump.log", "first")
	write(second, "dump.log", "second")
	write(second, "a/b.log", "nested")
	write(second, "a_b.log", "flat")
	for _, src := range []string{first, second, second} {
		if kept, missed := KeepFailed("ckpt-1", src, isLog); len(kept) == 0 || missed != 0 {
			t.Fatalf("%s: kept %v, missed %d", src, kept, missed)
		}
	}
	got := dirFiles(t, filepath.Join(root, FailedDir, "ckpt-1"))
	var bodies []string
	for _, b := range got {
		bodies = append(bodies, b)
	}
	slices.Sort(bodies)
	if want := []string{"first", "flat", "nested", "second"}; !slices.Equal(bodies, want) {
		t.Errorf("kept %v, want one file each of %v", got, want)
	}
}

// KeepFile run again over a copy it made (an interrupted move) returns
// that copy; over a different file of that name, a new name.
func TestKeepFile_RerunFindsItsCopy(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(Configure(root, "n0"))
	src := filepath.Join(t.TempDir(), "dump.log")
	if err := os.WriteFile(src, []byte("CANARY"), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := KeepFile("run", "dump.log", src)
	if err != nil {
		t.Fatal(err)
	}
	b, err := KeepFile("run", "dump.log", src)
	if err != nil || b != a {
		t.Fatalf("rerun kept %s, %v; want %s", b, err, a)
	}
	if err := os.WriteFile(src, []byte("OTHER"), 0o644); err != nil {
		t.Fatal(err)
	}
	if c, err := KeepFile("run", "dump.log", src); err != nil || c == a {
		t.Fatalf("other content kept at %s, %v", c, err)
	}
	if n := len(dirFiles(t, filepath.Dir(a))); n != 2 {
		t.Errorf("%d files, want 2", n)
	}
	for _, bad := range []string{"", ".", "..", "a/b"} {
		if _, err := KeepFile("run", bad, src); err == nil {
			t.Errorf("name %q accepted", bad)
		}
	}
}

// SecureDir makes an existing open directory 0700 and refuses a symlink.
func TestSecureDir(t *testing.T) {
	old := syscall.Umask(0o022)
	defer syscall.Umask(old)
	dir := filepath.Join(t.TempDir(), "jobs")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := SecureDir(dir); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("mode %v, %v: want 0700", fi.Mode(), err)
	}
	missing := filepath.Join(t.TempDir(), "a", "b")
	if err := SecureDir(missing); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(missing); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("made %v, %v: want 0700", fi.Mode(), err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if err := SecureDir(link); err == nil {
		t.Error("a symlink was taken as the directory")
	}
}
