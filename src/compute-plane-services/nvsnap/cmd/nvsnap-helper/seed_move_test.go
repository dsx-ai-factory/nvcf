// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// seedContents lays out a capture of files with their contents.
func seedContents(t *testing.T, files map[string]string) (tree, manifest, marker string) {
	t.Helper()
	sizes := map[string]int{}
	for p, c := range files {
		sizes[p] = len(c)
	}
	tree, manifest, marker = seedCapture(t, nil, sizes)
	for p, c := range files {
		full := filepath.Join(tree, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return tree, manifest, marker
}

func seed(t *testing.T, tree, manifest, marker, dst string) {
	t.Helper()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
}

// entries lists everything under dir, relative.
func entries(dir string) []string {
	var out []string
	_ = filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error {
		if err == nil && p != dir {
			r, _ := filepath.Rel(dir, p)
			out = append(out, r)
		}
		return nil
	})
	return out
}

// A move that cannot be made whole is not started: a file of the engine
// where the capture has a directory (probe D), or a directory where the
// capture has a file (probe E), leaves the destination as it was.
func TestSeedMoveIsWholeOrNothing(t *testing.T) {
	for name, plant := range map[string]func(t *testing.T, dst string){
		"a file where the capture has a directory": func(t *testing.T, dst string) {
			if err := os.WriteFile(filepath.Join(dst, "triton"), []byte("engine's file"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"a directory where the capture has a file": func(t *testing.T, dst string) {
			if err := os.MkdirAll(filepath.Join(dst, "z.bin"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dst, "z.bin", "x"), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			tree, manifest, marker := seedContents(t, map[string]string{"a.bin": "AAAA", "triton/k.bin": "KKKK", "z.bin": "ZZZZ"})
			dst := t.TempDir()
			plant(t, dst)
			was := entries(dst)
			seed(t, tree, manifest, marker, dst)
			if got := entries(dst); strings.Join(got, ",") != strings.Join(was, ",") {
				t.Errorf("a refused move changed the destination: %v, was %v", got, was)
			}
		})
	}
}

// A link the destination holds where the capture has an entry is not
// moved through or replaced: nothing lands where it points, and the link
// stays (probe F).
func TestSeedDoesNotMoveThroughALink(t *testing.T) {
	for name, at := range map[string]string{"a directory": "triton", "a file": "a.bin"} {
		t.Run(name, func(t *testing.T) {
			tree, manifest, marker := seedContents(t, map[string]string{"a.bin": "AAAA", "triton/k.bin": "KKKK"})
			dst, outside := t.TempDir(), t.TempDir()
			target := outside
			if at == "a.bin" {
				target = filepath.Join(outside, "f")
				if err := os.WriteFile(target, []byte("outside"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(target, filepath.Join(dst, at)); err != nil {
				t.Fatal(err)
			}
			was := entries(outside)
			seed(t, tree, manifest, marker, dst)
			if got := entries(outside); strings.Join(got, ",") != strings.Join(was, ",") {
				t.Errorf("the seed wrote through a link of the destination: %v", got)
			}
			if b, _ := os.ReadFile(filepath.Join(outside, "f")); at == "a.bin" && string(b) != "outside" {
				t.Errorf("the file behind the link changed: %q", b)
			}
			if got, err := os.Readlink(filepath.Join(dst, at)); err != nil || got != target {
				t.Errorf("the destination's link was replaced: %q, %v", got, err)
			}
		})
	}
}

// The capture's links are not made through a link the destination
// already holds (one the engine planted): nothing lands where it points.
func TestSeedLinksAreNotMadeThroughALink(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.bin": "AAAA"})
	if err := os.WriteFile(manifest, []byte(`{"format":"compile-caches","files":[{"path":"a.bin","size":4}],"links":{"x/y":"a.bin"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	dst, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dst, "x")); err != nil {
		t.Fatal(err)
	}
	seed(t, tree, manifest, marker, dst)
	if got := entries(outside); len(got) != 0 {
		t.Errorf("a capture link was made through the engine's link: %v", got)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "a.bin")); err != nil || string(b) != "AAAA" {
		t.Errorf("the capture's files were not seeded: %q, %v", b, err)
	}
}

// A recapture while the seed copies into its staging directory (probe B,
// timed by the staging directory's contents, not a hook) leaves either
// nothing or one whole capture, never a mix.
func TestSeedRaceWithARecaptureIntoStaging(t *testing.T) {
	overlapped := 0
	for run := 0; run < 5; run++ {
		capDir := t.TempDir()
		tree := filepath.Join(capDir, "tree")
		const n = 2000
		write := func(gen string) {
			for i := 0; i < n; i++ {
				d := filepath.Join(tree, fmt.Sprintf("d%02d", i%30))
				_ = os.MkdirAll(d, 0o755)
				_ = os.WriteFile(filepath.Join(d, fmt.Sprintf("f%05d", i)), []byte(gen+strings.Repeat("x", 4096)), 0o644)
			}
		}
		write("G1")
		manifest := filepath.Join(capDir, "manifest.json")
		_ = os.WriteFile(manifest, []byte(`{"format":"compile-caches","capturedAt":"1","links":{}}`), 0o644)
		marker := filepath.Join(t.TempDir(), "ready")
		_ = os.WriteFile(marker, nil, 0o644)
		dst := t.TempDir()
		seeded, done := make(chan struct{}), make(chan bool, 1)
		go func() {
			for {
				select {
				case <-seeded:
					done <- false
					return
				default:
				}
				if m, _ := filepath.Glob(filepath.Join(dst, seedStagingPrefix+"*", "d00", "*")); len(m) > 3 {
					break
				}
				time.Sleep(20 * time.Microsecond)
			}
			_ = os.Remove(marker)
			_ = os.RemoveAll(tree)
			write("G2")
			_ = os.WriteFile(manifest, []byte(`{"format":"compile-caches","capturedAt":"2","links":{}}`), 0o644)
			_ = os.WriteFile(marker, nil, 0o644)
			done <- true
		}()
		seed(t, tree, manifest, marker, dst)
		close(seeded)
		if <-done {
			overlapped++
		}
		g1, g2 := 0, 0
		files := 0
		for _, p := range entries(dst) {
			if fi, err := os.Lstat(filepath.Join(dst, p)); err != nil {
				t.Fatalf("run %d: %s: %v", run, p, err)
			} else if !fi.Mode().IsRegular() {
				continue
			}
			b, err := os.ReadFile(filepath.Join(dst, p))
			if err != nil {
				t.Fatalf("run %d: %s: %v", run, p, err)
			}
			files++
			if bytes.HasPrefix(b, []byte("G1")) {
				g1++
			} else if bytes.HasPrefix(b, []byte("G2")) {
				g2++
			}
		}
		if files != 0 && (files != n || !(g1 == n && g2 == 0) && !(g2 == n && g1 == 0)) {
			t.Errorf("run %d: a mix or a part: files=%d gen1=%d gen2=%d", run, files, g1, g2)
		}
	}
	if overlapped == 0 {
		t.Error("the recapture never ran during a copy into staging")
	}
	t.Logf("the recapture overlapped %d of 5 copies", overlapped)
}

// snapshot is every entry under dir with its kind, mode and content (a
// link's target).
func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == dir {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		fi, err := os.Lstat(p)
		if err != nil {
			return err
		}
		switch {
		case fi.Mode()&os.ModeSymlink != 0:
			target, _ := os.Readlink(p)
			out[rel] = "link " + target
		case fi.IsDir():
			out[rel] = fmt.Sprintf("dir %v", fi.Mode())
		default:
			b, _ := os.ReadFile(p)
			out[rel] = fmt.Sprintf("file %v %q", fi.Mode(), b)
		}
		return nil
	})
	return out
}

func sameSnapshot(t *testing.T, got, want map[string]string) {
	t.Helper()
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s: %s, was %s", k, got[k], v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%s added: %s", k, v)
		}
	}
}

// A promotion that fails part way, after it has replaced a file of the
// working cache, puts every entry back: the destination is byte for byte
// what it was.
func TestSeedPromotionThatFailsPartWayIsUndone(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	tree, manifest, marker := seedContents(t, map[string]string{
		"a.py": "new module", "kernels/k.so": "new kernel", "z.bin": "new z",
	})
	dst := t.TempDir()
	for p, c := range map[string]string{"a.py": "old module", "kernels/old.so": "old kernel", "own": "the engine's"} {
		full := filepath.Join(dst, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	was := snapshot(t, dst)
	renames := 0
	beforeSeedRename = func(from, to string) error {
		// After a.py was set aside and replaced, and one more.
		if renames++; renames == 4 {
			return fmt.Errorf("no space left (injected)")
		}
		return nil
	}
	seed(t, tree, manifest, marker, dst)
	if renames < 4 {
		t.Fatalf("the promotion made only %d renames", renames)
	}
	sameSnapshot(t, snapshot(t, dst), was)
}

// A collision found late in the tree (a file of the engine where the copy
// needs a directory, after a file the copy replaces) refuses the whole
// promotion before its first rename.
func TestSeedLateCollisionRefusesThePromotion(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module", "zz/k.so": "new kernel"})
	dst := t.TempDir()
	if err := os.WriteFile(filepath.Join(dst, "a.py"), []byte("old module"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "zz"), []byte("the engine's file"), 0o644); err != nil {
		t.Fatal(err)
	}
	was := snapshot(t, dst)
	seed(t, tree, manifest, marker, dst)
	sameSnapshot(t, snapshot(t, dst), was)
}

// writeTree writes files (path: content) under dir.
func writeTree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for p, c := range files {
		full := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(c), 0o640); err != nil {
			t.Fatal(err)
		}
	}
}

// A verified seed whose source is gone by the time it is copied changes
// nothing: no links are made and nothing is opened.
func TestSeedOfAVanishedSourceLeavesTheDestination(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module"})
	if err := os.RemoveAll(tree); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"own/a.py": "old module"})
	if err := os.Chmod(filepath.Join(dst, "own"), 0o750); err != nil {
		t.Fatal(err)
	}
	was := snapshot(t, dst)
	seed(t, tree, manifest, marker, dst)
	sameSnapshot(t, snapshot(t, dst), was)
}

// A promotion whose undo fails too keeps what it set aside: the working
// cache's replaced file is not deleted, and a later seed's cleanup does
// not take it.
func TestSeedKeepsWhatItReplacedWhenTheUndoFails(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	defer func(f func(string, string) error) { beforeSeedUndo = f }(beforeSeedUndo)
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module", "z.bin": "new z"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module"})
	renames := 0
	beforeSeedRename = func(string, string) error {
		if renames++; renames == 3 { // a.py set aside, replaced; z.bin fails
			return fmt.Errorf("no space left (injected)")
		}
		return nil
	}
	beforeSeedUndo = func(string, string) error { return fmt.Errorf("undo refused (injected)") }
	seed(t, tree, manifest, marker, dst)
	beforeSeedRename = func(string, string) error { return nil }
	beforeSeedUndo = func(string, string) error { return nil }
	seedCmd([]string{"--to", dst, "--label", "t"}) // an ordinary seed: its cleanup runs
	// The later seed undid the promotion from its journal: the
	// replaced file is back under its own name.
	if b, err := os.ReadFile(filepath.Join(dst, "a.py")); err != nil || string(b) != "old module" {
		t.Errorf("a.py: %q, %v; the replaced file is not back (%v)", b, err, entries(dst))
	}
}

// A file of the copy named as the staging directory's owner file, in a
// directory the destination already has, is moved like any other.
func TestSeedMovesANestedFileOfTheOwnerFilesName(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"sub/" + seedStagingOwner: "the capture's"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"sub/own": "the engine's"})
	seed(t, tree, manifest, marker, dst)
	if b, err := os.ReadFile(filepath.Join(dst, "sub", seedStagingOwner)); err != nil || string(b) != "the capture's" {
		t.Errorf("sub/%s: %q, %v", seedStagingOwner, b, err)
	}
}

// A promotion with --keep-owners that fails after it merged a directory
// gives the directory back its mode.
func TestSeedPromotionThatFailsGivesMergedDirectoriesTheirMode(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	tree, manifest, marker := seedContents(t, map[string]string{"d/x": "new x", "z.bin": "new z"})
	if err := os.Chmod(filepath.Join(tree, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"d/own": "the engine's"})
	if err := os.Chmod(filepath.Join(dst, "d"), 0o750); err != nil {
		t.Fatal(err)
	}
	was := snapshot(t, dst)
	renames := 0
	beforeSeedRename = func(string, string) error {
		if renames++; renames == 2 { // d/x moved, d merged; z.bin fails
			return fmt.Errorf("no space left (injected)")
		}
		return nil
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest, "--keep-owners"})
	if renames < 2 {
		t.Fatalf("the promotion made only %d renames", renames)
	}
	sameSnapshot(t, snapshot(t, dst), was)
}
