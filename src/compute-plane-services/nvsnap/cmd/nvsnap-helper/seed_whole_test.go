// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// seedCapture lays out a cachedir capture as the fallback seed mounts it:
// the tree, its manifest and a ready marker.
func seedCapture(t *testing.T, files map[string]int, listed map[string]int) (tree, manifest, marker string) {
	t.Helper()
	capDir := t.TempDir()
	tree = filepath.Join(capDir, "tree")
	for p, n := range files {
		full := filepath.Join(tree, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, bytes.Repeat([]byte{1}, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var entries []string
	for p, n := range listed {
		entries = append(entries, fmt.Sprintf(`{"path":%q,"size":%d}`, p, n))
	}
	manifest = filepath.Join(capDir, "manifest.json")
	body := `{"format":"compile-caches","files":[` + strings.Join(entries, ",") + `],"links":{}}`
	if err := os.WriteFile(manifest, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	marker = filepath.Join(t.TempDir(), "ready")
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	return tree, manifest, marker
}

func seededFiles(t *testing.T, dst string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dst, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			rel, _ := filepath.Rel(dst, p)
			out = append(out, rel)
		}
		return nil
	})
	return out
}

// A capture whose tree does not hold what its manifest lists (a recapture
// was writing it when the seed saw the marker) is not seeded: the copy is
// removed and the engine starts cold.
func TestSeedRemovesACopyThatDoesNotMatchItsManifest(t *testing.T) {
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 500},
		map[string]int{"triton/a.bin": 1000, "triton/b.bin": 1000})
	dst := t.TempDir()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if got := seededFiles(t, dst); len(got) != 0 {
		t.Errorf("seeded a capture that does not match its manifest: %v", got)
	}
}

// A whole, unchanged capture is seeded.
func TestSeedKeepsAWholeCapture(t *testing.T) {
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 1000, "triton/b.bin": 10},
		map[string]int{"triton/a.bin": 1000, "triton/b.bin": 10})
	dst := t.TempDir()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if got := seededFiles(t, dst); len(got) != 2 {
		t.Errorf("a whole capture was not seeded: %v", got)
	}
}

// What was in the destination before the seed stays when the copy is
// removed.
func TestSeedRemovalKeepsWhatWasThere(t *testing.T) {
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 500},
		map[string]int{"triton/a.bin": 1000})
	dst := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dst, "triton"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "own"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if got := seededFiles(t, dst); len(got) != 1 || got[0] != "own" {
		t.Errorf("the removal touched what the seed did not copy, or left the copy: %v", got)
	}
	if _, err := os.Stat(filepath.Join(dst, "triton")); err != nil {
		t.Errorf("a directory that was there before is gone: %v", err)
	}
}

// A recapture of the same id while the seed copies (the marker withdrawn,
// the tree removed and written again in place) never leaves a partial
// copy or one mixing two captures.
func TestSeedRemovesACopyOfACaptureRewrittenDuringIt(t *testing.T) {
	capDir := t.TempDir()
	tree := filepath.Join(capDir, "tree")
	const n = 3000
	write := func(gen string) {
		for i := 0; i < n; i++ {
			d := filepath.Join(tree, fmt.Sprintf("d%02d", i%30))
			_ = os.MkdirAll(d, 0o755)
			_ = os.WriteFile(filepath.Join(d, fmt.Sprintf("f%05d", i)), []byte(gen+strings.Repeat("x", 4096)), 0o644)
		}
	}
	write("G1")
	manifest := filepath.Join(capDir, "manifest.json")
	if err := os.WriteFile(manifest, []byte(`{"format":"compile-caches","links":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(t.TempDir(), "ready")
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	// The recapture runs once the seed has copied a few files: the marker
	// withdrawn, the tree removed and written again in place.
	defer func(f func(string)) { afterCopyEntry = f }(afterCopyEntry)
	copied, interleaved := 0, false
	afterCopyEntry = func(rel string) {
		if interleaved || filepath.Dir(rel) != "d00" {
			return
		}
		if copied++; copied > 5 {
			interleaved = true
			_ = os.Remove(marker)
			_ = os.RemoveAll(tree)
			write("G2")
		}
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if !interleaved {
		t.Fatal("the recapture did not run during the copy")
	}
	g1, g2, missing := 0, 0, 0
	for i := 0; i < n; i++ {
		b, err := os.ReadFile(filepath.Join(dst, fmt.Sprintf("d%02d", i%30), fmt.Sprintf("f%05d", i)))
		switch {
		case err != nil:
			missing++
		case bytes.HasPrefix(b, []byte("G1")):
			g1++
		case bytes.HasPrefix(b, []byte("G2")):
			g2++
		}
	}
	if missing != n {
		t.Errorf("a copy of a capture rewritten during it was kept: gen1=%d gen2=%d missing=%d of %d", g1, g2, missing, n)
	}
}

// A copy that could not read an entry is removed.
func TestSeedRemovesACopyThatMissedAnEntry(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a directory of mode 0")
	}
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 10, "locked/b.bin": 10},
		map[string]int{"triton/a.bin": 10})
	locked := filepath.Join(tree, "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	dst := t.TempDir()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if got := seededFiles(t, dst); len(got) != 0 {
		t.Errorf("seeded a copy that missed an entry: %v", got)
	}
}

// seedProblem names each way a copy is not the capture it started from.
func TestSeedProblem(t *testing.T) {
	setup := func(t *testing.T) (tree, manifest, marker, dst string, before seedSource) {
		tree, manifest, marker = seedCapture(t, map[string]int{"a": 10}, map[string]int{"a": 10})
		dst = t.TempDir()
		if err := copyTreeWith(tree, dst, copyOpts{strict: true}); err != nil {
			t.Fatal(err)
		}
		var err error
		if before, err = readSeedSource(marker, manifest); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Run("whole", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		if got := seedProblem(before, marker, manifest, dst, nil); got != "" {
			t.Errorf("a whole copy: %s", got)
		}
	})
	t.Run("copy error", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		if got := seedProblem(before, marker, manifest, dst, errors.New("x")); got == "" {
			t.Error("a copy error was ignored")
		}
	})
	t.Run("marker withdrawn", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		_ = os.Remove(marker)
		if got := seedProblem(before, marker, manifest, dst, nil); got == "" {
			t.Error("a withdrawn marker was ignored")
		}
	})
	t.Run("marker written again", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		_ = os.Remove(marker)
		if err := os.WriteFile(marker, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		later := time.Now().Add(time.Second)
		_ = os.Chtimes(marker, later, later)
		if got := seedProblem(before, marker, manifest, dst, nil); got == "" {
			t.Error("a marker written again was taken for the one seen")
		}
	})
	t.Run("manifest changed", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		if err := os.WriteFile(manifest, []byte(`{"format":"compile-caches","files":[{"path":"a","size":10}],"capturedAt":"x"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := seedProblem(before, marker, manifest, dst, nil); got == "" {
			t.Error("a changed manifest was ignored")
		}
	})
	t.Run("short file", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		_ = os.WriteFile(filepath.Join(dst, "a"), []byte("x"), 0o644)
		if got := seedProblem(before, marker, manifest, dst, nil); !strings.Contains(got, "bytes") {
			t.Errorf("a short file: %q", got)
		}
	})
	t.Run("not regular", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		_ = os.Remove(filepath.Join(dst, "a"))
		_ = os.Symlink("elsewhere", filepath.Join(dst, "a"))
		if got := seedProblem(before, marker, manifest, dst, nil); !strings.Contains(got, "regular") {
			t.Errorf("a link in a file's place: %q", got)
		}
	})
	t.Run("missing", func(t *testing.T) {
		_, manifest, marker, dst, before := setup(t)
		_ = os.Remove(filepath.Join(dst, "a"))
		if got := seedProblem(before, marker, manifest, dst, nil); !strings.Contains(got, "missing") {
			t.Errorf("a missing file: %q", got)
		}
	})
}

// A refused seed leaves the destination byte for byte as it was: a file
// the capture also holds keeps its old content, and a link of the capture
// does not replace a file of the same name (probe C).
func TestSeedRefusedLeavesTheDestinationAsItWas(t *testing.T) {
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 1000},
		map[string]int{"triton/a.bin": 1000, "triton/b.bin": 1000}) // b.bin missing: refused
	if err := os.Symlink("elsewhere", filepath.Join(tree, "triton", "l")); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	old := bytes.Repeat([]byte("O"), 1000)
	if err := os.MkdirAll(filepath.Join(dst, "triton"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"a.bin", "l"} {
		if err := os.WriteFile(filepath.Join(dst, "triton", f), old, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	for _, f := range []string{"a.bin", "l"} {
		p := filepath.Join(dst, "triton", f)
		fi, err := os.Lstat(p)
		if err != nil || !fi.Mode().IsRegular() {
			t.Errorf("%s is no longer the file it was: %v, %v", f, fi, err)
			continue
		}
		if b, err := os.ReadFile(p); err != nil || !bytes.Equal(b, old) {
			t.Errorf("%s was overwritten by a refused seed: %q..., %v", f, b[:min(len(b), 4)], err)
		}
	}
	if got := seededFiles(t, dst); len(got) != 2 {
		t.Errorf("the destination holds %v", got)
	}
}

// An accepted seed lands whole, over what the destination held, and
// leaves no staging directory.
func TestSeedAcceptedReplacesWhatItCopies(t *testing.T) {
	tree, manifest, marker := seedCapture(t,
		map[string]int{"triton/a.bin": 1000},
		map[string]int{"triton/a.bin": 1000})
	dst := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dst, "triton"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "triton", "a.bin"), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dst, "triton", "own"), []byte("own"), 0o644); err != nil {
		t.Fatal(err)
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if fi, err := os.Stat(filepath.Join(dst, "triton", "a.bin")); err != nil || fi.Size() != 1000 {
		t.Errorf("a.bin is not the capture's: %v, %v", fi, err)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "triton", "own")); err != nil || string(b) != "own" {
		t.Errorf("a file the capture does not hold changed: %q, %v", b, err)
	}
	if left, _ := filepath.Glob(filepath.Join(dst, seedStagingPrefix+"*")); len(left) != 0 {
		t.Errorf("staging left: %v", left)
	}
}

// A staging directory a crashed seed left is removed, and none of it is
// seeded.
func TestSeedRemovesAStagingDirectoryLeftBehind(t *testing.T) {
	tree, manifest, marker := seedCapture(t, map[string]int{"a": 10}, map[string]int{"a": 10})
	dst := t.TempDir()
	left := filepath.Join(dst, seedStagingPrefix+"123")
	if err := os.MkdirAll(left, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, "half"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, seedStagingOwner), []byte(seedStagingToken), 0o600); err != nil {
		t.Fatal(err)
	}
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if _, err := os.Stat(left); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the staging directory left behind is still there: %v", err)
	}
	if got := seededFiles(t, dst); len(got) != 1 || got[0] != "a" {
		t.Errorf("the destination holds %v", got)
	}
}

// The links made are those of the manifest the copy was checked against:
// a recapture that writes a new manifest after the check does not change
// them.
func TestSeedLinksComeFromTheCheckedManifest(t *testing.T) {
	defer func(f func()) { afterSeedCheck = f }(afterSeedCheck)
	tree, manifest, marker := seedCapture(t, map[string]int{"a": 10}, map[string]int{"a": 10})
	checked := `{"format":"compile-caches","files":[{"path":"a","size":10}],"links":{"old":"a"}}`
	if err := os.WriteFile(manifest, []byte(checked), 0o644); err != nil {
		t.Fatal(err)
	}
	afterSeedCheck = func() {
		_ = os.WriteFile(manifest, []byte(`{"format":"compile-caches","files":[],"links":{"new":"b"}}`), 0o644)
	}
	dst := t.TempDir()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	if target, err := os.Readlink(filepath.Join(dst, "old")); err != nil || target != "a" {
		t.Errorf("the checked manifest's link is missing: %q, %v", target, err)
	}
	if _, err := os.Lstat(filepath.Join(dst, "new")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a link of a newer manifest was made: %v", err)
	}
}

// A strict copy that cannot make a directory or a link is refused, even
// when every listed file is in place.
func TestSeedRefusesACopyMissingADirectoryOrALink(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	for _, kind := range []string{"directory", "link"} {
		t.Run(kind, func(t *testing.T) {
			defer func(f func(string)) { afterCopyEntry = f }(afterCopyEntry)
			tree, manifest, marker := seedCapture(t, nil, nil)
			if err := os.WriteFile(manifest, []byte(`{"format":"compile-caches","files":[],"links":{"ml":"t"}}`), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(tree, 0o755); err != nil {
				t.Fatal(err)
			}
			if kind == "directory" {
				err := os.Mkdir(filepath.Join(tree, "e"), 0o755)
				if err != nil {
					t.Fatal(err)
				}
			} else if err := os.Symlink("elsewhere", filepath.Join(tree, "l")); err != nil {
				t.Fatal(err)
			}
			dst := t.TempDir()
			// Once the root is copied, the staging directory takes no
			// new entry.
			afterCopyEntry = func(rel string) {
				if rel != "." {
					return
				}
				stages, _ := filepath.Glob(filepath.Join(dst, seedStagingPrefix+"*"))
				for _, s := range stages {
					_ = os.Chmod(s, 0o555)
					t.Cleanup(func() { _ = os.Chmod(s, 0o755) })
				}
			}
			seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
			if _, err := os.Lstat(filepath.Join(dst, "ml")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a copy missing a %s was accepted (its links were made): %v", kind, err)
			}
		})
	}
}

// A seed, ordinary or of a capture, removes only the staging directories
// a seed made: an entry of the destination that only shares their prefix
// (a file, or a directory without the owner's mark, or with a mark of
// other content) stays as it was.
func TestSeedKeepsEntriesThatOnlyShareTheStagingPrefix(t *testing.T) {
	for name, args := range map[string]func(tree, manifest, marker, dst string) []string{
		"ordinary": func(tree, _, _, dst string) []string { return []string{"--from", tree, "--to", dst, "--label", "t"} },
		"of a capture": func(tree, manifest, marker, dst string) []string {
			return []string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest}
		},
	} {
		t.Run(name, func(t *testing.T) {
			tree, manifest, marker := seedCapture(t, map[string]int{"a": 10}, map[string]int{"a": 10})
			dst := t.TempDir()
			keep := map[string]string{
				seedStagingPrefix + "user-index":                 "the user's index",
				seedStagingPrefix + "dir/data":                   "the user's data",
				seedStagingPrefix + "marked/" + seedStagingOwner: "another tool's mark",
			}
			for p, c := range keep {
				full := filepath.Join(dst, filepath.FromSlash(p))
				if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(full, []byte(c), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			seedCmd(args(tree, manifest, marker, dst))
			for p, c := range keep {
				if b, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(p))); err != nil || string(b) != c {
					t.Errorf("%s: %q, %v; want %q", p, b, err, c)
				}
			}
		})
	}
}
