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
	"sync/atomic"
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
	var interleaved atomic.Bool
	seeded, done := make(chan struct{}), make(chan struct{})
	go func() { // the writer: once the seed is copying, recapture in place
		defer close(done)
		for {
			select {
			case <-seeded:
				return
			default:
			}
			if es, _ := os.ReadDir(filepath.Join(dst, "d00")); len(es) > 5 {
				break
			}
			time.Sleep(50 * time.Microsecond)
		}
		interleaved.Store(true)
		_ = os.Remove(marker)
		_ = os.RemoveAll(tree)
		write("G2")
	}()
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest})
	close(seeded)
	<-done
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
	t.Logf("writer interleaved=%v; seeded gen1=%d gen2=%d missing=%d of %d", interleaved.Load(), g1, g2, missing, n)
	if whole, none := g1 == n, missing == n; !whole && !none {
		t.Errorf("the seeded cache is partial or mixes two captures of one id: gen1=%d gen2=%d missing=%d", g1, g2, missing)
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
