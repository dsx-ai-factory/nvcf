// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

// Eleventh pass (#4140), missing tests: the seed leaves one complete,
// verified generation in the cachedir, or nothing. Each fails on
// a4ced9b26.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const g1, g2 = "11111111111111111111111111111111", "22222222222222222222222222222222"

// capture is a cold namespace capture of generation g1 as the agent
// publishes it: tree, manifest (sha256 per file, links) and marker.
type capture struct{ tree, manifest, marker string }

func manifestOf(t *testing.T, gen string, files, links map[string]string) []byte {
	t.Helper()
	type file struct {
		Path   string `json:"path"`
		Size   int    `json:"size"`
		Sha256 string `json:"sha256"`
	}
	m := struct {
		Files []file            `json:"files"`
		Links map[string]string `json:"links"`
		Gen   string            `json:"gen"`
	}{Links: links, Gen: gen}
	for p, b := range files {
		sum := sha256.Sum256([]byte(b))
		m.Files = append(m.Files, file{p, len(b), hex.EncodeToString(sum[:])})
	}
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func publishCapture(t *testing.T, files, links map[string]string) capture {
	gen := g1
	t.Helper()
	dir := t.TempDir()
	c := capture{filepath.Join(dir, "tree"), filepath.Join(dir, "nvsnap-cachedir.json"), filepath.Join(t.TempDir(), "ready-"+gen)}
	for p, b := range files {
		put(t, filepath.Join(c.tree, p), b)
	}
	put(t, c.manifest, string(manifestOf(t, gen, files, links)))
	put(t, c.marker, "")
	return c
}

func put(t *testing.T, p, b string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(b), 0o644); err != nil {
		t.Fatal(err)
	}
}

func seedArgs(c capture, dst string) []string {
	return []string{"seed", "--from", c.tree, "--to", dst, "--label", "test", "--index", ".nvsnap-seeded",
		"--marker", c.marker, "--deadline", "2", "--links", c.manifest, "--keep-owners", "--fail-once"}
}

// oneGenerationOrCold checks dst holds exactly want (files and links) or
// nothing at all, the seed's own dot files aside.
func oneGenerationOrCold(t *testing.T, dst string, want, links map[string]string) {
	t.Helper()
	got := map[string]string{}
	_ = filepath.WalkDir(dst, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == dst || d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(dst, p)
		if strings.HasPrefix(filepath.Base(rel), ".nvsnap-") {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			target, _ := os.Readlink(p)
			got[rel] = "-> " + target
			return nil
		}
		b, _ := os.ReadFile(p) //nolint:gosec // the test's own temp tree
		got[rel] = string(b)
		return nil
	})
	if len(got) == 0 {
		return // cold
	}
	all := map[string]string{}
	for p, b := range want {
		all[p] = b
	}
	for p, target := range links {
		all[p] = "-> " + target
	}
	if len(got) != len(all) {
		t.Errorf("the cachedir holds %d entries, want %d or none: %v", len(got), len(all), got)
	}
	for p, b := range all {
		if got[p] != b {
			t.Errorf("%s = %.16q, want %.16q (one generation, or cold)", p, got[p], b)
		}
	}
}

var (
	filesG1 = map[string]string{"cache/torchinductor/a.py": "g1-a", "cache/torchinductor/b.so": "g1-b"}
	linksG1 = map[string]string{"cache/torchinductor/cur": "a.py"}
	filesG2 = map[string]string{"cache/torchinductor/a.py": "g2-a", "cache/torchinductor/c.so": "g2-c"}
	linksG2 = map[string]string{"cache/torchinductor/next": "c.so"}
)

// The agent starts refilling the capture just before the helper reads its
// manifest: the manifest is gone and the tree half written.
func TestSeedInterruptedBeforeItsManifestRead(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	if err := os.Remove(c.manifest); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(c.tree, "cache", "torchinductor", "b.so")); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	_ = seedCmd(seedArgs(c, dst)[1:])
	oneGenerationOrCold(t, dst, filesG1, linksG1)
}

// serveManifest makes p a FIFO whose successive reads get bodies in
// order, the last one again past them: each read of the manifest is a
// moment the helper can be interrupted at. The returned func stops it
// and reports how many reads were served.
func serveManifest(t *testing.T, p string, bodies ...[]byte) func() int {
	t.Helper()
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(p, 0o644); err != nil {
		t.Fatal(err)
	}
	stop, done := make(chan struct{}), make(chan int, 1)
	// The helper runs in this process: a read is over once no
	// descriptor of it names p. One blocked opening p has none yet.
	reading := func() bool {
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, fd := range fds {
			if l, _ := os.Readlink("/proc/self/fd/" + fd.Name()); l == p {
				return true
			}
		}
		return false
	}
	// wait polls until cond holds; false once stopped.
	wait := func(cond func() bool) bool {
		for !cond() {
			select {
			case <-stop:
				return false
			case <-time.After(time.Millisecond):
			}
		}
		return true
	}
	go func() {
		served := 0
		defer func() { done <- served }()
		for {
			// A writer can open p once a reader is opening it.
			var f *os.File
			if !wait(func() bool {
				f, _ = os.OpenFile(p, os.O_WRONLY|syscall.O_NONBLOCK, 0)
				return f != nil
			}) {
				return
			}
			_, _ = f.Write(bodies[min(served, len(bodies)-1)])
			// Read whole: the reader holds its descriptor, and the next
			// writer is not this reader's.
			drained := wait(func() bool {
				n, err := unix.IoctlGetInt(int(f.Fd()), unix.TIOCINQ) // FIONREAD
				return err != nil || n == 0
			})
			_ = f.Close()
			served++
			if !drained || !wait(func() bool { return !reading() }) {
				return
			}
		}
	}()
	return func() int { close(stop); return <-done }
}

// Interrupted between its final check and making the links: the capture
// moves to generation 2 there. The cachedir holds generation 1 whole, its
// links included, or nothing; never generation 2's links on generation
// 1's files.
func TestSeedInterruptedBetweenItsCheckAndTheLinks(t *testing.T) {
	c := publishCapture(t, filesG1, linksG1)
	m1, m2 := manifestOf(t, g1, filesG1, linksG1), manifestOf(t, g2, filesG2, linksG2)
	// a4ced9b26 reads the manifest three times: before the copy, after
	// it, and for the links.
	stop := serveManifest(t, c.manifest, m1, m1, m2)
	dst := t.TempDir()
	err := seedCmd(seedArgs(c, dst)[1:])
	if n := stop(); n != 1 {
		t.Errorf("%d manifest reads, want 1: each is a moment the capture may change", n)
	}
	// Read once, the manifest never changed for the seed: generation 1
	// is seeded whole.
	if err != nil {
		t.Errorf("seed: %v", err)
	}
	if b, rerr := os.ReadFile(filepath.Join(dst, "cache", "torchinductor", "b.so")); rerr != nil || string(b) != "g1-b" {
		t.Errorf("generation 1 not seeded: %q %v", b, rerr)
	}
	oneGenerationOrCold(t, dst, filesG1, linksG1)
}

// A short write on a compiled library (here the file size limit) never
// leaves the truncated file where the engine's loader reads it.
func TestSeedShortWriteNeverReachesTheLoader(t *testing.T) {
	lib := strings.Repeat("\x7fELF", 16<<10) // 64 KiB
	files := map[string]string{"cache/torchinductor/a.py": "g1-a", "cache/torchinductor/lib.so": lib}
	c := publishCapture(t, files, nil)
	dst := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// ulimit -f 8: writes past 4 KiB (512-byte blocks) or 8 KiB fail
	// with EFBIG; the helper ignores SIGXFSZ as any Go program does.
	cmd := exec.CommandContext(t.Context(), "sh", append([]string{"-c", `ulimit -f 8 && exec "$0" "$@"`, self}, seedArgs(c, dst)...)...) //nolint:gosec // re-executes this test binary as the helper
	cmd.Env = append(os.Environ(), "NVSNAP_HELPER_AS_MAIN=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Errorf("the helper exited 0 after a short write: %v\n%s", err, out)
	}
	// The limit took: the write of lib.so failed (not ulimit, nor a
	// panic before the copy).
	if !strings.Contains(string(out), "lib.so") || !strings.Contains(string(out), "file too large") {
		t.Errorf("no short write of lib.so in the helper's output:\n%s", out)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "cache", "torchinductor", "lib.so")); err == nil && string(b) != lib {
		t.Errorf("the loader can see a truncated lib.so: %d of %d bytes\n%s", len(b), len(lib), out)
	}
	oneGenerationOrCold(t, dst, files, nil)
}
