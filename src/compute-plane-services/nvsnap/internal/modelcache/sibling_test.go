// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modelcache

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

var oldTime = time.Unix(1_700_000_000, 0)

func inode(t *testing.T, p string) uint64 {
	t.Helper()
	fi, err := os.Stat(p)
	must(t, err)
	return fi.Sys().(*syscall.Stat_t).Ino
}

// A key whose recipe differs from a sibling's (same tenant, same model
// version) gets a generation that shares the sibling's files: no second
// copy on disk, and a seed from it reproduces the tree.
func TestLinkFromASiblingSharesItsFilesAndSeeds(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "kworker", modelTree(t))
	before, err := s.Usage()
	must(t, err)
	sgen, sm, _ := s.Latest("kworker")
	gen, err := s.Link("kfrontend", sgen, sm)
	must(t, err)
	if g, _, ok := s.Latest("kfrontend"); !ok || g != gen {
		t.Fatalf("no generation of the linked key: %q %v", g, ok)
	}
	w := "m/weights/w-0001.safetensors"
	if inode(t, filepath.Join(sgen, TreeDir, w)) != inode(t, filepath.Join(gen, TreeDir, w)) {
		t.Fatal("the linked generation copied the file instead of sharing it")
	}
	after, err := s.Usage()
	must(t, err)
	if after-before > 1<<20 {
		t.Fatalf("usage grew by %d bytes for a linked generation of a 3 MiB tree", after-before)
	}
	dst := t.TempDir()
	must(t, Seed(gen, sm, dst))
	if b, err := os.ReadFile(filepath.Join(dst, "m/config.json")); err != nil || string(b) != `{"a":1}` {
		t.Fatalf("config.json = %q, %v", b, err)
	}
	// Evicting the sibling leaves the linked key whole.
	must(t, s.EvictKey("kworker"))
	g, m, ok := s.Latest("kfrontend")
	if !ok {
		t.Fatal("the linked key lost its generation with its sibling")
	}
	must(t, Seed(g, m, t.TempDir()))
}

// A sibling file that does not match its manifest (size or type) is not
// linked: nothing is published and no attempt is left.
func TestLinkRefusesASiblingThatDoesNotMatchItsManifest(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "kworker", modelTree(t))
	sgen, sm, _ := s.Latest("kworker")
	must(t, os.Truncate(filepath.Join(sgen, TreeDir, "m/weights/w-0001.safetensors"), 10))
	if _, err := s.Link("kfrontend", sgen, sm); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("link = %v, want ErrCorrupt", err)
	}
	if _, _, ok := s.Latest("kfrontend"); ok {
		t.Fatal("a generation was published from a bad sibling")
	}
	ents, _ := os.ReadDir(s.KeyDir("kfrontend"))
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), AttemptPrefix) {
			t.Fatalf("attempt left: %s", e.Name())
		}
	}
}

// A sibling file whose bytes changed at the same size links, but the seed
// that would serve it checks every file's sha256 and refuses: a pod never
// gets a tree that fails verification.
func TestSeedFromALinkedGenerationRefusesChangedBytes(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "kworker", modelTree(t))
	sgen, sm, _ := s.Latest("kworker")
	f := filepath.Join(sgen, TreeDir, "m/config.json")
	must(t, os.Chmod(f, 0o644))
	must(t, os.WriteFile(f, []byte(`{"a":2}`), 0o644))
	gen, err := s.Link("kfrontend", sgen, sm)
	must(t, err)
	if err := Seed(gen, sm, t.TempDir()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("seed = %v, want ErrCorrupt", err)
	}
}

// Siblings are the other keys of the same family with a complete
// generation; a key without a recorded family is nobody's sibling.
func TestSiblingsAreTheSameFamilyOnly(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	fam, other := Family("tenant:a", "ngc://m:1#init-ngc:."), Family("tenant:a", "ngc://m:2#init-ngc:.")
	for k, f := range map[string]string{"kw1": fam, "kw2": fam, "kx": other, "kold": ""} {
		harvest(t, s, k, modelTree(t))
		if f != "" {
			must(t, s.SetFamily(k, f))
		}
	}
	must(t, os.MkdirAll(s.KeyDir("kempty"), 0o755)) // no generation
	must(t, s.SetFamily("kempty", fam))
	must(t, s.SetFamily("kfe", fam))
	got := s.Siblings(fam, "kfe")
	if len(got) != 2 || got[0] != "kw1" || got[1] != "kw2" {
		t.Fatalf("siblings = %v, want [kw1 kw2]", got)
	}
	if s.FamilyOf("kold") != "" || s.FamilyOf("kw1") != fam {
		t.Fatalf("families: old %q w1 %q", s.FamilyOf("kold"), s.FamilyOf("kw1"))
	}
	if Family("tenant:a", "ngc://m:1#init-ngc:.") == Family("tenant:b", "ngc://m:1#init-ngc:.") {
		t.Fatal("the family does not depend on the tenant")
	}
	if err := s.SetFamily("kw1", "not-hex"); err == nil {
		t.Fatal("a malformed family was recorded")
	}
}

// Content compares what two trees hold, not when or by whom they were
// written; a tree missing a file (a metadata-only download) differs.
func TestContentDigest(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "ka", modelTree(t))
	src := modelTree(t)
	must(t, os.Chtimes(filepath.Join(src, "m/config.json"), oldTime, oldTime))
	harvest(t, s, "kb", src)
	small := modelTree(t)
	must(t, os.Remove(filepath.Join(small, "m/weights/w-0001.safetensors")))
	must(t, os.Remove(filepath.Join(small, "m/latest")))
	harvest(t, s, "kc", small)
	_, ma, _ := s.Latest("ka")
	_, mb, _ := s.Latest("kb")
	_, mc, _ := s.Latest("kc")
	if ContentDigest(ma) != ContentDigest(mb) {
		t.Fatal("an mtime changed the content digest")
	}
	if ContentDigest(ma) == ContentDigest(mc) {
		t.Fatal("a tree without its weights has the same content digest")
	}
}

// A tree any user can read serves a pod whatever user it runs as.
func TestWorldReadable(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "ka", modelTree(t))
	_, m, _ := s.Latest("ka")
	if WorldReadable(m) {
		t.Fatal("m/empty is 0750, yet the tree counts as world-readable")
	}
	src := modelTree(t)
	must(t, os.Chmod(filepath.Join(src, "m/empty"), 0o755))
	harvest(t, s, "kb", src)
	_, m, _ = s.Latest("kb")
	if !WorldReadable(m) {
		t.Fatal("a 0644/0755 tree is not world-readable")
	}
	src = modelTree(t)
	must(t, os.Chmod(filepath.Join(src, "m/empty"), 0o755))
	must(t, os.Chmod(filepath.Join(src, "m/config.json"), 0o600))
	harvest(t, s, "kc", src)
	_, m, _ = s.Latest("kc")
	if WorldReadable(m) {
		t.Fatal("a 0600 file counts as world-readable")
	}
}

// Usage counts a file linked into two generations once.
func TestUsageCountsAHardLinkOnce(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "ka", modelTree(t))
	one, err := s.Usage()
	must(t, err)
	gen, m, _ := s.Latest("ka")
	_, err = s.Link("kb", gen, m)
	must(t, err)
	two, err := s.Usage()
	must(t, err)
	if two >= 2*one-(1<<20) {
		t.Fatalf("usage %d with a linked copy of a %d-byte key: the shared file is counted twice", two, one)
	}
}

// A finished download is matched to a sibling's manifest by content: same
// entries, same bytes.
func TestTreeMatches(t *testing.T) {
	s := &Store{Root: t.TempDir()}
	harvest(t, s, "ka", modelTree(t))
	_, m, _ := s.Latest("ka")
	for name, tc := range map[string]struct {
		mut  func(dir string)
		want bool
	}{
		"same":        {func(string) {}, true},
		"other mtime": {func(d string) { must(t, os.Chtimes(filepath.Join(d, "m/config.json"), oldTime, oldTime)) }, true},
		"other bytes": {func(d string) { must(t, os.WriteFile(filepath.Join(d, "m/config.json"), []byte(`{"a":2}`), 0o644)) }, false},
		"a file less": {func(d string) { must(t, os.Remove(filepath.Join(d, "m/run.sh"))) }, false},
		"a file more": {func(d string) { must(t, os.WriteFile(filepath.Join(d, "m/extra"), nil, 0o644)) }, false},
		"other symlink": {func(d string) {
			must(t, os.Remove(filepath.Join(d, "m/latest")))
			must(t, os.Symlink("run.sh", filepath.Join(d, "m/latest")))
		}, false},
	} {
		d := modelTree(t)
		tc.mut(d)
		got, err := TreeMatches(d, m, 0)
		if err != nil || got != tc.want {
			t.Errorf("%s: %v (%v), want %v", name, got, err, tc.want)
		}
	}
}
