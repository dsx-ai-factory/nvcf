package main

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Kill the helper before every rename of a promotion (state captured with
// cp -a, as the existing crash test does), restart with the capture
// withdrawn, and require the destination identical to the original.
func TestSeedKilledBeforeAnyRenameIsUndone(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	files := map[string]string{"a.py": "new module", "kernels/k.so": "new kernel", "kernels/old.so": "new old", "z.bin": "new z", "n/new": "nn"}
	for kill := 1; kill <= 9; kill++ {
		tree, manifest, marker := seedContents(t, files)
		dst := t.TempDir()
		writeTree(t, dst, map[string]string{"a.py": "old module", "kernels/old.so": "old kernel", "own": "the engine's", "z.bin": "old z"})
		_ = os.Chmod(filepath.Join(dst, "kernels"), 0o750)
		was := snapshot(t, dst)
		crash := filepath.Join(t.TempDir(), "crash")
		n := 0
		beforeSeedRename = func(string, string) error {
			if n++; n == kill {
				if out, err := exec.Command("cp", "-a", dst, crash).CombinedOutput(); err != nil {
					t.Fatalf("snapshot: %v %s", err, out)
				}
			}
			return nil
		}
		seed(t, tree, manifest, marker, dst)
		beforeSeedRename = func(string, string) error { return nil }
		if _, err := os.Stat(crash); err != nil {
			continue // fewer renames than kill
		}
		_ = os.Remove(marker)
		seed(t, tree, manifest, marker, crash)
		sameSnapshot(t, snapshot(t, crash), was)
	}
}

// An empty journal (a helper killed while writing it, as one written in
// place could be left) means no step was made: steps start only after
// the journal is synced. The next seed discards it and seeds.
func TestSeedAfterAnIncompleteJournalSeeds(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module"})
	stage, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	writeTree(t, stage, map[string]string{"a.py": "new module"}) // the staged copy
	aside, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	// Killed after OpenFile, before Write.
	if err := os.WriteFile(filepath.Join(aside, seedJournalFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for restart := 0; restart < 2; restart++ {
		seed(t, tree, manifest, marker, dst)
	}
	if b, _ := os.ReadFile(filepath.Join(dst, "a.py")); string(b) != "new module" {
		t.Errorf("a.py after two restarts: %q; want the seed made", b)
	}
	var left []string
	for _, p := range entries(dst) {
		if strings.HasPrefix(p, seedStagingPrefix) {
			left = append(left, p)
		}
	}
	if len(left) != 0 {
		t.Errorf("staging kept forever: %v", left)
	}
}

// Kill during the undo of a failed promotion, at every undo rename.
func TestSeedKilledDuringTheUndoIsUndone(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	defer func(f func(string, string) error) { beforeSeedUndo = f }(beforeSeedUndo)
	files := map[string]string{"a.py": "new module", "kernels/k.so": "new kernel", "kernels/old.so": "new old", "z.bin": "new z", "n/new": "nn"}
	for kill := 1; kill <= 8; kill++ {
		tree, manifest, marker := seedContents(t, files)
		dst := t.TempDir()
		writeTree(t, dst, map[string]string{"a.py": "old module", "kernels/old.so": "old kernel", "own": "the engine's", "z.bin": "old z"})
		_ = os.Chmod(filepath.Join(dst, "kernels"), 0o750)
		was := snapshot(t, dst)
		crash := filepath.Join(t.TempDir(), "crash")
		n, m := 0, 0
		beforeSeedRename = func(string, string) error {
			if n++; n == 7 {
				return os.ErrPermission
			}
			return nil
		}
		beforeSeedUndo = func(string, string) error {
			if m++; m == kill {
				if out, err := exec.Command("cp", "-a", dst, crash).CombinedOutput(); err != nil {
					t.Fatalf("snapshot: %v %s", err, out)
				}
			}
			return nil
		}
		seed(t, tree, manifest, marker, dst)
		beforeSeedRename = func(string, string) error { return nil }
		beforeSeedUndo = func(string, string) error { return nil }
		sameSnapshot(t, snapshot(t, dst), was)
		if _, err := os.Stat(crash); err != nil {
			continue
		}
		_ = os.Remove(marker)
		seed(t, tree, manifest, marker, crash)
		sameSnapshot(t, snapshot(t, crash), was)
	}
}

// A seed's staging, kept or left (owner file, journal, set-aside files),
// is never listed in the index or moved into place by a promotion.
func TestSeedStagingIsNeverListedOrPromoted(t *testing.T) {
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{
		"a.py": "module",
		seedStagingPrefix + "1/" + seedStagingOwner: seedStagingToken,
		seedStagingPrefix + "1/" + seedJournalFile:  "{}",
		seedStagingPrefix + "1/a.py":                "kept",
	})
	if got := listFiles(dst, ""); len(got) != 1 || got[0] != "a.py" {
		t.Errorf("listed: %v", got)
	}
	stage := t.TempDir()
	writeTree(t, stage, map[string]string{"b.py": "new", seedStagingPrefix + "2/" + seedJournalFile: "{}"})
	var j seedJournal
	if err := j.plan(dst, stage, filepath.Join(dst, "aside"), dst, true); err != nil {
		t.Fatal(err)
	}
	for _, s := range j.Steps {
		if strings.Contains(s.From+s.To, seedStagingPrefix+"2") {
			t.Errorf("a step moves another seed's staging: %+v", s)
		}
	}
}

// A source holding a seed's staging below its root (a journal and its
// set-aside files) is seeded without it, whether the directory above it
// is new to the destination (moved whole) or merged into one it has.
func TestSeedNeverInstallsNestedStaging(t *testing.T) {
	for name, existing := range map[string]bool{"new ancestor": false, "existing ancestor": true} {
		t.Run(name, func(t *testing.T) {
			tree, _, marker := seedContents(t, map[string]string{"cache/x.py": "module"})
			writeTree(t, tree, map[string]string{
				"cache/" + seedStagingPrefix + "old/" + seedJournalFile: `{"steps":[]}`,
				"cache/" + seedStagingPrefix + "old/a.py":               "set aside",
			})
			dst := t.TempDir()
			if existing {
				writeTree(t, dst, map[string]string{"cache/own": "the engine's"})
			}
			seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1"})
			if b, err := os.ReadFile(filepath.Join(dst, "cache", "x.py")); err != nil || string(b) != "module" {
				t.Fatalf("not seeded: %q, %v", b, err)
			}
			if _, err := os.Lstat(filepath.Join(dst, "cache", seedStagingPrefix+"old")); err == nil {
				t.Errorf("nested staging installed: %v", entries(dst))
			}
		})
	}
}

// A seed over a link of another target leaves the link pointing where
// the manifest says.
func TestSeedReplacesALinkOfAnotherTarget(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"new.so": "new kernel"})
	if err := os.WriteFile(manifest, []byte(`{"format":"compile-caches","files":[{"path":"new.so","size":10}],"links":{"current":"new.so"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"old.so": "old kernel"})
	if err := os.Symlink("old.so", filepath.Join(dst, "current")); err != nil {
		t.Fatal(err)
	}
	seed(t, tree, manifest, marker, dst)
	if got, err := os.Readlink(filepath.Join(dst, "current")); err != nil || got != "new.so" {
		t.Errorf("current -> %q, %v; want new.so", got, err)
	}
}

// A helper killed right after it began the journal (only the temporary
// file is there) leaves no step made: the retry seeds.
func TestSeedRetryAfterAKillAtTheJournalSeeds(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module"})
	stage, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	writeTree(t, stage, map[string]string{"a.py": "new module"})
	aside, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(aside, seedJournalFile+".tmp"), []byte(`{"ste`), 0o600); err != nil {
		t.Fatal(err)
	}
	seed(t, tree, manifest, marker, dst)
	if b, err := os.ReadFile(filepath.Join(dst, "a.py")); err != nil || string(b) != "new module" {
		t.Errorf("a.py after the retry: %q, %v; want the seed made", b, err)
	}
	for _, p := range entries(dst) {
		if strings.HasPrefix(p, seedStagingPrefix) {
			t.Errorf("staging left: %s", p)
		}
	}
}

// A refused seed (its capture withdrawn) leaves the destination exactly
// as it was (its root's mode, its index, what it holds), logs the
// refusal and never "seeded": the engine starts cold.
func TestSeedRefusedLeavesTheDestinationAndSaysSo(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old", "idx": "an older index\n"})
	if err := os.Chmod(dst, 0o750); err != nil {
		t.Fatal(err)
	}
	was := snapshot(t, dst)
	_ = os.Remove(marker)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	seedCmd([]string{"--from", tree, "--to", dst, "--label", "t", "--marker", marker, "--deadline", "1", "--links", manifest, "--index", "idx"})
	os.Stdout = stdout
	_ = w.Close()
	out, _ := io.ReadAll(r)
	if fi, err := os.Stat(dst); err != nil || fi.Mode().Perm() != 0o750 {
		t.Errorf("the destination's mode: %v, %v; want 0750", fi.Mode().Perm(), err)
	}
	sameSnapshot(t, snapshot(t, dst), was)
	if strings.Contains(string(out), "nvsnap: seeded") || !strings.Contains(string(out), "is not seeded") {
		t.Errorf("reported: %s", out)
	}
}
