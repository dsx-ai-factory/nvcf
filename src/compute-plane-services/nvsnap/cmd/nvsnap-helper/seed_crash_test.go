package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A helper killed mid-promotion (state on disk captured at the
// 3rd rename: a.py set aside and replaced, z.bin not yet). The restarted
// init container's cleanup then deletes the set-aside originals and leaves
// a destination mixing both generations.
func TestSeedKilledMidPromotionIsUndoneByTheNextSeed(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module", "z.bin": "new z"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module", "z.bin": "old z"})
	crash := filepath.Join(t.TempDir(), "crash")
	n := 0
	beforeSeedRename = func(from, to string) error {
		if n++; n == 3 {
			if out, err := exec.Command("cp", "-a", dst, crash).CombinedOutput(); err != nil {
				t.Fatalf("snapshot: %v %s", err, out)
			}
		}
		return nil
	}
	seed(t, tree, manifest, marker, dst)
	beforeSeedRename = func(string, string) error { return nil }
	t.Logf("on disk at the kill: %v", entries(crash))
	// The init container restarts; the capture was withdrawn meanwhile
	// (marker gone): the seed refuses, but its cleanup runs first.
	_ = os.Remove(marker)
	seed(t, tree, manifest, marker, crash)
	var all []string
	lost := true
	for _, p := range entries(crash) {
		b, err := os.ReadFile(filepath.Join(crash, p))
		if err == nil {
			all = append(all, p+"="+string(b))
			if string(b) == "old module" {
				lost = false
			}
		}
	}
	t.Logf("after restart: %s", strings.Join(all, ", "))
	if lost {
		t.Errorf("the original a.py was deleted by the restart's cleanup")
	}
	a, _ := os.ReadFile(filepath.Join(crash, "a.py"))
	z, _ := os.ReadFile(filepath.Join(crash, "z.bin"))
	if string(a) == "new module" && string(z) == "old z" {
		t.Errorf("destination mixes generations after a refused seed: a.py=%q z.bin=%q", a, z)
	}
}

// A promotion left part made whose undo cannot be completed at the next
// start is kept whole, journal and all: nothing is removed, nothing is
// seeded, and the destination is left as it is.
func TestSeedKeepsAnUnfinishedPromotionItCannotUndo(t *testing.T) {
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	defer func(f func(string, string) error) { beforeSeedUndo = f }(beforeSeedUndo)
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module", "z.bin": "new z"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module", "z.bin": "old z"})
	beforeSeedRename = func(string, string) error { return nil }
	n := 0
	beforeSeedRename = func(string, string) error {
		if n++; n == 3 {
			return fmt.Errorf("no space left (injected)")
		}
		return nil
	}
	beforeSeedUndo = func(string, string) error { return fmt.Errorf("undo refused (injected)") }
	seed(t, tree, manifest, marker, dst)
	beforeSeedRename = func(string, string) error { return nil }
	was := snapshot(t, dst)
	seed(t, tree, manifest, marker, dst) // its undo still fails
	sameSnapshot(t, snapshot(t, dst), was)
	// What was set aside keeps its name, beside the journal.
	kept := false
	for _, p := range entries(dst) {
		if filepath.Base(p) == "a.py" && strings.HasPrefix(p, seedStagingPrefix) {
			if b, _ := os.ReadFile(filepath.Join(dst, p)); string(b) == "old module" {
				kept = true
			}
		}
	}
	if !kept {
		t.Errorf("the replaced a.py is not kept under its name: %v", entries(dst))
	}
	beforeSeedUndo = func(string, string) error { return nil }
	_ = os.Remove(marker)
	seed(t, tree, manifest, marker, dst) // undone now; refused
	for p, want := range map[string]string{"a.py": "old module", "z.bin": "old z"} {
		if b, err := os.ReadFile(filepath.Join(dst, p)); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v; want %q", p, b, err, want)
		}
	}
	if left := entries(dst); len(left) != 2 {
		t.Errorf("left after the undo: %v", left)
	}
}

// A journal whose paths leave the destination is not followed.
func TestSeedJournalPathsStayInTheDestination(t *testing.T) {
	dst := t.TempDir()
	aside, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	writeTree(t, outside, map[string]string{"precious": "p"})
	j := seedJournal{Steps: []seedStep{{From: "x", To: "../" + filepath.Base(outside) + "/precious"}}}
	if err := writeSeedJournal(aside, j); err != nil {
		t.Fatal(err)
	}
	if err := removeSeedStaging(dst); err == nil {
		t.Error("a journal leaving the destination was accepted")
	}
	if b, err := os.ReadFile(filepath.Join(outside, "precious")); err != nil || string(b) != "p" {
		t.Errorf("outside the destination: %q, %v", b, err)
	}
	if _, err := os.Lstat(filepath.Join(aside, seedJournalFile)); err != nil {
		t.Errorf("the journal was removed: %v", err)
	}
}
