package main

import (
	"fmt"
	"io"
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

// plantJournal makes an owned aside directory under dst holding a
// journal of steps.
func plantJournal(t *testing.T, dst string, steps []seedStep) string {
	t.Helper()
	aside, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeSeedJournal(aside, seedJournal{Steps: steps}); err != nil {
		t.Fatal(err)
	}
	return aside
}

// A destination whose name holds glob characters still has its
// unfinished promotion found and undone.
func TestSeedUndoesAPromotionInADestinationNamedLikeAPattern(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "cache[1]")
	if err := os.Mkdir(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	aside := plantJournal(t, dst, nil)
	rel := filepath.Base(aside) + "/a.py"
	writeTree(t, dst, map[string]string{rel: "old module"})
	if err := writeSeedJournal2(aside, []seedStep{{From: "a.py", To: rel}}); err != nil {
		t.Fatal(err)
	}
	if err := removeSeedStaging(dst); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dst, "a.py")); err != nil || string(b) != "old module" {
		t.Errorf("a.py: %q, %v", b, err)
	}
	if left := entries(dst); len(left) != 1 {
		t.Errorf("left: %v", left)
	}
}

// writeSeedJournal2 replaces the journal in aside.
func writeSeedJournal2(aside string, steps []seedStep) error {
	if err := os.Remove(filepath.Join(aside, seedJournalFile)); err != nil {
		return err
	}
	return writeSeedJournal(aside, seedJournal{Steps: steps})
}

// A staging directory whose owner file cannot be read stops the cleanup:
// nothing is removed, and the seed is refused.
func TestSeedStopsWhenAnOwnerFileCannotBeRead(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any file")
	}
	dst := t.TempDir()
	aside := plantJournal(t, dst, nil)
	other, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	owner := filepath.Join(aside, seedStagingOwner)
	if err := os.Chmod(owner, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(owner, 0o600) })
	if err := removeSeedStaging(dst); err == nil {
		t.Error("the cleanup went on past an owner file it could not read")
	}
	for _, d := range []string{aside, other} {
		if _, err := os.Lstat(d); err != nil {
			t.Errorf("%s was removed: %v", d, err)
		}
	}
}

// A journal that was never published (a crash before its rename leaves
// only the temporary file) does not stop later seeds: no step was made.
func TestSeedCleansAJournalThatWasNeverPublished(t *testing.T) {
	dst := t.TempDir()
	aside, err := makeSeedStaging(dst)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(aside, seedJournalFile+".tmp"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeSeedStaging(dst); err != nil {
		t.Fatal(err)
	}
	if left := entries(dst); len(left) != 0 {
		t.Errorf("left: %v", left)
	}
}

// Undoing a journal never follows a link the destination holds out of
// it: a step whose path runs through a symbolic link is refused, and
// what the link points at is untouched.
func TestSeedJournalUndoStaysUnderTheDestination(t *testing.T) {
	dst := t.TempDir()
	outside := t.TempDir()
	writeTree(t, outside, map[string]string{"a.py": "outside"})
	if err := os.Symlink(outside, filepath.Join(dst, "link")); err != nil {
		t.Fatal(err)
	}
	aside := plantJournal(t, dst, []seedStep{{From: "a.py", To: "link/a.py"}})
	if err := removeSeedStaging(dst); err == nil {
		t.Error("an undo through a link out of the destination was made")
	}
	if b, err := os.ReadFile(filepath.Join(outside, "a.py")); err != nil || string(b) != "outside" {
		t.Errorf("outside: %q, %v", b, err)
	}
	if _, err := os.Lstat(filepath.Join(aside, seedJournalFile)); err != nil {
		t.Errorf("the journal was removed: %v", err)
	}
}

// A promotion whose journal cannot be removed is not reported as seeded:
// the next seed undoes it from the journal.
func TestSeedWithAJournalItCannotRemoveIsNotReported(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes from any directory")
	}
	defer func(f func(string, string) error) { beforeSeedRename = f }(beforeSeedRename)
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module"})
	var aside string
	beforeSeedRename = func(_, to string) error {
		if aside == "" {
			// The first rename sets a.py aside, into the directory that
			// holds the journal; from the second on, nothing can be
			// removed from it.
			aside = filepath.Dir(to)
			t.Cleanup(func() { _ = os.Chmod(aside, 0o700) })
			return nil
		}
		return os.Chmod(aside, 0o500)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	seed(t, tree, manifest, marker, dst)
	os.Stdout = stdout
	_ = w.Close()
	out, _ := io.ReadAll(r)
	// (The closing "seeded" count line is printed on refusals too:
	// P3-2, a listed follow-up.)
	if !strings.Contains(string(out), "is not seeded") {
		t.Errorf("reported: %s", out)
	}
	_ = os.Chmod(aside, 0o700)
	beforeSeedRename = func(string, string) error { return nil }
	_ = os.Remove(marker)
	seed(t, tree, manifest, marker, dst)
	if b, err := os.ReadFile(filepath.Join(dst, "a.py")); err != nil || string(b) != "old module" {
		t.Errorf("a.py after the next seed: %q, %v", b, err)
	}
}

// A planted journal whose steps run through links the destination holds
// changes nothing outside it, and nothing inside either: a symlinked
// directory on a rename's path, a change on a final link, and a change
// through a symlinked directory each refuse the whole replay (the valid
// step beside them is not made), and the files the links point at keep
// their contents and modes.
func TestSeedJournalReplayNeverFollowsLinks(t *testing.T) {
	for name, bad := range map[string]seedStep{
		"rename through a linked directory":  {From: "in.py", To: "linkdir/x"},
		"change on a final link":             {To: "linkfile", Meta: &seedMeta{Mode: 0o644}},
		"change through a linked directory":  {To: "linkdir/sub", Meta: &seedMeta{Mode: 0o777}},
		"change on a link that stays inside": {To: "linkin", Meta: &seedMeta{Mode: 0o777}},
	} {
		t.Run(name, func(t *testing.T) {
			dst := t.TempDir()
			outside := t.TempDir()
			writeTree(t, outside, map[string]string{"x": "outside", "sub/f": "outside"})
			for p, m := range map[string]os.FileMode{"x": 0o600, "sub": 0o700} {
				if err := os.Chmod(filepath.Join(outside, p), m); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(outside, filepath.Join(dst, "linkdir")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(outside, "x"), filepath.Join(dst, "linkfile")); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(dst, "real"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("real", filepath.Join(dst, "linkin")); err != nil {
				t.Fatal(err)
			}
			aside, err := makeSeedStaging(dst)
			if err != nil {
				t.Fatal(err)
			}
			writeTree(t, aside, map[string]string{"b.py": "set aside"})
			good := seedStep{From: "b.py", To: filepath.Base(aside) + "/b.py"}
			if err := writeSeedJournal(aside, seedJournal{Steps: []seedStep{good, bad}}); err != nil {
				t.Fatal(err)
			}
			was := snapshot(t, outside)
			if err := removeSeedStaging(dst); err == nil {
				t.Error("a journal with a step through a link was replayed")
			}
			sameSnapshot(t, snapshot(t, outside), was)
			if fi, err := os.Stat(filepath.Join(dst, "real")); err != nil || fi.Mode().Perm() != 0o700 {
				t.Errorf("the directory a link inside points at: %v, %v", fi.Mode(), err)
			}
			if _, err := os.Lstat(filepath.Join(dst, "b.py")); err == nil {
				t.Error("part of the journal was replayed")
			}
			if _, err := os.Lstat(filepath.Join(dst, "in.py")); err == nil {
				t.Error("a file was moved in from outside")
			}
		})
	}
}

// A journal whose paths are not clean (a ".." inside, a doubled slash) is
// not replayed: every path is relative, clean and under the destination.
func TestSeedJournalPathsAreClean(t *testing.T) {
	for _, q := range []string{"sub/../a.py", "sub//a.py", "./a.py"} {
		dst := t.TempDir()
		// A step that would be made: b.py is there, q is not.
		writeTree(t, dst, map[string]string{"b.py": "kept", "sub/own": "own"})
		plantJournal(t, dst, []seedStep{{From: q, To: "b.py"}})
		if err := removeSeedStaging(dst); err == nil {
			t.Errorf("a journal with path %q was replayed", q)
		}
		if b, err := os.ReadFile(filepath.Join(dst, "b.py")); err != nil || string(b) != "kept" {
			t.Errorf("%q: b.py moved: %q, %v", q, b, err)
		}
	}
}
