// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"
)

// withOpenat2 makes openat2 fail with errno, as a kernel without it
// (ENOSYS) or a seccomp profile that denies it (ENOSYS or EPERM) does,
// and counts the calls.
func withOpenat2(t *testing.T, errno unix.Errno) *atomic.Int64 {
	t.Helper()
	calls := new(atomic.Int64)
	prev := openat2
	openat2 = func(int, string, *unix.OpenHow) (int, error) {
		calls.Add(1)
		return -1, errno
	}
	openat2Missing.Store(false)
	t.Cleanup(func() {
		openat2 = prev
		openat2Missing.Store(false)
	})
	return calls
}

// Without openat2 a seed still promotes, undoes a killed promotion and
// refuses a journal through a link: paths are walked one component at a
// time from the root, no link followed. openat2 is tried once.
func TestSeedWithoutOpenat2(t *testing.T) {
	for _, errno := range []unix.Errno{unix.ENOSYS, unix.EPERM} {
		t.Run(errno.Error(), func(t *testing.T) {
			calls := withOpenat2(t, errno)
			t.Run("promotion", TestSeedAcceptedReplacesWhatItCopies)
			t.Run("promotion over directories", TestSeedPromotionThatFailsGivesMergedDirectoriesTheirMode)
			t.Run("failed part way is undone", TestSeedPromotionThatFailsPartWayIsUndone)
			t.Run("killed then undone", TestSeedKilledMidPromotionIsUndoneByTheNextSeed)
			t.Run("killed during the undo", TestSeedKilledDuringTheUndoIsUndone)
			t.Run("replay through a link", TestSeedJournalReplayNeverFollowsLinks)
			t.Run("move through a link", TestSeedDoesNotMoveThroughALink)
			if n := calls.Load(); n != 1 {
				t.Errorf("openat2 was tried %d times; want once", n)
			}
		})
	}
}

// The walk reaches what is under the root and refuses a link anywhere on
// the way, as openat2 with RESOLVE_NO_SYMLINKS does (ELOOP), and ".."
// as RESOLVE_BENEATH does (EXDEV).
func TestBeneathWalkRefusesLinks(t *testing.T) {
	withOpenat2(t, unix.ENOSYS)
	root := t.TempDir()
	outside := t.TempDir()
	writeTree(t, root, map[string]string{"d/e/f": "in"})
	writeTree(t, outside, map[string]string{"x": "out", "sub/y": "out"})
	for link, target := range map[string]string{
		"out":      outside,
		"outfile":  filepath.Join(outside, "x"),
		"d/in":     "e",
		"d/inf":    "e/f",
		"dangling": "nowhere",
	} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	b, err := openBeneath(root)
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	for _, tc := range []struct {
		rel   string
		flags int
		want  error
	}{
		{".", unix.O_PATH | unix.O_DIRECTORY, nil},
		{"d", unix.O_PATH | unix.O_DIRECTORY, nil},
		{"d/e", unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW, nil},
		{"d/e/f", unix.O_RDONLY, nil},
		{"d/e/f", unix.O_PATH, nil},
		{"d/missing", unix.O_PATH, unix.ENOENT},
		{"d/missing/x", unix.O_PATH | unix.O_DIRECTORY, unix.ENOENT},
		{"out", unix.O_PATH | unix.O_DIRECTORY, unix.ELOOP},
		{"out", unix.O_PATH, unix.ELOOP},
		{"out/sub", unix.O_PATH | unix.O_DIRECTORY, unix.ELOOP},
		{"out/sub/y", unix.O_RDONLY, unix.ELOOP},
		{"outfile", unix.O_RDONLY, unix.ELOOP},
		{"outfile", unix.O_PATH, unix.ELOOP},
		{"d/in", unix.O_PATH | unix.O_DIRECTORY, unix.ELOOP},
		{"d/in", unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW, unix.ELOOP},
		{"d/in/f", unix.O_RDONLY, unix.ELOOP},
		{"d/inf", unix.O_PATH, unix.ELOOP},
		{"dangling", unix.O_PATH, unix.ELOOP},
		{"..", unix.O_PATH | unix.O_DIRECTORY, unix.EXDEV},
		{"d/../..", unix.O_PATH | unix.O_DIRECTORY, unix.EXDEV},
	} {
		fd, err := b.open(tc.rel, tc.flags)
		if err == nil {
			_ = unix.Close(fd)
		}
		if tc.want == nil && err != nil || tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("open %s (%#x): %v; want %v", tc.rel, tc.flags, err, tc.want)
		}
	}
}

// A move that makes no step (its first open fails) leaves nothing behind:
// no staging copy, no aside and no journal; the destination is as it was
// and the next seed seeds.
func TestSeedWhoseMoveMakesNothingKeepsNothing(t *testing.T) {
	tree, manifest, marker := seedContents(t, map[string]string{"a.py": "new module"})
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"a.py": "old module"})
	was := snapshot(t, dst)
	withOpenat2(t, unix.EIO) // neither ENOSYS nor EPERM: no walk, every open fails
	seed(t, tree, manifest, marker, dst)
	if left, _ := filepath.Glob(filepath.Join(dst, seedStagingPrefix+"*")); len(left) != 0 {
		t.Errorf("kept after a move that made nothing: %v", left)
	}
	sameSnapshot(t, snapshot(t, dst), was)
	openat2 = unix.Openat2
	seed(t, tree, manifest, marker, dst)
	if b, err := os.ReadFile(filepath.Join(dst, "a.py")); err != nil || string(b) != "new module" {
		t.Errorf("the next seed: a.py %q, %v", b, err)
	}
}

// A change counts as made once it is tried, even when it fails (it may
// be part made: an owner set, a mode not): a run whose first step is a
// failed change is undone, never treated as one that made nothing.
func TestSeedRunCountsAFailedChangeAsMade(t *testing.T) {
	root := t.TempDir()
	j := seedJournal{Steps: []seedStep{{To: "missing", Src: ".", Meta: &seedMeta{Mode: 0o755}}}}
	made, err := j.run(root, true)
	if err == nil || made != 1 {
		t.Errorf("run: made %d, %v; want 1 and an error", made, err)
	}
}
