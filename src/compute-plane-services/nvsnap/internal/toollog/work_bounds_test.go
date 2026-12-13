// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package toollog

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

// treeSize is the bytes and regular files under dir.
func treeSize(t *testing.T, dir string) (total int64, files int) {
	t.Helper()
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if fi, ierr := d.Info(); ierr == nil {
				total += fi.Size()
				files++
			}
		}
		return nil
	})
	return total, files
}

// Work directories count toward the directory's caps. Those a crash left
// (no run of this process owns them) are pruned oldest first with the
// rest; a running tool's files are counted and never pruned.
func TestWork_CountsTowardTheBounds(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(Configure(root, "n0"))
	ctx := WithRecord(context.Background(), "ck1")
	big := make([]byte, 40<<20)
	// Eight restores that crashed with a 40 MiB restore.log: an earlier
	// process made their work directories, so none is owned now.
	for i := range 8 {
		d := filepath.Join(root, WorkDir, "ck1.restore.crashed"+string(rune('a'+i)))
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "restore.log"), big, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	live, err := NewWork(ctx, "restore")
	if err != nil {
		t.Fatal(err)
	}
	defer live.Remove()
	if err := os.WriteFile(live.File("restore.log"), make([]byte, 10<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 6<<20)
	for range 50 {
		WriteBytes(ctx, "step", chunk)
	}
	if total, files := treeSize(t, root); total > MaxTotalBytes || files > MaxFiles {
		t.Errorf("the directory holds %d bytes in %d files, .work included: over %d bytes or %d files", total, files, MaxTotalBytes, MaxFiles)
	}
	if fi, err := os.Stat(live.File("restore.log")); err != nil || fi.Size() != 10<<20 {
		t.Errorf("a running tool's log was pruned: %v %v", fi, err)
	}
}

// A work directory that cannot be made names the tool log by its code,
// not UNKNOWN: the restore or net-unlock that needed it says why.
func TestNewWork_UnwritableHasACode(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes a 0500 directory")
	}
	root := t.TempDir()
	t.Cleanup(Configure(root, "n0"))
	if err := os.Chmod(root, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0o700) })
	_, err := NewWork(context.Background(), "restore")
	if err == nil {
		t.Fatal("a work directory made in a read-only tool log")
	}
	if c := report.CodeOf(err, report.Unknown).String(); c != "TOOL_LOG_UNWRITABLE" {
		t.Errorf("code %s, want TOOL_LOG_UNWRITABLE", c)
	}
	if strings.Contains(err.Error(), root) {
		t.Errorf("the error's text names the path: %q", err.Error())
	}
}

// Probe proves a directory takes a directory and a file, and leaves
// nothing behind.
func TestProbe(t *testing.T) {
	dir := t.TempDir()
	if err := Probe(dir); err != nil {
		t.Fatalf("a writable directory: %v", err)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Errorf("Probe left %v", ents)
	}
	if os.Geteuid() == 0 {
		t.Skip("root writes a 0500 directory")
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if err := Probe(dir); err == nil {
		t.Error("a directory it cannot write passed")
	}
}
