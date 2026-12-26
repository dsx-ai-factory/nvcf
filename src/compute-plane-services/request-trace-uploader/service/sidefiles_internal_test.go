// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"path/filepath"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/segment"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

func writeSideFile(t *testing.T, dir, prefix string) string {
	t.Helper()
	w, err := segment.NewSideWriter(dir, prefix)
	if err != nil {
		t.Fatal(err)
	}
	path, err := w.Write([][]byte{[]byte(uploadertest.RequestEnd("side", 5))})
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// A side file is complete when it appears, so the disk guard may evict it
// like any closed segment, even when it is the only one of its family.
func TestEvictionListsASideFile(t *testing.T) {
	f := newEvictionFixture(t)
	f.u.ext = Extension{SidePrefixes: []string{"side"}}
	side := writeSideFile(t, f.u.cfg.SourceDir, "side")
	candidates, err := spoolSegments{u: f.u}.Evictable()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range candidates {
		if c.Key == evictFile+filepath.Base(side) {
			found = true
		}
	}
	if !found {
		t.Errorf("Evictable() = %+v, want the side file listed", candidates)
	}
}

// The cleaner keeps a segment that is its family's highest index, since the
// writer may still append to it. A side file is never appended to, so its
// family has no highest index to keep.
func TestSpoolIndexHoldsBackNoSideFile(t *testing.T) {
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("a", 1)).Bytes())
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("b", 2)).Bytes())
	writeSideFile(t, spool.Dir, "side")
	index := spoolIndex{dir: spool.Dir, sides: []string{"side"}}
	if _, found, err := index.HighestIndex("side"); err != nil || found {
		t.Errorf("side family: found %v, err %v; want no highest index", found, err)
	}
	if highest, found, err := index.HighestIndex(config.DefaultSegmentPrefix); err != nil || !found || highest != 1 {
		t.Errorf("segment family: highest %d, found %v, err %v; want 1", highest, found, err)
	}
}
