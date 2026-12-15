// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package segment

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestScanFamiliesHandsEverySideFileAsClosed(t *testing.T) {
	directory := t.TempDir()
	writeFiles(t, directory,
		"request-trace.000001.jsonl.gz",
		"request-trace.000002.jsonl.gz",
		"request-trace-side.1796249150820.jsonl.gz",
		"request-trace-side.1796249150821.jsonl.gz",
	)
	base := time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)
	setModTime(t, filepath.Join(directory, "request-trace.000001.jsonl.gz"), base.Add(time.Minute))
	setModTime(t, filepath.Join(directory, "request-trace-side.1796249150820.jsonl.gz"), base)
	setModTime(t, filepath.Join(directory, "request-trace-side.1796249150821.jsonl.gz"), base.Add(2*time.Minute))

	scan, err := ScanFamilies(directory, []Family{{Prefix: "request-trace"}, {Prefix: "request-trace-side", AllClosed: true}})
	if err != nil {
		t.Fatal(err)
	}
	// The side family's highest file is closed too, and the families merge
	// oldest first as any two do.
	wantClosed := []string{
		"request-trace-side.1796249150820.jsonl.gz",
		"request-trace.000001.jsonl.gz",
		"request-trace-side.1796249150821.jsonl.gz",
	}
	if got := names(scan.Closed); !slices.Equal(got, wantClosed) {
		t.Errorf("closed = %v, want %v", got, wantClosed)
	}
	if got := names(scan.Active); !slices.Equal(got, []string{"request-trace.000002.jsonl.gz"}) {
		t.Errorf("active = %v, want only the ordinary family's highest", got)
	}
	for _, item := range scan.Closed {
		if item.Size == 0 || item.ModTime.IsZero() {
			t.Errorf("%s: closed segment without size or time", item.Path)
		}
	}
}

func TestScanFamiliesLoneSideFileIsClosed(t *testing.T) {
	directory := t.TempDir()
	writeFiles(t, directory, "side.1796249150820.jsonl.gz")
	scan, err := ScanFamilies(directory, []Family{{Prefix: "request-trace"}, {Prefix: "side", AllClosed: true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Active) != 0 || !slices.Equal(names(scan.Closed), []string{"side.1796249150820.jsonl.gz"}) {
		t.Errorf("active %v, closed %v; want the lone side file closed", names(scan.Active), names(scan.Closed))
	}
}

func TestScanFamiliesAppliesTheNameRulesToSideFiles(t *testing.T) {
	directory := t.TempDir()
	writeFiles(t, directory,
		"side.12345.jsonl.gz",               // index too short
		"side.1796249150820.jsonl",          // not gzip
		".side.1796249150820.jsonl.gz.tmp",  // a writer's temporary file
		"side.1796249150820.jsonl.gz.part0", // trailing text
	)
	scan, err := ScanFamilies(directory, []Family{{Prefix: "side", AllClosed: true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Closed)+len(scan.Active) != 0 || scan.Skipped.OddNames != 3 {
		t.Errorf("closed %v, active %v, odd names %d; want none and 3 odd", names(scan.Closed), names(scan.Active), scan.Skipped.OddNames)
	}
}

func TestScanFamiliesValidatesEveryPrefixTogether(t *testing.T) {
	for _, families := range [][]Family{
		{{Prefix: "request-trace"}, {Prefix: "request-trace", AllClosed: true}},
		{{Prefix: "request-trace"}, {Prefix: "request-trace.side", AllClosed: true}},
		{{Prefix: "request-trace"}, {Prefix: "side/x", AllClosed: true}},
		{},
	} {
		if _, err := ScanFamilies(t.TempDir(), families); err == nil {
			t.Errorf("ScanFamilies accepted %+v", families)
		}
	}
}

// ScanDir is ScanFamilies with every prefix an ordinary family.
func TestScanDirMatchesOrdinaryFamilies(t *testing.T) {
	directory := t.TempDir()
	writeFiles(t, directory, "a.000001.jsonl.gz", "a.000002.jsonl.gz", "b.000001.jsonl.gz", "b.0000x.jsonl.gz")
	dir, err := ScanDir(directory, []string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	fam, err := ScanFamilies(directory, []Family{{Prefix: "a"}, {Prefix: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names(dir.Closed), names(fam.Closed)) || !slices.Equal(names(dir.Active), names(fam.Active)) || dir.Skipped != fam.Skipped {
		t.Errorf("ScanDir %+v, ScanFamilies %+v", dir, fam)
	}
}
