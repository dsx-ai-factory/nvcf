// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package segment

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

const sidePrefix = "request-trace-side"

func newTestSideWriter(t *testing.T, directory string, at time.Time) (*SideWriter, *time.Time) {
	t.Helper()
	w, err := NewSideWriter(directory, sidePrefix)
	if err != nil {
		t.Fatal(err)
	}
	now := at
	w.now = func() time.Time { return now }
	return w, &now
}

func gunzipLines(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return strings.SplitAfter(string(data), "\n")
}

func dirNames(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func sideFamilies() []Family {
	return []Family{{Prefix: "request-trace"}, {Prefix: sidePrefix, AllClosed: true}}
}

func TestSideWriterPublishesAClosedSegment(t *testing.T) {
	directory := t.TempDir()
	w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
	path, err := w.Write([][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(directory, sidePrefix+".1796249150820.jsonl.gz"); path != want {
		t.Errorf("path %s, want %s", path, want)
	}
	if got := gunzipLines(t, path); !slices.Equal(got, []string{"{\"a\":1}\n", "{\"b\":2}\n", ""}) {
		t.Errorf("content %q", got)
	}
	if got := dirNames(t, directory); !slices.Equal(got, []string{filepath.Base(path)}) {
		t.Errorf("directory holds %v, want only the published file", got)
	}
	scan, err := ScanFamilies(directory, sideFamilies())
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Active) != 0 || !slices.Equal(names(scan.Closed), []string{filepath.Base(path)}) {
		t.Errorf("scan: closed %v, active %v", names(scan.Closed), names(scan.Active))
	}
}

func TestSideWriterNeverReusesOrReplacesAName(t *testing.T) {
	directory := t.TempDir()
	at := time.UnixMilli(1796249150820)
	// A file left at the next index, say by an earlier run with a clock
	// ahead of this one.
	taken := filepath.Join(directory, sidePrefix+".1796249150821.jsonl.gz")
	if err := os.WriteFile(taken, []byte("earlier"), 0o600); err != nil {
		t.Fatal(err)
	}
	w, now := newTestSideWriter(t, directory, at)
	var got []string
	for range 3 {
		path, err := w.Write([][]byte{[]byte(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, filepath.Base(path))
	}
	*now = at.Add(-time.Hour) // the clock steps back
	path, err := w.Write([][]byte{[]byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, filepath.Base(path))
	want := []string{
		sidePrefix + ".1796249150820.jsonl.gz",
		sidePrefix + ".1796249150822.jsonl.gz",
		sidePrefix + ".1796249150823.jsonl.gz",
		sidePrefix + ".1796249150824.jsonl.gz",
	}
	if !slices.Equal(got, want) {
		t.Errorf("names %v, want %v", got, want)
	}
	if data, _ := os.ReadFile(taken); string(data) != "earlier" {
		t.Errorf("the earlier file was replaced: %q", data)
	}
}

// Two files with the same lines differ in bytes, so a segment id, which
// hashes the file, is never reused, even after the clock steps back to a
// name a finished file once had.
func TestSideWriterFilesAreUniqueBytes(t *testing.T) {
	directory := t.TempDir()
	at := time.UnixMilli(1796249150820)
	w, _ := newTestSideWriter(t, directory, at)
	first, err := w.Write([][]byte{[]byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(first)
	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	again, _ := newTestSideWriter(t, directory, at)
	second, err := again.Write([][]byte{[]byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(second)
	if second != first || sha256.Sum256(before) == sha256.Sum256(after) {
		t.Errorf("same name %v, same bytes %v; want the same name with different bytes", second == first, bytes.Equal(before, after))
	}
	if !slices.Equal(gunzipLines(t, second), []string{"{}\n", ""}) {
		t.Error("the content changed")
	}
}

func TestSideWriterRefusesBadInput(t *testing.T) {
	directory := t.TempDir()
	w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
	for name, lines := range map[string][][]byte{
		"no lines":            nil,
		"an empty line":       {[]byte(`{}`), nil},
		"a line with a break": {[]byte("{}\n{}")},
	} {
		if path, err := w.Write(lines); err == nil || path != "" {
			t.Errorf("%s: path %q, err %v; want an error and nothing published", name, path, err)
		}
	}
	if got := dirNames(t, directory); len(got) != 0 {
		t.Errorf("left %v", got)
	}
	for _, prefix := range []string{"", "a/b", " "} {
		if _, err := NewSideWriter(directory, prefix); err == nil {
			t.Errorf("prefix %q accepted", prefix)
		}
	}
}

func TestSideWriterRemovesItsTemporaryFileOnEveryFailure(t *testing.T) {
	directory := t.TempDir()
	t.Run("publishing fails", func(t *testing.T) {
		w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
		w.link = func(string, string) error { return &os.LinkError{Op: "link", Err: syscall.EPERM} }
		if path, err := w.Write([][]byte{[]byte(`{}`)}); err == nil || path != "" {
			t.Errorf("path %q, err %v", path, err)
		}
		if got := dirNames(t, directory); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("the directory cannot be written", func(t *testing.T) {
		w, _ := newTestSideWriter(t, filepath.Join(directory, "missing"), time.UnixMilli(1796249150820))
		if path, err := w.Write([][]byte{[]byte(`{}`)}); err == nil || path != "" {
			t.Errorf("path %q, err %v", path, err)
		}
	})
	t.Run("too many names taken", func(t *testing.T) {
		w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
		w.link = func(string, string) error { return &os.LinkError{Op: "link", Err: syscall.EEXIST} }
		if path, err := w.Write([][]byte{[]byte(`{}`)}); err == nil || path != "" {
			t.Errorf("path %q, err %v", path, err)
		}
		if got := dirNames(t, directory); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
}

// Once the file has its name it is published: a failure after that returns
// the path with the error, so the caller never writes the batch again.
func TestSideWriterReportsAFailureAfterPublishing(t *testing.T) {
	directory := t.TempDir()
	w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
	w.syncDir = func(string) error { return syscall.EIO }
	path, err := w.Write([][]byte{[]byte(`{}`)})
	if err == nil || path == "" {
		t.Fatalf("path %q, err %v; want the path and the error", path, err)
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Errorf("published file missing: %v", statErr)
	}
	if got := dirNames(t, directory); !slices.Equal(got, []string{filepath.Base(path)}) {
		t.Errorf("directory holds %v", got)
	}
}

func TestNewSideWriterTouchesNothingAndSweepRemovesOnlyItsOwnTemporaryFiles(t *testing.T) {
	directory := t.TempDir()
	mine := []string{
		"." + sidePrefix + ".1796249150820.jsonl.gz.0123456789abcdef.tmp",
		"." + sidePrefix + ".1796249150821.jsonl.gz.fedcba9876543210.tmp",
	}
	others := []string{
		".request-trace.1796249150820.jsonl.gz.0123456789abcdef.tmp", // another prefix
		"." + sidePrefix + ".1796249150820.jsonl.gz.tmp",             // not this writer's form
		sidePrefix + ".1796249150820.jsonl.gz",                       // a published file
		"request-trace.000001.jsonl.gz",
		"notes.txt",
	}
	writeFiles(t, directory, append(slices.Clone(mine), others...)...)
	if err := os.Mkdir(filepath.Join(directory, "."+sidePrefix+".1796249150822.jsonl.gz.aaaaaaaaaaaaaaaa.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	w, err := NewSideWriter(directory, sidePrefix)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(dirNames(t, directory)); got != len(mine)+len(others)+1 {
		t.Fatalf("NewSideWriter changed the directory: %d entries", got)
	}
	removed, err := w.Sweep()
	if err != nil || removed != len(mine) {
		t.Fatalf("Sweep removed %d, err %v; want %d", removed, err, len(mine))
	}
	want := append(slices.Clone(others), "."+sidePrefix+".1796249150822.jsonl.gz.aaaaaaaaaaaaaaaa.tmp")
	slices.Sort(want)
	if got := dirNames(t, directory); !slices.Equal(got, want) {
		t.Errorf("left %v, want %v", got, want)
	}
}

func TestSideWriterLinkFailureIsNotRetriedAsRename(t *testing.T) {
	directory := t.TempDir()
	w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
	calls := 0
	w.link = func(string, string) error {
		calls++
		return &os.LinkError{Op: "link", Err: syscall.ENOTSUP}
	}
	if _, err := w.Write([][]byte{[]byte(`{}`)}); !errors.Is(err, syscall.ENOTSUP) || calls != 1 {
		t.Errorf("err %v after %d links; want the link error after one", err, calls)
	}
}

// The spool is synced after publishing even when the temporary name cannot
// be removed, so the published name is durable; both errors are reported.
func TestSideWriterSyncsTheSpoolWhenTheTemporaryNameStays(t *testing.T) {
	directory := t.TempDir()
	w, _ := newTestSideWriter(t, directory, time.UnixMilli(1796249150820))
	w.remove = func(string) error { return syscall.EACCES }
	synced := 0
	w.syncDir = func(string) error { synced++; return syscall.EIO }
	path, err := w.Write([][]byte{[]byte(`{}`)})
	if path == "" || !errors.Is(err, syscall.EACCES) || !errors.Is(err, syscall.EIO) {
		t.Errorf("path %q, err %v; want the path and both errors", path, err)
	}
	if synced != 1 {
		t.Errorf("synced the spool %d times, want once", synced)
	}
}
