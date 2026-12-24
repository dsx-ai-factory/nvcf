/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package agent

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// rangeAwareServer serves a fixed payload via http.ServeContent, which
// honors Range natively. Counts requests so tests can assert chunk
// count for the chunked path.
type rangeAwareServer struct {
	srv      *httptest.Server
	payload  []byte
	requests int64
	mu       sync.Mutex
	ranges   []string // captured Range header per request, in order
}

func newRangeAwareServer(t *testing.T, payload []byte) *rangeAwareServer {
	t.Helper()
	ras := &rangeAwareServer{payload: payload}
	mux := http.NewServeMux()
	mux.HandleFunc("/data", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&ras.requests, 1)
		if rh := r.Header.Get("Range"); rh != "" {
			ras.mu.Lock()
			ras.ranges = append(ras.ranges, rh)
			ras.mu.Unlock()
		}
		http.ServeContent(w, r, "data", time.Time{}, &readSeekerAt{data: payload})
	})
	ras.srv = httptest.NewServer(mux)
	t.Cleanup(ras.srv.Close)
	return ras
}

// readSeekerAt is io.ReadSeeker over a byte slice — http.ServeContent
// requires both io.Reader and io.Seeker. (bytes.Reader exists but we
// want a tiny self-contained one for the test.)
type readSeekerAt struct {
	data []byte
	pos  int64
}

func (r *readSeekerAt) Read(p []byte) (int, error) {
	if r.pos >= int64(len(r.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += int64(n)
	return n, nil
}

func (r *readSeekerAt) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.pos = offset
	case io.SeekCurrent:
		r.pos += offset
	case io.SeekEnd:
		r.pos = int64(len(r.data)) + offset
	}
	return r.pos, nil
}

func (ras *rangeAwareServer) URL() string { return ras.srv.URL + "/data" }
func (ras *rangeAwareServer) Hits() int64 { return atomic.LoadInt64(&ras.requests) }

func downloadToFile(ctx context.Context, client *http.Client, urls []string, size int64, dst string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	peers := make([]peerInfo, 0, len(urls))
	for _, u := range urls {
		peers = append(peers, peerInfo{AgentURL: u})
	}
	return newRangePool(ctx, client, peers).downloadToFile(ctx, "", size, dst)
}

func TestDownloadToFile_Small_SingleStream(t *testing.T) {
	// 1 MiB payload — well below threshold.
	payload := randomBytes(t, 1*1024*1024)
	ras := newRangeAwareServer(t, payload)

	dstDir := t.TempDir()
	dst := filepath.Join(dstDir, "small.bin")

	if err := downloadToFile(context.Background(), http.DefaultClient, []string{ras.URL()}, int64(len(payload)), dst); err != nil {
		t.Fatalf("downloadToFile failed: %v", err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !equalBytes(got, payload) {
		t.Errorf("payload mismatch for small file")
	}
	if ras.Hits() != 1 {
		t.Errorf("small file should be 1 request, got %d", ras.Hits())
	}
	ras.mu.Lock()
	defer ras.mu.Unlock()
	if len(ras.ranges) != 0 {
		t.Errorf("small file should not send Range header, got %v", ras.ranges)
	}
}

func TestDownloadToFile_Large_RangeChunked(t *testing.T) {
	// 128 MiB payload — above 64 MiB threshold.
	payload := randomBytes(t, 128*1024*1024)
	ras := newRangeAwareServer(t, payload)

	dstDir := t.TempDir()
	dst := filepath.Join(dstDir, "large.bin")

	if err := downloadToFile(context.Background(), http.DefaultClient, []string{ras.URL()}, int64(len(payload)), dst); err != nil {
		t.Fatalf("downloadToFile failed: %v", err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !equalBytes(got, payload) {
		t.Errorf("payload mismatch for large file (got %d bytes, want %d)", len(got), len(payload))
	}
	// With one source keep the single range request.
	if got := ras.Hits(); got != 1 {
		t.Errorf("expected one request, got %d", got)
	}
	ras.mu.Lock()
	defer ras.mu.Unlock()
	if len(ras.ranges) != 1 {
		t.Errorf("expected one Range header, got %d: %v", len(ras.ranges), ras.ranges)
	}
}

// One byte below the threshold is a single GET. At the threshold
// two matching sources should share the file. A non-aligned tail
// catches off-by-one ranges and writes through a shared file position.
func TestDownloadToFile_Threshold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		size  int64
		split bool
	}{{"below", rangeFetchThreshold - 1, false}, {"at", rangeFetchThreshold, true}, {"tail", rangeFetchThreshold + 317, true}} {
		t.Run(tc.name, func(t *testing.T) {
			payload := randomBytes(t, int(tc.size))
			a, b := newRangeAwareServer(t, payload), newRangeAwareServer(t, payload)
			dst := filepath.Join(t.TempDir(), "pages.img")
			if err := downloadToFile(t.Context(), http.DefaultClient, []string{a.URL(), b.URL()}, tc.size, dst); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dst)
			if err != nil || !equalBytes(got, payload) {
				t.Fatalf("range output differs, read error %v", err)
			}
			hits := a.Hits() + b.Hits()
			a.mu.Lock()
			b.mu.Lock()
			n := int64(len(a.ranges) + len(b.ranges))
			b.mu.Unlock()
			a.mu.Unlock()
			if tc.split && (a.Hits() == 0 || b.Hits() == 0 || n != hits) || !tc.split && (hits != 1 || n != 0) {
				t.Fatalf("split=%t, hits=%d/%d, ranges=%d", tc.split, a.Hits(), b.Hits(), n)
			}
		})
	}
}

func TestDownloadToFile_LargeSizeMismatch(t *testing.T) {
	payload := randomBytes(t, 128*1024*1024)
	ras := newRangeAwareServer(t, payload)
	dst := filepath.Join(t.TempDir(), "mismatch.bin")
	// Lie about size — should fail.
	err := downloadToFile(context.Background(), http.DefaultClient, []string{ras.URL()}, int64(len(payload))+100, dst)
	if err == nil {
		t.Fatalf("expected size mismatch error, got nil")
	}
	// And the dest shouldn't exist after the failure.
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Errorf("partial download left on disk after failure")
	}
}

func TestDownloadToFile_Zero(t *testing.T) {
	// Zero-byte file — edge case.
	ras := newRangeAwareServer(t, []byte{})
	dst := filepath.Join(t.TempDir(), "empty.bin")
	if err := downloadToFile(context.Background(), http.DefaultClient, []string{ras.URL()}, 0, dst); err != nil {
		t.Fatalf("downloadToFile(empty) failed: %v", err)
	}
	st, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("stat empty: %v", err)
	}
	if st.Size() != 0 {
		t.Errorf("empty file should be 0 bytes, got %d", st.Size())
	}
}

func TestDownloadToFile_Large_MultiSourceChunks(t *testing.T) {
	// Two peers share a large file.
	payload := randomBytes(t, 128*1024*1024)
	src1 := newRangeAwareServer(t, payload)
	src2 := newRangeAwareServer(t, payload)
	dst := filepath.Join(t.TempDir(), "multi.bin")

	urls := []string{src1.URL(), src2.URL()}
	if err := downloadToFile(context.Background(), http.DefaultClient, urls, int64(len(payload)), dst); err != nil {
		t.Fatalf("downloadToFile failed: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !equalBytes(got, payload) {
		t.Errorf("payload mismatch (got %d bytes, want %d)", len(got), len(payload))
	}
	if src1.Hits() == 0 || src2.Hits() == 0 {
		t.Errorf("want both sources, got src1=%d src2=%d", src1.Hits(), src2.Hits())
	}
}

func TestDownloadToFile_Large_ThreeSources(t *testing.T) {
	// With one worker the file splits into halves. The trailing byte
	// gives the third source a range even in the serial case.
	payload := randomBytes(t, 80*1024*1024+1)
	src1 := newRangeAwareServer(t, payload)
	src2 := newRangeAwareServer(t, payload)
	src3 := newRangeAwareServer(t, payload)
	dst := filepath.Join(t.TempDir(), "three.bin")

	urls := []string{src1.URL(), src2.URL(), src3.URL()}
	if err := downloadToFile(context.Background(), http.DefaultClient, urls, int64(len(payload)), dst); err != nil {
		t.Fatalf("downloadToFile failed: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !equalBytes(got, payload) {
		t.Errorf("payload mismatch")
	}
	if src1.Hits() == 0 || src2.Hits() == 0 || src3.Hits() == 0 {
		t.Errorf("expected every source hit, got src1=%d src2=%d src3=%d",
			src1.Hits(), src2.Hits(), src3.Hits())
	}
}

// Helpers

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Force a clearer compile error if io / time imports are missing.
var _ = fmt.Sprintf
var _ = io.EOF
var _ = time.Time{}

// A maliciously long chunk must not be able to write even the first
// byte of its neighbour before the short-lived attempt fails.
func TestRangeFetchRejectsWrongRange(t *testing.T) {
	for _, tc := range []struct {
		name               string
		status             int
		contentRange, body string
	}{
		{"ignored", 200, "", "0123"},
		{"no range", 206, "", "0123"},
		{"wrong start", 206, "bytes 0-3/67108864", "0123"},
		{"wrong file size", 206, "bytes 4-7/67108865", "0123"},
		{"too long", 206, "bytes 4-7/67108864", "012345"},
		{"too short", 206, "bytes 4-7/67108864", "01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Range", tc.contentRange)
				w.WriteHeader(tc.status)
				w.(http.Flusher).Flush() // chunked body, no Content-Length
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			f, err := os.CreateTemp(t.TempDir(), "range")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Close() }()
			if _, err = f.WriteString("prev____next"); err != nil {
				t.Fatal(err)
			}
			if err = fetchOneRange(t.Context(), srv.Client(), srv.URL, "", 4, 4, rangeFetchThreshold, f); err == nil {
				t.Error("accepted invalid range")
			}
			got, err := os.ReadFile(f.Name())
			if err != nil || len(got) != 12 || string(got[:4]) != "prev" || string(got[8:]) != "next" {
				t.Errorf("overwrote another range: %q, %v", got, err)
			}
		})
	}
}

// BenchmarkPeerTransport compares the same HTTP/1.1 range and file
// publication path with and without server-authenticated TLS. It includes
// fsync. Use an in-memory destination to measure a fast receiver. The
// test server's client trusts its certificate without disabling checks.
func BenchmarkPeerTransport(b *testing.B) {
	payload := make([]byte, 128<<20)
	if _, err := rand.Read(payload); err != nil {
		b.Fatal(err)
	}
	for _, secure := range []bool{false, true} {
		b.Run(fmt.Sprintf("tls=%t", secure), func(b *testing.B) {
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.ServeContent(w, r, "pages.img", time.Time{}, &readSeekerAt{data: payload})
			})
			s := httptest.NewUnstartedServer(h)
			if secure {
				s.StartTLS()
			} else {
				s.Start()
			}
			defer s.Close()
			dst := filepath.Join(b.TempDir(), "pages.img")
			client := s.Client()
			copyFile := func() {
				ctx, cancel := context.WithTimeout(b.Context(), time.Minute)
				defer cancel()
				pool := newRangePool(ctx, client, []peerInfo{{NodeName: "source", AgentURL: s.URL}})
				if err := pool.downloadToFile(ctx, "/pages.img", int64(len(payload)), dst); err != nil {
					b.Fatal(err)
				}
			}
			copyFile()
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for range b.N {
				copyFile()
			}
			b.StopTimer()
			got, err := os.ReadFile(dst)
			if err != nil || !equalBytes(got, payload) {
				b.Fatalf("transferred data differs, read error %v", err)
			}
		})
	}
}
