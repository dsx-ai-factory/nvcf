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
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	rangeFetchThreshold int64 = 64 << 20
	// Bound a request when another peer can take its place. Even the
	// largest split range takes under 2 s at peerFetchFloorRate.
	peerAttemptTimeout = 20 * time.Second
)

// When a caller has a short deadline, leave time to use another
// source. The last remaining peer keeps the full file deadline.
func peerAttemptContext(ctx context.Context, alternate bool) (context.Context, context.CancelFunc) {
	if !alternate {
		return context.WithCancel(ctx)
	}
	d := peerAttemptTimeout
	if deadline, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(deadline)/2)
	}
	return context.WithTimeout(ctx, d)
}

// runPeerTasks is a shared queue. A worker takes the next item when it
// finishes, rather than assigning each peer a fixed fraction of the bytes.
// On failure join all writers before their caller removes any files.
func runPeerTasks(ctx context.Context, count int, do func(context.Context, int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(count, peerFetchConcurrency) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				if err := do(ctx, i); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// A pool lasts for one verified manifest. A source failure retires it
// across all files and cancels outstanding requests to that source.
type rangeSource struct {
	peerInfo
	ctx    context.Context
	cancel context.CancelFunc
	active int
	bytes  int64
}

type rangePool struct {
	client       *http.Client
	captureNonce string
	slots        chan struct{} // one limit across files AND ranges, not 8 x 8
	mu           sync.Mutex
	sources      []rangeSource
	next         int
}

func newRangePool(ctx context.Context, client *http.Client, peers []peerInfo) *rangePool {
	p := &rangePool{client: client, slots: make(chan struct{}, peerFetchConcurrency)}
	for _, peer := range peers {
		sourceCtx, cancel := context.WithCancel(ctx)
		p.sources = append(p.sources, rangeSource{peerInfo: peer, ctx: sourceCtx, cancel: cancel})
	}
	return p
}

// pick fills idle sources first and rotates ties. A slow source with
// work still in flight need not finish before a faster one gets more.
func (p *rangePool) pick() (*rangeSource, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	best, live := -1, 0
	for i := range p.sources {
		idx := (p.next + i) % len(p.sources)
		s := &p.sources[idx]
		if s.ctx.Err() != nil {
			continue
		}
		live++
		if best < 0 || s.active < p.sources[best].active {
			best = idx
		}
	}
	if best < 0 {
		return nil, false
	}
	p.next = (best + 1) % len(p.sources)
	s := &p.sources[best]
	s.active++
	return s, live > 1
}

// A peer selected with an alternate can be the last one left by the
// time its short deadline expires. Check and retire under the same lock.
func (p *rangePool) hasAlternateLocked(source *rangeSource) bool {
	for i := range p.sources {
		if s := &p.sources[i]; s != source && s.ctx.Err() == nil {
			return true
		}
	}
	return false
}

// Stats are read after all workers have stopped. Rates are contributions
// to the end-to-end rate, excluding incomplete or rejected ranges.
func (p *rangePool) stats(elapsed time.Duration) []map[string]any {
	stats := make([]map[string]any, 0, len(p.sources))
	for i := range p.sources {
		s := &p.sources[i]
		stats = append(stats, map[string]any{"node": s.NodeName, "bytes": s.bytes,
			"bytes_per_second": int64(float64(s.bytes) / max(elapsed.Seconds(), 1e-9)), "dropped": s.ctx.Err() != nil})
	}
	return stats
}

func (p *rangePool) downloadToFile(ctx context.Context, suffix string, size int64, dst string) error {
	if size < 0 {
		return fmt.Errorf("negative file size %d", size)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	// Exclusive creation also keeps a manifest entry named x.part from
	// colliding with an in-progress download of x.
	f, err := os.CreateTemp(filepath.Dir(dst), ".fetch-*")
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if !published {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if truncateErr := f.Truncate(size); truncateErr != nil {
		return truncateErr
	}

	// Keep the single-source fast path (one GET). For multiple sources
	// leave enough items for faster peers to take more work.
	chunk := max(size, 1)
	if size >= rangeFetchThreshold && len(p.sources) > 1 {
		chunk = max(4<<20, min(64<<20, size/int64(peerFetchConcurrency)/2))
	}
	count := 1 + int((max(size, 1)-1)/chunk)
	err = runPeerTasks(ctx, count, func(ctx context.Context, i int) error {
		start := int64(i) * chunk
		return p.fetchRange(ctx, f, suffix, start, min(chunk, size-start), size)
	})
	if err != nil {
		return err
	}
	if err := f.Chmod(0o644); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), dst); err != nil {
		return err
	}
	published = true
	return nil
}

// A failed request retries the same interval from its first byte. A
// sibling writing a different interval never needs to be restarted.
func (p *rangePool) fetchRange(ctx context.Context, f *os.File, suffix string, start, n, total int64) error {
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	var lastErr error
	for ctx.Err() == nil {
		s, alternate := p.pick()
		if s == nil {
			if lastErr == nil {
				return errors.New("no live peers")
			}
			return lastErr
		}
		attempt, cancel := peerAttemptContext(ctx, alternate)
		stop := context.AfterFunc(s.ctx, cancel)
		err := fetchOneRange(attempt, p.client, s.AgentURL+suffix, p.captureNonce, start, n, total, f)
		stop()
		shortTimeout := alternate && attempt.Err() == context.DeadlineExceeded &&
			ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded)
		cancel()
		p.mu.Lock()
		s.active--
		if err == nil {
			s.bytes += n
		} else if !shortTimeout || p.hasAlternateLocked(s) {
			s.cancel()
		}
		p.mu.Unlock()
		if err == nil {
			return nil
		}
		var local *os.PathError
		if errors.As(err, &local) {
			return err
		}
		lastErr = fmt.Errorf("peer %s: %w", s.NodeName, err)
	}
	return ctx.Err()
}

// Reuse the I/O buffers across the thousands of ranges in a large checkpoint.
var rangeBuffers = sync.Pool{New: func() any { return new([4 << 20]byte) }}

// fetchOneRange writes exactly [start,start+n). A 200 response is valid
// only when we requested the whole file. Check offsets and total length,
// then limit the body BEFORE writing to avoid overwriting a sibling range.
func fetchOneRange(ctx context.Context, client *http.Client, url, captureNonce string, start, n, total int64, f *os.File) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return err
	}
	end := start + n - 1
	if captureNonce != "" {
		req.Header.Set(captureNonceHeader, captureNonce)
	}
	if total >= rangeFetchThreshold {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.Header.Get(captureNonceHeader) != captureNonce || len(resp.Header.Values(captureNonceHeader)) > 1 {
		return errors.New("file response does not match the listed capture nonce")
	}
	switch {
	case resp.StatusCode == http.StatusOK && n == total:
	case resp.StatusCode == http.StatusPartialContent && total >= rangeFetchThreshold:
		if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", start, end, total) {
			return fmt.Errorf("wrong Content-Range for bytes %d-%d of %d", start, end, total)
		}
	default:
		return fmt.Errorf("unexpected status %d for bytes %d-%d of %d", resp.StatusCode, start, end, total)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != n {
		return fmt.Errorf("body length %d, want %d", resp.ContentLength, n)
	}
	// A 4 MiB buffer keeps large writes efficient on the single-source
	// path. Avoid allocating it for each of a checkpoint's small files.
	var buf []byte
	if total >= rangeFetchThreshold {
		block := rangeBuffers.Get().(*[4 << 20]byte)
		defer rangeBuffers.Put(block)
		buf = block[:]
	}
	got, err := io.CopyBuffer(io.NewOffsetWriter(f, start), io.LimitReader(resp.Body, n), buf)
	if err != nil {
		return err
	}
	if got != n {
		return io.ErrUnexpectedEOF
	}
	var extra [1]byte
	if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
		if err == nil {
			return fmt.Errorf("body exceeds %d bytes", n)
		}
		return err
	}
	return nil
}
