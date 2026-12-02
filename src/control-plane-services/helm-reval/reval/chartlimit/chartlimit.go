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

// Package chartlimit bounds the OCI blob bytes that Helm downloads for one
// chart pull.
//
// Helm's registry client copies every blob with an allowed media type into an
// in-memory store and then reads the chart layer out of it again. ORAS grows
// each buffer by doubling, so a copy can hold up to twice the blob size. The
// Transport rejects a blob above the per-blob limit and stops a pull whose
// blobs together exceed the per-pull limit, before Helm buffers the excess.
package chartlimit

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"

	"go.uber.org/zap"
)

const (
	// DefaultMaxBlobBytes keeps the two Helm copies of one chart layer at or
	// below 128 MiB.
	DefaultMaxBlobBytes int64 = 32 * 1024 * 1024
	// PullAllowanceBytes is added to the per-blob limit when no per-pull
	// limit is set. It covers the chart config and provenance blobs.
	PullAllowanceBytes int64 = 1024 * 1024
)

const (
	ScopeBlob = "blob"
	ScopePull = "pull"
)

// ErrTooLarge matches every *LimitError with errors.Is.
var ErrTooLarge = errors.New("OCI chart content exceeds the size limit")

// LimitError reports a rejected blob. Bytes is the declared or accumulated
// size, or -1 when the registry sent no length.
type LimitError struct {
	Scope string
	Host  string
	Bytes int64
	Limit int64
}

func (e *LimitError) Error() string {
	if e.Bytes < 0 {
		return fmt.Sprintf("%s: %s limit of %d bytes exceeded", ErrTooLarge, e.Scope, e.Limit)
	}
	return fmt.Sprintf("%s: %d bytes exceeds the %s limit of %d bytes", ErrTooLarge, e.Bytes, e.Scope, e.Limit)
}

func (e *LimitError) Is(target error) bool { return target == ErrTooLarge }

// Limits configures a Transport. Zero or negative values select defaults:
// MaxBlobBytes falls back to DefaultMaxBlobBytes and MaxPullBytes to
// MaxBlobBytes plus PullAllowanceBytes.
type Limits struct {
	MaxBlobBytes int64
	MaxPullBytes int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxBlobBytes <= 0 {
		l.MaxBlobBytes = DefaultMaxBlobBytes
	}
	if l.MaxPullBytes <= 0 {
		l.MaxPullBytes = l.MaxBlobBytes + PullAllowanceBytes
	}
	return l
}

// Transport limits OCI blob downloads, including redirect hops to blob
// storage. A response whose Content-Length exceeds a limit is closed without
// being read; a response without a length stops one byte past the limit.
// Use one Transport per chart pull, or call Reset before each pull.
type Transport struct {
	next   http.RoundTripper
	limits Limits

	mu   sync.Mutex
	used int64
}

func NewTransport(next http.RoundTripper, limits Limits) *Transport {
	return &Transport{next: next, limits: limits.withDefaults()}
}

// Limits returns the effective limits after defaults.
func (t *Transport) Limits() Limits { return t.limits }

// Reset starts a new per-pull budget.
func (t *Transport) Reset() {
	t.mu.Lock()
	t.used = 0
	t.mu.Unlock()
}

func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK || !isBlobGet(req) {
		return resp, err
	}
	host := originalRequest(req).URL.Host
	if size := resp.ContentLength; size >= 0 {
		if lerr := t.reserve(host, size); lerr != nil {
			_ = resp.Body.Close()
			return nil, lerr
		}
		return resp, nil
	}
	resp.Body = &limitedBody{t: t, body: resp.Body, host: host, blobRemaining: t.limits.MaxBlobBytes}
	return resp, nil
}

// reserve charges a declared blob size against both limits.
func (t *Transport) reserve(host string, size int64) error {
	if size > t.limits.MaxBlobBytes {
		return &LimitError{Scope: ScopeBlob, Host: host, Bytes: size, Limit: t.limits.MaxBlobBytes}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.used+size > t.limits.MaxPullBytes {
		return &LimitError{Scope: ScopePull, Host: host, Bytes: t.used + size, Limit: t.limits.MaxPullBytes}
	}
	t.used += size
	return nil
}

func (t *Transport) pullRemaining() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.limits.MaxPullBytes - t.used
}

// charge records n streamed bytes and reports whether the pull limit holds.
func (t *Transport) charge(n int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.used += n
	return t.used <= t.limits.MaxPullBytes
}

type limitedBody struct {
	t             *Transport
	body          io.ReadCloser
	host          string
	blobRemaining int64
}

func (b *limitedBody) Read(p []byte) (int, error) {
	allowed := min(int64(len(p)), b.blobRemaining, b.t.pullRemaining())
	if allowed <= 0 {
		// Probe one byte to tell content that ends at the limit from more.
		var probe [1]byte
		n, err := b.body.Read(probe[:])
		if n > 0 {
			return 0, b.exceeded()
		}
		return 0, err
	}
	n, err := b.body.Read(p[:allowed])
	b.blobRemaining -= int64(n)
	if !b.t.charge(int64(n)) {
		return n, &LimitError{Scope: ScopePull, Host: b.host, Bytes: -1, Limit: b.t.limits.MaxPullBytes}
	}
	return n, err
}

func (b *limitedBody) exceeded() error {
	if b.blobRemaining <= 0 {
		return &LimitError{Scope: ScopeBlob, Host: b.host, Bytes: -1, Limit: b.t.limits.MaxBlobBytes}
	}
	return &LimitError{Scope: ScopePull, Host: b.host, Bytes: -1, Limit: b.t.limits.MaxPullBytes}
}

func (b *limitedBody) Close() error { return b.body.Close() }

// digestPattern is the OCI image spec digest grammar.
var digestPattern = regexp.MustCompile(`^[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$`)

// isBlobGet reports whether the request, or the request that redirected to
// it, is a GET on the OCI distribution route /v2/<name>/blobs/<digest>.
// Repository names may themselves contain "blobs" or "uploads" segments, so
// only the last two path segments are inspected.
func isBlobGet(req *http.Request) bool {
	orig := originalRequest(req)
	if orig.Method != http.MethodGet {
		return false
	}
	rest, ok := strings.CutPrefix(orig.URL.Path, "/v2/")
	if !ok {
		return false
	}
	segs := strings.Split(rest, "/")
	if len(segs) < 3 || segs[len(segs)-2] != "blobs" || !digestPattern.MatchString(segs[len(segs)-1]) {
		return false
	}
	for _, s := range segs[:len(segs)-2] {
		if s == "" {
			return false
		}
	}
	return true
}

func originalRequest(req *http.Request) *http.Request {
	for req.Response != nil && req.Response.Request != nil {
		req = req.Response.Request
	}
	return req
}

// LogRejection logs err at warn level when it is a *LimitError and reports
// whether it did. Helm pulls with a background context, so the transport has
// no request-scoped logger; callers log at the chart download boundary.
func LogRejection(logger *zap.Logger, err error) bool {
	var lerr *LimitError
	if !errors.As(err, &lerr) {
		return false
	}
	logger.Warn("Rejected OCI chart above the size limit",
		zap.String("registry_host", lerr.Host),
		zap.String("limit_scope", lerr.Scope),
		zap.Int64("size_bytes", lerr.Bytes),
		zap.Int64("limit_bytes", lerr.Limit),
	)
	return true
}
