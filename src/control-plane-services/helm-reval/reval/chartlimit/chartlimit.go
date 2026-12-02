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

// Package chartlimit bounds the OCI content that Helm downloads for one chart
// pull.
//
// Helm's registry client copies every blob and manifest with an allowed media
// type into an in-memory store, following manifest successors, and then reads
// the chart layer out of it again. ORAS grows each buffer by doubling, so a
// copy can hold up to twice the content size. The Transport rejects a blob
// above the per-blob limit and stops a pull whose blobs and manifests together
// exceed the per-pull limit, before Helm buffers the excess.
package chartlimit

import (
	"errors"
	"fmt"
	"io"
	"math"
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
	// limit is set. It covers the manifest, chart config and provenance.
	PullAllowanceBytes int64 = 1024 * 1024
)

const (
	ScopeBlob = "blob"
	ScopePull = "pull"
)

// ErrTooLarge matches every *LimitError with errors.Is.
var ErrTooLarge = errors.New("OCI chart content exceeds the size limit")

// LimitError reports rejected content. Bytes is the declared or accumulated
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
// MaxBlobBytes plus PullAllowanceBytes, saturating at math.MaxInt64.
type Limits struct {
	MaxBlobBytes int64
	MaxPullBytes int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxBlobBytes <= 0 {
		l.MaxBlobBytes = DefaultMaxBlobBytes
	}
	if l.MaxPullBytes <= 0 {
		l.MaxPullBytes = saturatingAdd(l.MaxBlobBytes, PullAllowanceBytes)
	}
	return l
}

// saturatingAdd adds two non-negative values, capping at math.MaxInt64.
func saturatingAdd(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

type route int

const (
	routeOther route = iota
	routeBlob
	routeManifest
)

// Transport limits the OCI blob and manifest downloads of a chart pull,
// including redirect hops to blob storage. Blobs count against the per-blob
// limit; blobs and manifests both count against the per-pull limit. A
// response whose Content-Length exceeds a limit is closed without being read;
// a response without a length never hands the caller bytes past the limit.
// Use one Transport per chart pull, or call Reset before each pull.
type Transport struct {
	next   http.RoundTripper
	limits Limits

	mu sync.Mutex
	// used counts reserved bytes and never exceeds limits.MaxPullBytes.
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
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	var perItem int64
	switch classify(req) {
	case routeBlob:
		perItem = t.limits.MaxBlobBytes
	case routeManifest:
		// ORAS applies its own metadata limit per manifest; only the
		// per-pull budget is enforced here.
		perItem = math.MaxInt64
	default:
		return resp, nil
	}
	host := originalRequest(req).URL.Host
	if size := resp.ContentLength; size >= 0 {
		if lerr := t.reserve(host, size, perItem); lerr != nil {
			_ = resp.Body.Close()
			return nil, lerr
		}
		return resp, nil
	}
	resp.Body = &limitedBody{t: t, body: resp.Body, host: host, itemLimit: perItem, itemRemaining: perItem}
	return resp, nil
}

// reserve charges a declared size against the per-item and per-pull limits.
func (t *Transport) reserve(host string, size, itemLimit int64) error {
	if size > itemLimit {
		return &LimitError{Scope: ScopeBlob, Host: host, Bytes: size, Limit: itemLimit}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if size > t.limits.MaxPullBytes-t.used {
		return &LimitError{Scope: ScopePull, Host: host, Bytes: saturatingAdd(t.used, size), Limit: t.limits.MaxPullBytes}
	}
	t.used += size
	return nil
}

// take reserves up to want bytes of the per-pull budget and returns how many
// were granted.
func (t *Transport) take(want int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	granted := min(want, t.limits.MaxPullBytes-t.used)
	t.used += granted
	return granted
}

// refund returns reserved bytes that were not read.
func (t *Transport) refund(n int64) {
	if n <= 0 {
		return
	}
	t.mu.Lock()
	t.used -= n
	t.mu.Unlock()
}

// limitedBody reserves budget before each read, so concurrent bodies can
// never hand their callers more than the per-pull limit in total. A body
// whose reservation comes back empty while others still hold unread
// reservations fails closed.
type limitedBody struct {
	t             *Transport
	body          io.ReadCloser
	host          string
	itemLimit     int64
	itemRemaining int64
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	want := min(int64(len(p)), b.itemRemaining)
	if want == 0 {
		return 0, b.probe(&LimitError{Scope: ScopeBlob, Host: b.host, Bytes: -1, Limit: b.itemLimit})
	}
	granted := b.t.take(want)
	if granted == 0 {
		return 0, b.probe(&LimitError{Scope: ScopePull, Host: b.host, Bytes: -1, Limit: b.t.limits.MaxPullBytes})
	}
	n, err := b.body.Read(p[:granted])
	b.t.refund(granted - int64(n))
	b.itemRemaining -= int64(n)
	return n, err
}

// probe reads one byte to tell content that ends at the limit from more. The
// byte is discarded: past the limit, the body fails with lerr.
func (b *limitedBody) probe(lerr *LimitError) error {
	var one [1]byte
	n, err := b.body.Read(one[:])
	if n > 0 {
		return lerr
	}
	return err
}

func (b *limitedBody) Close() error { return b.body.Close() }

// digestPattern is the OCI image spec digest grammar.
var digestPattern = regexp.MustCompile(`^[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$`)

// tagPattern is the OCI distribution spec tag grammar.
var tagPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)

// classify reports which OCI distribution route a GET targets, following a
// redirect back to the original request. Only /v2/<name>/blobs/<digest> and
// /v2/<name>/manifests/<reference> count. Repository names may themselves
// contain "blobs", "manifests" or "uploads" segments, so only the last two
// path segments are inspected.
func classify(req *http.Request) route {
	orig := originalRequest(req)
	if orig.Method != http.MethodGet {
		return routeOther
	}
	rest, ok := strings.CutPrefix(orig.URL.Path, "/v2/")
	if !ok {
		return routeOther
	}
	segs := strings.Split(rest, "/")
	if len(segs) < 3 {
		return routeOther
	}
	for _, s := range segs[:len(segs)-2] {
		if s == "" {
			return routeOther
		}
	}
	ref := segs[len(segs)-1]
	switch segs[len(segs)-2] {
	case "blobs":
		if digestPattern.MatchString(ref) {
			return routeBlob
		}
	case "manifests":
		if digestPattern.MatchString(ref) || tagPattern.MatchString(ref) {
			return routeManifest
		}
	}
	return routeOther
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
