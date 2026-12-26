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
// copy can hold up to twice the content size. Helm also decodes the chart
// config JSON before it reads the chart layer, and decoding can allocate many
// times the config size. The Transport rejects a config blob above the config
// limit, any other blob above the per-blob limit and a manifest above the ORAS
// manifest limit, and stops a pull whose blobs and manifests together exceed
// the per-pull limit, before Helm buffers or decodes the excess.
package chartlimit

import (
	"bytes"
	"encoding/json"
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
	// DefaultMaxConfigBytes bounds the Helm chart config, which holds the
	// Chart.yaml metadata as JSON. Real metadata is a few KiB. Decoding a
	// crafted config can allocate about 60 times its size, so 1 MiB keeps
	// the decode well under 100 MiB.
	DefaultMaxConfigBytes int64 = 1024 * 1024
	// PullAllowanceBytes is added to the per-blob and config limits when no
	// per-pull limit is set. It covers the manifests and provenance.
	PullAllowanceBytes int64 = 1024 * 1024
	// MaxManifestBytes matches the default ORAS limit for one manifest.
	MaxManifestBytes int64 = 4 * 1024 * 1024
	// HelmConfigMediaType is the media type Helm decodes as chart metadata.
	HelmConfigMediaType = "application/vnd.cncf.helm.config.v1+json"
)

const (
	ScopeBlob     = "blob"
	ScopeConfig   = "config"
	ScopeManifest = "manifest"
	ScopePull     = "pull"
)

// ErrTooLarge matches every *LimitError with errors.Is.
var ErrTooLarge = errors.New("OCI chart content exceeds the size limit")

// LimitError reports rejected content. Bytes is the declared or accumulated
// size, or -1 when the registry sent no length. Host is the registry host of
// the original request, never a redirect target, and the error text carries
// no URL.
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

// AsLimitError returns the *LimitError in err's chain, if any. Callers should
// report the returned error instead of err: net/http wraps transport errors
// in a *url.Error whose text includes the request URL, and a redirected blob
// URL can carry a presigned query string.
func AsLimitError(err error) (*LimitError, bool) {
	var lerr *LimitError
	if errors.As(err, &lerr) {
		return lerr, true
	}
	return nil, false
}

// Limits configures a Transport. Zero or negative values select defaults:
// MaxBlobBytes falls back to DefaultMaxBlobBytes, MaxConfigBytes to
// DefaultMaxConfigBytes, and MaxPullBytes to MaxBlobBytes plus MaxConfigBytes
// plus PullAllowanceBytes, saturating at math.MaxInt64. MaxConfigBytes never
// exceeds MaxBlobBytes.
type Limits struct {
	MaxBlobBytes   int64
	MaxConfigBytes int64
	MaxPullBytes   int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxBlobBytes <= 0 {
		l.MaxBlobBytes = DefaultMaxBlobBytes
	}
	if l.MaxConfigBytes <= 0 {
		l.MaxConfigBytes = DefaultMaxConfigBytes
	}
	l.MaxConfigBytes = min(l.MaxConfigBytes, l.MaxBlobBytes)
	if l.MaxPullBytes <= 0 {
		l.MaxPullBytes = saturatingAdd(saturatingAdd(l.MaxBlobBytes, l.MaxConfigBytes), PullAllowanceBytes)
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
// limit, or the config limit when a manifest of this pull lists the blob's
// digest with the Helm config media type; manifests count against
// MaxManifestBytes; all of them count against the per-pull limit. A response
// whose Content-Length exceeds a limit is closed without being read; a
// response without a length never hands the caller bytes past the limit.
// Use one Transport per chart pull, or call Reset before each pull.
//
// Config blobs are identified from the manifests the Transport itself
// delivers, not from response headers, so a registry cannot avoid the config
// limit by mislabeling a response. ORAS reads a manifest to EOF and verifies
// it before it fetches the manifest's successors, so the digests are known
// before the config is requested.
type Transport struct {
	next   http.RoundTripper
	limits Limits

	mu sync.Mutex
	// used counts bytes charged to the pull: declared sizes, plus bytes
	// actually returned by bodies without a declared size. It never exceeds
	// limits.MaxPullBytes.
	used int64
	// configDigests holds the digests listed with HelmConfigMediaType in the
	// manifests of this pull.
	configDigests map[string]struct{}
}

func NewTransport(next http.RoundTripper, limits Limits) *Transport {
	return &Transport{next: next, limits: limits.withDefaults(), configDigests: map[string]struct{}{}}
}

// Limits returns the effective limits after defaults.
func (t *Transport) Limits() Limits { return t.limits }

// Reset starts a new per-pull budget and forgets the config digests.
func (t *Transport) Reset() {
	t.mu.Lock()
	t.used = 0
	clear(t.configDigests)
	t.mu.Unlock()
}

func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	kind, ref := classify(req)
	var scope string
	var itemLimit int64
	switch kind {
	case routeBlob:
		scope, itemLimit = ScopeBlob, t.limits.MaxBlobBytes
		if t.isConfig(ref) {
			scope, itemLimit = ScopeConfig, t.limits.MaxConfigBytes
		}
	case routeManifest:
		scope, itemLimit = ScopeManifest, MaxManifestBytes
	default:
		return resp, nil
	}
	body := &limitedBody{
		t:             t,
		body:          resp.Body,
		host:          originalRequest(req).URL.Host,
		scope:         scope,
		itemLimit:     itemLimit,
		itemRemaining: itemLimit,
	}
	if size := resp.ContentLength; size >= 0 {
		if lerr := t.reserve(body.host, scope, size, itemLimit); lerr != nil {
			_ = resp.Body.Close()
			return nil, lerr
		}
		if kind != routeManifest {
			// net/http never returns more than Content-Length bytes.
			return resp, nil
		}
		body.prepaid = true
	}
	if kind == routeManifest {
		body.manifest = &bytes.Buffer{}
	}
	resp.Body = body
	return resp, nil
}

func (t *Transport) isConfig(digest string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.configDigests[digest]
	return ok
}

// reserve charges a declared size against the per-item and per-pull limits.
func (t *Transport) reserve(host, scope string, size, itemLimit int64) error {
	if size > itemLimit {
		return &LimitError{Scope: scope, Host: host, Bytes: size, Limit: itemLimit}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if size > t.limits.MaxPullBytes-t.used {
		return &LimitError{Scope: ScopePull, Host: host, Bytes: saturatingAdd(t.used, size), Limit: t.limits.MaxPullBytes}
	}
	t.used += size
	return nil
}

// available reports the unused per-pull budget.
func (t *Transport) available() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.limits.MaxPullBytes - t.used
}

// commit charges up to n bytes that a body read and returns how many fit.
// Only bytes actually read are charged, so a read that is blocked waiting for
// data or EOF holds no budget that a concurrent body could need.
func (t *Transport) commit(n int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	granted := min(n, t.limits.MaxPullBytes-t.used)
	t.used += granted
	return granted
}

// manifestDescriptors holds every descriptor list that ORAS follows as
// successors, whatever media type the manifest declares.
type manifestDescriptors struct {
	Config    *manifestDescriptor  `json:"config"`
	Subject   *manifestDescriptor  `json:"subject"`
	Layers    []manifestDescriptor `json:"layers"`
	Blobs     []manifestDescriptor `json:"blobs"`
	Manifests []manifestDescriptor `json:"manifests"`
}

type manifestDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
}

// recordManifest remembers the digests that Helm will decode as chart
// metadata. ORAS decodes manifests with encoding/json into types whose
// mediaType and digest fields are strings, as here. A type error elsewhere in
// the document must not hide a config descriptor, so the partial result that
// encoding/json keeps after a type error is used. Malformed JSON decodes to
// nothing here and lists no successors for ORAS either.
func (t *Transport) recordManifest(content []byte) {
	var m manifestDescriptors
	_ = json.Unmarshal(content, &m)
	descs := append(append(append([]manifestDescriptor{}, m.Layers...), m.Blobs...), m.Manifests...)
	for _, d := range []*manifestDescriptor{m.Config, m.Subject} {
		if d != nil {
			descs = append(descs, *d)
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, d := range descs {
		if d.MediaType == HelmConfigMediaType {
			t.configDigests[d.Digest] = struct{}{}
		}
	}
}

// limitedBody enforces the per-item limit and, unless the response declared
// its size, charges each read to the per-pull budget. Manifest bodies are
// captured so that the config digests they list are known before ORAS
// fetches them.
type limitedBody struct {
	t             *Transport
	body          io.ReadCloser
	host          string
	scope         string
	itemLimit     int64
	itemRemaining int64
	// prepaid is set when the declared size was already charged.
	prepaid  bool
	manifest *bytes.Buffer
	err      error
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	want := min(int64(len(p)), b.itemRemaining)
	if want == 0 {
		return 0, b.fail(b.probe(&LimitError{Scope: b.scope, Host: b.host, Bytes: -1, Limit: b.itemLimit}))
	}
	if !b.prepaid {
		// The budget only shrinks, so an exhausted budget stays exhausted.
		want = min(want, b.t.available())
		if want == 0 {
			return 0, b.fail(b.probe(b.pullError()))
		}
	}
	n, err := b.body.Read(p[:want])
	if !b.prepaid && n > 0 {
		if granted := int(b.t.commit(int64(n))); granted < n {
			n, err = granted, b.fail(b.pullError())
		}
	}
	b.itemRemaining -= int64(n)
	if b.manifest != nil {
		b.manifest.Write(p[:n])
		if err == io.EOF {
			b.finishManifest()
		}
	}
	return n, err
}

func (b *limitedBody) pullError() *LimitError {
	return &LimitError{Scope: ScopePull, Host: b.host, Bytes: -1, Limit: b.t.limits.MaxPullBytes}
}

// fail makes a limit rejection sticky and drops any captured manifest.
func (b *limitedBody) fail(err error) error {
	var lerr *LimitError
	if errors.As(err, &lerr) {
		b.err = err
		b.manifest = nil
	}
	return err
}

func (b *limitedBody) finishManifest() {
	b.t.recordManifest(b.manifest.Bytes())
	b.manifest = nil
}

// probe reads one byte to tell content that ends at the limit from more. The
// byte is discarded: past the limit, the body fails with lerr.
func (b *limitedBody) probe(lerr *LimitError) error {
	var one [1]byte
	n, err := b.body.Read(one[:])
	if n > 0 {
		return lerr
	}
	if err == io.EOF && b.manifest != nil {
		b.finishManifest()
	}
	return err
}

func (b *limitedBody) Close() error {
	if b.manifest != nil {
		b.finishManifest()
	}
	return b.body.Close()
}

// digestPattern is the OCI image spec digest grammar.
var digestPattern = regexp.MustCompile(`^[a-z0-9]+(?:[+._-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$`)

// tagPattern is the OCI distribution spec tag grammar.
var tagPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)

// classify reports which OCI distribution route a GET targets and its digest
// or reference, following a redirect back to the original request. Only
// /v2/<name>/blobs/<digest> and /v2/<name>/manifests/<reference> count.
// Repository names may themselves contain "blobs", "manifests" or "uploads"
// segments, so only the last two path segments are inspected.
func classify(req *http.Request) (route, string) {
	orig := originalRequest(req)
	if orig.Method != http.MethodGet {
		return routeOther, ""
	}
	rest, ok := strings.CutPrefix(orig.URL.Path, "/v2/")
	if !ok {
		return routeOther, ""
	}
	segs := strings.Split(rest, "/")
	if len(segs) < 3 {
		return routeOther, ""
	}
	for _, s := range segs[:len(segs)-2] {
		if s == "" {
			return routeOther, ""
		}
	}
	ref := segs[len(segs)-1]
	switch segs[len(segs)-2] {
	case "blobs":
		if digestPattern.MatchString(ref) {
			return routeBlob, ref
		}
	case "manifests":
		if digestPattern.MatchString(ref) || tagPattern.MatchString(ref) {
			return routeManifest, ref
		}
	}
	return routeOther, ""
}

func originalRequest(req *http.Request) *http.Request {
	for req.Response != nil && req.Response.Request != nil {
		req = req.Response.Request
	}
	return req
}

// LogRejection logs err at warn level when it is a *LimitError and reports
// whether it did. Helm pulls with a background context, so the transport has
// no request-scoped logger; callers log at the chart download boundary. Only
// the typed fields are logged, never err's text, which may hold a URL.
func LogRejection(logger *zap.Logger, err error) bool {
	lerr, ok := AsLimitError(err)
	if !ok {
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
