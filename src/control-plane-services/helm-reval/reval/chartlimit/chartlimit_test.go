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

package chartlimit

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"helm.sh/helm/v3/pkg/registry"
)

var testDigest = "sha256:" + strings.Repeat("a", 64)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// countingBody records how many bytes were read and whether it was closed.
type countingBody struct {
	r      io.Reader
	read   int64
	closed bool
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read += int64(n)
	return n, err
}

func (b *countingBody) Close() error {
	b.closed = true
	return nil
}

func newRequest(t *testing.T, method, path string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, "https://registry.example.com"+path, nil)
	require.NoError(t, err)
	return req
}

func blobPath(repo string) string { return "/v2/" + repo + "/blobs/" + testDigest }

func TestIsBlobGet(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		want   bool
	}{
		{"blob download", http.MethodGet, blobPath("charts/test"), true},
		{"repository named with blobs/uploads segments", http.MethodGet, blobPath("team/blobs/uploads/chart"), true},
		{"repository named blobs", http.MethodGet, blobPath("blobs"), true},
		{"digest with registered algorithm separator", http.MethodGet, "/v2/charts/test/blobs/sha256+b64u:YWJj", true},
		{"manifest", http.MethodGet, "/v2/charts/test/manifests/1.0.0", false},
		{"manifest in repository containing blobs", http.MethodGet, "/v2/team/blobs/manifests/1.0.0", false},
		{"manifest by digest in repository containing blobs", http.MethodGet, "/v2/team/blobs/chart/manifests/" + testDigest, false},
		{"upload session status", http.MethodGet, "/v2/charts/test/blobs/uploads/0f3b7a3c", false},
		{"upload in repository containing blobs", http.MethodPatch, "/v2/team/blobs/uploads/chart/blobs/uploads/0f3b7a3c", false},
		{"blob route with another method", http.MethodHead, blobPath("charts/test"), false},
		{"blob route without a digest", http.MethodGet, "/v2/charts/test/blobs/latest", false},
		{"blob route without a repository", http.MethodGet, "/v2/blobs/" + testDigest, false},
		{"empty repository segment", http.MethodGet, "/v2/charts//blobs/" + testDigest, false},
		{"not the distribution API", http.MethodGet, "/charts/test/blobs/" + testDigest, false},
		{"tag list", http.MethodGet, "/v2/charts/test/tags/list", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isBlobGet(newRequest(t, tt.method, tt.path)))
		})
	}
}

func TestTransportPerBlobLimit(t *testing.T) {
	const limit = 16
	tests := []struct {
		name          string
		req           func(t *testing.T) *http.Request
		bodySize      int
		contentLength int64
		wantErr       bool
		wantMaxRead   int64
	}{
		{
			name:          "declared size above the limit is rejected before reading",
			req:           func(t *testing.T) *http.Request { return newRequest(t, http.MethodGet, blobPath("charts/test")) },
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantErr:       true,
		},
		{
			name: "repository named with blobs/uploads segments is limited",
			req: func(t *testing.T) *http.Request {
				return newRequest(t, http.MethodGet, blobPath("team/blobs/uploads/chart"))
			},
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantErr:       true,
		},
		{
			name:          "unknown size above the limit stops after the limit",
			req:           func(t *testing.T) *http.Request { return newRequest(t, http.MethodGet, blobPath("charts/test")) },
			bodySize:      limit * 4,
			contentLength: -1,
			wantErr:       true,
			wantMaxRead:   limit + 1,
		},
		{
			name:          "blob at the limit is accepted",
			req:           func(t *testing.T) *http.Request { return newRequest(t, http.MethodGet, blobPath("charts/test")) },
			bodySize:      limit,
			contentLength: -1,
			wantMaxRead:   limit,
		},
		{
			name: "redirected blob download is limited",
			req: func(t *testing.T) *http.Request {
				orig := newRequest(t, http.MethodGet, blobPath("charts/test"))
				hop, err := http.NewRequest(http.MethodGet, "https://storage.example.com/data/object", nil)
				require.NoError(t, err)
				hop.Response = &http.Response{StatusCode: http.StatusTemporaryRedirect, Request: orig}
				return hop
			},
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantErr:       true,
		},
		{
			name: "manifest in repository containing blobs is not limited",
			req: func(t *testing.T) *http.Request {
				return newRequest(t, http.MethodGet, "/v2/team/blobs/manifests/1.0.0")
			},
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantMaxRead:   limit * 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := &countingBody{r: bytes.NewReader(make([]byte, tt.bodySize))}
			next := roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, ContentLength: tt.contentLength, Body: body}, nil
			})
			transport := NewTransport(next, Limits{MaxBlobBytes: limit, MaxPullBytes: limit * 100})

			resp, err := transport.RoundTrip(tt.req(t))
			if err == nil {
				_, err = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
			}

			if tt.wantErr {
				require.ErrorIs(t, err, ErrTooLarge)
				var lerr *LimitError
				require.ErrorAs(t, err, &lerr)
				assert.Equal(t, ScopeBlob, lerr.Scope)
				assert.Equal(t, "registry.example.com", lerr.Host)
			} else {
				require.NoError(t, err)
			}
			assert.LessOrEqual(t, body.read, tt.wantMaxRead)
			assert.True(t, body.closed, "response body must be closed")
		})
	}
}

func TestTransportPerPullLimit(t *testing.T) {
	const blobLimit, pullLimit = 10, 25
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprintf("content length known %v", known), func(t *testing.T) {
			var bodies []*countingBody
			next := roundTripFunc(func(*http.Request) (*http.Response, error) {
				body := &countingBody{r: bytes.NewReader(make([]byte, blobLimit))}
				bodies = append(bodies, body)
				length := int64(-1)
				if known {
					length = blobLimit
				}
				return &http.Response{StatusCode: http.StatusOK, ContentLength: length, Body: body}, nil
			})
			transport := NewTransport(next, Limits{MaxBlobBytes: blobLimit, MaxPullBytes: pullLimit})

			fetch := func() error {
				resp, err := transport.RoundTrip(newRequest(t, http.MethodGet, blobPath("charts/test")))
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				_, err = io.ReadAll(resp.Body)
				return err
			}

			require.NoError(t, fetch())
			require.NoError(t, fetch())
			err := fetch()
			require.ErrorIs(t, err, ErrTooLarge)
			var lerr *LimitError
			require.ErrorAs(t, err, &lerr)
			assert.Equal(t, ScopePull, lerr.Scope)
			assert.Equal(t, int64(pullLimit), lerr.Limit)

			var total int64
			for _, b := range bodies {
				total += b.read
			}
			assert.LessOrEqual(t, total, int64(pullLimit+1))

			transport.Reset()
			require.NoError(t, fetch(), "Reset must start a new pull budget")
		})
	}
}

func TestLimitsDefaults(t *testing.T) {
	assert.Equal(t, Limits{MaxBlobBytes: DefaultMaxBlobBytes, MaxPullBytes: DefaultMaxBlobBytes + PullAllowanceBytes},
		NewTransport(http.DefaultTransport, Limits{}).Limits())
	assert.Equal(t, Limits{MaxBlobBytes: DefaultMaxBlobBytes, MaxPullBytes: DefaultMaxBlobBytes + PullAllowanceBytes},
		NewTransport(http.DefaultTransport, Limits{MaxBlobBytes: -1, MaxPullBytes: -1}).Limits())
	assert.Equal(t, Limits{MaxBlobBytes: 10, MaxPullBytes: 10 + PullAllowanceBytes},
		NewTransport(http.DefaultTransport, Limits{MaxBlobBytes: 10}).Limits())
	assert.Equal(t, Limits{MaxBlobBytes: 10, MaxPullBytes: 5},
		NewTransport(http.DefaultTransport, Limits{MaxBlobBytes: 10, MaxPullBytes: 5}).Limits())
}

func TestLogRejection(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	logger := zap.New(core)

	lerr := &LimitError{Scope: ScopePull, Host: "registry.example.com", Bytes: 42, Limit: 40}
	assert.True(t, LogRejection(logger, fmt.Errorf("pull chart: %w", lerr)))
	assert.False(t, LogRejection(logger, errors.New("unrelated")))
	assert.False(t, LogRejection(logger, nil))

	entries := logs.All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	assert.Equal(t, "registry.example.com", fields["registry_host"])
	assert.Equal(t, ScopePull, fields["limit_scope"])
	assert.Equal(t, int64(42), fields["size_bytes"])
	assert.Equal(t, int64(40), fields["limit_bytes"])
}

// testRegistry serves one chart manifest over the OCI distribution API.
type testRegistry struct {
	manifest       []byte
	manifestDigest string
	blobs          map[string][]byte
	// oversized maps a blob digest to a declared size; the handler then
	// streams zeros until the client hangs up.
	oversized map[string]int64
	sent      atomic.Int64
}

type descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

const manifestMediaType = "application/vnd.oci.image.manifest.v1+json"

func sha256Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func newTestRegistry(t *testing.T, layers []descriptor, blobs map[string][]byte, oversized map[string]int64) *testRegistry {
	t.Helper()
	config := []byte(`{"name":"test","version":"1.0.0","apiVersion":"v2"}`)
	configDesc := descriptor{MediaType: registry.ConfigMediaType, Digest: sha256Digest(config), Size: int64(len(config))}
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     manifestMediaType,
		"config":        configDesc,
		"layers":        layers,
	})
	require.NoError(t, err)
	all := map[string][]byte{configDesc.Digest: config}
	for d, b := range blobs {
		all[d] = b
	}
	return &testRegistry{manifest: manifest, manifestDigest: sha256Digest(manifest), blobs: all, oversized: oversized}
}

func (r *testRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	const repoPrefix = "/v2/team/blobs/uploads/chart/"
	rest, ok := strings.CutPrefix(req.URL.Path, repoPrefix)
	if !ok {
		http.NotFound(w, req)
		return
	}
	switch {
	case rest == "manifests/1.0.0" || rest == "manifests/"+r.manifestDigest:
		w.Header().Set("Content-Type", manifestMediaType)
		w.Header().Set("Docker-Content-Digest", r.manifestDigest)
		w.Header().Set("Content-Length", strconv.Itoa(len(r.manifest)))
		if req.Method == http.MethodGet {
			_, _ = w.Write(r.manifest)
		}
	case strings.HasPrefix(rest, "blobs/"):
		d := strings.TrimPrefix(rest, "blobs/")
		if size, ok := r.oversized[d]; ok {
			w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
			w.WriteHeader(http.StatusOK)
			chunk := make([]byte, 4096)
			for sent := int64(0); sent < size; sent += int64(len(chunk)) {
				n, err := w.Write(chunk)
				r.sent.Add(int64(n))
				if err != nil {
					return
				}
			}
			return
		}
		b, ok := r.blobs[d]
		if !ok {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		n, _ := w.Write(b)
		r.sent.Add(int64(n))
	default:
		http.NotFound(w, req)
	}
}

// pullThroughHelm pulls the test chart with Helm's registry client over a
// Transport, the way helm-reval wires chart pulls.
func pullThroughHelm(t *testing.T, reg *testRegistry, limits Limits) error {
	t.Helper()
	srv := httptest.NewServer(reg)
	t.Cleanup(srv.Close)
	srvURL, err := url.Parse(srv.URL)
	require.NoError(t, err)

	client, err := registry.NewClient(
		registry.ClientOptPlainHTTP(),
		registry.ClientOptWriter(io.Discard),
		registry.ClientOptHTTPClient(&http.Client{Transport: NewTransport(http.DefaultTransport, limits)}),
	)
	require.NoError(t, err)
	_, err = client.Pull(srvURL.Host + "/team/blobs/uploads/chart:1.0.0")
	return err
}

func chartLayer(content []byte) descriptor {
	return descriptor{MediaType: registry.ChartLayerMediaType, Digest: sha256Digest(content), Size: int64(len(content))}
}

func TestHelmPullWithinLimits(t *testing.T) {
	content := bytes.Repeat([]byte("c"), 512)
	layer := chartLayer(content)
	reg := newTestRegistry(t, []descriptor{layer}, map[string][]byte{layer.Digest: content}, nil)

	require.NoError(t, pullThroughHelm(t, reg, Limits{MaxBlobBytes: 1024}))
}

func TestHelmPullRejectsOversizedChartLayer(t *testing.T) {
	layer := descriptor{
		MediaType: registry.ChartLayerMediaType,
		Digest:    sha256Digest([]byte("oversized chart layer")),
		Size:      64 * 1024 * 1024,
	}
	reg := newTestRegistry(t, []descriptor{layer}, nil, map[string]int64{layer.Digest: layer.Size})

	err := pullThroughHelm(t, reg, Limits{MaxBlobBytes: 1024})
	require.ErrorIs(t, err, ErrTooLarge)
	var lerr *LimitError
	require.ErrorAs(t, err, &lerr)
	assert.Equal(t, ScopeBlob, lerr.Scope)
	// The server may push a few kernel buffers before the client hangs up,
	// but nothing close to the declared layer size reaches the client.
	assert.Less(t, reg.sent.Load(), layer.Size)
}

func TestHelmPullRejectsManyLayersAboveThePullLimit(t *testing.T) {
	const blobLimit, pullLimit = 1024, 2048
	var layers []descriptor
	blobs := map[string][]byte{}
	for i := range 8 {
		content := bytes.Repeat([]byte{byte('a' + i)}, 800)
		layer := chartLayer(content)
		layers = append(layers, layer)
		blobs[layer.Digest] = content
	}
	reg := newTestRegistry(t, layers, blobs, nil)

	err := pullThroughHelm(t, reg, Limits{MaxBlobBytes: blobLimit, MaxPullBytes: pullLimit})
	require.ErrorIs(t, err, ErrTooLarge)
	var lerr *LimitError
	require.ErrorAs(t, err, &lerr)
	assert.Equal(t, ScopePull, lerr.Scope)
}
