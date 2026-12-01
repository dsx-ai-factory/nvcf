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

package reval

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"helm.sh/helm/v3/pkg/registry"

	credhelper "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/imagecredential"
)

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

func newBlobRequest(t *testing.T, path string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "https://registry.example.com"+path, nil)
	require.NoError(t, err)
	return req
}

func TestChartBlobLimitTransport(t *testing.T) {
	const limit = 16
	blobPath := "/v2/charts/test/blobs/sha256:" + strings.Repeat("a", 64)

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
			req:           func(t *testing.T) *http.Request { return newBlobRequest(t, blobPath) },
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantErr:       true,
			wantMaxRead:   0,
		},
		{
			name:          "unknown size above the limit stops after the limit",
			req:           func(t *testing.T) *http.Request { return newBlobRequest(t, blobPath) },
			bodySize:      limit * 4,
			contentLength: -1,
			wantErr:       true,
			wantMaxRead:   limit + 1,
		},
		{
			name:          "blob at the limit is accepted",
			req:           func(t *testing.T) *http.Request { return newBlobRequest(t, blobPath) },
			bodySize:      limit,
			contentLength: -1,
			wantMaxRead:   limit,
		},
		{
			name: "redirected blob download is limited",
			req: func(t *testing.T) *http.Request {
				orig := newBlobRequest(t, blobPath)
				hop, err := http.NewRequest(http.MethodGet, "https://storage.example.com/data/object", nil)
				require.NoError(t, err)
				hop.Response = &http.Response{StatusCode: http.StatusTemporaryRedirect, Request: orig}
				return hop
			},
			bodySize:      limit * 4,
			contentLength: limit * 4,
			wantErr:       true,
			wantMaxRead:   0,
		},
		{
			name:          "manifest requests are not limited",
			req:           func(t *testing.T) *http.Request { return newBlobRequest(t, "/v2/charts/test/manifests/1.0.0") },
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
			transport := newChartBlobLimitTransport(next, limit)

			resp, err := transport.RoundTrip(tt.req(t))
			if err == nil {
				_, err = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
			}

			if tt.wantErr {
				require.ErrorIs(t, err, errOCIChartBlobTooLarge)
			} else {
				require.NoError(t, err)
			}
			assert.LessOrEqual(t, body.read, tt.wantMaxRead)
			assert.True(t, body.closed, "response body must be closed")
		})
	}
}

func TestNewChartBlobLimitTransportDefaultsLimit(t *testing.T) {
	for _, limit := range []int64{0, -1} {
		transport := newChartBlobLimitTransport(http.DefaultTransport, limit).(*chartBlobLimitTransport)
		assert.Equal(t, DefaultMaxOCIChartBlobBytes, transport.maxBytes)
	}
}

// TestHelmPullRejectsOversizedChartLayer pulls a chart through the Helm
// registry client wired like runHelmTemplate. The registry declares a chart
// layer above the limit; the pull must fail with the size error without
// receiving any layer bytes.
func TestHelmPullRejectsOversizedChartLayer(t *testing.T) {
	origPlain := plainHTTP
	plainHTTP = true
	t.Cleanup(func() { plainHTTP = origPlain })
	origDisable := disableSafeDialer
	disableSafeDialer = true
	t.Cleanup(func() { disableSafeDialer = origDisable })

	const limit = 1024
	type descriptor struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	}
	sha256Digest := func(b []byte) string {
		sum := sha256.Sum256(b)
		return "sha256:" + hex.EncodeToString(sum[:])
	}
	const manifestMediaType = "application/vnd.oci.image.manifest.v1+json"

	config := []byte(`{"name":"test","version":"1.0.0","apiVersion":"v2"}`)
	configDesc := descriptor{
		MediaType: registry.ConfigMediaType,
		Digest:    sha256Digest(config),
		Size:      int64(len(config)),
	}
	layerDesc := descriptor{
		MediaType: registry.ChartLayerMediaType,
		Digest:    sha256Digest([]byte("oversized chart layer")),
		Size:      64 * 1024 * 1024,
	}
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     manifestMediaType,
		"config":        configDesc,
		"layers":        []descriptor{layerDesc},
	})
	require.NoError(t, err)
	manifestDigest := sha256Digest(manifest)

	var layerBytesSent atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/charts/test/manifests/1.0.0", "/v2/charts/test/manifests/" + manifestDigest:
			w.Header().Set("Content-Type", manifestMediaType)
			w.Header().Set("Docker-Content-Digest", manifestDigest)
			w.Header().Set("Content-Length", strconv.Itoa(len(manifest)))
			if r.Method == http.MethodGet {
				_, _ = w.Write(manifest)
			}
		case "/v2/charts/test/blobs/" + configDesc.Digest:
			_, _ = w.Write(config)
		case "/v2/charts/test/blobs/" + layerDesc.Digest:
			w.Header().Set("Content-Length", strconv.FormatInt(layerDesc.Size, 10))
			w.WriteHeader(http.StatusOK)
			chunk := make([]byte, 4096)
			for sent := int64(0); sent < layerDesc.Size; sent += int64(len(chunk)) {
				n, err := w.Write(chunk)
				layerBytesSent.Add(int64(n))
				if err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	srvURL, err := url.Parse(srv.URL)
	require.NoError(t, err)

	h, err := NewHandler(zaptest.NewLogger(t), "reval", HandlerOptions{MaxOCIChartBlobBytes: limit})
	require.NoError(t, err)

	settings, settingsDir, err := initHelmEnv()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(settingsDir) })

	authorizer := newORASClient(h.chartRegistryHTTPClient, credhelper.NewCredentialStore())
	client, err := newRegistryClient(context.Background(), settings, authorizer)
	require.NoError(t, err)

	_, err = client.Pull(srvURL.Host + "/charts/test:1.0.0")
	require.ErrorIs(t, err, errOCIChartBlobTooLarge)
	// The server may push a few kernel buffers before the client hangs up,
	// but nothing close to the declared layer size reaches the client.
	assert.Less(t, layerBytesSent.Load(), layerDesc.Size)
}
