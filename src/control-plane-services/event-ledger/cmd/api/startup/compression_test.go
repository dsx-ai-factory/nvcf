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

package startup

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestK8sEventsCompressionWrapper_ResponseEncoding pins the response encoding
// the k8s-events endpoint negotiates, so a dependency upgrade that changes the
// gzhttp defaults shows up as a test failure.
func TestK8sEventsCompressionWrapper_ResponseEncoding(t *testing.T) {
	wrapper, err := newK8sEventsCompressionWrapper()
	require.NoError(t, err)

	body := strings.Repeat("compressible k8s event response ", 128)
	require.Greater(t, len(body), 1024)

	handler := wrapper(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))

	tests := []struct {
		acceptEncoding string
		wantEncoding   string
	}{
		{acceptEncoding: "", wantEncoding: ""},
		{acceptEncoding: "gzip", wantEncoding: "gzip"},
		{acceptEncoding: "zstd", wantEncoding: "zstd"},
		{acceptEncoding: "gzip, zstd", wantEncoding: "zstd"},
		{acceptEncoding: "zstd, gzip", wantEncoding: "zstd"},
		{acceptEncoding: "zstd, identity;q=0", wantEncoding: "zstd"},
		{acceptEncoding: "gzip;q=1.0, zstd;q=0.5", wantEncoding: "gzip"},
		{acceptEncoding: "*", wantEncoding: ""},
	}
	for _, tt := range tests {
		t.Run(tt.acceptEncoding, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v3/ledger/k8s-events", nil)
			if tt.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", tt.acceptEncoding)
			}
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			require.Equal(t, tt.wantEncoding, rec.Header().Get("Content-Encoding"))
			assert.Equal(t, body, decodeResponseBody(t, tt.wantEncoding, rec.Body))
		})
	}
}

func decodeResponseBody(t *testing.T, encoding string, r io.Reader) string {
	t.Helper()
	var decoded []byte
	var err error
	switch encoding {
	case "":
		decoded, err = io.ReadAll(r)
	case "gzip":
		zr, gzErr := gzip.NewReader(r)
		require.NoError(t, gzErr)
		decoded, err = io.ReadAll(zr)
	case "zstd":
		zr, zErr := zstd.NewReader(r)
		require.NoError(t, zErr)
		defer zr.Close()
		decoded, err = io.ReadAll(zr)
	default:
		t.Fatalf("unexpected encoding %q", encoding)
	}
	require.NoError(t, err)
	return string(decoded)
}

func TestK8sEventsCompressionWrapper_DecompressesGzipRequests(t *testing.T) {
	wrapper, err := newK8sEventsCompressionWrapper()
	require.NoError(t, err)

	payload := `{"kind":"Event","reason":"Scheduled"}`
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	_, err = io.WriteString(zw, payload)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	var received string
	handler := wrapper(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, readErr := io.ReadAll(r.Body)
		require.NoError(t, readErr)
		received = string(b)
		w.WriteHeader(http.StatusAccepted)
	}))

	req := httptest.NewRequest(http.MethodPost, "/v3/ledger/k8s-events", &compressed)
	req.Header.Set("Content-Encoding", "gzip")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, payload, received)
}
