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
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.uber.org/zap"
)

// DefaultMaxOCIChartBlobBytes bounds each blob that Helm pulls from an OCI
// registry for a chart. Helm keeps the chart layer in an in-memory store and
// then reads a second copy from it, and ORAS grows each copy's buffer by
// doubling, so a copy can hold up to twice the blob size. At 32 MiB the two
// copies stay at or below 128 MiB, well under the 512 MiB pod memory limit.
const DefaultMaxOCIChartBlobBytes int64 = 32 * 1024 * 1024

var errOCIChartBlobTooLarge = errors.New("OCI chart blob exceeds the size limit")

// chartBlobLimitTransport rejects OCI blob downloads above a byte limit before
// Helm buffers them. It checks Content-Length up front and caps the body for
// responses without one. Redirect hops of a blob request, for example to
// object storage, are limited as well.
type chartBlobLimitTransport struct {
	next     http.RoundTripper
	maxBytes int64
}

func newChartBlobLimitTransport(next http.RoundTripper, maxBytes int64) http.RoundTripper {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxOCIChartBlobBytes
	}
	return &chartBlobLimitTransport{next: next, maxBytes: maxBytes}
}

func (t *chartBlobLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil || !isOCIBlobGet(req) || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	if resp.ContentLength > t.maxBytes {
		_ = resp.Body.Close()
		logFromContext(req.Context()).Warn("Rejected OCI chart blob above the size limit",
			zap.String("host", originalRequest(req).URL.Host),
			zap.Int64("size_bytes", resp.ContentLength),
			zap.Int64("limit_bytes", t.maxBytes),
		)
		return nil, fmt.Errorf("%w: %d bytes declared, limit is %d bytes", errOCIChartBlobTooLarge, resp.ContentLength, t.maxBytes)
	}
	resp.Body = &limitedBlobBody{body: resp.Body, remaining: t.maxBytes, maxBytes: t.maxBytes}
	return resp, nil
}

// isOCIBlobGet reports whether the request, or the request that redirected to
// it, downloads a blob through the OCI distribution API.
func isOCIBlobGet(req *http.Request) bool {
	orig := originalRequest(req)
	if orig.Method != http.MethodGet {
		return false
	}
	path := orig.URL.Path
	return strings.HasPrefix(path, "/v2/") && strings.Contains(path, "/blobs/") && !strings.Contains(path, "/blobs/uploads/")
}

func originalRequest(req *http.Request) *http.Request {
	for req.Response != nil && req.Response.Request != nil {
		req = req.Response.Request
	}
	return req
}

type limitedBlobBody struct {
	body      io.ReadCloser
	remaining int64
	maxBytes  int64
}

func (b *limitedBlobBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		// Probe one byte to tell a blob of exactly maxBytes from a larger one.
		var probe [1]byte
		n, err := b.body.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: more than %d bytes received", errOCIChartBlobTooLarge, b.maxBytes)
		}
		return 0, err
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.body.Read(p)
	b.remaining -= int64(n)
	return n, err
}

func (b *limitedBlobBody) Close() error {
	return b.body.Close()
}
