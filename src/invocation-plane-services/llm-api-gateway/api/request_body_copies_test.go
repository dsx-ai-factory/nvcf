/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package api

import (
	"bytes"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// The tests in this file measure heap allocation with runtime.MemStats, which
// counts every goroutine in the process, so they do not run in parallel.

// raceDetector is set in a race build (race_test.go), where the gateway
// allocates more than in a normal build.
var raceDetector bool

// allocatedBytes returns how many bytes f allocates on the heap. It collects
// twice first, which empties every sync.Pool, so f allocates what it needs
// whatever ran before it. It measures under the default GC policy: with a
// lower GOGC or a memory limit, collections during f empty the pools in the
// middle of a request, and a chat request allocates one more body size.
func allocatedBytes(f func()) uint64 {
	defer debug.SetGCPercent(debug.SetGCPercent(100))
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))

	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Once the request body is in memory, captureRequestBody returns those bytes
// instead of a copy, and the body stays readable from the start for the next
// reader.
func TestCaptureRequestBodyReturnsTheBodyInMemoryWithoutCopying(t *testing.T) {
	const size = 16 << 20
	body := bytes.Repeat([]byte("a"), size)

	tests := []struct {
		name   string
		buffer func(*http.Request) error
	}{
		{"buffered under a limit", func(r *http.Request) error { return bufferRequestBody(r, 64<<20) }},
		{"buffered without a limit", func(r *http.Request) error { return bufferRequestBody(r, 0) }},
		{"captured before", func(r *http.Request) error {
			_, err := captureRequestBody(r)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
			require.NoError(t, tt.buffer(req))

			var got []byte
			var err error
			allocated := allocatedBytes(func() { got, err = captureRequestBody(req) })
			require.NoError(t, err)
			require.True(t, bytes.Equal(body, got), "captured body differs from the request body")
			require.Less(t, allocated, uint64(64<<10), "captured a %d-byte body with %d bytes allocated", size, allocated)

			again, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.True(t, bytes.Equal(body, again), "the next reader did not get the whole body")
			require.EqualValues(t, size, req.ContentLength)
		})
	}
}

// largeBodyUpstream answers each route the gateway forwards to without keeping
// the request body, so a test measures only the gateway's own allocations.
func largeBodyUpstream(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	switch r.URL.Path {
	case "/v1/chat/completions":
		w.Header().Set(echo.HeaderContentType, "text/event-stream")
		_, _ = io.WriteString(w, passthroughChatUpstreamSSE)
	case "/v1/responses":
		w.Header().Set(echo.HeaderContentType, "text/event-stream")
		_, _ = io.WriteString(w, forwardedResponsesUpstream)
	case "/v1/messages":
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = io.WriteString(w, forwardedMessagesUpstream)
	case "/v1/embeddings":
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = io.WriteString(w, forwardedEmbeddingsUpstream)
	case decisionsEndpointPath:
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = io.WriteString(w, `{"answers":[{"name":"escalate","probability":0.99,"type":"predicate"}]}`)
	case systemOneEndpointPath:
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = io.WriteString(w, `{"answers":{"q1":{"noul":0.99,"type":"noul"}}}`)
	default:
		http.NotFound(w, r)
	}
}

// A 16 MiB request allocates at most a set multiple of its size on its way
// through the gateway. Each multiple is the most a route allocated in repeated
// runs on Go 1.26 and 1.27 with the body read once, plus 0.82 of the body
// size. Reading the body again allocates about 2.2 times its size, so a second
// read fails the route.
func TestLargeRequestBodyAllocationsStayBounded(t *testing.T) {
	if raceDetector {
		t.Skip("the race detector changes how much the gateway allocates")
	}
	upstream := httptest.NewServer(http.HandlerFunc(largeBodyUpstream))
	t.Cleanup(upstream.Close)
	e := newPassthroughAPI(t, upstream.URL)

	text := strings.Repeat("a", 16<<20)
	tests := []struct {
		name        string
		path        string
		body        string
		maxMultiple float64
	}{
		{"chat", "/v1/chat/completions", `{"model":"fn-alpha/company/model","messages":[{"role":"user","content":"` + text + `"}]}`, 21},
		{"responses", "/v1/responses", `{"model":"fn-alpha/company/model","input":"` + text + `"}`, 18},
		{"messages", "/v1/messages", `{"model":"fn-alpha/company/model","max_tokens":16,"messages":[{"role":"user","content":"` + text + `"}]}`, 12},
		{"embeddings", "/v1/embeddings", `{"model":"fn-alpha/company/model","input":["` + text + `"]}`, 11},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The least of three runs leaves out what other goroutines allocate.
			least := uint64(math.MaxUint64)
			for range 3 {
				var rec *httptest.ResponseRecorder
				allocated := allocatedBytes(func() { rec = servePassthroughRequest(t, e, tt.path, tt.body) })
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				least = min(least, allocated)
			}
			multiple := float64(least) / float64(len(tt.body))
			t.Logf("%s: allocated %.2fx the body size (%d bytes)", tt.name, multiple, least)
			require.LessOrEqual(t, multiple, tt.maxMultiple, "allocated %.2fx the body size (%d bytes)", multiple, least)
		})
	}
}
