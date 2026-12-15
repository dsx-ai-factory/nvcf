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

package gateway

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	config "ai-api-gateway-service/gateway_config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const (
	routedModelJSON = `"model":"` + llmFunctionID + "/" + publicModel + `"`
	// overrideModel differs from publicModel, so a test sees which one it got.
	overrideModel = "nvidia/llama-3.3-70b"
)

func hiddenMappings(entry config.ModelFunctionDetails) *config.GatewayConfig {
	entry.OverrideName = overrideModel
	return llmMappings(entry)
}

// serveHidden sends one chat completion through the gateway to an upstream
// that answers with handler, and returns the response and what upstream saw.
func serveHidden(t *testing.T, mappings *config.GatewayConfig, handler http.HandlerFunc, header http.Header) (*httptest.ResponseRecorder, capturedRequest) {
	t.Helper()
	requests := make(chan capturedRequest, 1)
	upstream := captureServer(t, requests, handler)
	req := openAIRequest(t, "/v1/chat/completions", `{"model":"`+publicModel+`"}`)
	for name, values := range header {
		req.Header[name] = values
	}
	rec := httptest.NewRecorder()
	openAIMux(t, mappings, "http://nvcf.invalid", upstream.URL).ServeHTTP(rec, req)
	return rec, awaitRequest(t, requests)
}

func TestOpenAIDirector_HideFunctionIDNonStreamed(t *testing.T) {
	upstreamBody := `{"id":"x",` + routedModelJSON + `}`
	rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(upstreamBody)))
		w.Header().Set("Content-Digest", "sha-256=:AAAA:")
		w.Header().Set("Repr-Digest", "sha-256=:AAAA:")
		_, _ = w.Write([]byte(upstreamBody))
	}, nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, `{"id":"x","model":"`+overrideModel+`"}`, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	assert.NotEqual(t, strconv.Itoa(len(upstreamBody)), rec.Header().Get("Content-Length"))
	assert.Empty(t, rec.Header().Get("Content-Digest"))
	assert.Empty(t, rec.Header().Get("Repr-Digest"))
}

func TestOpenAIDirector_HideFunctionIDStreamed(t *testing.T) {
	stream := "data: {" + routedModelJSON + `,"n":1}` + "\n\n" +
		"data: {" + routedModelJSON + `,"n":2}` + "\n\n" +
		`data: {"error":{"message":"function ` + llmFunctionID + ` unavailable"}}` + "\n\n"
	rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(stream))
	}, nil)

	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	assert.Contains(t, rec.Body.String(), `"model":"`+overrideModel+`","n":2`)
	assert.Contains(t, rec.Body.String(), "function "+overrideModel+" unavailable")
}

func TestOpenAIDirector_HideFunctionIDFirstEventNotDelayed(t *testing.T) {
	release := make(chan struct{})
	// Deferred, so a failed assertion still unblocks the upstream before the
	// cleanups wait for its handler.
	defer close(release)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {" + routedModelJSON + "}\n\n"))
		w.(http.Flusher).Flush()
		<-release
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	t.Cleanup(backend.Close)
	proxy := httptest.NewServer(openAIMux(t, hiddenMappings(llmModelEntry()), "http://nvcf.invalid", backend.URL))
	t.Cleanup(proxy.Close)

	// A held first event then fails the test instead of hanging it.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, proxy.URL+"/v1/chat/completions",
		bytes.NewBufferString(`{"model":"`+publicModel+`","stream":true}`))
	require.NoError(t, err)
	req.Host = openAIHost
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, `data: {"model":"`+overrideModel+`"}`+"\n", line, "first event must arrive, rewritten, before the upstream finishes")
}

func TestOpenAIDirector_HideFunctionIDOn429(t *testing.T) {
	entry := llmModelEntry()
	// The appended message is filtered too.
	entry.TooManyRequestsMessage = "try later, function " + llmFunctionID
	rec, _ := serveHidden(t, hiddenMappings(entry), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"busy: ` + llmFunctionID + "/" + publicModel + `"}}`))
	}, nil)

	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Contains(t, rec.Body.String(), "try later, function "+overrideModel)
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	assert.Empty(t, rec.Header().Get("Content-Length"))
}

func TestOpenAIDirector_HideFunctionIDEncodedIs502(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	t.Cleanup(zap.ReplaceGlobals(zap.New(core)))
	rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		// Any value but identity fails, not only the first.
		w.Header()["Content-Encoding"] = []string{"identity", "br"}
		_, _ = w.Write([]byte("{" + routedModelJSON + "}"))
	}, nil)

	assert.Equal(t, http.StatusBadGateway, rec.Code)
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	entries := logs.All()
	require.Len(t, entries, 1)
	logged := entries[0].ContextMap()["error"]
	assert.Contains(t, logged, `"br"`)
	assert.Contains(t, logged, llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDDropsAcceptEncoding(t *testing.T) {
	entry := llmModelEntry()
	entry.CustomHeaders = config.CustomHeaders{"Accept-Encoding": "br"}
	rec, upstream := serveHidden(t, hiddenMappings(entry), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{" + routedModelJSON + "}"))
	}, http.Header{"Accept-Encoding": {"br"}})

	assert.Equal(t, "identity", upstream.headers.Get("Accept-Encoding"))
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDSkipsAnthropicMessages(t *testing.T) {
	requests := make(chan capturedRequest, 1)
	upstreamBody := `{"type":"message",` + routedModelJSON + `}`
	upstream := captureServer(t, requests, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(upstreamBody))
	})
	// Config validation rejects overrideName here; the director must still
	// leave native Anthropic responses alone.
	mappings := hiddenMappings(llmModelEntry())
	mappings.AnthropicMessages, mappings.OpenAI.ChatCompletions = mappings.OpenAI.ChatCompletions, nil
	rec := httptest.NewRecorder()
	openAIMux(t, mappings, "http://nvcf.invalid", upstream.URL).
		ServeHTTP(rec, openAIRequest(t, "/v1/messages", `{"model":"`+publicModel+`"}`))
	awaitRequest(t, requests)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, upstreamBody, rec.Body.String())
}

func TestOpenAIDirector_HideFunctionIDOffUnchanged(t *testing.T) {
	upstreamBody := "data: {" + routedModelJSON + "}\n\n"
	rec, upstream := serveHidden(t, llmMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(upstreamBody)))
		_, _ = w.Write([]byte(upstreamBody))
	}, http.Header{"Accept-Encoding": {"br"}})

	assert.Equal(t, upstreamBody, rec.Body.String())
	assert.Equal(t, strconv.Itoa(len(upstreamBody)), rec.Header().Get("Content-Length"))
	assert.Equal(t, "br", upstream.headers.Get("Accept-Encoding"))
}

// chunkReader returns one chunk per Read, then err (io.EOF when nil).
type chunkReader struct {
	chunks []string
	err    error
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if r.chunks[0] == "" {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

// serveChunks proxies one request through ServeProxy to an upstream whose
// body returns one chunk per Read, then readErr (EOF when nil), so every split
// reaches the filter as its own read.
func serveChunks(t *testing.T, chunks []string, readErr error) *httptest.ResponseRecorder {
	t.Helper()
	director, err := NewLLMGatewayDirector("http://llm.test", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(&chunkReader{chunks: chunks, err: readErr}),
			Request:    req,
		}, nil
	}))
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	_ = director.ServeProxy(LLMGatewayRequest{HideFunctionID: llmFunctionID, PublicModel: publicModel, OverrideName: overrideModel}, rec, req)
	return rec
}

// hiddenBodies maps an upstream body to what the caller receives.
var hiddenBodies = map[string][2]string{
	"routed":        {routedModelJSON, `"model":"` + overrideModel + `"`},
	"escaped slash": {`"model":"` + llmFunctionID + `\/` + strings.ReplaceAll(publicModel, "/", `\/`) + `"`, `"model":"` + overrideModel + `"`},
	"upper routed":  {strings.ToUpper(llmFunctionID + "/" + publicModel), overrideModel},
	"routed cut":    {llmFunctionID + "/meta", overrideModel + "/meta"},
	"other path":    {"functions/" + llmFunctionID + "/versions/v1", "functions/" + overrideModel + "/versions/v1"},
	"bare":          {"function " + llmFunctionID + " unavailable", "function " + overrideModel + " unavailable"},
	"upper bare":    {"function " + strings.ToUpper(llmFunctionID) + " unavailable", "function " + overrideModel + " unavailable"},
	"bare then bs":  {llmFunctionID + `\n`, overrideModel + `\n`},
	"two in one":    {llmFunctionID + "/" + publicModel + " " + llmFunctionID, overrideModel + " " + overrideModel},
	"partial only":  {llmFunctionID[:5] + " end", llmFunctionID[:5] + " end"},
	"no match":      {"data: {\"x\":1}\n\n", "data: {\"x\":1}\n\n"},
}

func TestOpenAIDirector_HideFunctionIDSplitAcrossUpstreamReads(t *testing.T) {
	for name, body := range hiddenBodies {
		// i == 0 sends the whole body in one read.
		for i := 0; i < len(body[0]); i++ {
			rec := serveChunks(t, []string{body[0][:i], body[0][i:]}, nil)
			require.Equal(t, body[1], rec.Body.String(), "%s split at %d", name, i)
		}
	}
}

func TestOpenAIDirector_HideFunctionIDMidStreamErrorNoPartialID(t *testing.T) {
	routed := llmFunctionID + "/" + publicModel
	for i := 1; i < len(routed); i++ {
		rec := serveChunks(t, []string{"data: ok\n\n", "data: " + routed[:i]}, errors.New("connection reset"))
		assert.Equal(t, "data: ok\n\ndata: ", rec.Body.String(), "partial routed model of length %d", i)
	}
}

func TestFunctionIDFilterEscapesOverrideName(t *testing.T) {
	f := newFunctionIDFilter(io.NopCloser(strings.NewReader(`{"error":"`+llmFunctionID+` down"}`)), llmFunctionID, publicModel, `a"b\c`)
	defer f.Close()
	out, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Equal(t, `{"error":"a\"b\\c down"}`, string(out))
}
