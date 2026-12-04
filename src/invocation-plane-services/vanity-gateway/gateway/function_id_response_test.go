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
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	config "ai-api-gateway-service/gateway_config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const routedModelJSON = `"model":"` + llmFunctionID + "/" + publicModel + `"`

func hiddenMappings(entry config.ModelFunctionDetails) *config.GatewayConfig {
	mappings := llmMappings(entry)
	mappings.OpenAI.HideFunctionIDInResponses = true
	return mappings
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
		_, _ = w.Write([]byte(upstreamBody))
	}, nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, `{"id":"x","model":"`+publicModel+`"}`, rec.Body.String())
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	assert.NotEqual(t, strconv.Itoa(len(upstreamBody)), rec.Header().Get("Content-Length"))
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
	assert.Contains(t, rec.Body.String(), `"model":"`+publicModel+`","n":2`)
	assert.Contains(t, rec.Body.String(), "function "+publicModel+" unavailable")
}

func TestOpenAIDirector_HideFunctionIDFirstEventNotDelayed(t *testing.T) {
	release := make(chan struct{})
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

	req, err := http.NewRequest(http.MethodPost, proxy.URL+"/v1/chat/completions",
		bytes.NewBufferString(`{"model":"`+publicModel+`","stream":true}`))
	require.NoError(t, err)
	req.Host = openAIHost
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, `data: {"model":"`+publicModel+`"}`+"\n", line, "first event must arrive, rewritten, before the upstream finishes")
	close(release)
	_, err = io.ReadAll(reader)
	require.NoError(t, err)
}

func TestOpenAIDirector_HideFunctionIDOn429(t *testing.T) {
	entry := llmModelEntry()
	entry.TooManyRequestsMessage = "try later"
	rec, _ := serveHidden(t, hiddenMappings(entry), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"busy: ` + llmFunctionID + "/" + publicModel + `"}}`))
	}, nil)

	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	assert.Contains(t, rec.Body.String(), "try later")
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
	assert.Equal(t, strconv.Itoa(rec.Body.Len()), rec.Header().Get("Content-Length"))
}

func TestOpenAIDirector_HideFunctionIDEncodedIs502(t *testing.T) {
	rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write([]byte("{" + routedModelJSON + "}"))
	}, nil)

	assert.Equal(t, http.StatusBadGateway, rec.Code)
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDDropsAcceptEncoding(t *testing.T) {
	entry := llmModelEntry()
	entry.CustomHeaders = config.CustomHeaders{"Accept-Encoding": "br"}
	rec, upstream := serveHidden(t, hiddenMappings(entry), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{" + routedModelJSON + "}"))
	}, http.Header{"Accept-Encoding": {"br"}})

	assert.NotContains(t, upstream.headers.Get("Accept-Encoding"), "br")
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDSkipsAnthropicMessages(t *testing.T) {
	requests := make(chan capturedRequest, 1)
	upstreamBody := `{"type":"message",` + routedModelJSON + `}`
	upstream := captureServer(t, requests, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(upstreamBody))
	})
	mappings := hiddenMappings(llmModelEntry())
	mappings.OpenAI.ChatCompletions = nil
	mappings.AnthropicMessages = map[string]config.ModelFunctionDetails{"llm": llmModelEntry()}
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

func TestOpenAIDirector_HideFunctionIDEncodedAnyValueIs502(t *testing.T) {
	rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header()["Content-Encoding"] = []string{"identity", "br"}
		_, _ = w.Write([]byte("{" + routedModelJSON + "}"))
	}, nil)

	assert.Equal(t, http.StatusBadGateway, rec.Code)
	assert.NotContains(t, rec.Body.String(), llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDEncodedLogsOnce(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	t.Cleanup(zap.ReplaceGlobals(zap.New(core)))
	serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "br")
	}, nil)

	entries := logs.All()
	require.Len(t, entries, 1)
	logged := entries[0].ContextMap()["error"]
	assert.Contains(t, logged, `"br"`)
	assert.Contains(t, logged, llmFunctionID)
}

func TestOpenAIDirector_HideFunctionIDDecodesGzip(t *testing.T) {
	rec, upstream := serveHidden(t, hiddenMappings(llmModelEntry()), func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "gzip", r.Header.Get("Accept-Encoding"))
		w.Header().Set("Content-Encoding", "gzip")
		zw := gzip.NewWriter(w)
		_, _ = zw.Write([]byte("{" + routedModelJSON + "}"))
		_ = zw.Close()
	}, http.Header{"Accept-Encoding": {"br"}})

	assert.Equal(t, "gzip", upstream.headers.Get("Accept-Encoding"))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, `{"model":"`+publicModel+`"}`, rec.Body.String())
}

// flushedUpstream writes each part as its own flushed chunk, then, if
// breakAfter, drops the connection without finishing the response.
func flushedUpstream(parts []string, breakAfter bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range parts {
			_, _ = w.Write([]byte(part))
			w.(http.Flusher).Flush()
			time.Sleep(time.Millisecond)
		}
		if breakAfter {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}
	}
}

func TestOpenAIDirector_HideFunctionIDSplitAcrossUpstreamWrites(t *testing.T) {
	for _, event := range []string{
		"data: {" + routedModelJSON + "}\n\n",
		`data: {"model":"` + llmFunctionID + `\/` + publicModel + `"}` + "\n\n",
	} {
		for i := 1; i < len(event); i++ {
			rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()), flushedUpstream([]string{event[:i], event[i:]}, false), nil)
			require.Equal(t, `data: {"model":"`+publicModel+`"}`+"\n\n", rec.Body.String(), "split at %d", i)
		}
	}
}

func TestOpenAIDirector_HideFunctionIDMidStreamErrorNoPartialID(t *testing.T) {
	for i := 1; i < len(llmFunctionID); i++ {
		rec, _ := serveHidden(t, hiddenMappings(llmModelEntry()),
			flushedUpstream([]string{"data: ok\n\ndata: " + llmFunctionID[:i]}, true), nil)
		assert.NotContains(t, rec.Body.String(), llmFunctionID[:i], "partial ID of length %d", i)
		assert.Contains(t, rec.Body.String(), "data: ok\n\n")
	}
}
