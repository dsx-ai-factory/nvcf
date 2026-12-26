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
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

func newPassthroughAPIWithOptions(t *testing.T, upstreamURL string, opts ...HandlerOption) *echo.Echo {
	t.Helper()

	cfg := config.Default()
	cfg.ModelURIAllowlistEnabled = true
	stargate, err := provider.NewStargateProvider(config.StargateConfig{URL: upstreamURL})
	require.NoError(t, err)

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	RegisterRoutes(e, NewHandlers(cfg, stargate, nil, opts...))
	return e
}

func postJSONWithDeadline(t *testing.T, client *http.Client, url string, body string, timeout time.Duration) *http.Response {
	t.Helper()

	reqCtx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)

	resp, err := client.Do(req)
	require.NoError(t, err)
	return resp
}

func TestChatCompletionsStreamFlushesHeadersBeforeFirstChunk(t *testing.T) {
	t.Parallel()

	upstreamOpened := make(chan struct{})
	releaseUpstreamCh := make(chan struct{})
	var releaseUpstreamOnce sync.Once
	releaseUpstream := func() {
		releaseUpstreamOnce.Do(func() {
			close(releaseUpstreamCh)
		})
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set(echo.HeaderContentType, "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		close(upstreamOpened)
		<-releaseUpstreamCh
		_, _ = io.WriteString(w, chatStreamPartialChunk+"data: [DONE]\n\n")
		w.(http.Flusher).Flush()
	}))
	t.Cleanup(upstream.Close)

	gateway := httptest.NewServer(newPassthroughAPI(t, upstream.URL))
	t.Cleanup(gateway.Close)
	t.Cleanup(releaseUpstream)

	reqCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	type doResult struct {
		resp *http.Response
		err  error
	}
	resCh := make(chan doResult, 1)
	go func() {
		clientBody := `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":true}`
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(clientBody))
		if err != nil {
			resCh <- doResult{err: err}
			return
		}
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		resp, err := gateway.Client().Do(req)
		resCh <- doResult{resp: resp, err: err}
	}()

	select {
	case <-upstreamOpened:
	case <-reqCtx.Done():
		t.Fatalf("gateway did not open upstream before request deadline: %v", reqCtx.Err())
	}
	select {
	case res := <-resCh:
		require.NoError(t, res.err)
		defer res.resp.Body.Close()
		require.Equal(t, http.StatusOK, res.resp.StatusCode)
		require.Equal(t, "text/event-stream", res.resp.Header.Get(echo.HeaderContentType))
		require.Equal(t, "no-cache", res.resp.Header.Get(echo.HeaderCacheControl))
		require.Equal(t, "keep-alive", res.resp.Header.Get(echo.HeaderConnection))
		releaseUpstream()
		body, err := io.ReadAll(res.resp.Body)
		require.NoError(t, err)
		require.Contains(t, string(body), `"content":"partial"`)
		require.Contains(t, string(body), "data: [DONE]")
	case <-time.After(2 * time.Second):
		releaseUpstream()
		t.Fatal("gateway did not flush 200 OK and SSE headers while waiting for first upstream chunk")
	}
}

func TestChatCompletionsStreamSendsKeepAliveBeforeAndBetweenChunks(t *testing.T) {
	t.Parallel()

	sendFirstChunk := make(chan struct{})
	sendSecondChunk := make(chan struct{})
	var releaseFirstChunkOnce, releaseSecondChunkOnce sync.Once
	releaseFirstChunk := func() {
		releaseFirstChunkOnce.Do(func() {
			close(sendFirstChunk)
		})
	}
	releaseSecondChunk := func() {
		releaseSecondChunkOnce.Do(func() {
			close(sendSecondChunk)
		})
	}
	const secondChunk = `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"company-name/model-name","choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}` + "\n\n"

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set(echo.HeaderContentType, "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		<-sendFirstChunk
		_, _ = io.WriteString(w, chatStreamPartialChunk)
		w.(http.Flusher).Flush()

		<-sendSecondChunk
		_, _ = io.WriteString(w, secondChunk+"data: [DONE]\n\n")
		w.(http.Flusher).Flush()
	}))
	t.Cleanup(upstream.Close)

	e := newPassthroughAPIWithOptions(t, upstream.URL, WithChatStreamHeartbeatInterval(20*time.Millisecond))
	gateway := httptest.NewServer(e)
	t.Cleanup(gateway.Close)
	t.Cleanup(releaseFirstChunk)
	t.Cleanup(releaseSecondChunk)

	clientBody := `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":true}`
	resp := postJSONWithDeadline(t, gateway.Client(), gateway.URL+"/v1/chat/completions", clientBody, 5*time.Second)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	reader := bufio.NewReader(resp.Body)
	readFrame := func() string {
		t.Helper()
		var sb strings.Builder
		for {
			line, readErr := reader.ReadString('\n')
			require.NoError(t, readErr)
			sb.WriteString(line)
			if strings.HasSuffix(sb.String(), "\n\n") {
				return sb.String()
			}
		}
	}

	// 1. Before first chunk: receive at least one SSE keep-alive comment.
	firstFrame := readFrame()
	require.Equal(t, ": ping\n\n", firstFrame)
	releaseFirstChunk()

	// Drain any extra ping already queued before reading chunk 1.
	var chunk1Frame string
	for {
		f := readFrame()
		if f != ": ping\n\n" {
			chunk1Frame = f
			break
		}
	}
	require.True(t, strings.HasPrefix(chunk1Frame, "data: "), chunk1Frame)
	require.Contains(t, chunk1Frame, `"content":"partial"`)

	// 2. Between chunks: wait for at least one SSE keep-alive comment while silent.
	betweenFrame := readFrame()
	require.Equal(t, ": ping\n\n", betweenFrame)
	releaseSecondChunk()

	rest, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Contains(t, string(rest), `"content":"done"`)
	require.True(t, strings.HasSuffix(string(rest), "data: [DONE]\n\n"), string(rest))
}

func TestChatCompletionsStreamResetsKeepAliveTimerOnChunkWrite(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		events := make(chan provider.StreamEvent)
		handlers := NewHandlers(
			nil,
			&feedStreamProvider{stubStreamProvider: &stubStreamProvider{}, events: events},
			nil,
			WithChatStreamHeartbeatInterval(60*time.Millisecond),
		)
		gc, rec := newRateLimitGatewayContext()
		request := &provider.NormalizedRequest{ChatRequest: &models.ChatCompletionRequest{
			Model:    "fn-chat/company-name/model-name",
			Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
		}}

		done := make(chan error, 1)
		go func() {
			done <- handlers.AsOpenAIChatHandlers().streamChatCompletion(gc, request)
		}()
		synctest.Wait()

		chunk := provider.StreamEvent{Chunk: &models.ChatCompletionChunk{
			Choices: []models.ChatCompletionChunkChoice{{Delta: models.ChatCompletionChunkDelta{Content: ptr.To("tok")}}},
		}}
		// Total synthetic elapsed time (4 * 40ms = 160ms) exceeds the 60ms heartbeat
		// interval, while each gap stays at 40ms < 60ms under synctest's fake clock.
		for range 4 {
			time.Sleep(40 * time.Millisecond)
			events <- chunk
			synctest.Wait()
		}
		close(events)

		require.NoError(t, <-done)
		require.Equal(t, http.StatusOK, rec.Code)
		require.NotContains(t, rec.Body.String(), ": ping")
		require.True(t, strings.HasSuffix(rec.Body.String(), "data: [DONE]\n\n"))
	})
}

func TestChatCompletionsStreamReportsPreChunkFailureInStreamAfterHeaderFlush(t *testing.T) {
	t.Parallel()

	t.Run("upstream abort after ping before first chunk", func(t *testing.T) {
		t.Parallel()

		abortUpstream := make(chan struct{})
		var releaseAbortOnce sync.Once
		releaseAbort := func() {
			releaseAbortOnce.Do(func() {
				close(abortUpstream)
			})
		}

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set(echo.HeaderContentType, "text/event-stream")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-abortUpstream
			panic(http.ErrAbortHandler)
		}))
		t.Cleanup(upstream.Close)

		e := newPassthroughAPIWithOptions(t, upstream.URL, WithChatStreamHeartbeatInterval(20*time.Millisecond))
		handlerErr := captureHandlerError(e)
		gateway := httptest.NewServer(e)
		t.Cleanup(gateway.Close)
		t.Cleanup(releaseAbort)

		clientBody := `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":true}`
		resp := postJSONWithDeadline(t, gateway.Client(), gateway.URL+"/v1/chat/completions", clientBody, 5*time.Second)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)

		reader := bufio.NewReader(resp.Body)
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, ": ping\n", line)
		releaseAbort()

		rest, err := io.ReadAll(reader)
		require.NoError(t, err)
		fullBody := line + string(rest)
		require.NotContains(t, fullBody, "data: [DONE]")

		events := strings.Split(strings.TrimSuffix(fullBody, "\n\n"), "\n\n")
		last, isData := strings.CutPrefix(events[len(events)-1], "data: ")
		require.True(t, isData, fullBody)
		var errEnv openAIErrorResponse
		require.NoError(t, json.Unmarshal([]byte(last), &errEnv), fullBody)
		require.Equal(t, msgUpstreamStreamIncomplete, errEnv.Error.Message)
		require.Equal(t, "server_error", errEnv.Error.Type)

		var httpErr *echo.HTTPError
		require.ErrorAs(t, *handlerErr, &httpErr)
		require.Equal(t, http.StatusBadGateway, httpErr.Code)
	})

	t.Run("upstream HTTP 503 before stream open stays HTTP 503", func(t *testing.T) {
		t.Parallel()

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"message":"overloaded","type":"server_error"}}`)
		}))
		t.Cleanup(upstream.Close)

		e := newPassthroughAPIWithOptions(t, upstream.URL, WithChatStreamHeartbeatInterval(20*time.Millisecond))
		rec := servePassthroughRequest(t, e, "/v1/chat/completions", `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":true}`)
		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		require.NotContains(t, rec.Body.String(), ": ping")
	})
}

func TestChatCompletionsStreamStopsAndDrainsUpstreamWhenKeepAliveWriteFails(t *testing.T) {
	t.Parallel()

	events := make(chan provider.StreamEvent)
	handlers := NewHandlers(
		nil,
		&feedStreamProvider{stubStreamProvider: &stubStreamProvider{}, events: events},
		nil,
		WithChatStreamHeartbeatInterval(15*time.Millisecond),
	)
	gc, _ := newRateLimitGatewayContext()
	gc.Response().Writer = &failingWriteRecorder{ResponseRecorder: httptest.NewRecorder()}
	request := &provider.NormalizedRequest{ChatRequest: &models.ChatCompletionRequest{
		Model:    "fn-chat/company-name/model-name",
		Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
	}}

	err := handlers.AsOpenAIChatHandlers().streamChatCompletion(gc, request)
	require.ErrorIs(t, err, errClientGone)

	chunk := provider.StreamEvent{Chunk: &models.ChatCompletionChunk{
		Choices: []models.ChatCompletionChunkChoice{{Delta: models.ChatCompletionChunkDelta{Content: ptr.To("hi")}}},
	}}
	for range 3 {
		select {
		case events <- chunk:
		case <-time.After(time.Second):
			t.Fatal("the upstream stream is not drained after heartbeat write failed")
		}
	}
	close(events)
}
