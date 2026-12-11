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
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

// usageStreamFixture runs one streaming chat request with 4 input and 6 output
// tokens committed, and returns the client's SSE body and the net limiter charge.
type usageStreamFixture struct {
	streamOptions *models.ChatCompletionStreamOptions
	provider      provider.InferenceProvider
}

func (f usageStreamFixture) run(t *testing.T) (string, int64) {
	t.Helper()

	limiter := &recordingRateLimiter{}
	plan := ratelimit.NewAdmissionPlan(limiter, ratelimit.ResourceLimit{
		SubjectKey:      rateLimitSubjectKey("nca-456", "", "fn-chat"),
		SubjectRepr:     "org `nca-456` function `fn-chat`",
		Level:           ratelimit.LevelOrg,
		TokensPerMinute: 100,
	}, "req-stream")
	_, err := plan.Commit(context.Background(), ratelimit.ResourceRequest{InputTokens: 4, OutputTokens: 6})
	require.NoError(t, err)

	handlers := NewHandlers(nil, f.provider, limiter, nil)
	gc, rec := newRateLimitGatewayContext()
	gc.store.Set(contextKeyRequestContext, &requestctx.RequestContext{
		RequestID:  "req-stream",
		RoutingKey: "fn-chat",
		Model:      "company-name/model-name",
	})
	request := &provider.NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model: "m",
			Messages: &[]models.ChatMessage{
				{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hello")},
			},
			Stream:        ptr.To(true),
			StreamOptions: f.streamOptions,
		},
		InputTokens:     4,
		MaxOutputTokens: 6,
		AdmissionPlan:   plan,
	}
	require.NoError(t, handlers.AsOpenAIChatHandlers().streamChatCompletion(gc, request))

	var net int64
	for _, call := range limiter.Calls() {
		net += call.tokensRequested
	}
	return rec.Body.String(), net
}

// clientDataLines returns the JSON payloads of the client's SSE data lines, without [DONE].
func clientDataLines(body string) []string {
	var lines []string
	for _, line := range strings.Split(body, "\n") {
		payload, ok := strings.CutPrefix(line, "data: ")
		if ok && payload != "[DONE]" {
			lines = append(lines, payload)
		}
	}
	return lines
}

func rawChunkEvent(t *testing.T, raw string) provider.StreamEvent {
	t.Helper()

	var chunk models.ChatCompletionChunk
	require.NoError(t, json.Unmarshal([]byte(raw), &chunk))
	return provider.StreamEvent{Chunk: &chunk, Raw: json.RawMessage(raw)}
}

// The fake backend follows the OpenAI contract: it adds "usage": null to each
// chunk and a final usage chunk only when the request sets include_usage.
func TestStreamChatCompletion_AnyUsageOptIn_ChargesBackendUsage(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name            string
		streamOptions   *models.ChatCompletionStreamOptions
		wantClientUsage bool
	}{
		{"stream_options omitted", nil, false},
		{"include_usage false", &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(false)}, false},
		{"include_usage true", &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(true)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					StreamOptions *models.ChatCompletionStreamOptions `json:"stream_options"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode upstream request: %v", err)
				}
				includeUsage := body.StreamOptions != nil && ptr.Deref(body.StreamOptions.IncludeUsage)
				usageNull := ""
				if includeUsage {
					usageNull = `,"usage":null`
				}
				w.Header().Set(echo.HeaderContentType, "text/event-stream")
				_, _ = io.WriteString(w, `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m",`+
					`"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"length"}]`+usageNull+"}\n\n")
				if includeUsage {
					_, _ = io.WriteString(w, `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m",`+
						`"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7}}`+"\n\n")
				}
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			}))
			t.Cleanup(upstream.Close)
			stargate, err := provider.NewStargateProvider(config.StargateConfig{URL: upstream.URL})
			require.NoError(t, err)

			body, net := usageStreamFixture{streamOptions: tc.streamOptions, provider: stargate}.run(t)

			require.Equal(t, int64(7), net, "4 input + 3 reported output tokens")
			require.Equal(t, tc.wantClientUsage, strings.Contains(body, `"usage"`), body)
			require.Contains(t, body, `"content":"hi"`)
			require.Contains(t, body, "data: [DONE]")
		})
	}
}

func TestStreamChatCompletion_UsageOptIn_DecidesClientUsage(t *testing.T) {
	t.Parallel()

	const (
		content        = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],"usage":null}`
		contentNoUsage = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}`
		running        = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],"usage":{"prompt_tokens":4,"completion_tokens":1,"total_tokens":5}}`
		usageOnly      = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7}}`
		usageExtension = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7},"nvext":{"worker_id":"w-1"}}`
		extensionOnly  = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"nvext":{"worker_id":"w-1"}}`
	)
	optIn := &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(true)}

	for _, tc := range []struct {
		name          string
		streamOptions *models.ChatCompletionStreamOptions
		chunks        []string
		want          []string
	}{
		{"usage chunk dropped", nil, []string{content, usageOnly}, []string{contentNoUsage}},
		{"running usage removed", nil, []string{running, usageOnly}, []string{contentNoUsage}},
		{"extension members kept", nil, []string{content, usageExtension}, []string{contentNoUsage, extensionOnly}},
		{"include_usage false", &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(false)},
			[]string{content, usageOnly}, []string{contentNoUsage}},
		{"opt-in client gets usage", optIn, []string{content, usageOnly}, []string{content, usageOnly}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			events := make([]provider.StreamEvent, 0, len(tc.chunks))
			for _, chunk := range tc.chunks {
				events = append(events, rawChunkEvent(t, chunk))
			}
			body, net := usageStreamFixture{
				streamOptions: tc.streamOptions,
				provider:      &stubStreamProvider{events: events},
			}.run(t)

			got := clientDataLines(body)
			require.Len(t, got, len(tc.want), body)
			for i := range tc.want {
				require.JSONEq(t, tc.want[i], got[i], "data line %d", i)
			}
			require.Equal(t, int64(7), net, "4 input + 3 reported output tokens")
		})
	}
}

func TestStreamChatCompletion_TypedChunks_HideUsageWithoutOptIn(t *testing.T) {
	t.Parallel()

	content := provider.StreamEvent{Chunk: &models.ChatCompletionChunk{
		Model:   "m",
		Choices: []models.ChatCompletionChunkChoice{{Delta: models.ChatCompletionChunkDelta{Content: ptr.To("hi")}}},
		Usage:   &models.ChatCompletionUsage{PromptTokens: 4, CompletionTokens: 1, TotalTokens: 5},
	}}
	usageOnly := provider.StreamEvent{Chunk: &models.ChatCompletionChunk{
		Model: "m",
		Usage: &models.ChatCompletionUsage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7},
	}}

	body, net := usageStreamFixture{
		provider: &stubStreamProvider{events: []provider.StreamEvent{content, usageOnly}},
	}.run(t)

	got := clientDataLines(body)
	require.Len(t, got, 1, body)
	require.NotContains(t, got[0], `"usage"`)
	require.Contains(t, got[0], `"content":"hi"`)
	require.Equal(t, int64(7), net, "4 input + 3 reported output tokens")
}

// Running usage (continuous_usage_stats) grows with each chunk, so the last one counts.
func TestStreamChatCompletion_RunningUsage_ChargesLastUsage(t *testing.T) {
	t.Parallel()

	running := func(completion uint32) string {
		return `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m",` +
			`"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],` +
			`"usage":{"prompt_tokens":4,"completion_tokens":` + strconv.FormatUint(uint64(completion), 10) +
			`,"total_tokens":` + strconv.FormatUint(uint64(4+completion), 10) + `}}`
	}
	const final = `{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],` +
		`"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7}}`

	for _, tc := range []struct {
		name    string
		chunks  []string
		wantNet int64
	}{
		{"final usage chunk", []string{running(1), running(2), running(3), final}, 7},
		{"no final usage chunk", []string{running(1), running(2)}, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			events := make([]provider.StreamEvent, 0, len(tc.chunks))
			for _, chunk := range tc.chunks {
				events = append(events, rawChunkEvent(t, chunk))
			}
			_, net := usageStreamFixture{
				streamOptions: &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(true)},
				provider:      &stubStreamProvider{events: events},
			}.run(t)

			require.Equal(t, tc.wantNet, net)
		})
	}
}
