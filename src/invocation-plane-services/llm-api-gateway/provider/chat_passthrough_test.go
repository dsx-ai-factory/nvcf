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

package provider

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/ptr"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

// Upstream SSE written as literal JSON so fields the gateway structs do not
// model are exercised, rather than chunks built from those structs.
const passthroughUpstreamSSE = `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"upstream-model","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"let me "},"logprobs":{"content":[{"token":"let","logprob":-0.1,"bytes":[108,101,116],"top_logprobs":[],"vendor_rank":1}]},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"upstream-model","choices":[{"index":0,"delta":{"reasoning_content":"think"},"logprobs":{"content":[{"token":" think","logprob":-0.2,"bytes":null,"top_logprobs":[]}]},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"upstream-model","choices":[{"index":0,"delta":{"content":"ok"},"logprobs":{"content":[{"token":"ok","logprob":-0.3,"bytes":[111,107],"top_logprobs":[]}]},"finish_reason":"stop","stop_reason":null}],"nvext":{"worker_id":"w-1"}}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1,"model":"upstream-model","choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}

data: [DONE]

`

func normalizedChatRequestFromBody(t *testing.T, body string) *NormalizedRequest {
	t.Helper()

	var request models.ChatCompletionRequest
	require.NoError(t, json.Unmarshal([]byte(body), &request))
	request.Model = "upstream-model"
	return &NormalizedRequest{ChatRequest: &request, RawBody: []byte(body)}
}

func decodeJSONObject(t *testing.T, data []byte) map[string]json.RawMessage {
	t.Helper()

	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &object))
	return object
}

func TestOutboundChatRequestBodyForwardsClientFieldsVerbatim(t *testing.T) {
	t.Parallel()

	clientBody := `{
		"model": "fn-alpha/company-name/model-name",
		"Model": "shadowed-model",
		"messages": [
			{"role": "system", "content": [{"type": "text", "text": "be brief", "cache_control": {"type": "ephemeral"}}]},
			{"role": "assistant", "content": "earlier", "reasoning_content": "earlier thought"},
			{"role": "user", "content": "Reply with the word ok."}
		],
		"chat_template_kwargs": {"enable_thinking": false},
		"top_k": 20,
		"min_p": 0.05,
		"repetition_penalty": 1.1,
		"temperature": 0.1234567890123456789,
		"logprobs": true,
		"nvext": {"guided_json": {"type": "object"}, "priority": 3},
		"debug": true,
		"stream": false,
		"stream_options": {"continuous_usage_stats": true, "include_usage": false}
	}`
	request := normalizedChatRequestFromBody(t, clientBody)

	body, err := outboundChatRequestBody(request, true)
	require.NoError(t, err)

	client := decodeJSONObject(t, []byte(clientBody))
	outbound := decodeJSONObject(t, body)

	for _, key := range []string{
		"messages",
		"chat_template_kwargs",
		"top_k",
		"min_p",
		"repetition_penalty",
		"logprobs",
		"nvext",
	} {
		require.Contains(t, outbound, key)
		require.JSONEq(t, string(client[key]), string(outbound[key]), key)
	}
	require.Equal(t, "0.1234567890123456789", string(outbound["temperature"]),
		"numbers are forwarded as the client wrote them")

	require.JSONEq(t, `"upstream-model"`, string(outbound["model"]))
	require.JSONEq(t, `true`, string(outbound["stream"]))
	require.NotContains(t, outbound, "service_tier")
	require.JSONEq(t, `{"continuous_usage_stats":true,"include_usage":true}`, string(outbound["stream_options"]))
	require.NotContains(t, outbound, "Model")
	require.NotContains(t, outbound, "debug")
}

func TestOutboundChatRequestBody_StreamingClient_RequestsUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		streamOptions     string
		wantStreamOptions string
	}{
		{"omitted", ``, `{"include_usage":true}`},
		{"null", `,"stream_options":null`, `{"include_usage":true}`},
		{"empty object", `,"stream_options":{}`, `{"include_usage":true}`},
		{
			"false overridden, other members kept",
			`,"stream_options":{"include_usage":false,"continuous_usage_stats":true}`,
			`{"include_usage":true,"continuous_usage_stats":true}`,
		},
		{"true kept", `,"stream_options":{"include_usage":true}`, `{"include_usage":true}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clientBody := `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true` + tt.streamOptions + `}`
			body, err := outboundChatRequestBody(normalizedChatRequestFromBody(t, clientBody), true)
			require.NoError(t, err)

			outbound := decodeJSONObject(t, body)
			require.JSONEq(t, tt.wantStreamOptions, string(outbound["stream_options"]))
		})
	}
}

func TestOutboundChatRequestBodyServiceTier(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ name, clientMember, want string }{
		{"omitted stays omitted", ``, `{}`},
		{"client value is forwarded unchanged", `,"service_tier":"priority"`, `{"service_tier":"priority"}`},
		{"client null is forwarded unchanged", `,"service_tier":null`, `{"service_tier":null}`},
		{"client spelling is forwarded unchanged", `,"SERVICE_TIER":"flex"`, `{"SERVICE_TIER":"flex"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := normalizedChatRequestFromBody(
				t,
				`{"model":"m","messages":[{"role":"user","content":"hi"}]`+tc.clientMember+`}`,
			)
			body, err := outboundChatRequestBody(request, true)
			require.NoError(t, err)

			outbound := decodeJSONObject(t, body)
			got := map[string]json.RawMessage{}
			for key, value := range outbound {
				if strings.EqualFold(key, "service_tier") {
					got[key] = value
				}
			}
			encoded, err := json.Marshal(got)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(encoded))
		})
	}
}

func TestOutboundChatRequestBodyFallsBackToTypedRequestWithoutRawBody(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "upstream-model",
			Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
		},
	}

	body, err := outboundChatRequestBody(request, true)
	require.NoError(t, err)

	outbound := decodeJSONObject(t, body)
	require.JSONEq(t, `"upstream-model"`, string(outbound["model"]))
	require.JSONEq(t, `[{"role":"user","content":"hi"}]`, string(outbound["messages"]))
}

func TestOutboundChatRequestBodyRejectsNonObjectRawBody(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{Model: "upstream-model"},
		RawBody:     []byte(`["not","an","object"]`),
	}

	_, err := outboundChatRequestBody(request, true)
	require.ErrorContains(t, err, "decode chat request body")
}

func newPassthroughStargateProvider(t *testing.T, captured *[]byte) *StargateProvider {
	t.Helper()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		*captured = body
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body:       io.NopCloser(strings.NewReader(passthroughUpstreamSSE)),
		}, nil
	})}
	return provider
}

func TestStargateProviderCompleteForwardsRawBodyAndAggregatesReasoningContentAndLogprobs(t *testing.T) {
	t.Parallel()

	var captured []byte
	provider := newPassthroughStargateProvider(t, &captured)
	request := normalizedChatRequestFromBody(
		t,
		`{"model":"fn-alpha/m","messages":[{"role":"user","content":"Reply with the word ok."}],"chat_template_kwargs":{"enable_thinking":false},"logprobs":true}`,
	)

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1", RoutingKey: "fn-alpha"},
		request,
	)
	require.NoError(t, err)

	outbound := decodeJSONObject(t, captured)
	require.JSONEq(t, `{"enable_thinking":false}`, string(outbound["chat_template_kwargs"]))

	require.Len(t, response.Choices, 1)
	choice := response.Choices[0]
	require.Equal(t, "ok", ptr.Deref(choice.Message.Content))
	require.Equal(t, "let me think", ptr.Deref(choice.Message.ReasoningContent))
	require.Nil(t, choice.Message.Reasoning)
	require.Equal(t, models.FinishReasonStop, choice.FinishReason)
	require.NotNil(t, choice.Logprobs)
	require.Len(t, choice.Logprobs.Content, 3)
	require.JSONEq(
		t,
		`{"token":"let","logprob":-0.1,"bytes":[108,101,116],"top_logprobs":[],"vendor_rank":1}`,
		string(choice.Logprobs.Content[0]),
	)
	require.Equal(t, uint32(3), response.Usage.CompletionTokens)

	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"reasoning_content":"let me think"`)
	require.Contains(t, string(encoded), `"logprobs":{"content":[`)
}

func TestStargateProviderCompleteOmitsLogprobsWhenUpstreamSendsNone(t *testing.T) {
	t.Parallel()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body: io.NopCloser(strings.NewReader(
				"data: {\"id\":\"c\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"logprobs\":null,\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
			)),
		}, nil
	})}

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	require.NoError(t, err)

	require.Nil(t, response.Choices[0].Logprobs)
	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "logprobs")
	require.NotContains(t, string(encoded), "reasoning_content")
}

func TestStargateProviderStreamCarriesRawUpstreamChunks(t *testing.T) {
	t.Parallel()

	var captured []byte
	provider := newPassthroughStargateProvider(t, &captured)
	request := normalizedChatRequestFromBody(
		t,
		`{"model":"fn-alpha/m","messages":[{"role":"user","content":"hi"}],"stream":true,"chat_template_kwargs":{"enable_thinking":false}}`,
	)

	events, err := provider.Stream(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		request,
	)
	require.NoError(t, err)

	var raws []string
	for event := range events {
		require.NoError(t, event.Err)
		require.NotNil(t, event.Chunk)
		raws = append(raws, string(event.Raw))
	}

	var wantRaws []string
	for _, line := range strings.Split(passthroughUpstreamSSE, "\n") {
		if payload, ok := strings.CutPrefix(line, "data: "); ok && payload != "[DONE]" {
			wantRaws = append(wantRaws, payload)
		}
	}
	require.Equal(t, wantRaws, raws)

	outbound := decodeJSONObject(t, captured)
	require.JSONEq(t, `{"enable_thinking":false}`, string(outbound["chat_template_kwargs"]))
	require.JSONEq(t, `{"include_usage":true}`, string(outbound["stream_options"]))
}

func TestStargateProviderCompleteCarriesUnmodeledChunkMembers(t *testing.T) {
	t.Parallel()

	upstream := `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"o"},"finish_reason":null,"stop_reason":null}],"nvext":{"worker_id":"w-1"},"kv_transfer_params":{"remote":"a"}}

data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"k"},"finish_reason":"stop","stop_reason":42}],"kv_transfer_params":null}

data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9,"num_cached_tokens":4}}

data: [DONE]

`
	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body:       io.NopCloser(strings.NewReader(upstream)),
		}, nil
	})}

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	require.NoError(t, err)

	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	got := decodeJSONObject(t, encoded)

	require.JSONEq(t, `{"worker_id":"w-1"}`, string(got["nvext"]))
	require.JSONEq(t, `{"remote":"a"}`, string(got["kv_transfer_params"]),
		"a later null does not erase an earlier value")
	require.JSONEq(t, `"chat.completion"`, string(got["object"]),
		"typed members are not overridden by chunk members")

	var choices []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(got["choices"], &choices))
	require.Len(t, choices, 1)
	require.JSONEq(t, `42`, string(choices[0]["stop_reason"]))
	require.JSONEq(t, `{"role":"assistant","content":"ok"}`, string(choices[0]["message"]))

	usage := decodeJSONObject(t, got["usage"])
	require.JSONEq(t, `4`, string(usage["num_cached_tokens"]))
	require.JSONEq(t, `7`, string(usage["prompt_tokens"]))
}

func TestStargateProviderCompleteMergesUnmodeledDeltaAndLogprobsMembers(t *testing.T) {
	t.Parallel()

	upstream := `data: {"id":"c","choices":[{"index":0,"delta":{"role":"assistant","refusal":"I can","audio":{"id":"a1"}},"logprobs":{"content":[],"vendor_rank":1},"finish_reason":null}]}

data: {"id":"c","choices":[{"index":0,"delta":{"refusal":"not help","audio":null},"logprobs":{"content":[],"vendor_rank":null},"finish_reason":null}]}

data: {"id":"c","choices":[{"index":0,"delta":{"refusal":".","audio":{"id":"a2"}},"logprobs":{"content":[],"vendor_rank":2},"finish_reason":"stop"}]}

data: [DONE]

`
	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body:       io.NopCloser(strings.NewReader(upstream)),
		}, nil
	})}

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	require.NoError(t, err)

	encoded, err := json.Marshal(response.Choices[0])
	require.NoError(t, err)
	choice := decodeJSONObject(t, encoded)

	message := decodeJSONObject(t, choice["message"])
	require.JSONEq(t, `"I cannot help."`, string(message["refusal"]), "string delta members concatenate")
	require.JSONEq(t, `{"id":"a2"}`, string(message["audio"]), "other delta members keep the latest non-null value")
	require.JSONEq(t, `"assistant"`, string(message["role"]))

	logprobs := decodeJSONObject(t, choice["logprobs"])
	require.JSONEq(t, `2`, string(logprobs["vendor_rank"]))
}

func newStargateProviderWithTestTransport(t *testing.T, transport http.RoundTripper) *StargateProvider {
	t.Helper()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: transport}
	return provider
}

type stargateTestReadErrorBody struct {
	data    []byte
	err     error
	errSent bool
	closed  bool
}

func (b *stargateTestReadErrorBody) Read(p []byte) (int, error) {
	if len(b.data) > 0 {
		n := copy(p, b.data)
		b.data = b.data[n:]
		return n, nil
	}
	if !b.errSent && b.err != nil {
		b.errSent = true
		return 0, b.err
	}
	return 0, io.EOF
}

func (b *stargateTestReadErrorBody) Close() error {
	b.closed = true
	return nil
}

func TestNewStargateProviderRejectsInvalidURLs(t *testing.T) {
	t.Parallel()

	for _, rawURL := range []string{"", "http://[::1", "http:///v1"} {
		provider, err := NewStargateProvider(config.StargateConfig{URL: rawURL})
		require.Error(t, err, rawURL)
		require.Nil(t, provider, rawURL)
	}
}

func TestStargateProviderNewOutboundRequestValidation(t *testing.T) {
	t.Parallel()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	validRequest := normalizedChatRequestFromBody(
		t,
		`{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
	)

	_, err = provider.newOutboundRequest(nil, validRequest, false)
	require.ErrorContains(t, err, "request context is required")

	_, err = provider.newOutboundRequest(&requestctx.RequestContext{}, nil, false)
	require.ErrorContains(t, err, "normalized chat request is required")

	invalidRequest := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{Model: "m"},
		RawBody:     []byte(`[]`),
	}
	_, err = provider.newOutboundRequest(&requestctx.RequestContext{}, invalidRequest, false)
	require.Error(t, err)

	_, err = provider.newOutboundRequest(
		&requestctx.RequestContext{MaxOutboundBodyBytes: 1},
		validRequest,
		false,
	)
	require.Error(t, err)

	brokenProvider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	brokenProvider.baseURL.Host = "["
	_, err = brokenProvider.newOutboundRequest(
		&requestctx.RequestContext{RequestID: "req-1"},
		validRequest,
		false,
	)
	require.ErrorContains(t, err, "build stargate request")
}

func TestStargateProviderProxyValidation(t *testing.T) {
	t.Parallel()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)

	_, err = provider.Proxy(context.Background(), nil, nil)
	require.ErrorContains(t, err, "proxy request is required")

	_, err = provider.Proxy(context.Background(), nil, &ProxyRequest{})
	require.ErrorContains(t, err, "proxy path is required")

	_, err = provider.Proxy(
		context.Background(),
		&requestctx.RequestContext{MaxOutboundBodyBytes: 1},
		&ProxyRequest{Path: "/v1/decisions", ContentLength: 2},
	)
	require.Error(t, err)
}

func TestStargateProviderProxyAppliesGatewayHeadersAndStripsClientControls(t *testing.T) {
	t.Parallel()

	var captured http.Header
	provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		captured = r.Header.Clone()
		return nil, io.ErrUnexpectedEOF
	}))

	reqCtx := &requestctx.RequestContext{
		RequestID:        "req-1",
		TargetRegion:     "us-east",
		RoutingKey:       "routing-key",
		RoutingMethod:    "gateway",
		CacheAffinityKey: "cache-key",
		Model:            "m",
	}
	request := &ProxyRequest{
		Method:        http.MethodPost,
		Path:          "/v1/decisions",
		RawQuery:      "x=1",
		Body:          io.NopCloser(strings.NewReader("{}")),
		ContentLength: 2,
		Header: http.Header{
			headerAuthorization:         []string{"Bearer client-token"},
			headerPriority:              []string{"7"},
			headerRoutingMethod:         []string{"client-routing-method"},
			headerStargateErrorCode:     []string{"client-error-code"},
			headerStargateLastClusterID: []string{"stale-cluster"},
			"X-Stargate-Custom":         []string{"client-value"},
		},
	}

	_, err := provider.Proxy(context.Background(), reqCtx, request)
	require.Error(t, err)
	require.NotNil(t, captured)

	require.Equal(t, "us-east", captured.Get(headerTargetRegion))
	require.Equal(t, "us-east", captured.Get(headerLegacyTargetRegion))
	require.Equal(t, "req-1", captured.Get(headerRequestID))
	require.Equal(t, "routing-key", captured.Get(headerRoutingKey))
	require.Equal(t, "gateway", captured.Get(headerRoutingMethod))
	require.Equal(t, "cache-key", captured.Get(headerCacheAffinityKey))
	require.Equal(t, "m", captured.Get(headerModel))
	require.Equal(t, "identity", captured.Get("Accept-Encoding"))
	require.Empty(t, captured.Get(headerAuthorization))
	require.Empty(t, captured.Get(headerPriority))
	require.Empty(t, captured.Get(headerStargateErrorCode))
	require.Empty(t, captured.Get(headerStargateLastClusterID))
	require.Empty(t, captured.Get("X-Stargate-Custom"))
}

func TestStargateProviderProxyBuildRequestError(t *testing.T) {
	t.Parallel()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.baseURL.Host = "["

	_, err = provider.Proxy(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		&ProxyRequest{
			Method:        http.MethodPost,
			Path:          "/v1/decisions",
			Body:          io.NopCloser(strings.NewReader("{}")),
			ContentLength: 2,
		},
	)
	require.ErrorContains(t, err, "build stargate proxy request")
}

func TestProxyResponseBodyCloseHandlesNilReceiverAndNilBody(t *testing.T) {
	t.Parallel()

	var nilBody *proxyResponseBody
	require.NoError(t, nilBody.Close())

	cancelCalls := 0
	body := &proxyResponseBody{cancel: func() { cancelCalls++ }}
	require.NoError(t, body.Close())
	require.Equal(t, 1, cancelCalls)

	closer := &stargateTestReadErrorBody{}
	cancelCalls = 0
	body = &proxyResponseBody{
		ReadCloser: closer,
		cancel:     func() { cancelCalls++ },
	}
	require.NoError(t, body.Close())
	require.True(t, closer.closed)
	require.Equal(t, 1, cancelCalls)
}

func TestStargateProviderCompleteRejectsUpstreamStatusAndTransportErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusBadRequest, "invalid_request_error"},
		{http.StatusTooManyRequests, "rate_limit_error"},
		{http.StatusServiceUnavailable, "unavailable"},
		{statusOverloaded, overloadErrorCode},
	} {
		provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: tc.status,
				Header: http.Header{
					headerContentType:       []string{contentTypeJSON},
					headerStargateErrorCode: []string{tc.code},
				},
				Body: io.NopCloser(strings.NewReader(`{"error":{"message":"upstream failed"}}`)),
			}, nil
		}))

		_, err := provider.Complete(
			context.Background(),
			&requestctx.RequestContext{RequestID: "req-1"},
			normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
		)
		require.Error(t, err, tc.status)
	}

	provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	}))
	_, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	require.Error(t, err)
}

func TestStargateProviderStreamRejectsUpstreamStatusAndTransportErrors(t *testing.T) {
	t.Parallel()

	for _, status := range []int{http.StatusBadRequest, http.StatusServiceUnavailable, statusOverloaded} {
		provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: status,
				Header: http.Header{
					headerContentType:       []string{contentTypeJSON},
					headerStargateErrorCode: []string{overloadErrorCode},
				},
				Body: io.NopCloser(strings.NewReader(`{"error":{"message":"upstream failed"}}`)),
			}, nil
		}))

		events, err := provider.Stream(
			context.Background(),
			&requestctx.RequestContext{RequestID: "req-1"},
			normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
		)
		if err != nil {
			require.Error(t, err)
			continue
		}
		require.NotNil(t, events)
		var streamErr error
		for event := range events {
			if event.Err != nil {
				streamErr = event.Err
			}
		}
		require.Error(t, streamErr, status)
	}

	provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	}))
	events, err := provider.Stream(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-1"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	if err != nil {
		require.Error(t, err)
		return
	}
	require.NotNil(t, events)
	var streamErr error
	for event := range events {
		if event.Err != nil {
			streamErr = event.Err
		}
	}
	require.Error(t, streamErr)
}

func TestStargateProviderCompleteRejectsMalformedAndTruncatedStreams(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		body io.ReadCloser
	}{
		{
			name: "malformed chunk",
			body: io.NopCloser(strings.NewReader("data: {\"choices\":[}\n\n")),
		},
		{
			name: "read error",
			body: &stargateTestReadErrorBody{
				data: []byte("data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"),
				err:  io.ErrUnexpectedEOF,
			},
		},
	} {
		provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{headerContentType: []string{contentTypeSSE}},
				Body:       tc.body,
			}, nil
		}))

		_, err := provider.Complete(
			context.Background(),
			&requestctx.RequestContext{RequestID: "req-1"},
			normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
		)
		require.Error(t, err, tc.name)
	}
}

func TestStargateProviderStreamReportsMalformedTruncatedAndOversizedStreams(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		body      io.ReadCloser
		wantError string
	}{
		{
			name: "malformed chunk",
			body: io.NopCloser(strings.NewReader("data: {\"choices\":[}\n\n")),
		},
		{
			name: "read error",
			body: &stargateTestReadErrorBody{
				data: []byte("data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"),
				err:  io.ErrUnexpectedEOF,
			},
		},
		{
			name:      "oversized event",
			body:      io.NopCloser(strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + strings.Repeat("x", sseMaxToken+1) + "\"}}]}\n\ndata: [DONE]\n\n")),
			wantError: "token too long",
		},
	} {
		provider := newStargateProviderWithTestTransport(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{headerContentType: []string{contentTypeSSE}},
				Body:       tc.body,
			}, nil
		}))

		events, err := provider.Stream(
			context.Background(),
			&requestctx.RequestContext{RequestID: "req-1"},
			normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
		)
		if err != nil {
			require.Error(t, err, tc.name)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
			}
			continue
		}
		require.NotNil(t, events, tc.name)
		var streamErr error
		for event := range events {
			if event.Err != nil {
				streamErr = event.Err
			}
		}
		require.Error(t, streamErr, tc.name)
		if tc.wantError != "" {
			require.ErrorContains(t, streamErr, tc.wantError)
		}
	}
}

func TestReadUpstreamErrorBodyRejectsNilBodyAndInvalidEncodings(t *testing.T) {
	t.Parallel()

	require.Nil(t, ReadUpstreamErrorBody(nil, ""))
	require.Nil(t, ReadUpstreamErrorBody(nil, "gzip"))
	require.Nil(t, ReadUpstreamErrorBody(strings.NewReader("not-a-gzip-stream"), "gzip"))
	require.Nil(t, ReadUpstreamErrorBody(strings.NewReader("not-a-gzip-stream"), "x-gzip"))
	require.Nil(t, ReadUpstreamErrorBody(strings.NewReader("body"), "br"))
	require.Equal(t, []byte("plain error"), ReadUpstreamErrorBody(strings.NewReader("plain error"), " identity "))
}

func TestUpstreamErrorMessageFallsBackToOverloadedStatus(t *testing.T) {
	t.Parallel()

	upstreamErr := &UpstreamError{Status: statusOverloaded}
	require.Equal(t, "Overloaded", upstreamErr.Message())
}

func TestValidationErrorMessageSkipsEntriesWithoutMessage(t *testing.T) {
	t.Parallel()

	got := validationErrorMessage(json.RawMessage(`[
		{"loc":["body","messages"],"msg":""},
		{"loc":["body","model"],"msg":"Field required"},
		{"loc":[],"msg":"missing top-level detail"}
	]`))
	require.Equal(t, "body.model: Field required; missing top-level detail", got)

	require.Empty(t, validationErrorMessage(json.RawMessage(`[{"loc":["body"],"msg":""}]`)))
}

func TestBytesBodyCloseReturnsNilAndPreservesBytes(t *testing.T) {
	t.Parallel()

	body := BytesBody([]byte("payload"))
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, "payload", string(data))
	require.NoError(t, body.Close())
	require.NoError(t, body.Close(), "Close must be safe to call repeatedly")
}

func newStargateProviderWithStaticSSE(t *testing.T, body string) *StargateProvider {
	t.Helper()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
	return provider
}

type errorAfterReader struct {
	data string
	err  error
}

func (r *errorAfterReader) Read(p []byte) (int, error) {
	if r.data != "" {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func TestRoutingTokenEstimateHandlesNilAndNegativeInputs(t *testing.T) {
	t.Parallel()

	require.Equal(t, 0, routingTokenEstimate(nil))
	require.Equal(t, 0, routingTokenEstimate(&NormalizedRequest{InputTokens: -3}))
	require.Equal(t, 12, routingTokenEstimate(&NormalizedRequest{InputTokens: 12}))
}

func TestSetJSONFieldReportsMarshalErrors(t *testing.T) {
	t.Parallel()

	payload := map[string]json.RawMessage{}
	err := setJSONField(payload, "unsupported", make(chan int))
	require.ErrorContains(t, err, "marshal unsupported")

	require.NoError(t, setJSONField(payload, "ok", map[string]int{"a": 1}))
	require.JSONEq(t, `{"a":1}`, string(payload["ok"]))
}

func TestOutboundStreamOptionsHandlesMalformedAndNonObjectInputs(t *testing.T) {
	t.Parallel()

	outbound := &models.ChatCompletionStreamOptions{IncludeUsage: ptr.To(true)}

	_, err := outboundStreamOptions(json.RawMessage(`{"broken":`), outbound, true)
	require.ErrorContains(t, err, "decode stream_options")

	encoded, err := outboundStreamOptions(json.RawMessage(`["not","an","object"]`), outbound, true)
	require.NoError(t, err)
	require.JSONEq(t, `{"include_usage":true}`, string(encoded))

	encoded, err = outboundStreamOptions(
		json.RawMessage(`{"INCLUDE_USAGE":false,"keep":1}`),
		outbound,
		true,
	)
	require.NoError(t, err)
	require.JSONEq(t, `{"include_usage":true,"keep":1}`, string(encoded))

	raw, err := outboundStreamOptions(json.RawMessage(`{"broken":`), outbound, false)
	require.NoError(t, err)
	require.Equal(t, `{"broken":`, string(raw))
}

func TestAggregateChatCompletionStreamHandlesEmptyChunklessAndFailedStreams(t *testing.T) {
	t.Parallel()

	empty := make(chan StreamEvent)
	close(empty)
	response, err := aggregateChatCompletionStream(empty)
	require.Nil(t, response)
	require.ErrorContains(t, err, "without chat completion chunks")

	chunkless := make(chan StreamEvent, 1)
	chunkless <- StreamEvent{}
	close(chunkless)
	response, err = aggregateChatCompletionStream(chunkless)
	require.Nil(t, response)
	require.ErrorContains(t, err, "without chat completion chunks")

	failed := make(chan StreamEvent, 1)
	failed <- StreamEvent{Err: io.EOF}
	close(failed)
	response, err = aggregateChatCompletionStream(failed)
	require.Nil(t, response)
	require.Equal(t, io.EOF, err)
}

func TestMergeUnmodeledChunkMembersHandlesMissingMalformedAndChoicesEdgeCases(t *testing.T) {
	t.Parallel()

	response := &models.ChatCompletionResponse{}
	var usageRaw json.RawMessage
	choices := map[uint32]*chatCompletionChoiceAccumulator{}

	require.NotPanics(t, func() {
		mergeUnmodeledChunkMembers(nil, response, choices, &usageRaw)
	})
	require.NotPanics(t, func() {
		mergeUnmodeledChunkMembers(json.RawMessage(`not-json`), response, choices, &usageRaw)
	})
	require.NotPanics(t, func() {
		mergeUnmodeledChunkMembers(json.RawMessage(`{"choices":"not-an-array"}`), response, choices, &usageRaw)
	})
	require.NotPanics(t, func() {
		mergeUnmodeledChunkMembers(
			json.RawMessage(`{"choices":[{"index":7,"delta":{"vendor":true}}]}`),
			response,
			choices,
			&usageRaw,
		)
	})

	mergeUnmodeledChunkMembers(
		json.RawMessage(`{"usage":{"prompt_tokens":1,"vendor":true}}`),
		response,
		choices,
		&usageRaw,
	)
	require.JSONEq(t, `{"prompt_tokens":1,"vendor":true}`, string(usageRaw))

	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	require.NotEmpty(t, encoded)
}

func TestStargateProviderCompleteAggregatesToolCallsChoicesAndUnmodeledMembers(t *testing.T) {
	t.Parallel()

	sse := `data: {"id":"chatcmpl-complex","object":"chat.completion.chunk","created":123,"model":"upstream-model","system_fingerprint":"fp_1","service_tier":"default","nvext":{"worker_id":"w-9"},"choices":[{"index":1,"delta":{"role":"assistant","content":"second"},"finish_reason":null},{"index":0,"delta":{"role":"assistant","reasoning_content":"thinking","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"alpha"}}]},"logprobs":{"content":[{"token":"think","logprob":-0.5,"bytes":[116],"top_logprobs":[],"vendor_logprob":true}]},"finish_reason":null,"vendor_choice":"kept"}]}

data: {"id":"chatcmpl-complex","object":"chat.completion.chunk","created":123,"model":"upstream-model","service_tier":"later","choices":[{"index":0,"delta":{"content":"answer","refusal":"no","tool_calls":[{"index":1,"id":"call_2","type":"function","function":{"name":"other","arguments":"gamma"}},{"index":0,"function":{"arguments":"beta"}}]},"logprobs":{"content":[{"token":"answer","logprob":-0.1,"bytes":null,"top_logprobs":[{"token":"a","logprob":-2,"bytes":null}]}],"refusal":null},"finish_reason":"tool_calls","stop_reason":"tool_calls"}]}

data: {"id":"chatcmpl-complex","object":"chat.completion.chunk","created":123,"model":"upstream-model","choices":[{"index":1,"delta":{"content":" done"},"finish_reason":"stop"}]}

data: {"id":"chatcmpl-complex","object":"chat.completion.chunk","created":123,"model":"upstream-model","choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18,"prompt_tokens_details":{"cached_tokens":2}}}

data: [DONE]

`
	provider := newStargateProviderWithStaticSSE(t, sse)
	request := normalizedChatRequestFromBody(t, `{"model":"fn-alpha/m","messages":[{"role":"user","content":"hi"}]}`)

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-complex"},
		request,
	)
	require.NoError(t, err)

	require.Len(t, response.Choices, 2)
	require.Equal(t, "answer", ptr.Deref(response.Choices[0].Message.Content))
	require.Equal(t, "thinking", ptr.Deref(response.Choices[0].Message.ReasoningContent))
	require.NotNil(t, response.Choices[0].Logprobs)
	require.Len(t, response.Choices[0].Logprobs.Content, 2)
	require.Equal(t, "second done", ptr.Deref(response.Choices[1].Message.Content))
	require.Equal(t, "default", response.ServiceTier)
	require.Equal(t, "fp_1", ptr.Deref(response.SystemFingerprint))
	require.Equal(t, uint32(7), response.Usage.CompletionTokens)

	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	output := string(encoded)
	for _, want := range []string{
		`"name":"lookup"`,
		`"name":"other"`,
		`"id":"call_1"`,
		`"id":"call_2"`,
		`"arguments":"alphabeta"`,
		`"stop_reason":"tool_calls"`,
		`"refusal":"no"`,
		`"vendor_choice":"kept"`,
		`"vendor_logprob":true`,
		`"prompt_tokens_details":{"cached_tokens":2}`,
	} {
		require.Contains(t, output, want)
	}
}

func TestStargateProviderCompleteRejectsStreamWithoutChoices(t *testing.T) {
	t.Parallel()

	sse := `data: {"id":"c-empty","object":"chat.completion.chunk","created":1,"model":"m","choices":[]}

data: [DONE]

`
	provider := newStargateProviderWithStaticSSE(t, sse)
	request := normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-empty"},
		request,
	)
	require.Nil(t, response)
	require.ErrorContains(t, err, "without chat completion choices")
}

func TestStargateProviderStreamIgnoresNonDataSSELines(t *testing.T) {
	t.Parallel()

	sse := `: keepalive
event: chat.completion.chunk
id: 42
retry: 1000
data: {"id":"c-comments","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}

data: [DONE]

`
	provider := newStargateProviderWithStaticSSE(t, sse)
	request := normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)

	events, err := provider.Stream(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-comments"},
		request,
	)
	require.NoError(t, err)

	var ids []string
	for event := range events {
		require.NoError(t, event.Err)
		require.NotNil(t, event.Chunk)
		ids = append(ids, event.Chunk.ID)
	}
	require.Equal(t, []string{"c-comments"}, ids)
}

func TestStargateProviderStreamReportsBodyReadErrorAfterPartialChunk(t *testing.T) {
	t.Parallel()

	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body: io.NopCloser(&errorAfterReader{
				data: `data: {"id":"c-partial","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"partial"}}]}

`,
				err: io.ErrClosedPipe,
			}),
		}, nil
	})}
	request := normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)

	events, err := provider.Stream(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-partial"},
		request,
	)
	require.NoError(t, err)

	chunks := 0
	var streamErr error
	for event := range events {
		if event.Err != nil {
			streamErr = event.Err
			continue
		}
		if event.Chunk != nil {
			chunks++
		}
	}
	require.Equal(t, 1, chunks)
	require.ErrorIs(t, streamErr, io.ErrClosedPipe)
}

func TestOutboundChatRequestBodyReportsTypedRequestMarshalFailure(t *testing.T) {
	t.Parallel()

	zero := float32(0)
	nan := zero / zero
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:       "upstream-model",
			Messages:    &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
			Temperature: &nan,
		},
	}

	_, err := outboundChatRequestBody(request, false)
	require.ErrorContains(t, err, "marshal stargate request")
}

func TestMergeUnmodeledChunkMembersSkipsInvalidChoiceAndIgnoresNullAfterString(t *testing.T) {
	t.Parallel()

	response := &models.ChatCompletionResponse{}
	acc := &chatCompletionChoiceAccumulator{}
	choices := map[uint32]*chatCompletionChoiceAccumulator{0: acc}
	var usage json.RawMessage
	raw := json.RawMessage(`{
        "choices": [
            {"index": "invalid"},
            {"index": 0, "delta": {"vendor_text": "first"}},
            {"index": 0, "delta": {"vendor_text": null}}
        ],
        "usage": {"prompt_tokens": 2, "total_tokens": 2}
    }`)

	mergeUnmodeledChunkMembers(raw, response, choices, &usage)

	require.JSONEq(t, `{"prompt_tokens":2,"total_tokens":2}`, string(usage))
	extensions := acc.messageExtensions()
	require.JSONEq(t, `"first"`, string(extensions["vendor_text"]))
}

func TestChatCompletionChoiceAccumulatorMergesFunctionCallDeltas(t *testing.T) {
	t.Parallel()

	acc := &chatCompletionChoiceAccumulator{}
	acc.merge(models.ChatCompletionChunkChoice{
		Delta: models.ChatCompletionChunkDelta{
			FunctionCall: &models.ChatCompletionFunctionCall{Name: "lookup", Arguments: `{"q":`},
		},
	})
	acc.merge(models.ChatCompletionChunkChoice{
		Delta: models.ChatCompletionChunkDelta{
			FunctionCall: &models.ChatCompletionFunctionCall{Name: "ignored", Arguments: `"x"}`},
		},
	})

	require.NotNil(t, acc.functionCall)
	require.Equal(t, "lookup", acc.functionCall.Name)
	require.Equal(t, `{"q":"x"}`, acc.functionCall.Arguments)
}

func TestStargateProviderCompleteAssemblesFunctionCallFromDeltas(t *testing.T) {
	t.Parallel()

	chunk1, err := json.Marshal(map[string]interface{}{
		"id": "c",
		"choices": []interface{}{map[string]interface{}{
			"index": 0,
			"delta": map[string]interface{}{
				"role": "assistant",
				"function_call": map[string]interface{}{
					"name":      "lookup",
					"arguments": `{"q":`,
				},
			},
		}},
	})
	require.NoError(t, err)
	chunk2, err := json.Marshal(map[string]interface{}{
		"id": "c",
		"choices": []interface{}{map[string]interface{}{
			"index": 0,
			"delta": map[string]interface{}{
				"function_call": map[string]interface{}{
					"name":      "ignored",
					"arguments": `"x"}`,
				},
			},
			"finish_reason": "function_call",
		}},
	})
	require.NoError(t, err)

	sse := "data: " + string(chunk1) + "\n\ndata: " + string(chunk2) + "\n\ndata: [DONE]\n\n"
	provider, err := NewStargateProvider(config.StargateConfig{URL: "http://stargate.example"})
	require.NoError(t, err)
	provider.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{headerContentType: []string{contentTypeSSE}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}, nil
	})}

	response, err := provider.Complete(
		context.Background(),
		&requestctx.RequestContext{RequestID: "req-fn"},
		normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
	)
	require.NoError(t, err)
	require.Len(t, response.Choices, 1)

	encoded, err := json.Marshal(response)
	require.NoError(t, err)
	var decoded struct {
		Choices []struct {
			Message struct {
				FunctionCall *struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function_call"`
			} `json:"message"`
		} `json:"choices"`
	}
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Len(t, decoded.Choices, 1)
	require.NotNil(t, decoded.Choices[0].Message.FunctionCall)
	require.Equal(t, "lookup", decoded.Choices[0].Message.FunctionCall.Name)
	require.Equal(t, `{"q":"x"}`, decoded.Choices[0].Message.FunctionCall.Arguments)
}

func TestEchoProviderCompleteEchoesLastUserMessageAndUsage(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	reqCtx := &requestctx.RequestContext{RequestID: "req-echo", RoutingKey: "route-a"}
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model: "echo-model",
			Messages: &[]models.ChatMessage{
				{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("old message")},
				{Role: models.ChatCompletionRoleAssistant, Content: models.SingleTextContent("assistant reply")},
			},
			ServiceTier: ptr.To("priority"),
		},
		InputTokens: 9,
	}

	response, err := provider.Complete(context.Background(), reqCtx, request)
	require.NoError(t, err)
	require.NotNil(t, response)

	const expectedText = "routing key route-a received: old message"
	require.True(t, strings.HasPrefix(response.ID, "chatcmpl_"))
	require.Equal(t, models.ObjectChatCompletion, response.Object)
	require.Greater(t, response.CreatedAt, int64(0))
	require.Equal(t, "echo-model", response.Model)
	require.Equal(t, ptr.Deref(request.ChatRequest.ServiceTier), response.ServiceTier)
	require.Len(t, response.Choices, 1)

	choice := response.Choices[0]
	require.Equal(t, models.ChatCompletionRoleAssistant, choice.Message.Role)
	require.Equal(t, expectedText, ptr.Deref(choice.Message.Content))
	require.Equal(t, models.FinishReasonStop, choice.FinishReason)
	require.Equal(t, uint32(9), response.Usage.PromptTokens)
	require.Equal(t, uint32(len(expectedText)/4), response.Usage.CompletionTokens)
}

func TestEchoProviderCompleteHandlesEmptyModelAndMessages(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	reqCtx := &requestctx.RequestContext{}
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "",
			Messages: &[]models.ChatMessage{},
		},
		InputTokens: 0,
	}

	expectedText := responseText(reqCtx, request)
	response, err := provider.Complete(context.Background(), reqCtx, request)
	require.NoError(t, err)
	require.NotNil(t, response)

	require.Equal(t, "", response.Model)
	require.Equal(t, "", response.ServiceTier)
	require.Len(t, response.Choices, 1)
	require.Equal(t, expectedText, ptr.Deref(response.Choices[0].Message.Content))
	require.Equal(t, uint32(0), response.Usage.PromptTokens)
	require.Equal(t, uint32(len(expectedText)/4), response.Usage.CompletionTokens)
}

func TestEchoProviderCompleteSkipsNonUserMessagesAndUsesEarlierUser(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	reqCtx := &requestctx.RequestContext{RoutingKey: "route-b"}
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model: "echo-model",
			Messages: &[]models.ChatMessage{
				{Role: models.ChatCompletionRoleAssistant, Content: models.SingleTextContent("leading assistant")},
				{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("first user")},
				{Role: models.ChatCompletionRoleAssistant, Content: models.SingleTextContent("trailing assistant")},
			},
		},
	}

	response, err := provider.Complete(context.Background(), reqCtx, request)
	require.NoError(t, err)
	require.Len(t, response.Choices, 1)
	require.Equal(t, "routing key route-b received: first user", ptr.Deref(response.Choices[0].Message.Content))
}

func TestEchoProviderHelpersHandleMissingInputs(t *testing.T) {
	t.Parallel()

	require.Equal(t, "", effectiveModel(&requestctx.RequestContext{}, nil))
	require.Equal(t, "", effectiveModel(&requestctx.RequestContext{}, &NormalizedRequest{}))
	require.Equal(t, "", effectiveModel(&requestctx.RequestContext{}, &NormalizedRequest{ChatRequest: &models.ChatCompletionRequest{Model: ""}}))

	reqCtx := &requestctx.RequestContext{RoutingKey: "route-fallback"}
	fallback := responseText(reqCtx, nil)
	require.Equal(t, fallback, responseText(reqCtx, &NormalizedRequest{}))
	require.Equal(t, fallback, responseText(reqCtx, &NormalizedRequest{ChatRequest: &models.ChatCompletionRequest{}}))
	require.Equal(t, fallback, responseText(reqCtx, &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{Messages: &[]models.ChatMessage{}},
	}))
}

func TestEchoProviderStreamSplitsTextAndEmitsUsage(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	reqCtx := &requestctx.RequestContext{RoutingKey: "route-c"}
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model: "stream-model",
			Messages: &[]models.ChatMessage{
				{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("one two three")},
			},
			ServiceTier: ptr.To("flex"),
		},
		InputTokens: 7,
	}

	expectedText := responseText(reqCtx, request)
	expectedWords := strings.Fields(expectedText)
	require.NotEmpty(t, expectedWords)
	events, err := provider.Stream(context.Background(), reqCtx, request)
	require.NoError(t, err)
	require.NotNil(t, events)

	var chunks []*models.ChatCompletionChunk
	for event := range events {
		require.NoError(t, event.Err)
		require.NotNil(t, event.Chunk)
		require.Empty(t, event.Raw)
		chunks = append(chunks, event.Chunk)
	}
	require.Len(t, chunks, len(expectedWords)+1)

	responseID := chunks[0].ID
	require.True(t, strings.HasPrefix(responseID, "chatcmpl_"))
	for _, chunk := range chunks {
		require.Equal(t, responseID, chunk.ID)
		require.Equal(t, models.ObjectChatCompletionChunk, chunk.Object)
		require.Greater(t, chunk.CreatedAt, int64(0))
		require.Equal(t, "stream-model", chunk.Model)
		require.Equal(t, ptr.Deref(request.ChatRequest.ServiceTier), chunk.ServiceTier)
	}

	for i, chunk := range chunks[:len(expectedWords)] {
		require.Len(t, chunk.Choices, 1)
		require.Equal(t, uint32(0), chunk.Choices[0].Index)
		require.Equal(t, models.ChatCompletionRoleAssistant, ptr.Deref(chunk.Choices[0].Delta.Role))
		expectedDelta := expectedWords[i]
		if i < len(expectedWords)-1 {
			expectedDelta += " "
		}
		require.Equal(t, expectedDelta, ptr.Deref(chunk.Choices[0].Delta.Content))
		require.Nil(t, chunk.Choices[0].FinishReason)
	}

	finish := chunks[len(expectedWords)]
	require.Len(t, finish.Choices, 1)
	require.Equal(t, models.FinishReasonStop, ptr.Deref(finish.Choices[0].FinishReason))
	require.Nil(t, finish.Choices[0].Delta.Role)
	require.Nil(t, finish.Choices[0].Delta.Content)
	require.NotNil(t, finish.Usage)
	require.Equal(t, uint32(7), finish.Usage.PromptTokens)
	require.Equal(t, uint32(len(expectedText)/4), finish.Usage.CompletionTokens)
}

func TestEchoProviderStreamHandlesEmptyResponseText(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	reqCtx := &requestctx.RequestContext{}
	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "empty-stream-model",
			Messages: &[]models.ChatMessage{},
		},
		InputTokens: 2,
	}

	expectedText := responseText(reqCtx, request)
	expectedWords := strings.Fields(expectedText)
	if len(expectedWords) == 0 {
		expectedWords = []string{expectedText}
	}

	events, err := provider.Stream(context.Background(), reqCtx, request)
	require.NoError(t, err)
	require.NotNil(t, events)

	var chunks []*models.ChatCompletionChunk
	for event := range events {
		require.NoError(t, event.Err)
		require.NotNil(t, event.Chunk)
		chunks = append(chunks, event.Chunk)
	}
	require.Len(t, chunks, len(expectedWords)+1)

	for i, chunk := range chunks[:len(expectedWords)] {
		require.Len(t, chunk.Choices, 1)
		require.Equal(t, uint32(0), chunk.Choices[0].Index)
		require.Equal(t, models.ChatCompletionRoleAssistant, ptr.Deref(chunk.Choices[0].Delta.Role))
		expectedDelta := expectedWords[i]
		if i < len(expectedWords)-1 {
			expectedDelta += " "
		}
		require.Equal(t, expectedDelta, ptr.Deref(chunk.Choices[0].Delta.Content))
		require.Nil(t, chunk.Choices[0].FinishReason)
	}

	finish := chunks[len(expectedWords)]
	require.Len(t, finish.Choices, 1)
	require.Equal(t, models.FinishReasonStop, ptr.Deref(finish.Choices[0].FinishReason))
	require.NotNil(t, finish.Usage)
	require.Equal(t, uint32(2), finish.Usage.PromptTokens)
	require.Equal(t, uint32(len(expectedText)/4), finish.Usage.CompletionTokens)
}

type contextCanceledReadCloser struct{}

func (contextCanceledReadCloser) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func (contextCanceledReadCloser) Close() error {
	return nil
}

func TestUpstreamStreamErrorRejectsInvalidNullAndMissingErrorMembers(t *testing.T) {
	t.Parallel()

	require.Nil(t, upstreamStreamError(`{"error":`))
	require.Nil(t, upstreamStreamError(`{"error":null}`))
	require.Nil(t, upstreamStreamError(`{}`))

	err := upstreamStreamError(`{"error":{"message":"overloaded","type":"server_error","param":"queue","code":"503"}}`)
	require.NotNil(t, err)
	require.Equal(t, "overloaded", err.Message)
	require.NotNil(t, err.Type)
	require.Equal(t, "server_error", *err.Type)
	require.NotNil(t, err.Param)
	require.Equal(t, "queue", *err.Param)
	require.NotNil(t, err.Code)
	require.Equal(t, "503", *err.Code)
	require.Equal(t, 503, err.Status)
}

func TestReadStreamIgnoresEmptySSEBlocksAndEmitsChunk(t *testing.T) {
	t.Parallel()

	provider := &StargateProvider{}
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan StreamEvent, 4)
	body := io.NopCloser(strings.NewReader(`
: keepalive

data: {"id":"c","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}

data: [DONE]

`))

	provider.readStream(ctx, cancel, body, events)

	var got []StreamEvent
	for event := range events {
		got = append(got, event)
	}
	require.Len(t, got, 1)
	require.NoError(t, got[0].Err)
	require.NotNil(t, got[0].Chunk)
}

func TestReadStreamStopsAtDoneWithoutTrailingBlankLine(t *testing.T) {
	t.Parallel()

	provider := &StargateProvider{}
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan StreamEvent, 2)

	provider.readStream(ctx, cancel, io.NopCloser(strings.NewReader("data: [DONE]")), events)

	var got []StreamEvent
	for event := range events {
		got = append(got, event)
	}
	require.Empty(t, got)
}

func TestReadStreamReturnsQuietlyOnContextCanceledRead(t *testing.T) {
	t.Parallel()

	provider := &StargateProvider{}
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan StreamEvent, 2)

	provider.readStream(ctx, cancel, contextCanceledReadCloser{}, events)

	var got []StreamEvent
	for event := range events {
		got = append(got, event)
	}
	require.Empty(t, got)
}

func TestEchoProviderProxyReturnsProxyNotSupported(t *testing.T) {
	t.Parallel()

	provider := NewEchoProvider()
	response, err := provider.Proxy(context.Background(), nil, nil)
	require.Nil(t, response)
	require.ErrorIs(t, err, ErrProxyNotSupported)
}

func TestStreamErrorBodyWrapsRawAndCapsOversizedErrors(t *testing.T) {
	t.Parallel()

	raw := json.RawMessage(`{"message":"bad request","vendor":{"rank":1}}`)
	require.Equal(t, `{"error":{"message":"bad request","vendor":{"rank":1}}}`, string(streamErrorBody(raw, nil)))

	overSized := json.RawMessage(`{"message":"` + strings.Repeat("x", MaxUpstreamErrorBodyBytes+1) + `"}`)
	require.Nil(t, streamErrorBody(overSized, &UpstreamStreamError{}))

	minimal := streamErrorBody(overSized, &UpstreamStreamError{Message: "upstream failed"})
	require.Equal(t, `{"error":{"message":"upstream failed"}}`, string(minimal))

	typ := "invalid_request_error"
	param := "messages"
	code := "bad_prompt"
	got := streamErrorBody(overSized, &UpstreamStreamError{
		Message: "upstream rejected the request",
		Type:    &typ,
		Param:   &param,
		Code:    &code,
	})
	require.NotNil(t, got)
	require.LessOrEqual(t, len(got), MaxUpstreamErrorBodyBytes)

	var decoded struct {
		Error struct {
			Message string  `json:"message"`
			Type    *string `json:"type"`
			Param   *string `json:"param"`
			Code    *string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(got, &decoded))
	require.Equal(t, "upstream rejected the request", decoded.Error.Message)
	require.NotNil(t, decoded.Error.Type)
	require.Equal(t, typ, *decoded.Error.Type)
	require.NotNil(t, decoded.Error.Param)
	require.Equal(t, param, *decoded.Error.Param)
	require.NotNil(t, decoded.Error.Code)
	require.Equal(t, code, *decoded.Error.Code)
}

func TestOutboundStreamOptionsRejectsMalformedObjectsAndPreservesMembers(t *testing.T) {
	t.Parallel()

	options := &models.ChatCompletionStreamOptions{}
	_, err := outboundStreamOptions(json.RawMessage(`{"include_usage":`), options, true)
	require.ErrorContains(t, err, "decode stream_options")

	raw := json.RawMessage(`{"include_usage":false,"continuous_usage_stats":true,"vendor":{"rank":2}}`)
	encoded, err := outboundStreamOptions(raw, options, false)
	require.NoError(t, err)
	require.JSONEq(t, string(raw), string(encoded))

	encoded, err = outboundStreamOptions(raw, options, true)
	require.NoError(t, err)
	decoded := decodeJSONObject(t, encoded)
	require.JSONEq(t, `true`, string(decoded["continuous_usage_stats"]))
	require.JSONEq(t, `{"rank":2}`, string(decoded["vendor"]))
	require.Contains(t, decoded, "include_usage")

	encoded, err = outboundStreamOptions(json.RawMessage(`["ignored"]`), options, true)
	require.NoError(t, err)
	decoded = decodeJSONObject(t, encoded)
	require.Contains(t, decoded, "include_usage")
	require.Len(t, decoded, 1)
}

func TestOutboundChatRequestBodyStreamingRewritesCaseInsensitiveStreamOptions(t *testing.T) {
	t.Parallel()

	clientBody := `{"model":"client-model","messages":[{"role":"user","content":"hi"}],"stream":false,"STREAM_OPTIONS":{"continuous_usage_stats":true,"Include_Usage":false,"vendor":{"rank":2}}}`
	body, err := outboundChatRequestBody(normalizedChatRequestFromBody(t, clientBody), true)
	require.NoError(t, err)

	outbound := decodeJSONObject(t, body)
	require.JSONEq(t, `true`, string(outbound["stream"]))
	require.JSONEq(t, `"upstream-model"`, string(outbound["model"]))
	require.JSONEq(
		t,
		`{"continuous_usage_stats":true,"include_usage":true,"vendor":{"rank":2}}`,
		string(outbound["stream_options"]),
	)
}

func TestOutboundChatRequestBodyNonStreamingPreservesStreamOptions(t *testing.T) {
	t.Parallel()

	clientBody := `{"model":"client-model","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":false,"vendor":{"rank":1}}}`
	body, err := outboundChatRequestBody(normalizedChatRequestFromBody(t, clientBody), false)
	require.NoError(t, err)

	outbound := decodeJSONObject(t, body)
	require.JSONEq(t, `false`, string(outbound["stream"]))
	require.JSONEq(
		t,
		`{"include_usage":false,"vendor":{"rank":1}}`,
		string(outbound["stream_options"]),
	)
}

func TestOutboundChatRequestBodyRejectsMalformedNestedStreamOptions(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{Model: "upstream-model"},
		RawBody:     []byte(`{"model":"m","messages":[],"stream_options":{"include_usage":}}`),
	}

	_, err := outboundChatRequestBody(request, true)
	require.ErrorContains(t, err, "decode chat request body")
}

func TestOutboundChatRequestBodyHandlesInvalidUTF8InModel(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "upstream-\xffmodel",
			Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
		},
		RawBody: []byte(`{"messages":[]}`),
	}

	body, err := outboundChatRequestBody(request, false)
	if err != nil {
		require.ErrorContains(t, err, "marshal model")
		return
	}
	outbound := decodeJSONObject(t, body)
	require.Contains(t, outbound, "model")
}

func TestOutboundChatRequestBodyHandlesInvalidUTF8InPreservedMember(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "upstream-model",
			Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
		},
		RawBody: []byte("{\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"note\":\"\xff\"}"),
	}

	body, err := outboundChatRequestBody(request, false)
	if err != nil {
		require.ErrorContains(t, err, "marshal stargate request")
		return
	}
	outbound := decodeJSONObject(t, body)
	require.Contains(t, outbound, "note")
}

func TestOutboundChatRequestBodyHandlesInvalidUTF8InStreamOptions(t *testing.T) {
	t.Parallel()

	request := &NormalizedRequest{
		ChatRequest: &models.ChatCompletionRequest{
			Model:    "upstream-model",
			Messages: &[]models.ChatMessage{{Role: models.ChatCompletionRoleUser, Content: models.SingleTextContent("hi")}},
		},
		RawBody: []byte("{\"messages\":[],\"stream_options\":{\"custom\":\"\xff\"}}"),
	}

	body, err := outboundChatRequestBody(request, true)
	if err != nil {
		require.Contains(t, err.Error(), "marshal")
		return
	}
	outbound := decodeJSONObject(t, body)
	require.Contains(t, outbound, "stream_options")
	require.Contains(t, string(outbound["stream_options"]), "include_usage")
}

func TestOutboundStreamOptionsHandlesInvalidUTF8Members(t *testing.T) {
	t.Parallel()

	encoded, err := outboundStreamOptions(
		json.RawMessage("{\"custom\":\"\xff\"}"),
		&models.ChatCompletionStreamOptions{},
		true,
	)
	if err != nil {
		require.Contains(t, err.Error(), "marshal stream_options")
		return
	}
	options := decodeJSONObject(t, encoded)
	require.Contains(t, options, "include_usage")
	require.Contains(t, options, "custom")
}

func TestStreamErrorBodyMarshalsCappedFieldsForOversizedErrors(t *testing.T) {
	t.Parallel()

	oversized := json.RawMessage(`{"detail":"` + strings.Repeat("x", MaxUpstreamErrorBodyBytes+16) + `"}`)
	upstreamErr := &UpstreamStreamError{
		Message: "upstream failed",
		Type:    ptr.To("invalid_request_error"),
		Param:   ptr.To("messages"),
		Code:    ptr.To("bad_request"),
	}

	body := streamErrorBody(oversized, upstreamErr)
	require.NotEmpty(t, body)
	require.Contains(t, string(body), `"message":"upstream failed"`)
	require.Contains(t, string(body), `"type":"invalid_request_error"`)
	require.Contains(t, string(body), `"param":"messages"`)
	require.Contains(t, string(body), `"code":"bad_request"`)

	wrapped := decodeJSONObject(t, body)
	require.Contains(t, wrapped, "error")
}

func TestOutboundChatRequestBodyRejectsOrMarshalsInvalidUTF8StreamOptions(t *testing.T) {
	t.Parallel()

	rawBody := "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"stream\":true,\"stream_options\":{\"include_usage\":false,\"vendor\":\"\xff\"}}"
	request := normalizedChatRequestFromBody(t, rawBody)

	body, err := outboundChatRequestBody(request, true)
	if err != nil {
		require.True(t,
			strings.Contains(err.Error(), "stream_options") || strings.Contains(err.Error(), "marshal stargate request"),
			"unexpected error: %v", err,
		)
		return
	}
	require.Contains(t, string(body), `"stream_options"`)
	require.Contains(t, string(body), `"include_usage"`)
}

func TestOutboundChatRequestBodyRejectsOrSanitizesInvalidUTF8Model(t *testing.T) {
	t.Parallel()

	request := normalizedChatRequestFromBody(t, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	request.ChatRequest.Model = string([]byte{0xff})

	body, err := outboundChatRequestBody(request, false)
	if err != nil {
		require.Contains(t, err.Error(), "model")
		return
	}
	require.True(t, json.Valid(body), "outbound body must be valid JSON: %q", string(body))
	require.Contains(t, string(body), `"model"`)
}

func TestOutboundChatRequestBodyRejectsOrPreservesInvalidUTF8Member(t *testing.T) {
	t.Parallel()

	rawBody := "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"vendor\":\"\xff\"}"
	request := normalizedChatRequestFromBody(t, rawBody)

	body, err := outboundChatRequestBody(request, false)
	if err != nil {
		require.Contains(t, err.Error(), "marshal stargate request")
		return
	}
	require.Contains(t, string(body), `"vendor"`)
}

func TestOutboundStreamOptionsRejectsOrPreservesInvalidUTF8Member(t *testing.T) {
	t.Parallel()

	var outbound models.ChatCompletionStreamOptions
	require.NoError(t, json.Unmarshal([]byte(`{"include_usage":true}`), &outbound))
	client := json.RawMessage("{\"include_usage\":false,\"vendor\":\"\xff\"}")

	encoded, err := outboundStreamOptions(client, &outbound, true)
	if err != nil {
		require.Contains(t, err.Error(), "marshal stream_options")
		return
	}
	require.Contains(t, string(encoded), `"include_usage":true`)
	require.Contains(t, string(encoded), `"vendor"`)
}
