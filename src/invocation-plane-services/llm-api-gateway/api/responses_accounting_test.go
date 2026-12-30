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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

// Upstream events for a request that reserves 64 output tokens. The final
// usage is 7 input and 5 output tokens.
const (
	accountingCreated = "event: response.created\n" +
		`data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_1","object":"response","status":"in_progress","created_at":1,"model":"company-name/model-name","output":[]}}` + "\n\n"
	accountingDelta = "event: response.output_text.delta\n" +
		`data: {"type":"response.output_text.delta","sequence_number":1,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"hi"}` + "\n\n"
	accountingCompleted = "event: response.completed\n" +
		`data: {"type":"response.completed","sequence_number":2,"response":{"id":"resp_1","object":"response","status":"completed","created_at":1,"model":"company-name/model-name","output":[],"usage":{"input_tokens":7,"output_tokens":5,"total_tokens":12}}}` + "\n\n"
	// The decoded delta, {"city":"Paris"}, is 16 bytes of text.
	accountingToolDelta = "event: response.function_call_arguments.delta\n" +
		`data: {"type":"response.function_call_arguments.delta","sequence_number":2,"item_id":"fc_1","output_index":1,"delta":"{\"city\":\"Paris\"}"}` + "\n\n"
	// The decoded delta, "step one", is 8 bytes of text.
	accountingReasoningDelta = "event: response.reasoning_text.delta\n" +
		`data: {"type":"response.reasoning_text.delta","sequence_number":1,"item_id":"rs_1","output_index":0,"content_index":0,"delta":"step one"}` + "\n\n"
	// The decoded delta, "I cannot say", is 12 bytes of text.
	accountingRefusalDelta = "event: response.refusal.delta\n" +
		`data: {"type":"response.refusal.delta","sequence_number":1,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"I cannot say"}` + "\n\n"
	// Final events whose usage settles nothing: none, or no token counts.
	accountingCompletedNoUsage = "event: response.completed\n" +
		`data: {"type":"response.completed","sequence_number":2,"response":{"id":"resp_1","object":"response","status":"completed","created_at":1,"model":"company-name/model-name","output":[]}}` + "\n\n"
	accountingCompletedZeroUsage = "event: response.completed\n" +
		`data: {"type":"response.completed","sequence_number":2,"response":{"id":"resp_1","object":"response","status":"completed","created_at":1,"model":"company-name/model-name","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}` + "\n\n"
)

func accountingTextDelta(text string) string {
	return "event: response.output_text.delta\n" +
		`data: {"type":"response.output_text.delta","sequence_number":1,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"` + text + `"}` + "\n\n"
}

// These tests replace the global meter provider or logger, so they do not
// run in parallel.

func TestResponsesFinalizesUsageWhenClientLeavesAfterFinalEvent(t *testing.T) {
	tests := []struct {
		name        string
		stream      bool
		streamLabel string
	}{
		{name: "stream", stream: true, streamLabel: "true"},
		{name: "non-stream", stream: false, streamLabel: "false"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			ctx, leave := context.WithCancel(context.Background())
			t.Cleanup(leave)
			limiter := &recordingRateLimiter{}
			upstream := &leavingClientProvider{
				stubResponsesProvider: sseResponsesProvider(accountingCreated + accountingDelta + accountingCompleted),
				leave:                 leave,
				endErr:                io.EOF,
			}
			e := responsesAccountingAPI(t, upstream, limiter)

			e.ServeHTTP(httptest.NewRecorder(), responsesAccountingRequest(ctx, tt.stream))

			requireSettledOnLiveBoundedContext(t, settlementCalls(t, limiter))
			require.EqualValues(t, 12, chargedTokens(limiter), "7 input and 5 output tokens from the final usage")
			tokens := counterSeries(t, reader, "llm_api_gateway_llm_tokens_total",
				map[string]string{"endpoint": "/v1/responses", "stream": tt.streamLabel}, "token_type")
			require.EqualValues(t, 7, tokens["prompt"], "prompt tokens")
			require.EqualValues(t, 5, tokens["completion"], "completion tokens")
		})
	}
}

func TestResponsesFinalizesUsageWhenFinalEventWriteFails(t *testing.T) {
	limiter := &recordingRateLimiter{}
	e := responsesAccountingAPI(t, sseResponsesProvider(accountingCreated+accountingDelta+accountingCompleted), limiter)
	// The client takes the first two events and is gone for the final one.
	rec := &failAfterWritesRecorder{ResponseRecorder: httptest.NewRecorder(), okWrites: 2}

	e.ServeHTTP(rec, responsesAccountingRequest(context.Background(), true))

	requireSettledOnLiveBoundedContext(t, settlementCalls(t, limiter))
	require.EqualValues(t, 12, chargedTokens(limiter), "the final usage reached the gateway, though the client missed it")
}

func TestResponsesRefundsOutputReservationOnUpstreamFailure(t *testing.T) {
	tests := []struct {
		name     string
		stream   bool
		upstream func(leave context.CancelFunc) provider.InferenceProvider
	}{
		{
			// Nothing was generated, so the client leaving does not matter.
			name:   "rejected after the client left",
			stream: false,
			upstream: func(leave context.CancelFunc) provider.InferenceProvider {
				return &leavingClientProvider{
					stubResponsesProvider: &stubResponsesProvider{
						proxyStatusCode: http.StatusServiceUnavailable,
						proxyHeader:     http.Header{echo.HeaderContentType: []string{echo.MIMEApplicationJSON}},
						proxyBody:       `{"error":{"message":"busy","type":"server_error"}}`,
					},
					leave:  leave,
					endErr: io.EOF,
				}
			},
		},
		{
			name:   "stream ends early, client still connected",
			stream: true,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return sseResponsesProvider(accountingCreated + accountingDelta)
			},
		},
		{
			name:   "non-stream ends early, client still connected",
			stream: false,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return sseResponsesProvider(accountingCreated + accountingDelta)
			},
		},
		{
			// The client got the final event, so no disconnect estimate applies.
			name:   "stream ends without usage, client still connected",
			stream: true,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return sseResponsesProvider(accountingCreated + accountingDelta + accountingCompletedNoUsage)
			},
		},
		{
			name:   "stream dispatch fails",
			stream: true,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return &failingDispatchProvider{err: errors.New("connection refused")}
			},
		},
		{
			name:   "non-stream dispatch fails",
			stream: false,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return &failingDispatchProvider{err: errors.New("connection refused")}
			},
		},
		{
			name:   "client leaves before response headers",
			stream: true,
			upstream: func(leave context.CancelFunc) provider.InferenceProvider {
				return &failingDispatchProvider{leave: leave, err: context.Canceled}
			},
		},
		{
			name:   "provider returns no response",
			stream: false,
			upstream: func(context.CancelFunc) provider.InferenceProvider {
				return &failingDispatchProvider{}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, leave := context.WithCancel(context.Background())
			t.Cleanup(leave)
			limiter := &recordingRateLimiter{}
			e := responsesAccountingAPI(t, tt.upstream(leave), limiter)

			e.ServeHTTP(httptest.NewRecorder(), responsesAccountingRequest(ctx, tt.stream))

			settled := settlementCalls(t, limiter)
			requireSettledOnLiveBoundedContext(t, settled)
			require.Len(t, settled, 1)
			require.EqualValues(t, -64, settled[0].tokensRequested, "refund of the 64 reserved output tokens")
		})
	}
}

func TestResponsesChargesStreamedOutputWhenClientLeavesBeforeFinalUsage(t *testing.T) {
	tests := []struct {
		name   string
		stream bool
		// body is the whole upstream response.
		body string
		// okWrites, when set, is how many events the client takes before its
		// writes fail. The request context stays live, as before net/http
		// notices the closed connection; the failed write alone shows the
		// client is gone. Otherwise the client disconnects once the gateway
		// has read the whole upstream body.
		okWrites int
		// noOutputLimit leaves max_output_tokens out of the request, so the
		// gateway reserves a single output token.
		noOutputLimit bool
		// estimate is the output charged for what upstream sent before the
		// client was found gone.
		estimate int
		// settled is the settlement after admission, or 0 for none.
		settled int64
	}{
		{
			// "hi" and {"city":"Paris"} are 18 bytes: 5 + ceil(18/4) tokens.
			name:     "stream, client disconnects after text and tool-call deltas",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingToolDelta,
			estimate: 10,
			settled:  10 - 64,
		},
		{
			// "step one" is 8 bytes: 5 + ceil(8/4) tokens.
			name:     "stream, client disconnects after a reasoning text delta",
			stream:   true,
			body:     accountingCreated + accountingReasoningDelta,
			estimate: 7,
			settled:  7 - 64,
		},
		{
			// "I cannot say" is 12 bytes: 5 + ceil(12/4) tokens.
			name:     "stream, client disconnects after a refusal delta",
			stream:   true,
			body:     accountingCreated + accountingRefusalDelta,
			estimate: 8,
			settled:  8 - 64,
		},
		{
			name:     "stream, client disconnects before any output",
			stream:   true,
			body:     accountingCreated,
			estimate: 0,
			settled:  -64,
		},
		{
			// The model produced the tool-call delta, so it counts even though
			// its write fails. No later event is processed.
			name:     "stream, client write fails mid-stream",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingToolDelta + accountingCompleted,
			okWrites: 2,
			estimate: 10,
			settled:  10 - 64,
		},
		{
			// "hi" is 2 bytes: 5 + ceil(2/4) tokens.
			name:     "stream, write of the first delta fails",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingToolDelta + accountingCompleted,
			okWrites: 1,
			estimate: 6,
			settled:  6 - 64,
		},
		{
			// The single reserved token is no limit on the output.
			name:          "stream, client without max_output_tokens disconnects after deltas",
			stream:        true,
			body:          accountingCreated + accountingDelta + accountingToolDelta,
			noOutputLimit: true,
			estimate:      10,
			settled:       10 - 1,
		},
		{
			// 400 bytes estimate 105 tokens, more than the model may produce.
			name:     "stream, estimate capped at max_output_tokens",
			stream:   true,
			body:     accountingCreated + accountingTextDelta(strings.Repeat("a", 400)),
			estimate: 64,
		},
		{
			// The client missed the final event, and it has no usage.
			name:     "stream, final event without usage, its write fails",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingCompletedNoUsage,
			okWrites: 2,
			estimate: 6,
			settled:  6 - 64,
		},
		{
			name:     "stream, final event without usage, client disconnects after it",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingCompletedNoUsage,
			estimate: 6,
			settled:  6 - 64,
		},
		{
			// Usage without token counts settles nothing, like no usage.
			name:     "stream, final event with zero usage, its write fails",
			stream:   true,
			body:     accountingCreated + accountingDelta + accountingCompletedZeroUsage,
			okWrites: 2,
			estimate: 6,
			settled:  6 - 64,
		},
		{
			name:          "stream, final event without usage, no max_output_tokens",
			stream:        true,
			body:          accountingCreated + accountingDelta + accountingCompletedNoUsage,
			okWrites:      2,
			noOutputLimit: true,
			estimate:      6,
			settled:       6 - 1,
		},
		{
			name:     "stream, final event without usage, estimate capped at max_output_tokens",
			stream:   true,
			body:     accountingCreated + accountingTextDelta(strings.Repeat("a", 400)) + accountingCompletedNoUsage,
			okWrites: 2,
			estimate: 64,
		},
		{
			// A non-stream client gets no output before the final response.
			name:     "non-stream, client disconnects",
			stream:   false,
			body:     accountingCreated + accountingDelta,
			estimate: 0,
			settled:  -64,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			ctx, leave := context.WithCancel(context.Background())
			t.Cleanup(leave)
			limiter := &recordingRateLimiter{}
			var upstream provider.InferenceProvider = &leavingClientProvider{
				stubResponsesProvider: sseResponsesProvider(tt.body),
				leave:                 leave,
				endErr:                context.Canceled,
			}
			var rec http.ResponseWriter = httptest.NewRecorder()
			if tt.okWrites > 0 {
				upstream = sseResponsesProvider(tt.body)
				rec = &failAfterWritesRecorder{ResponseRecorder: httptest.NewRecorder(), okWrites: tt.okWrites}
			}
			e := responsesAccountingAPI(t, upstream, limiter)
			req, reserved := responsesAccountingRequest(ctx, tt.stream), 64
			if tt.noOutputLimit {
				req, reserved = responsesAccountingRequestFor(ctx, `{"model":"fn-alpha/company-name/model-name","input":"hello","stream":true}`), 1
			}

			e.ServeHTTP(rec, req)

			settled := settlementCalls(t, limiter)
			if tt.settled == 0 {
				require.Empty(t, settled, "the estimate uses the whole output reservation")
			} else {
				requireSettledOnLiveBoundedContext(t, settled)
				require.Len(t, settled, 1)
				require.Equal(t, tt.settled, settled[0].tokensRequested)
			}
			warning := logLineWith(t, logs, `"estimated_output_tokens":`)
			require.Contains(t, warning, fmt.Sprintf(`"estimated_output_tokens":%d`, tt.estimate))
			require.Contains(t, warning, fmt.Sprintf(`"reserved_output_tokens":%d`, reserved))
			require.Contains(t, warning, `"level":"warn"`)
			require.Contains(t, warning, `"request_id":`)
		})
	}
}

func TestResponsesLogsNoOutputEstimateWithoutTokenLimit(t *testing.T) {
	logs := captureLogs(t)
	ctx, leave := context.WithCancel(context.Background())
	t.Cleanup(leave)
	upstream := &leavingClientProvider{
		stubResponsesProvider: sseResponsesProvider(accountingCreated + accountingDelta),
		leave:                 leave,
		endErr:                context.Canceled,
	}
	e := responsesAccountingAPI(t, upstream, nil)

	e.ServeHTTP(httptest.NewRecorder(), responsesAccountingRequest(ctx, true))

	require.NotContains(t, logs.String(), "estimated_output_tokens", "nothing is reserved without a token limit")
}

// TestResponsesSettlesWhenClientClosesConnection runs over a real connection,
// so net/http, not the test, cancels the request when the client closes it.
func TestResponsesSettlesWhenClientClosesConnection(t *testing.T) {
	tests := []struct {
		name string
		// The upstream sends events, then keeps its stream open until the
		// gateway cancels the request.
		events string
		// closeAfter is the last event the client reads before it closes.
		closeAfter string
		// charged is the net charge, when the final usage settles it.
		charged int64
		// settled is the settlement, when the client left before final usage.
		settled int64
	}{
		{
			name:       "after the final event",
			events:     accountingCreated + accountingDelta + accountingCompleted,
			closeAfter: "response.completed",
			charged:    12,
		},
		{
			// The client read "hi": 5 + ceil(2/4) output tokens.
			name:       "after a delta",
			events:     accountingCreated + accountingDelta,
			closeAfter: "response.output_text.delta",
			settled:    6 - 64,
		},
		{
			// No final usage, so the client pays for the "hi" it read.
			name:       "after a final event without usage",
			events:     accountingCreated + accountingDelta + accountingCompletedNoUsage,
			closeAfter: "response.completed",
			settled:    6 - 64,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limiter := &recordingRateLimiter{}
			server := httptest.NewServer(responsesAccountingAPI(t, &holdOpenProvider{events: tt.events}, limiter))
			t.Cleanup(server.Close)
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/responses", strings.NewReader(responsesAccountingBody(true)))
			require.NoError(t, err)
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer caller-token")

			resp, err := client.Do(req)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			readSSEThrough(t, resp.Body, tt.closeAfter)
			require.NoError(t, resp.Body.Close())

			// The gateway settles after the client has gone.
			require.Eventually(t, func() bool {
				charges := 0
				for _, call := range limiter.Calls() {
					if call.mustConsume {
						charges++
					}
				}
				return charges > 1
			}, 5*time.Second, 10*time.Millisecond, "no settlement after admission")
			settled := settlementCalls(t, limiter)
			requireSettledOnLiveBoundedContext(t, settled)
			require.Len(t, settled, 1)
			if tt.charged != 0 {
				require.EqualValues(t, tt.charged, chargedTokens(limiter))
			} else {
				require.Equal(t, tt.settled, settled[0].tokensRequested)
			}
		})
	}
}

// responsesAccountingAPI serves /v1/responses with a token limit when limiter
// is set, so each request reserves its input estimate plus max_output_tokens.
func responsesAccountingAPI(
	t *testing.T,
	upstream provider.InferenceProvider,
	limiter ratelimit.RateLimiter,
) *echo.Echo {
	t.Helper()
	cfg := config.Default()
	auth := &stubInvocationAuthClient{authResponse: &nvcf.InvocationAuthResponse{
		RoutingKey:   "fn-alpha",
		RateLimitKey: "org-test",
		AuthContext:  map[string]string{"ncaId": "org-test"},
		ModelSpecs: map[string]nvcf.ModelSpec{"company-name/model-name": {
			URIs:           []string{"/v1/responses"},
			TokenRateLimit: "10000-M",
			RoutingMethod:  "random",
		}},
	}}
	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(auth))
	RegisterRoutes(e, NewHandlers(cfg, upstream, limiter))
	return e
}

func responsesAccountingRequest(ctx context.Context, stream bool) *http.Request {
	return responsesAccountingRequestFor(ctx, responsesAccountingBody(stream))
}

func responsesAccountingRequestFor(ctx context.Context, body string) *http.Request {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer caller-token")
	return req
}

func responsesAccountingBody(stream bool) string {
	return fmt.Sprintf(`{"model":"fn-alpha/company-name/model-name","input":"hello","max_output_tokens":64,"stream":%t}`, stream)
}

func sseResponsesProvider(body string) *stubResponsesProvider {
	return &stubResponsesProvider{
		proxyHeader: http.Header{echo.HeaderContentType: []string{"text/event-stream"}},
		proxyBody:   body,
	}
}

// leavingClientProvider serves the stub's upstream response. Once the gateway
// has read the whole body, the client leaves: leave cancels the client
// request, and the body read ends with endErr. io.EOF stands for an upstream
// response that had ended, context.Canceled for one the gateway stopped
// reading because the client left.
type leavingClientProvider struct {
	*stubResponsesProvider
	leave  context.CancelFunc
	endErr error
}

func (p *leavingClientProvider) Proxy(
	ctx context.Context,
	reqCtx *requestctx.RequestContext,
	request *provider.ProxyRequest,
) (*provider.ProxyResponse, error) {
	resp, err := p.stubResponsesProvider.Proxy(ctx, reqCtx, request)
	if err != nil {
		return nil, err
	}
	resp.Body = &leavingClientBody{body: resp.Body, leave: p.leave, endErr: p.endErr}
	return resp, nil
}

type leavingClientBody struct {
	body   io.ReadCloser
	leave  context.CancelFunc
	endErr error
}

func (b *leavingClientBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if errors.Is(err, io.EOF) {
		b.leave()
		return n, b.endErr
	}
	return n, err
}

func (b *leavingClientBody) Close() error {
	return b.body.Close()
}

// holdOpenProvider sends events, then keeps the upstream stream open until the
// request is cancelled, as a backend that is still generating would.
type holdOpenProvider struct {
	stubResponsesProvider
	events string
}

func (p *holdOpenProvider) Proxy(
	ctx context.Context,
	_ *requestctx.RequestContext,
	_ *provider.ProxyRequest,
) (*provider.ProxyResponse, error) {
	return &provider.ProxyResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{echo.HeaderContentType: []string{"text/event-stream"}},
		Body:       io.NopCloser(io.MultiReader(strings.NewReader(p.events), cancelledRead{ctx: ctx})),
	}, nil
}

// cancelledRead blocks until ctx is done, then fails with its error.
type cancelledRead struct {
	ctx context.Context
}

func (r cancelledRead) Read([]byte) (int, error) {
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

// readSSEThrough reads the stream up to the blank line that ends the first
// event of type eventType.
func readSSEThrough(t *testing.T, body io.Reader, eventType string) {
	t.Helper()
	reader := bufio.NewReader(body)
	seen := false
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err, "stream ended before %s", eventType)
		line = strings.TrimRight(line, "\r\n")
		if line == "event: "+eventType {
			seen = true
		}
		if seen && line == "" {
			return
		}
	}
}

// failingDispatchProvider fails the upstream call before any response
// headers, with err, or returns no response when err is nil. leave, when set,
// cancels the client request first, as when the client disconnects while the
// gateway waits for the upstream.
type failingDispatchProvider struct {
	stubResponsesProvider
	leave context.CancelFunc
	err   error
}

func (p *failingDispatchProvider) Proxy(
	context.Context,
	*requestctx.RequestContext,
	*provider.ProxyRequest,
) (*provider.ProxyResponse, error) {
	if p.leave != nil {
		p.leave()
	}
	return nil, p.err
}

// failAfterWritesRecorder takes okWrites body writes, then fails the rest, as
// a client that goes away mid-stream would.
type failAfterWritesRecorder struct {
	*httptest.ResponseRecorder
	okWrites int
}

func (r *failAfterWritesRecorder) Write(p []byte) (int, error) {
	if r.okWrites == 0 {
		return 0, errClientGone
	}
	r.okWrites--
	return r.ResponseRecorder.Write(p)
}

// settlementCalls returns the token charges made after admission. Admission
// charges once, the input estimate plus max_output_tokens; later charges
// settle that reservation.
func settlementCalls(t *testing.T, limiter *recordingRateLimiter) []rateLimitCall {
	t.Helper()
	var charges []rateLimitCall
	for _, call := range limiter.Calls() {
		if call.mustConsume {
			charges = append(charges, call)
		}
	}
	require.NotEmpty(t, charges, "admission charge")
	return charges[1:]
}

// chargedTokens returns the net tokens the request was charged.
func chargedTokens(limiter *recordingRateLimiter) int64 {
	var total int64
	for _, call := range limiter.Calls() {
		if call.mustConsume {
			total += call.tokensRequested
		}
	}
	return total
}

// requireSettledOnLiveBoundedContext checks that settlement ran on a context
// the client could not cancel, as the limiter drops an update on a cancelled
// one, and that it had a deadline.
func requireSettledOnLiveBoundedContext(t *testing.T, calls []rateLimitCall) {
	t.Helper()
	require.NotEmpty(t, calls, "no settlement after admission")
	for _, call := range calls {
		require.NoError(t, call.contextErr, "settled on the client's cancelled context")
		require.True(t, call.hasDeadline, "settled without a deadline")
	}
}

// captureLogs sends the gateway logs to a buffer for the rest of the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	old := zlog.Logger
	zlog.Logger = zerolog.New(&logs)
	t.Cleanup(func() { zlog.Logger = old })
	return &logs
}

// logLineWith returns the only log line that contains text.
func logLineWith(t *testing.T, logs *bytes.Buffer, text string) string {
	t.Helper()
	var found []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, text) {
			found = append(found, line)
		}
	}
	require.Len(t, found, 1, "log lines with %s in:\n%s", text, logs.String())
	return found[0]
}
