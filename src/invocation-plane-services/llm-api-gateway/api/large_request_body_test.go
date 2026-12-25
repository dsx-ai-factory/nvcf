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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

// These tests run requests through the registered routes and a real
// StargateProvider against a fake upstream, with a 1 MiB default limit and a
// 3 MiB limit for one listed function.

const (
	largeBodyListedFunction   = "0f0e5c4d-1a2b-4c3d-8e9f-001122334455"
	largeBodyUnlistedFunction = "a1b2c3d4-e5f6-4a5b-9c8d-7e6f5a4b3c2d"
	largeBodyDefaultLimit     = 1 << 20
	largeBodyLargeLimit       = 3 << 20
)

func largeBodyConfig() *config.Config {
	cfg := config.Default()
	cfg.Server.MaxRequestBodyBytes = largeBodyDefaultLimit
	cfg.Server.LargeRequestBodyBytes = largeBodyLargeLimit
	cfg.Server.LargeRequestBodyFunctionID = largeBodyListedFunction
	cfg.Server.LargeRequestBodyReservationBytes = 4 * config.RequestBodyReservationBytes(largeBodyLargeLimit, 0)
	return cfg
}

type largeBodyRoute struct {
	name         string
	path         string
	contentType  string
	upstreamBody string
}

// largeBodyRoutes are the routes with a fake upstream reply, for requests the
// gateway forwards.
func largeBodyRoutes() []largeBodyRoute {
	return []largeBodyRoute{
		{name: "chat", path: chatCompletionsEndpointPath, contentType: "text/event-stream", upstreamBody: passthroughChatUpstreamSSE},
		{name: "messages", path: messagesEndpointPath, contentType: echo.MIMEApplicationJSON, upstreamBody: forwardedMessagesUpstream},
		{name: "responses", path: responsesEndpointPath, contentType: "text/event-stream", upstreamBody: forwardedResponsesUpstream},
		{name: "embeddings", path: embeddingsEndpointPath, contentType: echo.MIMEApplicationJSON, upstreamBody: forwardedEmbeddingsUpstream},
	}
}

// largeBodyRejectedRoutes are every inference route, for requests the gateway
// rejects before it forwards them.
func largeBodyRejectedRoutes() []largeBodyRoute {
	return append(largeBodyRoutes(),
		largeBodyRoute{name: "decisions", path: decisionsEndpointPath, contentType: echo.MIMEApplicationJSON, upstreamBody: `{}`},
		largeBodyRoute{name: "system one", path: systemOneEndpointPath, contentType: echo.MIMEApplicationJSON, upstreamBody: `{}`},
	)
}

// largeBodyRequest returns a body for path of exactly size bytes that targets
// functionID, padded inside a text field the route accepts.
// chatLargeBodyValues is the number of JSON values the gateway counts in a
// chat body from largeBodyRequest: '{', ',', ',', '[', '{' and ','.
const chatLargeBodyValues = 6

func largeBodyRequest(t *testing.T, path, functionID string, size int) string {
	t.Helper()

	model := functionID + "/company-name/model-name"
	var prefix, suffix string
	switch path {
	case chatCompletionsEndpointPath:
		prefix, suffix = `{"model":"`+model+`","stream":false,"messages":[{"role":"user","content":"`, `"}]}`
	case messagesEndpointPath:
		prefix, suffix = `{"model":"`+model+`","max_tokens":16,"messages":[{"role":"user","content":"`, `"}]}`
	case responsesEndpointPath:
		prefix, suffix = `{"model":"`+model+`","input":"`, `"}`
	case embeddingsEndpointPath:
		prefix, suffix = `{"model":"`+model+`","input":["`, `"]}`
	case decisionsEndpointPath, systemOneEndpointPath:
		prefix, suffix = `{"model":"`+functionID+`/company/decision-model","questions":[{"type":"predicate","name":"escalate"}],"input":"`, `"}`
	default:
		t.Fatalf("no large body for %s", path)
	}
	padding := size - len(prefix) - len(suffix)
	require.Positive(t, padding)
	return prefix + strings.Repeat("a", padding) + suffix
}

func serveLargeBodyRequest(e *echo.Echo, path, body string, unknownLength bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	if unknownLength {
		req.ContentLength = -1
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func TestListedFunctionSendsBodiesUpToTheLargeLimit(t *testing.T) {
	t.Parallel()

	for _, route := range largeBodyRoutes() {
		for _, unknownLength := range []bool{false, true} {
			t.Run(route.name+lengthCaseName(unknownLength), func(t *testing.T) {
				t.Parallel()

				upstream := newPassthroughUpstream(t, route.contentType, route.upstreamBody)
				e := newPassthroughAPIWithConfig(t, upstream.server.URL, largeBodyConfig())

				body := largeBodyRequest(t, route.path, largeBodyListedFunction, largeBodyLargeLimit)
				rec := serveLargeBodyRequest(e, route.path, body, unknownLength)
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Len(t, upstream.requests, 1)
				require.True(t, strings.Contains(string(<-upstream.requests), strings.Repeat("a", largeBodyLargeLimit-1024)), "the padding did not reach the upstream")
			})
		}
	}
}

func TestUnlistedFunctionKeepsTheDefaultLimit(t *testing.T) {
	t.Parallel()

	for _, route := range largeBodyRoutes() {
		t.Run(route.name+" at the default limit", func(t *testing.T) {
			t.Parallel()

			upstream := newPassthroughUpstream(t, route.contentType, route.upstreamBody)
			e := newPassthroughAPIWithConfig(t, upstream.server.URL, largeBodyConfig())

			body := largeBodyRequest(t, route.path, largeBodyUnlistedFunction, largeBodyDefaultLimit)
			rec := serveLargeBodyRequest(e, route.path, body, false)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Len(t, upstream.requests, 1)
		})
	}
}

func TestBodyOverTheFunctionsLimitGets413InRouteFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		functionID string
		size       int
	}{
		{name: "unlisted function one byte over the default limit", functionID: largeBodyUnlistedFunction, size: largeBodyDefaultLimit + 1},
		{name: "unlisted function at the large limit", functionID: largeBodyUnlistedFunction, size: largeBodyLargeLimit},
		{name: "listed function one byte over the large limit", functionID: largeBodyListedFunction, size: largeBodyLargeLimit + 1},
		{name: "routing key that is not a UUID one byte over the default limit", functionID: "fn-alpha", size: largeBodyDefaultLimit + 1},
	}
	for _, tt := range tests {
		for _, route := range largeBodyRejectedRoutes() {
			for _, unknownLength := range []bool{false, true} {
				t.Run(tt.name+"/"+route.name+lengthCaseName(unknownLength), func(t *testing.T) {
					t.Parallel()

					upstream := newPassthroughUpstream(t, route.contentType, route.upstreamBody)
					e := newPassthroughAPIWithConfig(t, upstream.server.URL, largeBodyConfig())

					body := largeBodyRequest(t, route.path, tt.functionID, tt.size)
					rec := serveLargeBodyRequest(e, route.path, body, unknownLength)
					require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
					require.Empty(t, upstream.requests, "the body was forwarded")
					requestID := rec.Header().Get(HeaderRequestID)
					require.NotEmpty(t, requestID)
					require.JSONEq(t, want413Body(t, route.path, requestID), rec.Body.String())
				})
			}
		}
	}
}

// A declared length over the large limit is over every function's limit, so
// the gateway answers before it reads the body.
func TestDeclaredLengthOverTheLargeLimitIsRejectedUnread(t *testing.T) {
	t.Parallel()

	upstream := newPassthroughUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
	e := newPassthroughAPIWithConfig(t, upstream.server.URL, largeBodyConfig())

	body := &countingReader{reader: strings.NewReader(largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit+1))}
	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, body)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.ContentLength = largeBodyLargeLimit + 1
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	require.Zero(t, body.read)
	require.Empty(t, upstream.requests)
}

// Only inference routes know their function, so every other route keeps the
// default limit.
func TestNonInferenceRoutesKeepTheDefaultLimit(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(largeBodyConfig(), admitLargeBodies()))
	e.POST("/other", func(c echo.Context) error { return c.NoContent(http.StatusOK) })

	body := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyDefaultLimit+1)
	rec := serveLargeBodyRequest(e, "/other", body, false)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
}

// The forwarded body may grow by the outbound margin over the function's own
// limit. About 1.8 MB in, under the 3 MiB large limit, re-encodes to about
// 3.6 MB: over the default limit's 2 MiB outbound cap, within the large
// limit's 4 MiB.
func TestListedFunctionsOutboundLimitFollowsTheLargeLimit(t *testing.T) {
	t.Parallel()

	upstream := newPassthroughUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
	e := newPassthroughAPIWithConfig(t, upstream.server.URL, largeBodyConfig())

	clientBody := `{"model":"` + largeBodyListedFunction + `/company-name/model-name","messages":[{"role":"user","content":"hi"}],"stream":false` + u2028Member(600_000) + `}`
	rec := serveLargeBodyRequest(e, chatCompletionsEndpointPath, clientBody, false)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, upstream.requests, 1)
	forwarded := len(<-upstream.requests)
	require.Greater(t, forwarded, 2<<20, "the forwarded body must be over the default outbound limit")
	require.LessOrEqual(t, forwarded, 4<<20)
}

func lengthCaseName(unknownLength bool) string {
	if unknownLength {
		return " without Content-Length"
	}
	return ""
}

// largeBodyAuthAPI registers every route behind the context and auth
// middleware, as the server does, with the large body settings.
func largeBodyAuthAPI(t *testing.T, upstream string, auth InvocationAuthClient, limiter *recordingRateLimiter) *echo.Echo {
	t.Helper()

	cfg := largeBodyConfig()
	p, err := provider.NewStargateProvider(config.StargateConfig{URL: upstream})
	require.NoError(t, err)
	e := echo.New()
	e.Use(NewContextMiddleware(cfg, RequireCredential(), AuthorizeLargeBodies(auth)))
	e.Use(NewNVCFAuthMiddleware(auth))
	h := NewHandlers(cfg, p, nil)
	if limiter != nil {
		h.rateLimiter = limiter
	}
	RegisterRoutes(e, h)
	return e
}

func serveAuthorizedLargeBody(e *echo.Echo, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set("Authorization", "Bearer caller-token")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

// A large body still counts against the model's token limit, so a model whose
// limit is below the request's input estimate refuses it before the upstream.
func TestLargeBodyStillCountsAgainstTheTokenLimit(t *testing.T) {
	t.Parallel()

	auth := &stubInvocationAuthClient{authResponse: &nvcf.InvocationAuthResponse{
		RoutingKey: largeBodyListedFunction, RateLimitKey: "org-test", AuthContext: map[string]string{"ncaId": "org-test"},
		ModelSpecs: map[string]nvcf.ModelSpec{"company-name/model-name": {TokenRateLimit: "10000-M", RoutingMethod: "random"}},
	}}
	limiter := &recordingRateLimiter{currentValueFn: func(call rateLimitCall) int64 { return call.limit.Limit }}
	e := largeBodyAuthAPI(t, unexpectedUpstream(t).URL, auth, limiter)

	rec := serveAuthorizedLargeBody(e, largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit))
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "more than the rate limit of 10000 tokens per minute")
}
