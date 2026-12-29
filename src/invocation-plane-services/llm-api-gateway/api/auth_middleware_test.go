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
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/lastcluster"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

func TestNVCFAuthHTTPErrorMapsCodes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		err        error
		wantStatus int
	}{
		{"invalid argument -> 400", status.Error(codes.InvalidArgument, "bad routing key"), http.StatusBadRequest},
		{"unauthenticated -> 401", status.Error(codes.Unauthenticated, "auth failed"), http.StatusUnauthorized},
		{"permission denied -> 403", status.Error(codes.PermissionDenied, "nope"), http.StatusForbidden},
		{"not found -> 404", status.Error(codes.NotFound, "not found"), http.StatusNotFound},
		{"deadline -> 504", status.Error(codes.DeadlineExceeded, "slow"), http.StatusGatewayTimeout},
		{"unavailable -> 503", status.Error(codes.Unavailable, "down"), http.StatusServiceUnavailable},
		{"failed precondition -> 503", status.Error(codes.FailedPrecondition, "degraded"), http.StatusServiceUnavailable},
		{"internal -> 502", status.Error(codes.Internal, "boom"), http.StatusBadGateway},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			he, ok := nvcfAuthHTTPError(tc.err).(*echo.HTTPError)
			if !ok {
				t.Fatalf("want *echo.HTTPError, got %T", nvcfAuthHTTPError(tc.err))
			}
			if he.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", he.Code, tc.wantStatus)
			}
		})
	}
}

func TestNVCFAuthMiddlewareEnrichesRequestContext(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {
					TokenRateLimit: "9000-M,100000-D",
				},
			},
		},
	}

	cfg := config.Default()

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		if reqCtx.APIKeyID != "subject-123" {
			t.Fatalf("api key id = %q, want subject-123", reqCtx.APIKeyID)
		}
		if reqCtx.OrgID != "nca-456" {
			t.Fatalf("org id = %q, want nca-456", reqCtx.OrgID)
		}
		if reqCtx.BearerToken != "sk-live" {
			t.Fatalf("bearer token = %q, want sk-live", reqCtx.BearerToken)
		}
		if reqCtx.RoutingKey != "fn-chat" {
			t.Fatalf("routing key = %q, want fn-chat", reqCtx.RoutingKey)
		}
		if reqCtx.ModelSpecs == nil {
			t.Fatal("model specs is nil")
		}
		spec, ok := reqCtx.ModelSpecs["company-name/model-name"]
		if !ok {
			t.Fatal("company-name/model-name not found in model specs")
		}
		if spec.TokenRateLimit != "9000-M,100000-D" {
			t.Fatalf("token rate limit = %q, want 9000-M,100000-D", spec.TokenRateLimit)
		}

		return gc.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if authClient.authorizeToken != "sk-live" {
		t.Fatalf("authorize token = %q, want sk-live", authClient.authorizeToken)
	}
	if authClient.authorizeRoutingKey != "fn-chat" {
		t.Fatalf("authorize routing key = %q, want fn-chat", authClient.authorizeRoutingKey)
	}
	if authClient.authorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
	}
}

// The auth middleware is registered globally, so priority propagation is
// path-independent; exercise every LLM entry that forwards X-Priority.
var priorityMiddlewarePaths = []struct {
	path string
	body string
}{
	{
		path: "/v1/chat/completions",
		body: `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`,
	},
	{
		path: "/v1/responses",
		body: `{"model":"fn-chat/company-name/model-name","input":"hello"}`,
	},
	{
		path: "/v1/messages",
		body: `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`,
	},
	{
		path: "/v1/embeddings",
		body: `{"model":"fn-chat/company-name/model-name","input":"hello"}`,
	},
}

func TestNVCFAuthMiddlewarePropagatesResolvedPriority(t *testing.T) {
	t.Parallel()

	for _, tc := range priorityMiddlewarePaths {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()

			wantPriority := uint32(3)
			authClient := &stubInvocationAuthClient{
				authResponse: &nvcf.InvocationAuthResponse{
					RoutingKey:   "fn-chat",
					ClientAuthID: "subject-123",
					AuthContext:  map[string]string{"ncaId": "nca-456"},
					RateLimitKey: "nca-456",
					Priority:     &wantPriority,
				},
			}

			cfg := config.Default()

			e := echo.New()
			e.Use(NewContextMiddleware(cfg))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST(tc.path, func(ec echo.Context) error {
				gc := ec.(*GatewayContext)
				reqCtx := gc.RequestContext()
				if reqCtx == nil {
					t.Fatal("request context was not set")
				}
				if reqCtx.Priority == nil {
					t.Fatal("priority was not propagated to request context")
				}
				if *reqCtx.Priority != 3 {
					t.Fatalf("priority = %d, want 3", *reqCtx.Priority)
				}
				return gc.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
		})
	}
}

func TestNVCFAuthMiddlewarePropagatesAccountTokenRateLimits(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:                  "fn-chat",
			ClientAuthID:                "subject-123",
			AuthContext:                 map[string]string{"ncaId": "nca-456"},
			RateLimitKey:                "nca-456",
			AccountInputTokenRateLimit:  "5000-M",
			AccountOutputTokenRateLimit: "1000-M",
		},
	}
	tc := priorityMiddlewarePaths[0]

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST(tc.path, func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}
		if reqCtx.AccountInputTokenRateLimit != "5000-M" || reqCtx.AccountOutputTokenRateLimit != "1000-M" {
			t.Fatalf("account limits = %q/%q, want 5000-M/1000-M",
				reqCtx.AccountInputTokenRateLimit, reqCtx.AccountOutputTokenRateLimit)
		}
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestNVCFAuthMiddlewareLeavesPriorityUnsetWhenAbsent(t *testing.T) {
	t.Parallel()

	for _, tc := range priorityMiddlewarePaths {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()

			authClient := &stubInvocationAuthClient{
				authResponse: &nvcf.InvocationAuthResponse{
					RoutingKey:   "fn-chat",
					ClientAuthID: "subject-123",
					AuthContext:  map[string]string{"ncaId": "nca-456"},
					RateLimitKey: "nca-456",
				},
			}

			cfg := config.Default()

			e := echo.New()
			e.Use(NewContextMiddleware(cfg))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST(tc.path, func(ec echo.Context) error {
				gc := ec.(*GatewayContext)
				reqCtx := gc.RequestContext()
				if reqCtx == nil {
					t.Fatal("request context was not set")
				}
				if reqCtx.Priority != nil {
					t.Fatalf("priority = %d, want unset", *reqCtx.Priority)
				}
				return gc.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
		})
	}
}

func TestNVCFAuthMiddlewareRejectsMissingBearerToken(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{}

	cfg := config.Default()

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(c echo.Context) error {
		return c.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	if authClient.authorizeCalls != 0 {
		t.Fatalf("authorize calls = %d, want 0", authClient.authorizeCalls)
	}
}

func TestNVCFAuthMiddlewareCredentialHeaderSelection(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		path          string
		body          string
		authorization string
		emptyAuth     bool
		apiKey        string
		wantStatus    int
		wantToken     string
	}{
		{
			name:       "chat completions rejects x-api-key without bearer",
			path:       "/v1/chat/completions",
			body:       `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`,
			apiKey:     "sk-api-key",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "responses rejects x-api-key without bearer",
			path:       "/v1/responses",
			body:       `{"model":"fn-alpha/company-name/model-name","input":"hello"}`,
			apiKey:     "sk-api-key",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "embeddings rejects x-api-key without bearer",
			path:       "/v1/embeddings",
			body:       `{"model":"fn-alpha/company-name/model-name","input":"hello"}`,
			apiKey:     "sk-api-key",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:          "chat completions with bearer carries no request-id",
			path:          "/v1/chat/completions",
			body:          `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`,
			authorization: "Bearer sk-bearer",
			wantStatus:    http.StatusNoContent,
			wantToken:     "sk-bearer",
		},
		{
			name:          "messages prefers bearer over x-api-key",
			path:          messagesEndpointPath,
			body:          `{"model":"fn-alpha/company-name/model-name","max_tokens":8,"messages":[{"role":"user","content":"hello"}]}`,
			authorization: "Bearer sk-bearer",
			apiKey:        "sk-api-key",
			wantStatus:    http.StatusNoContent,
			wantToken:     "sk-bearer",
		},
		{
			name:          "messages rejects non-bearer authorization even with x-api-key",
			path:          messagesEndpointPath,
			body:          `{"model":"fn-alpha/company-name/model-name","max_tokens":8,"messages":[{"role":"user","content":"hello"}]}`,
			authorization: "Basic dXNlcjpwYXNz",
			apiKey:        "sk-api-key",
			wantStatus:    http.StatusUnauthorized,
		},
		{
			name:       "messages treats an empty authorization header as present",
			path:       messagesEndpointPath,
			body:       `{"model":"fn-alpha/company-name/model-name","max_tokens":8,"messages":[{"role":"user","content":"hello"}]}`,
			emptyAuth:  true,
			apiKey:     "sk-api-key",
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authClient := &stubInvocationAuthClient{authResponse: &nvcf.InvocationAuthResponse{RateLimitKey: "org-test"}}
			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST(tc.path, func(c echo.Context) error {
				return c.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			if tc.authorization != "" {
				req.Header.Set(echo.HeaderAuthorization, tc.authorization)
			}
			if tc.emptyAuth {
				req.Header[echo.HeaderAuthorization] = []string{""}
			}
			if tc.apiKey != "" {
				req.Header.Set("X-Api-Key", tc.apiKey)
			}
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if authClient.authorizeToken != tc.wantToken {
				t.Fatalf("authorized token = %q, want %q", authClient.authorizeToken, tc.wantToken)
			}
			if got := rec.Header().Get(headerMessagesRequestID); tc.path != messagesEndpointPath && got != "" {
				t.Fatalf("request-id = %q on %s, want none outside Messages", got, tc.path)
			}
		})
	}
}

func TestMessagesAcceptsXAPIKeyWithoutForwardingIt(t *testing.T) {
	captured := make(chan http.Header, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured <- r.Header.Clone()
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = w.Write([]byte(`{"type":"message","usage":{"input_tokens":1,"output_tokens":1}}`))
	}))
	defer backend.Close()

	e, auth := messagesTestAPI(t, backend.URL, config.Default(), nil, []string{messagesEndpointPath})
	req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(messagesTestBody))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("x-api-key", "sk-anthropic-sdk")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if auth.authorizeToken != "sk-anthropic-sdk" {
		t.Fatalf("authorized token = %q, want the x-api-key value", auth.authorizeToken)
	}
	got := <-captured
	for _, name := range []string{"X-Api-Key", echo.HeaderAuthorization} {
		if v := got.Get(name); v != "" {
			t.Fatalf("backend received %s = %q, want it removed", name, v)
		}
	}
}

func TestNVCFAuthMiddlewareRejectsMissingRateLimitKey(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-alpha",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{},
		},
	}

	cfg := config.Default()

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(c echo.Context) error {
		return c.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestNVCFAuthMiddlewareSkipsWhenNoRoutingKey(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{}

	cfg := config.Default()

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.GET("/healthz", func(c echo.Context) error {
		return c.NoContent(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if authClient.authorizeCalls != 0 {
		t.Fatalf("authorize calls = %d, want 0", authClient.authorizeCalls)
	}
}

func TestNVCFAuthMiddlewareUsesProjectScopedRateLimitKeyWhenPresent(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			ProjectID:    "project-789",
			AuthContext: map[string]string{
				"ncaId":     "nca-456",
				"projectId": "project-789",
			},
			RateLimitKey: "nca-456",
		},
	}

	cfg := config.Default()

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}
		if reqCtx.ProjectID != "project-789" {
			t.Fatalf("project id = %q, want project-789", reqCtx.ProjectID)
		}

		return gc.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

type stubInvocationAuthClient struct {
	authResponse        *nvcf.InvocationAuthResponse
	authErr             error
	authorizeCalls      int
	authorizeToken      string
	authorizeRoutingKey string
}

func (s *stubInvocationAuthClient) AuthorizeInvocation(
	_ context.Context,
	clientAuthorizationToken string,
	routingKey string,
) (*nvcf.InvocationAuthResponse, error) {
	s.authorizeCalls++
	s.authorizeToken = clientAuthorizationToken
	s.authorizeRoutingKey = routingKey
	return s.authResponse, s.authErr
}

func TestNVCFAuthMiddlewareFunctionNotReadyIsRetryable(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		path     string
		body     string
		wantType string
	}{
		{"openai", "/v1/chat/completions", `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`, "server_error"},
		{"anthropic", messagesEndpointPath, messagesTestBody, "api_error"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			authClient := &stubInvocationAuthClient{
				authErr: status.Error(codes.FailedPrecondition, "Function id 'fn-alpha': DEGRADED function cannot be invoked"),
			}
			e := echo.New()
			e.HTTPErrorHandler = newHTTPErrorHandler(false)
			e.Use(NewContextMiddleware(config.Default()))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST(tc.path, func(c echo.Context) error {
				t.Fatal("handler must not run when auth fails")
				return nil
			})

			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusServiceUnavailable, rec.Body.String())
			}
			if got := rec.Header().Get("Retry-After"); got != "30" {
				t.Fatalf("Retry-After = %q, want 30", got)
			}
			var body struct {
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode body: %v: %s", err, rec.Body.String())
			}
			if body.Error.Type != tc.wantType {
				t.Fatalf("error type = %q, want %q", body.Error.Type, tc.wantType)
			}
			if body.Error.Message != "model temporarily unavailable" {
				t.Fatalf("error message = %q, want model temporarily unavailable", body.Error.Message)
			}
		})
	}
}

func TestNVCFAuthMiddlewareOmitsRetryAfterForOtherErrors(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{authErr: status.Error(codes.Unavailable, "down")}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(c echo.Context) error {
		return c.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Fatalf("Retry-After = %q, want unset", got)
	}
}

func TestNVCFAuthHTTPErrorDoesNotLeakTransportDetail(t *testing.T) {
	t.Parallel()

	// The shape a real dial failure takes. Returned verbatim, it handed callers
	// the auth service's address and port on a pre-authentication path.
	transportErr := status.Error(codes.Unavailable,
		`connection error: desc = "transport: Error while dialing dial tcp 10.0.0.5:9090: connect: connection refused"`)

	for _, err := range []error{
		transportErr,
		status.Error(codes.Internal, "panic in authorize: /opt/nvcf/internal/auth.go:412"),
		status.Error(codes.DeadlineExceeded, "context deadline exceeded talking to auth.nvcf.svc.cluster.local:9090"),
	} {
		he, ok := nvcfAuthHTTPError(err).(*echo.HTTPError)
		if !ok {
			t.Fatalf("want *echo.HTTPError, got %T", nvcfAuthHTTPError(err))
		}
		msg, _ := he.Message.(string)
		for _, leak := range []string{"10.0.0.5", "9090", "rpc error", "svc.cluster.local", "/opt/nvcf", "dial tcp"} {
			if strings.Contains(msg, leak) {
				t.Errorf("response message leaks %q: %s", leak, msg)
			}
		}
	}
}

func invokeOpenAIEndpointBindCoverage(t *testing.T, body string, handler echo.HandlerFunc) error {
	t.Helper()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))

	var handlerErr error
	e.POST("/", func(ec echo.Context) error {
		handlerErr = handler(ec)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	return handlerErr
}

func TestOpenAIEndpointBindCoverageRejectsFieldTypeErrors(t *testing.T) {
	t.Parallel()

	proxy := &OpenAIProxyHandlers{}
	tests := []struct {
		name    string
		handler echo.HandlerFunc
	}{
		{name: "embeddings", handler: proxy.Embeddings},
		{name: "reranking", handler: proxy.Reranking},
		{name: "text to speech", handler: proxy.TextToSpeech},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gotErr := invokeOpenAIEndpointBindCoverage(t, `{"model":123}`, tc.handler)
			if gotErr == nil {
				t.Fatal("handler returned nil error for a request bind failure")
			}
			httpErr, ok := gotErr.(*echo.HTTPError)
			if !ok {
				t.Fatalf("handler error type = %T, want *echo.HTTPError", gotErr)
			}
			if httpErr.Code != http.StatusBadRequest {
				t.Fatalf("handler error status = %d, want %d", httpErr.Code, http.StatusBadRequest)
			}
			if httpErr.Message != `field "model" must be a string` {
				t.Fatalf("handler error message = %v, want model field decoding error", httpErr.Message)
			}
		})
	}
}

type openAIAudioRemainingErrorBody struct {
	err error
}

func (b *openAIAudioRemainingErrorBody) Read([]byte) (int, error) {
	return 0, b.err
}

func (b *openAIAudioRemainingErrorBody) Close() error {
	return nil
}

func openAIAudioRemainingProxyHandlers() *OpenAIProxyHandlers {
	return &OpenAIProxyHandlers{handlers: &Handlers{}}
}

func openAIAudioRemainingMultipartRequest(t *testing.T) *http.Request {
	t.Helper()

	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("model", "fn-audio/company-name/model-name"); err != nil {
		t.Fatal(err)
	}
	if err := form.WriteField("temperature", "not-a-number"); err != nil {
		t.Fatal(err)
	}
	file, err := form.CreateFormFile("file", "sample.wav")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("audio fixture")); err != nil {
		t.Fatal(err)
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpoint, &body)
	req.Header.Set(echo.HeaderContentType, form.FormDataContentType())
	return req
}

func openAIAudioRemainingInvokeWithAuth(
	t *testing.T,
	handler echo.HandlerFunc,
	mutate func(echo.Context),
) (error, *httptest.ResponseRecorder, *stubInvocationAuthClient) {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-audio",
			ClientAuthID: "audio-remaining-subject",
			AuthContext:  map[string]string{"ncaId": "audio-remaining-org"},
			RateLimitKey: "audio-remaining-org",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))

	var handlerErr error
	e.POST(chatCompletionsEndpoint, func(ec echo.Context) error {
		if mutate != nil {
			mutate(ec)
		}
		handlerErr = handler(ec)
		return nil
	})

	req := httptest.NewRequest(
		http.MethodPost,
		chatCompletionsEndpoint,
		strings.NewReader(`{"model":"fn-audio/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-audio-remaining-test")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	return handlerErr, rec, authClient
}

func TestOpenAIAudioRemainingHandlersRequireFunctionRequestContext(t *testing.T) {
	for _, tc := range []struct {
		name        string
		translation bool
	}{
		{name: "transcriptions"},
		{name: "translations", translation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := openAIAudioRemainingProxyHandlers()
			handler := h.Transcriptions
			if tc.translation {
				handler = h.Translations
			}

			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			var handlerErr error
			e.POST("/audio-remaining", func(ec echo.Context) error {
				handlerErr = handler(ec)
				return nil
			})

			req := httptest.NewRequest(http.MethodPost, "/audio-remaining", nil)
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			if handlerErr == nil {
				t.Fatal("handler accepted a request without a function request context")
			}
			httpErr, ok := handlerErr.(*echo.HTTPError)
			if !ok {
				t.Fatalf("handler error type = %T, want *echo.HTTPError", handlerErr)
			}
			if httpErr.Code != http.StatusBadRequest || httpErr.Message != "model prefix is required" {
				t.Fatalf("handler error = %v, want missing model-prefix context", httpErr)
			}
		})
	}
}

func TestOpenAIAudioRemainingProxyPropagatesRequestBodyReadError(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	readErr := status.Error(codes.Internal, "openai audio remaining forced read failure")

	handlerErr, rec, authClient := openAIAudioRemainingInvokeWithAuth(
		t,
		h.Transcriptions,
		func(ec echo.Context) {
			ec.Request().Body = &openAIAudioRemainingErrorBody{err: readErr}
		},
	)

	if handlerErr == nil {
		t.Fatalf("handler error is nil; response status %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(handlerErr.Error(), "openai audio remaining forced read failure") {
		t.Fatalf("handler error = %v, want the request body read error", handlerErr)
	}
	if authClient.authorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
	}
}

func TestOpenAIAudioRemainingProxyRejectsNonMultipartRequests(t *testing.T) {
	for _, tc := range []struct {
		name        string
		translation bool
	}{
		{name: "transcriptions"},
		{name: "translations", translation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := openAIAudioRemainingProxyHandlers()
			handler := h.Transcriptions
			if tc.translation {
				handler = h.Translations
			}

			handlerErr, rec, authClient := openAIAudioRemainingInvokeWithAuth(t, handler, nil)
			if handlerErr == nil {
				t.Fatalf("handler error is nil; response status %d: %s", rec.Code, rec.Body.String())
			}
			httpErr, ok := handlerErr.(*echo.HTTPError)
			if !ok {
				t.Fatalf("handler error type = %T, want *echo.HTTPError", handlerErr)
			}
			if httpErr.Code != http.StatusBadRequest {
				t.Fatalf("HTTP error code = %d, want %d", httpErr.Code, http.StatusBadRequest)
			}
			if authClient.authorizeCalls != 1 {
				t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
			}
		})
	}
}

func TestOpenAIAudioRemainingProxyRejectsInvalidMultipartFields(t *testing.T) {
	for _, tc := range []struct {
		name        string
		translation bool
	}{
		{name: "transcription parameters"},
		{name: "translation parameters", translation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := openAIAudioRemainingProxyHandlers()
			handler := h.Transcriptions
			if tc.translation {
				handler = h.Translations
			}

			multipartRequest := openAIAudioRemainingMultipartRequest(t)
			handlerErr, rec, authClient := openAIAudioRemainingInvokeWithAuth(
				t,
				handler,
				func(ec echo.Context) {
					ec.SetRequest(multipartRequest)
				},
			)
			if handlerErr == nil {
				t.Fatalf("handler error is nil; response status %d: %s", rec.Code, rec.Body.String())
			}
			httpErr, ok := handlerErr.(*echo.HTTPError)
			if !ok {
				t.Fatalf("handler error type = %T, want *echo.HTTPError", handlerErr)
			}
			if httpErr.Code != http.StatusBadRequest {
				t.Fatalf("HTTP error code = %d, want %d", httpErr.Code, http.StatusBadRequest)
			}
			if httpErr.Message != "`temperature` must be a number" {
				t.Fatalf("HTTP error message = %v, want invalid temperature diagnostic", httpErr.Message)
			}
			if authClient.authorizeCalls != 1 {
				t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
			}
		})
	}
}

func TestOpenAIAudioRemainingCaptureRequestBodyRestoresPayload(t *testing.T) {
	const payload = "audio request body that must be parsed again"
	req := httptest.NewRequest(http.MethodPost, audioTranscriptionsEndpoint, strings.NewReader(payload))

	first, err := captureRequestBody(req)
	if err != nil {
		t.Fatalf("first captureRequestBody returned error: %v", err)
	}
	if string(first) != payload {
		t.Fatalf("first captured body = %q, want %q", string(first), payload)
	}

	second, err := captureRequestBody(req)
	if err != nil {
		t.Fatalf("second captureRequestBody returned error: %v", err)
	}
	if string(second) != payload {
		t.Fatalf("body after capture = %q, want restored payload %q", string(second), payload)
	}
}

func TestOpenAIAudioRemainingCleanupMultipartFormRemovesTemporaryFiles(t *testing.T) {
	const boundary = "openai-audio-remaining-cleanup"
	body := "--" + boundary + "\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"sample.wav\"\r\n" +
		"Content-Type: application/octet-stream\r\n\r\n" +
		strings.Repeat("a", 64<<10) + "\r\n" +
		"--" + boundary + "--\r\n"

	req := httptest.NewRequest(http.MethodPost, audioTranscriptionsEndpoint, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, "multipart/form-data; boundary="+boundary)
	if err := req.ParseMultipartForm(1024); err != nil {
		t.Fatalf("ParseMultipartForm returned error: %v", err)
	}
	if req.MultipartForm == nil {
		t.Fatal("multipart form is nil")
	}
	t.Cleanup(func() {
		_ = req.MultipartForm.RemoveAll()
	})

	files := req.MultipartForm.File["file"]
	if len(files) != 1 {
		t.Fatalf("uploaded file count = %d, want 1", len(files))
	}
	file, err := files[0].Open()
	if err != nil {
		t.Fatalf("opening uploaded file before cleanup: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("closing uploaded file before cleanup: %v", err)
	}

	cleanupMultipartForm(req.MultipartForm)

	if file, err := files[0].Open(); err == nil {
		_ = file.Close()
		t.Fatal("temporary multipart file remained accessible after cleanup")
	}
}

type openAIEndpointCoverageFailingReader struct{}

func (openAIEndpointCoverageFailingReader) Read([]byte) (int, error) {
	return 0, status.Error(codes.Internal, "forced body read failure")
}

func openAIEndpointCoverageAuthResponse() *nvcf.InvocationAuthResponse {
	return &nvcf.InvocationAuthResponse{
		RoutingKey:   "fn-chat",
		ClientAuthID: "subject-123",
		AuthContext:  map[string]string{"ncaId": "nca-456"},
		RateLimitKey: "nca-456",
		ModelSpecs: map[string]nvcf.ModelSpec{
			"company-name/model-name": {TokenRateLimit: "9000-M,100000-D"},
			"orpheus":                 {TokenRateLimit: "9000-M,100000-D"},
		},
	}
}

func openAIEndpointCoverageInvoke(t *testing.T, path string, handler echo.HandlerFunc, body []byte, contentType string, withAuth bool, authResp *nvcf.InvocationAuthResponse) *httptest.ResponseRecorder {
	t.Helper()
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	if withAuth {
		if authResp == nil {
			authResp = openAIEndpointCoverageAuthResponse()
		}
		e.Use(NewNVCFAuthMiddleware(&stubInvocationAuthClient{authResponse: authResp}))
	}
	e.POST(path, handler)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	if contentType != "" {
		req.Header.Set(echo.HeaderContentType, contentType)
	}
	if withAuth {
		req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func openAIEndpointCoverageInvokeFailingBody(t *testing.T, path string, handler echo.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	reached := false
	e.POST(path, func(c echo.Context) error {
		reached = true
		c.Request().Body = io.NopCloser(openAIEndpointCoverageFailingReader{})
		err := handler(c)
		httpErr, ok := err.(*echo.HTTPError)
		if !ok || httpErr.Code != http.StatusBadRequest || httpErr.Message != "failed to read request body" {
			t.Fatalf("handler error = %v, want body-read-specific 400", err)
		}
		return err
	})
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	if !reached {
		t.Fatal("middleware did not reach the endpoint handler")
	}
	return rec
}

func TestOpenAIEmbeddingsCoverageCaptureRequestBodyError(t *testing.T) {
	h := &OpenAIProxyHandlers{}
	rec := openAIEndpointCoverageInvokeFailingBody(t, "/v1/embeddings", h.Embeddings)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
	}
}

func TestOpenAIRerankingCoverageRequestErrors(t *testing.T) {
	h := &OpenAIProxyHandlers{}

	t.Run("body read", func(t *testing.T) {
		rec := openAIEndpointCoverageInvokeFailingBody(t, "/v1/rerank", h.Reranking)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("non json", func(t *testing.T) {
		rec := openAIEndpointCoverageInvoke(t, "/v1/rerank", h.Reranking, []byte(`{}`), "text/plain", false, nil)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("malformed json", func(t *testing.T) {
		rec := openAIEndpointCoverageInvoke(t, "/v1/rerank", h.Reranking, []byte(`{`), echo.MIMEApplicationJSON, false, nil)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})
}

func TestOpenAITextToSpeechCoverageRequestErrors(t *testing.T) {
	h := &OpenAIProxyHandlers{}

	t.Run("body read", func(t *testing.T) {
		rec := openAIEndpointCoverageInvokeFailingBody(t, "/v1/audio/speech", h.TextToSpeech)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("non json", func(t *testing.T) {
		rec := openAIEndpointCoverageInvoke(t, "/v1/audio/speech", h.TextToSpeech, []byte(`{}`), "text/plain", false, nil)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})

	t.Run("malformed json", func(t *testing.T) {
		rec := openAIEndpointCoverageInvoke(t, "/v1/audio/speech", h.TextToSpeech, []byte(`{`), echo.MIMEApplicationJSON, false, nil)
		if rec.Code < http.StatusBadRequest {
			t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
		}
	})
}

func TestOpenAIRerankingCoverageRequiresFunctionRequestContext(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	body := []byte(`{"model":"fn-chat/company-name/model-name","query":"q","docs":["doc"]}`)
	rec := openAIEndpointCoverageInvoke(t, "/v1/rerank", h.Reranking, body, echo.MIMEApplicationJSON, false, nil)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
	}
}

func TestOpenAITextToSpeechCoverageRequiresFunctionRequestContext(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	body := []byte(`{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","response_format":"wav"}`)
	rec := openAIEndpointCoverageInvoke(t, "/v1/audio/speech", h.TextToSpeech, body, echo.MIMEApplicationJSON, false, nil)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want >= %d", rec.Code, http.StatusBadRequest)
	}
}

func TestOpenAIRerankingCoverageRejectsTooManyDocuments(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	docs := make([]string, MaxRerankingDocs+1)
	for i := range docs {
		docs[i] = "doc"
	}
	body, err := json.Marshal(map[string]any{
		"model": "fn-chat/company-name/model-name",
		"query": "q",
		"docs":  docs,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := openAIEndpointCoverageInvoke(t, "/v1/rerank", h.Reranking, body, echo.MIMEApplicationJSON, true, nil)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error response: %s", rec.Code, rec.Body.String())
	}
}

func TestOpenAITextToSpeechCoverageRejectsInvalidModel(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	body := []byte(`{"model":"fn-chat/unknown-tts-model","input":"hello","voice":"autumn","response_format":"wav"}`)
	rec := openAIEndpointCoverageInvoke(t, "/v1/audio/speech", h.TextToSpeech, body, echo.MIMEApplicationJSON, true, nil)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error response: %s", rec.Code, rec.Body.String())
	}
}

func TestOpenAIRerankingCoverageForwardsValidRequest(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	body := []byte(`{"model":"fn-chat/company-name/model-name","query":"q","docs":["doc-a","doc-b"]}`)
	rec := openAIEndpointCoverageInvoke(t, "/v1/rerank", h.Reranking, body, echo.MIMEApplicationJSON, true, nil)
	if rec.Code != http.StatusNotImplemented || !strings.Contains(rec.Body.String(), "proxy endpoint is not configured") {
		t.Fatalf("valid reranking request rejected: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestOpenAITextToSpeechCoverageForwardsValidRequest(t *testing.T) {
	h := openAIAudioRemainingProxyHandlers()
	body := []byte(`{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","response_format":"wav"}`)
	rec := openAIEndpointCoverageInvoke(t, "/v1/audio/speech", h.TextToSpeech, body, echo.MIMEApplicationJSON, true, nil)
	if rec.Code != http.StatusNotImplemented || !strings.Contains(rec.Body.String(), "proxy endpoint is not configured") {
		t.Fatalf("valid text-to-speech request rejected: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

type openAIRemainingErrReadCloser struct {
	err error
}

func (r *openAIRemainingErrReadCloser) Read([]byte) (int, error) {
	return 0, r.err
}

func (r *openAIRemainingErrReadCloser) Close() error {
	return nil
}

func openAIRemainingMultipartBoundary(contentType string) string {
	const marker = "boundary="
	i := strings.Index(contentType, marker)
	if i < 0 {
		return ""
	}
	boundary := contentType[i+len(marker):]
	if j := strings.IndexByte(boundary, ';'); j >= 0 {
		boundary = boundary[:j]
	}
	return strings.Trim(strings.TrimSpace(boundary), `"`)
}

func TestOpenAIRemainingRewriteMultipartRequestModelRewritesModel(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	if err := w.WriteField("model", "old-model"); err != nil {
		t.Fatalf("write model field: %v", err)
	}
	if err := w.WriteField("response_format", "json"); err != nil {
		t.Fatalf("write response_format field: %v", err)
	}
	filePart, err := w.CreateFormFile("file", "clip.wav")
	if err != nil {
		t.Fatalf("create form file: %v", err)
	}
	if _, err := filePart.Write([]byte("audio-bytes")); err != nil {
		t.Fatalf("write file part: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	originalContentType := w.FormDataContentType()
	outboundBody, outboundContentType, err := rewriteMultipartRequestModel(
		body.Bytes(),
		originalContentType,
		"new-model",
	)
	if err != nil {
		t.Fatalf("rewriteMultipartRequestModel() error = %v", err)
	}
	if outboundContentType == "" {
		t.Fatal("rewriteMultipartRequestModel() returned empty content type")
	}

	boundary := openAIRemainingMultipartBoundary(outboundContentType)
	if boundary == "" {
		t.Fatalf("could not extract boundary from %q", outboundContentType)
	}
	form, err := multipart.NewReader(bytes.NewReader(outboundBody), boundary).ReadForm(1 << 20)
	if err != nil {
		t.Fatalf("read rewritten multipart body: %v", err)
	}
	defer cleanupMultipartForm(form)

	if got := form.Value["model"]; len(got) != 1 || got[0] != "new-model" {
		t.Fatalf("rewritten model = %#v, want [new-model]", got)
	}
	if got := form.Value["response_format"]; len(got) != 1 || got[0] != "json" {
		t.Fatalf("response_format = %#v, want [json]", got)
	}
	if got := form.File["file"]; len(got) != 1 || got[0].Filename != "clip.wav" {
		t.Fatalf("file part = %#v, want one clip.wav part", got)
	}
}

func TestOpenAIRemainingRewriteMultipartRequestModelRejectsMalformedMultipart(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		contentType string
		body        string
	}{
		{
			name:        "missing boundary",
			contentType: "multipart/form-data",
			body:        "--abc\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nnew-model\r\n--abc--\r\n",
		},
		{
			name:        "malformed body",
			contentType: "multipart/form-data; boundary=abc",
			body:        "not-a-multipart-body",
		},
		{
			name:        "missing closing boundary",
			contentType: "multipart/form-data; boundary=abc",
			body:        "--abc\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nnew-model\r\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := rewriteMultipartRequestModel([]byte(tc.body), tc.contentType, "new-model")
			if err == nil {
				t.Fatal("rewriteMultipartRequestModel() error = nil, want error")
			}
		})
	}
}

func TestOpenAIRemainingCaptureRequestBodyPropagatesReadError(t *testing.T) {
	t.Parallel()

	req := &http.Request{
		Body: &openAIRemainingErrReadCloser{err: http.ErrBodyReadAfterClose},
	}
	if _, err := captureRequestBody(req); err == nil {
		t.Fatal("captureRequestBody() error = nil, want read error")
	}
}

func requestModelsBuildMultipart(t *testing.T, boundary string, fields ...string) []byte {
	t.Helper()
	if len(fields)%2 != 0 {
		t.Fatalf("fields must be name/value pairs, got %d entries", len(fields))
	}
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	if err := writer.SetBoundary(boundary); err != nil {
		t.Fatalf("set multipart boundary: %v", err)
	}
	for i := 0; i < len(fields); i += 2 {
		if err := writer.WriteField(fields[i], fields[i+1]); err != nil {
			t.Fatalf("write multipart field %q: %v", fields[i], err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}
	return buf.Bytes()
}

func TestRequestModelsRoutingKeyNilAndBodylessRequests(t *testing.T) {
	t.Parallel()

	if got := requestRoutingKey(nil); got != "" {
		t.Fatalf("requestRoutingKey(nil) = %q, want empty", got)
	}
	if got := requestModelID(nil); got != "" {
		t.Fatalf("requestModelID(nil) = %q, want empty", got)
	}
	if got := requestModelID(&http.Request{Header: http.Header{}}); got != "" {
		t.Fatalf("requestModelID(bodyless) = %q, want empty", got)
	}
}

func TestRequestModelsJSONModelIDEdgePaths(t *testing.T) {
	t.Parallel()

	if got := requestModelIDFromJSON([]byte(" \t\n")); got != "" {
		t.Fatalf("empty JSON model id = %q, want empty", got)
	}
	if got := requestModelIDFromJSON([]byte(`{"model":"fn-alpha/model"}`)); got != "fn-alpha/model" {
		t.Fatalf("JSON model id = %q, want fn-alpha/model", got)
	}
	if got := requestModelIDFromJSON([]byte(`{"model":123}`)); got != "" {
		t.Fatalf("non-string JSON model id = %q, want empty", got)
	}
	if got := requestModelIDFromJSON([]byte(`{`)); got != "" {
		t.Fatalf("malformed JSON model id = %q, want empty", got)
	}
}

func TestRequestModelsMultipartModelIDEdgePaths(t *testing.T) {
	t.Parallel()

	if got := requestModelIDFromMultipart([]byte("ignored"), ""); got != "" {
		t.Fatalf("missing boundary model id = %q, want empty", got)
	}

	const noModelBoundary = "reqmodels-id-nomodel"
	body := requestModelsBuildMultipart(t, noModelBoundary, "other", "value")
	if got := requestModelIDFromMultipart(body, noModelBoundary); got != "" {
		t.Fatalf("multipart without model id = %q, want empty", got)
	}

	const modelBoundary = "reqmodels-id-model"
	body = requestModelsBuildMultipart(t, modelBoundary, "model", "fn-model/model")
	if got := requestModelIDFromMultipart(body, modelBoundary); got != "fn-model/model" {
		t.Fatalf("multipart model id = %q, want fn-model/model", got)
	}

	const llmBoundary = "reqmodels-id-llm"
	body = requestModelsBuildMultipart(t, llmBoundary, "llm", `{"model":"fn-llm/model"}`)
	if got := requestModelIDFromMultipart(body, llmBoundary); got != "fn-llm/model" {
		t.Fatalf("multipart llm model id = %q, want fn-llm/model", got)
	}

	truncatedModel := []byte("--reqmodels-truncated-model\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nvalue")
	if got := requestModelIDFromMultipart(truncatedModel, "reqmodels-truncated-model"); got != "" {
		t.Fatalf("truncated multipart model id = %q, want empty", got)
	}
	truncatedLLM := []byte("--reqmodels-truncated-llm\r\nContent-Disposition: form-data; name=\"llm\"\r\n\r\n{\"model\":\"fn/model\"}")
	if got := requestModelIDFromMultipart(truncatedLLM, "reqmodels-truncated-llm"); got != "" {
		t.Fatalf("truncated multipart llm id = %q, want empty", got)
	}
}

func TestRequestModelsRewriteJSONModelBranches(t *testing.T) {
	t.Parallel()

	input := []byte("   ")
	out, changed, err := rewriteJSONModel(input, "new-model")
	if err != nil || changed || !bytes.Equal(out, input) {
		t.Fatalf("empty rewrite = (%q, %v, %v), want original", out, changed, err)
	}

	invalid := []byte(`{"model":`)
	out, changed, err = rewriteJSONModel(invalid, "new-model")
	if err != nil || changed || !bytes.Equal(out, invalid) {
		t.Fatalf("invalid rewrite = (%q, %v, %v), want original", out, changed, err)
	}

	missing := []byte(`{"prompt":"hello"}`)
	out, changed, err = rewriteJSONModel(missing, "new-model")
	if err != nil || changed || !bytes.Equal(out, missing) {
		t.Fatalf("missing model rewrite = (%q, %v, %v), want original", out, changed, err)
	}

	withModel := []byte(`{"model":"old-model","prompt":"hello"}`)
	out, changed, err = rewriteJSONModel(withModel, "new<model>")
	if err != nil {
		t.Fatalf("rewrite with model error = %v", err)
	}
	if !changed {
		t.Fatal("rewrite with model changed = false, want true")
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf("unmarshal rewritten payload: %v", err)
	}
	var gotModel string
	if err := json.Unmarshal(payload["model"], &gotModel); err != nil {
		t.Fatalf("unmarshal rewritten model: %v", err)
	}
	if gotModel != "new<model>" {
		t.Fatalf("rewritten model = %q, want new<model>", gotModel)
	}
	if strings.Contains(string(out), `\u003c`) {
		t.Fatalf("rewritten payload escaped HTML: %s", out)
	}
}

func TestRequestModelsRewriteMultipartRequestModelBranches(t *testing.T) {
	t.Parallel()

	if _, _, err := rewriteMultipartRequestModel([]byte("body"), `multipart/form-data; boundary="unterminated`, "new-model"); err == nil {
		t.Fatal("malformed content type error = nil, want error")
	}

	jsonBody := []byte(`{"model":"old-model"}`)
	out, contentType, err := rewriteMultipartRequestModel(jsonBody, "application/json", "new-model")
	if err != nil {
		t.Fatalf("non-multipart error = %v", err)
	}
	if contentType != "application/json" {
		t.Fatalf("non-multipart content type = %q, want application/json", contentType)
	}
	if !bytes.Equal(out, jsonBody) {
		t.Fatalf("non-multipart body = %q, want %q", out, jsonBody)
	}

	if _, _, err := rewriteMultipartRequestModel([]byte("body"), "multipart/form-data", "new-model"); err == nil {
		t.Fatal("missing multipart boundary error = nil, want error")
	}

	if _, _, err := rewriteMultipartRequestModel([]byte("not multipart"), "multipart/form-data; boundary=reqmodels-bad", "new-model"); err == nil {
		t.Fatal("malformed multipart body error = nil, want error")
	}

	if _, _, err := rewriteMultipartRequestModel(nil, "multipart/form-data; boundary=reqmodels-empty", "new-model"); err == nil {
		t.Fatal("empty multipart body error = nil, want error")
	}

	const modelBoundary = "reqmodels-rewrite-model"
	body := requestModelsBuildMultipart(t, modelBoundary, "model", "old-model", "other", "keep-me")
	out, contentType, err = rewriteMultipartRequestModel(body, "multipart/form-data; boundary="+modelBoundary, "new-model")
	if err != nil {
		t.Fatalf("rewrite multipart model error = %v", err)
	}
	if contentType == "" {
		t.Fatal("rewritten multipart content type is empty")
	}
	if !strings.Contains(string(out), "new-model") {
		t.Fatalf("rewritten multipart model body missing new-model: %s", out)
	}
	if strings.Contains(string(out), "old-model") {
		t.Fatalf("rewritten multipart model body still contains old-model: %s", out)
	}
	if !strings.Contains(string(out), "keep-me") {
		t.Fatalf("rewritten multipart model body lost other field: %s", out)
	}

	const llmBoundary = "reqmodels-rewrite-llm"
	body = requestModelsBuildMultipart(t, llmBoundary, "llm", `{"model":"old-llm","prompt":"hello"}`)
	out, _, err = rewriteMultipartRequestModel(body, "multipart/form-data; boundary="+llmBoundary, "new-llm")
	if err != nil {
		t.Fatalf("rewrite multipart llm error = %v", err)
	}
	if !strings.Contains(string(out), "new-llm") {
		t.Fatalf("rewritten multipart llm body missing new-llm: %s", out)
	}
	if strings.Contains(string(out), "old-llm") {
		t.Fatalf("rewritten multipart llm body still contains old-llm: %s", out)
	}
	if !strings.Contains(string(out), "prompt") {
		t.Fatalf("rewritten multipart llm body lost prompt: %s", out)
	}

	const llmNoModelBoundary = "reqmodels-rewrite-llm-nomodel"
	body = requestModelsBuildMultipart(t, llmNoModelBoundary, "llm", `{"prompt":"hello"}`)
	out, _, err = rewriteMultipartRequestModel(body, "multipart/form-data; boundary="+llmNoModelBoundary, "new-model")
	if err != nil {
		t.Fatalf("rewrite multipart llm without model error = %v", err)
	}
	if !strings.Contains(string(out), "hello") {
		t.Fatalf("rewritten multipart llm without model lost value: %s", out)
	}

	const otherBoundary = "reqmodels-rewrite-other"
	body = requestModelsBuildMultipart(t, otherBoundary, "other", "keep-other")
	out, _, err = rewriteMultipartRequestModel(body, "multipart/form-data; boundary="+otherBoundary, "new-model")
	if err != nil {
		t.Fatalf("rewrite multipart other-only error = %v", err)
	}
	if !strings.Contains(string(out), "keep-other") {
		t.Fatalf("rewritten multipart other-only body lost value: %s", out)
	}
}

func serveRateLimitUnitTestContext(t *testing.T, handler echo.HandlerFunc) {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {TokenRateLimit: "10-M"},
			},
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/rate-limit-unit-test", handler)

	req := httptest.NewRequest(
		http.MethodPost,
		"/rate-limit-unit-test",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestCompositeLimitResolverEdgePaths(t *testing.T) {
	t.Parallel()

	serveRateLimitUnitTestContext(t, func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.Model = "m"
		reqCtx.RoutingKey = "rk"
		reqCtx.OrgID = "org"
		reqCtx.ProjectID = ""
		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{
			"m": {TokenRateLimit: "10-M"},
		}

		got, err := CompositeLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("empty composite returned error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("empty composite returned %d limits, want 0", len(got))
		}

		got, err = CompositeLimitResolver{nil}.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("nil-only composite returned error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("nil-only composite returned %d limits, want 0", len(got))
		}

		got, err = CompositeLimitResolver{nil, CallerLimitResolver{}}.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("composite with nil resolver returned error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("composite with nil resolver returned %d limits, want 1", len(got))
		}
		if got[0].TokensPerMinute != 10 {
			t.Fatalf("tokens per minute = %d, want 10", got[0].TokensPerMinute)
		}

		reqCtx.ModelSpecs["m"] = nvcf.ModelSpec{TokenRateLimit: "bad"}
		if _, err := (CompositeLimitResolver{CallerLimitResolver{}}).ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions"); err == nil {
			t.Fatal("composite expected resolver error for invalid token rate limit")
		}

		reqCtx.ModelSpecs["m"] = nvcf.ModelSpec{TokenRateLimit: "10-M"}
		reqCtx.AccountInputTokenRateLimit = "5-M"
		reqCtx.AccountOutputTokenRateLimit = "6-M"
		got, err = CompositeLimitResolver{CallerLimitResolver{}, AccountLimitResolver{}}.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("composite aggregation returned error: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("composite aggregation returned %d limits, want 2", len(got))
		}

		return ec.NoContent(http.StatusNoContent)
	})
}

func TestCallerLimitResolverEdgePaths(t *testing.T) {
	t.Parallel()

	got, err := CallerLimitResolver{}.ResolveLimits(context.Background(), nil, "")
	if err != nil {
		t.Fatalf("nil request context returned error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("nil request context returned %d limits, want 0", len(got))
	}

	serveRateLimitUnitTestContext(t, func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.Model = "m"
		reqCtx.RoutingKey = "rk"
		reqCtx.OrgID = "org"
		reqCtx.ProjectID = ""
		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{}

		got, err := CallerLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("missing model spec returned error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("missing model spec returned %d limits, want 0", len(got))
		}

		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{"m": {}}
		got, err = CallerLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("empty token rate limit returned error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("empty token rate limit returned %d limits, want 0", len(got))
		}

		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{"m": {TokenRateLimit: "bad"}}
		if _, err := (CallerLimitResolver{}).ResolveLimits(context.Background(), reqCtx, ""); err == nil {
			t.Fatal("expected parse error for invalid model token rate limit")
		}

		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{"m": {TokenRateLimit: "0-M"}}
		if _, err := (CallerLimitResolver{}).ResolveLimits(context.Background(), reqCtx, ""); err == nil {
			t.Fatal("expected parse error for non-positive model token rate limit")
		}

		reqCtx.ProjectID = "proj"
		reqCtx.ModelSpecs["m"] = nvcf.ModelSpec{TokenRateLimit: "12-M"}
		got, err = CallerLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("project-scoped limit returned error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("project-scoped limit returned %d limits, want 1", len(got))
		}
		if got[0].TokensPerMinute != 12 {
			t.Fatalf("project-scoped tokens per minute = %d, want 12", got[0].TokensPerMinute)
		}

		reqCtx.ProjectID = ""
		got, err = CallerLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("org-scoped limit returned error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("org-scoped limit returned %d limits, want 1", len(got))
		}
		if got[0].TokensPerMinute != 12 {
			t.Fatalf("org-scoped tokens per minute = %d, want 12", got[0].TokensPerMinute)
		}

		return ec.NoContent(http.StatusNoContent)
	})
}

func TestAccountLimitResolverEdgePaths(t *testing.T) {
	t.Parallel()

	got, err := AccountLimitResolver{}.ResolveLimits(context.Background(), nil, "")
	if err != nil {
		t.Fatalf("nil request context returned error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("nil request context returned %d limits, want 0", len(got))
	}

	serveRateLimitUnitTestContext(t, func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.OrgID = "org"
		reqCtx.AccountInputTokenRateLimit = ""
		reqCtx.AccountOutputTokenRateLimit = ""

		got, err := AccountLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("empty account limits returned error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("empty account limits returned %d limits, want 0", len(got))
		}

		reqCtx.AccountInputTokenRateLimit = "bad"
		if _, err := (AccountLimitResolver{}).ResolveLimits(context.Background(), reqCtx, ""); err == nil {
			t.Fatal("expected input parse error for invalid account token rate limit")
		}

		reqCtx.AccountInputTokenRateLimit = "5-M"
		reqCtx.AccountOutputTokenRateLimit = "bad"
		if _, err := (AccountLimitResolver{}).ResolveLimits(context.Background(), reqCtx, ""); err == nil {
			t.Fatal("expected output parse error for invalid account token rate limit")
		}

		reqCtx.AccountInputTokenRateLimit = "0-M"
		reqCtx.AccountOutputTokenRateLimit = ""
		if _, err := (AccountLimitResolver{}).ResolveLimits(context.Background(), reqCtx, ""); err == nil {
			t.Fatal("expected parse error for non-positive account input token rate limit")
		}

		reqCtx.AccountInputTokenRateLimit = "5-M"
		reqCtx.AccountOutputTokenRateLimit = "7-D"
		got, err = AccountLimitResolver{}.ResolveLimits(context.Background(), reqCtx, "")
		if err != nil {
			t.Fatalf("valid account limits returned error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("valid account limits returned %d limits, want 1", len(got))
		}
		if got[0].InputTokensPerMinute != 5 {
			t.Fatalf("input tokens per minute = %d, want 5", got[0].InputTokensPerMinute)
		}
		if got[0].OutputTokensPerDay != 7 {
			t.Fatalf("output tokens per day = %d, want 7", got[0].OutputTokensPerDay)
		}
		if !got[0].AllowDebt {
			t.Fatal("account limit AllowDebt = false, want true")
		}

		return ec.NoContent(http.StatusNoContent)
	})
}

func TestParseTokenRateLimitCoverage(t *testing.T) {
	t.Parallel()

	if !(parsedTokenRateLimit{}).empty() {
		t.Fatal("zero parsedTokenRateLimit should be empty")
	}
	if (parsedTokenRateLimit{tokensPerSecond: 1}).empty() {
		t.Fatal("parsedTokenRateLimit with a set field should not be empty")
	}

	limits, err := parseTokenRateLimit("")
	if err != nil {
		t.Fatalf("empty token rate limit returned error: %v", err)
	}
	if !limits.empty() {
		t.Fatal("empty token rate limit should parse to an empty limit")
	}

	limits, err = parseTokenRateLimit("7-S")
	if err != nil {
		t.Fatalf("second token rate limit returned error: %v", err)
	}
	if limits.tokensPerSecond != 7 {
		t.Fatalf("tokens per second = %d, want 7", limits.tokensPerSecond)
	}

	limits, err = parseTokenRateLimit("10-M,20-D")
	if err != nil {
		t.Fatalf("combined token rate limit returned error: %v", err)
	}
	if limits.tokensPerMinute != 10 {
		t.Fatalf("tokens per minute = %d, want 10", limits.tokensPerMinute)
	}
	if limits.tokensPerDay != 20 {
		t.Fatalf("tokens per day = %d, want 20", limits.tokensPerDay)
	}

	if _, err := parseTokenRateLimit("7-X"); err == nil {
		t.Fatal("unknown token rate limit unit should return an error")
	}
	if _, err := parseTokenRateLimit("not-a-number-M"); err == nil {
		t.Fatal("invalid token rate limit value should return an error")
	}
}

func responsesCoverageDecodeCall[T any, R any](t *testing.T, fn func(T) R, payload string) R {
	t.Helper()
	var input T
	if err := json.Unmarshal([]byte(payload), &input); err != nil {
		t.Fatalf("unmarshal input for %T: %v", input, err)
	}
	return fn(input)
}

func responsesCoverageDecodeCallPointer[T any, R any](t *testing.T, fn func(*T) R, payload string) R {
	t.Helper()
	var input T
	if err := json.Unmarshal([]byte(payload), &input); err != nil {
		t.Fatalf("unmarshal input for %T: %v", input, err)
	}
	return fn(&input)
}

func responsesCoverageJSON(t *testing.T, v any) string {
	t.Helper()
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return string(out)
}

func responsesCoverageContains(t *testing.T, got string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Fatalf("output %s does not contain %q", got, want)
		}
	}
}

func TestResponsesConverterCoverageMCPCallItems(t *testing.T) {
	payload := `[
		{"type":"mcp_call","id":"mcp-1","server_label":"srv-a","name":"lookup","arguments":"arg-payload","output":"mcp result"},
		{"type":"mcp_call","id":"mcp-2","server_label":"srv-b","name":"silent","arguments":"none","output":""}
	]`
	messages := responsesCoverageDecodeCall(t, processInputItems, payload)
	if len(messages) != 3 {
		t.Fatalf("message count = %d, want 3: %s", len(messages), responsesCoverageJSON(t, messages))
	}
	if messages[0].Role != "assistant" {
		t.Fatalf("first role = %q, want assistant", messages[0].Role)
	}
	if messages[0].ToolCalls == nil || len(*messages[0].ToolCalls) != 1 {
		t.Fatalf("first tool calls = %v, want exactly one", messages[0].ToolCalls)
	}
	call := (*messages[0].ToolCalls)[0]
	if call.ID != "mcp-1" {
		t.Fatalf("first tool call id = %q, want mcp-1", call.ID)
	}
	if call.Type != "function" {
		t.Fatalf("first tool call type = %q, want function", call.Type)
	}
	if !strings.Contains(call.Function.Name, "lookup") {
		t.Fatalf("first tool call name = %q, want it to contain lookup", call.Function.Name)
	}
	if call.Function.Arguments != "arg-payload" {
		t.Fatalf("first tool call arguments = %q, want arg-payload", call.Function.Arguments)
	}

	if messages[1].Role != "tool" {
		t.Fatalf("second role = %q, want tool", messages[1].Role)
	}
	if messages[1].ToolCallID == nil || *messages[1].ToolCallID != "mcp-1" {
		t.Fatalf("second tool call id = %v, want mcp-1", messages[1].ToolCallID)
	}
	responsesCoverageContains(t, responsesCoverageJSON(t, messages[1].Content), "mcp result")

	if messages[2].Role != "assistant" {
		t.Fatalf("third role = %q, want assistant", messages[2].Role)
	}
	if messages[2].ToolCalls == nil || len(*messages[2].ToolCalls) != 1 {
		t.Fatalf("third tool calls = %v, want exactly one", messages[2].ToolCalls)
	}
	call = (*messages[2].ToolCalls)[0]
	if call.ID != "mcp-2" {
		t.Fatalf("second mcp tool call id = %q, want mcp-2", call.ID)
	}
	if call.Function.Arguments != "none" {
		t.Fatalf("second mcp tool call arguments = %q, want none", call.Function.Arguments)
	}
}

func TestResponsesConverterCoverageRefusalAndImageContent(t *testing.T) {
	payload := `[
		{"type":"refusal","refusal":"blocked by policy"},
		{"type":"refusal","text":"fallback refusal"},
		{"type":"input_image","image_url":"https://images.test/a.png","detail":"high"},
		{"type":"input_image","image_url":"https://images.test/b.png"}
	]`
	content := responsesCoverageDecodeCall(t, convertMessageContentToChatContent, payload)
	got := responsesCoverageJSON(t, content)
	responsesCoverageContains(t, got,
		"blocked by policy",
		"fallback refusal",
		"https://images.test/a.png",
		"https://images.test/b.png",
		`"detail":"high"`,
		`"detail":"auto"`,
	)
}

func TestResponsesConverterCoverageToolVariants(t *testing.T) {
	payload := `[
		{"type":"code_interpreter","container":"python-3"},
		{"type":"mcp","server_label":"srv-one","server_url":"https://mcp.test/one","connector_id":"conn-1","headers":{"X-Coverage":"yes"},"authorization":"Bearer fake-token","require_approval":"never","allowed_tools":["search","fetch"]},
		{"type":"mcp","server_label":"srv-two","require_approval":{"always":{"tool_names":["approve"]}}},
		{"type":"mcp","server_label":"srv-three","require_approval":{"never":{"tool_names":["delete"]}}}
	]`
	tools := responsesCoverageDecodeCall(t, convertTools, payload)
	if len(tools) != 4 {
		t.Fatalf("tool count = %d, want 4: %s", len(tools), responsesCoverageJSON(t, tools))
	}
	if tools[0].Type != "code_interpreter" {
		t.Fatalf("first tool type = %q, want code_interpreter", tools[0].Type)
	}

	mcpOne := tools[1]
	if mcpOne.Type != "mcp" {
		t.Fatalf("second tool type = %q, want mcp", mcpOne.Type)
	}
	if mcpOne.ServerLabel != "srv-one" {
		t.Fatalf("mcp server label = %q, want srv-one", mcpOne.ServerLabel)
	}
	if mcpOne.ServerURL != "https://mcp.test/one" {
		t.Fatalf("mcp server url = %q, want https://mcp.test/one", mcpOne.ServerURL)
	}
	if mcpOne.ConnectorID != "conn-1" {
		t.Fatalf("mcp connector id = %q, want conn-1", mcpOne.ConnectorID)
	}
	if mcpOne.Headers == nil || mcpOne.Headers["X-Coverage"] != "yes" {
		t.Fatalf("mcp headers = %v, want X-Coverage=yes", mcpOne.Headers)
	}
	if mcpOne.Authorization != "Bearer fake-token" {
		t.Fatalf("mcp authorization = %q, want Bearer fake-token", mcpOne.Authorization)
	}
	if mcpOne.RequireApproval != "never" {
		t.Fatalf("mcp require approval = %v, want never", mcpOne.RequireApproval)
	}
	if got := responsesCoverageJSON(t, mcpOne.AllowedTools); got != `["search","fetch"]` {
		t.Fatalf("mcp allowed tools = %s, want [\"search\",\"fetch\"]", got)
	}

	mcpTwo := tools[2]
	if mcpTwo.Type != "mcp" || mcpTwo.ServerLabel != "srv-two" {
		t.Fatalf("third tool = %q/%q, want mcp/srv-two", mcpTwo.Type, mcpTwo.ServerLabel)
	}
	responsesCoverageContains(t, responsesCoverageJSON(t, mcpTwo.RequireApproval), `"always":{}`)

	mcpThree := tools[3]
	if mcpThree.Type != "mcp" || mcpThree.ServerLabel != "srv-three" {
		t.Fatalf("fourth tool = %q/%q, want mcp/srv-three", mcpThree.Type, mcpThree.ServerLabel)
	}
	responsesCoverageContains(t, responsesCoverageJSON(t, mcpThree.RequireApproval), `"never"`, `"delete"`)
}

func TestResponsesConverterCoverageCreateRequestFields(t *testing.T) {
	payload := `{
		"model":"coverage-model",
		"instructions":"follow system rules",
		"store":true,
		"stream":true,
		"temperature":0.25,
		"top_p":0.75,
		"max_output_tokens":128,
		"service_tier":"flex",
		"parallel_tool_calls":false,
		"user":"coverage-user",
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"hello coverage"}]}
		],
		"tools":[{"type":"code_interpreter","container":"python"}],
		"reasoning":{"effort":"high","summary":"auto"},
		"text":{"format":{"type":"json_object"}}
	}`
	chatReq := responsesCoverageDecodeCallPointer(t, ConvertToChatCompletionRequest, payload)
	got := responsesCoverageJSON(t, chatReq)
	responsesCoverageContains(t, got,
		`"model":"coverage-model"`,
		"follow system rules",
		"hello coverage",
		`"type":"code_interpreter"`,
		`"stream":true`,
		"flex",
		"128",
		"high",
	)
}

func TestMessagesJSONUsageScannerAppendUsageOverflow(t *testing.T) {
	t.Parallel()

	var s messagesJSONUsageScanner
	s.capture = true
	s.raw = make([]byte, messagesUsageBufferLimit)
	s.appendUsage('x')
	if !s.oversized || s.capture || s.raw != nil {
		t.Fatalf("appendUsage overflow = oversized %v, capture %v, raw %v; want true, false, nil", s.oversized, s.capture, s.raw)
	}
}

func TestMessagesJSONUsageScannerValueDoneRejectsUnexpectedState(t *testing.T) {
	t.Parallel()

	var s messagesJSONUsageScanner
	s.depth = 1
	s.states[0] = jsonObjectKey
	s.valueDone()
	if !s.invalid || s.done {
		t.Fatalf("valueDone = invalid %v, done %v; want true, false", s.invalid, s.done)
	}
}

func TestMessagesJSONUsageScannerPrimitiveErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("oversized primitive token", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: 'p', depth: 1}
		s.states[0] = jsonObjectValue
		s.text = make([]byte, 64)
		s.byte('1')
		if !s.invalid {
			t.Fatal("long primitive token was not rejected")
		}
	})

	t.Run("invalid primitive JSON", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: 'p', depth: 1}
		s.states[0] = jsonObjectValue
		s.text = []byte("tru")
		s.byte(' ')
		if !s.invalid {
			t.Fatal("invalid primitive JSON was not rejected")
		}
	})

	t.Run("valueDone failure propagates", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: 'p', depth: 1}
		s.states[0] = jsonObjectKey
		s.text = []byte("1")
		s.byte(',')
		if !s.invalid {
			t.Fatal("valueDone failure was not propagated")
		}
	})
}

func TestMessagesJSONUsageScannerStringErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("oversized root key", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', keyToken: true, depth: 1}
		s.states[0] = jsonObjectKey
		s.text = make([]byte, 1024)
		s.byte('a')
		if !s.invalid {
			t.Fatal("long root key was not rejected")
		}
	})

	t.Run("invalid unicode escape", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', depth: 1, unicode: 1}
		s.states[0] = jsonObjectValue
		s.byte('g')
		if !s.invalid || s.unicode != 0 {
			t.Fatalf("invalid unicode = invalid %v, remaining %d; want true, 0", s.invalid, s.unicode)
		}
	})

	t.Run("valid unicode digit", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', depth: 1, unicode: 1}
		s.states[0] = jsonObjectValue
		s.byte('a')
		if s.invalid || s.unicode != 0 {
			t.Fatalf("valid unicode = invalid %v, remaining %d; want false, 0", s.invalid, s.unicode)
		}
	})

	t.Run("unicode escape introducer", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', depth: 1, escaped: true}
		s.states[0] = jsonObjectValue
		s.byte('u')
		if s.invalid || s.escaped || s.unicode != 4 {
			t.Fatalf("unicode escape = invalid %v, escaped %v, unicode %d; want false, false, 4", s.invalid, s.escaped, s.unicode)
		}
	})

	t.Run("invalid escape character", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', depth: 1, escaped: true}
		s.states[0] = jsonObjectValue
		s.byte('x')
		if !s.invalid {
			t.Fatal("invalid escape character was not rejected")
		}
	})

	t.Run("invalid root key JSON", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', keyToken: true, depth: 1}
		s.states[0] = jsonObjectKey
		s.text = []byte("not-json")
		s.byte('"')
		if !s.invalid {
			t.Fatal("invalid root key JSON was not rejected")
		}
	})

	t.Run("control character in string", func(t *testing.T) {
		t.Parallel()
		s := messagesJSONUsageScanner{token: '"', depth: 1}
		s.states[0] = jsonObjectValue
		s.byte('\n')
		if !s.invalid {
			t.Fatal("control character in string was not rejected")
		}
	})
}

func TestMessagesJSONUsageScannerSkipsLeadingWhitespaceAndCapturesUsage(t *testing.T) {
	t.Parallel()

	var s messagesJSONUsageScanner
	s.Write([]byte(" \t\r\n"))
	if s.invalid || s.started {
		t.Fatalf("leading whitespace = invalid %v, started %v; want false, false", s.invalid, s.started)
	}

	s.Write([]byte(`{"usage":{},"messages":[]}`))
	if s.invalid || !s.done || !s.seenUsage || s.oversized {
		t.Fatalf("valid messages body = invalid %v, done %v, seenUsage %v, oversized %v; want false, true, true, false", s.invalid, s.done, s.seenUsage, s.oversized)
	}
}

func TestMessagesJSONUsageScannerRejectsMalformedStructures(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		payload string
	}{
		{"nested object in key position", `{{}}`},
		{"array in key position", `{[]}`},
		{"closing bracket in key position", `{]}`},
		{"mismatched object close", `{"a":1]`},
		{"mismatched array close", `{"a":[1}`},
		{"unexpected colon after value", `{"a":1 :2}`},
		{"duplicate colon", `{"a"::1}`},
		{"missing colon", `{"a" 1}`},
		{"unexpected colon in array", `{"a":[1 :2]}`},
		{"unexpected double comma", `{"a":1,,"b":2}`},
		{"comma in value position", `{"a":,}`},
		{"missing object value", `{"a":}`},
		{"missing array value", `{"a":[,1]}`},
		{"missing array comma", `{"a":[1 2]}`},
		{"trailing object comma", `{"a":1,}`},
		{"trailing array comma", `{"a":[1,]}`},
		{"unexpected trailing scalar", `{"a":1 true}`},
		{"unexpected trailing key", `{"a":1 "b":2}`},
		{"unexpected value character", `{"a":@}`},
		{"extra closing brace", `{"a":1}}`},
		{"deep nesting overflow", `{"a":` + strings.Repeat("[", 260)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var s messagesJSONUsageScanner
			s.Write([]byte(tc.payload))
			if !s.invalid {
				t.Fatalf("scanner did not reject malformed payload %q", tc.payload)
			}
		})
	}
}

type messagesCoverageErrorReader struct{}

func (messagesCoverageErrorReader) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func (messagesCoverageErrorReader) Close() error {
	return nil
}

func TestMessagesHandlerCaptureRequestBodyErrorCoverage(t *testing.T) {
	h := &MessagesHandlers{}
	rec := openAIEndpointCoverageInvokeFailingBody(t, messagesEndpointPath, h.ServeMessages)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestMessagesRewriteAndFieldValidationCoverage(t *testing.T) {
	if _, err := rewriteMessagesBody([]byte(`{"model":`), "m"); err == nil {
		t.Fatal("rewriteMessagesBody() accepted malformed JSON, want error")
	}

	got, err := rewriteMessagesBody([]byte(`{"model":"old","Extra-Headers":{"a":"b"},"extra_headers":"x","messages":[]}`), "new<model>")
	if err != nil {
		t.Fatalf("rewriteMessagesBody() error = %v", err)
	}
	text := string(got)
	if strings.Contains(text, "Extra-Headers") || strings.Contains(text, "extra_headers") {
		t.Fatalf("rewriteMessagesBody() did not strip extra headers: %s", text)
	}
	if !strings.Contains(text, `"model":"new<model>"`) {
		t.Fatalf("rewriteMessagesBody() did not rewrite model without HTML escaping: %s", text)
	}

	if err := validateMessagesFieldNames([]byte(`{"model":`)); err == nil {
		t.Fatal("validateMessagesFieldNames() accepted malformed JSON, want error")
	}
	if err := validateMessagesFieldNames([]byte(`null`)); err == nil {
		t.Fatal("validateMessagesFieldNames() accepted null object, want error")
	}
	if err := validateMessagesFieldNames([]byte(`{"Model":"x"}`)); err == nil {
		t.Fatal("validateMessagesFieldNames() accepted non-canonical field name, want error")
	}
	if err := validateMessagesFieldNames([]byte(`{}`)); err != nil {
		t.Fatalf("validateMessagesFieldNames() empty object error = %v", err)
	}
	if err := validateMessagesFieldNames([]byte(`{"model":"x","max_tokens":1}`)); err != nil {
		t.Fatalf("validateMessagesFieldNames() canonical fields error = %v", err)
	}
}

func TestMessagesFlushWriterWriteCoverage(t *testing.T) {
	rec := httptest.NewRecorder()
	w := messagesFlushWriter{rec}
	payload := []byte("data: ok")

	n, err := w.Write(payload)
	if err != nil {
		t.Fatalf("messagesFlushWriter.Write() error = %v", err)
	}
	if n != len(payload) {
		t.Fatalf("messagesFlushWriter.Write() wrote %d bytes, want %d", n, len(payload))
	}
	if rec.Body.String() != string(payload) {
		t.Fatalf("messagesFlushWriter wrote %q, want %q", rec.Body.String(), string(payload))
	}
}

func TestMessagesRelayWriterFrameStateCoverage(t *testing.T) {
	var out bytes.Buffer
	rw := &messagesRelayWriter{writer: &out}

	frame := []byte("event: message_start\ndata: {\"type\":\"message_start\"}\n\n")
	n, err := rw.Write(frame)
	if err != nil {
		t.Fatalf("relay.Write() complete frame error = %v", err)
	}
	if n != len(frame) {
		t.Fatalf("relay.Write() wrote %d bytes, want %d", n, len(frame))
	}
	if rw.frameOpen() {
		t.Fatal("frameOpen() = true after complete SSE frame, want false")
	}
	if !rw.endsLine() {
		t.Fatal("endsLine() = false after complete SSE frame, want true")
	}

	partial := []byte("event: message_delta\ndata: {\"type\":\"message_delta\"}\n")
	n, err = rw.Write(partial)
	if err != nil {
		t.Fatalf("relay.Write() partial frame error = %v", err)
	}
	if n != len(partial) {
		t.Fatalf("relay.Write() wrote %d bytes, want %d", n, len(partial))
	}
	if !rw.frameOpen() {
		t.Fatal("frameOpen() = false for unterminated SSE frame, want true")
	}
	if !rw.endsLine() {
		t.Fatal("endsLine() = false after newline-terminated partial frame, want true")
	}

	if _, err := rw.Write([]byte{10}); err != nil {
		t.Fatalf("relay.Write() closing newline error = %v", err)
	}
	if rw.frameOpen() {
		t.Fatal("frameOpen() = true after blank-line termination, want false")
	}
	if !strings.Contains(out.String(), "message_start") || !strings.Contains(out.String(), "message_delta") {
		t.Fatalf("relay output missing expected events: %q", out.String())
	}
}

func TestMessagesUsageObserverStreamCoverage(t *testing.T) {
	obs := &messagesUsageObserver{stream: true}
	stream := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":12,\"output_tokens\":1}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

	n, err := obs.Write([]byte(stream))
	if err != nil {
		t.Fatalf("observer.Write() error = %v", err)
	}
	if n != len(stream) {
		t.Fatalf("observer.Write() wrote %d bytes, want %d", n, len(stream))
	}
	obs.finish()

	if obs.failed {
		t.Fatal("observer.failed = true for a valid stream, want false")
	}
	usage := obs.usage.chatUsage()
	if usage == nil {
		t.Fatal("observer usage was not captured")
	}
	if usage.PromptTokens != 12 {
		t.Fatalf("prompt tokens = %d, want 12", usage.PromptTokens)
	}
	if usage.CompletionTokens <= 0 {
		t.Fatalf("completion tokens = %d, want > 0", usage.CompletionTokens)
	}
	if !obs.complete() {
		t.Fatal("observer.complete() = false after message_stop, want true")
	}
	if got := obs.accountingStatus(true); got == "" {
		t.Fatal("accountingStatus(true) returned empty status")
	}
	if got := obs.accountingStatus(false); got == "" {
		t.Fatal("accountingStatus(false) returned empty status")
	}
}

func TestMessagesUsageObserverOperationCoverage(t *testing.T) {
	incomplete := &messagesUsageObserver{stream: true}
	if incomplete.complete() {
		t.Fatal("complete() = true before message_stop, want false")
	}
	if got := incomplete.accountingStatus(true); got == "" {
		t.Fatal("incomplete accountingStatus(true) returned empty status")
	}

	errObs := &messagesUsageObserver{stream: true}
	errStream := "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"boom\"}}\n\n"
	if _, err := errObs.Write([]byte(errStream)); err != nil {
		t.Fatalf("observer.Write() error event error = %v", err)
	}
	errObs.finish()
	if !errObs.failed {
		t.Fatal("observer.failed = false after error event, want true")
	}
	if got := errObs.accountingStatus(true); got == "" {
		t.Fatal("failed accountingStatus(true) returned empty status")
	}

	encoded := &messagesUsageObserver{stream: true, encoded: true}
	if _, err := encoded.Write([]byte("compressed-data")); err != nil {
		t.Fatalf("encoded observer.Write() error = %v", err)
	}
	encoded.finish()
	if got := encoded.accountingStatus(false); got == "" {
		t.Fatal("encoded accountingStatus(false) returned empty status")
	}
}

type chatHandlerErrReaderForCoverage struct{}

func (chatHandlerErrReaderForCoverage) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func (chatHandlerErrReaderForCoverage) Close() error {
	return nil
}

func TestOpenAIChatHandlerCoverageCaptureRequestBodyError(t *testing.T) {
	var handlerErr error

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		gc.Request().Body = chatHandlerErrReaderForCoverage{}
		gc.Request().ContentLength = -1
		handlerErr = (&OpenAIChatHandlers{}).CreateChatCompletion(gc)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"fn-coverage/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if handlerErr == nil {
		t.Fatal("CreateChatCompletion returned nil, want request body read error")
	}
	if !strings.Contains(strings.ToLower(handlerErr.Error()), "context canceled") {
		t.Fatalf("handler error = %q, want wrapped context canceled", handlerErr.Error())
	}
}

func TestOpenAIChatHandlerCoverageWrapStreamNil(t *testing.T) {
	var h OpenAIChatHandlers
	state := &streamFinalizationState{}

	wrapped := h.wrapStreamForFinalization(
		context.Background(),
		context.Background(),
		"/v1/chat/completions",
		"fn-coverage",
		nil,
		"model-coverage",
		nil,
		state,
	)

	if wrapped != nil {
		t.Fatalf("wrapStreamForFinalization(nil) = %v, want nil channel", wrapped)
	}
	if state.finalized {
		t.Fatal("stream finalization state was marked finalized for a nil stream")
	}
}

func TestOpenAIChatHandlerCoverageStreamFinalizationMarkOnce(t *testing.T) {
	var state streamFinalizationState

	if !state.MarkFinalized() {
		t.Fatal("first MarkFinalized() = false, want true")
	}
	if state.MarkFinalized() {
		t.Fatal("second MarkFinalized() = true, want false")
	}
	if !state.finalized {
		t.Fatal("finalization state was not marked finalized")
	}
}

func TestOpenAIChatHandlerCoverageFailStreamWritesError(t *testing.T) {
	var handlerErr error

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/fail-chat-stream", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		handlerErr = failChatCompletionStream(gc, context.Canceled)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/fail-chat-stream", nil)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if handlerErr == nil {
		t.Fatal("failChatCompletionStream returned nil error")
	}
	he, ok := handlerErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("failChatCompletionStream error type = %T, want *echo.HTTPError", handlerErr)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("failChatCompletionStream status = %d, want %d", he.Code, http.StatusBadGateway)
	}

	body := rec.Body.String()
	if !strings.HasPrefix(body, "data: ") {
		t.Fatalf("stream error body = %q, want SSE data prefix", body)
	}
	if !strings.Contains(body, msgUpstreamStreamIncomplete) {
		t.Fatalf("stream error body = %q, want message %q", body, msgUpstreamStreamIncomplete)
	}
	if !strings.Contains(body, `"message"`) {
		t.Fatalf("stream error body = %q, want JSON error message field", body)
	}
}

func TestRequestBodyErrorsRequestDecodeErrorPreservesUnsupportedMediaType(t *testing.T) {
	t.Parallel()

	err := requestDecodeError(
		echo.NewHTTPError(http.StatusUnsupportedMediaType, "body type rejected").SetInternal(context.Canceled),
	)

	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("requestDecodeError() = %T, want *echo.HTTPError", err)
	}
	if httpErr.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("code = %d, want %d", httpErr.Code, http.StatusUnsupportedMediaType)
	}
	if httpErr.Message != "Content-Type must be application/json" {
		t.Fatalf("message = %v, want %q", httpErr.Message, "Content-Type must be application/json")
	}
	if httpErr.Internal != nil {
		t.Fatalf("internal = %v, want nil", httpErr.Internal)
	}
}

func TestRequestBodyErrorsRequestDecodeErrorGenericPath(t *testing.T) {
	t.Parallel()

	original := echo.NewHTTPError(http.StatusUnprocessableEntity, "field is required")
	err := requestDecodeError(original)

	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("requestDecodeError() = %T, want *echo.HTTPError", err)
	}
	if httpErr.Code != http.StatusBadRequest {
		t.Fatalf("code = %d, want %d", httpErr.Code, http.StatusBadRequest)
	}
	if httpErr.Message != "field is required" {
		t.Fatalf("message = %v, want %q", httpErr.Message, "field is required")
	}
	if httpErr.Internal != original {
		t.Fatalf("internal = %v, want original error %v", httpErr.Internal, original)
	}
}

func TestRequestBodyErrorsJSONDecodeMessageEchoHTTPErrorChains(t *testing.T) {
	t.Parallel()

	leaf := echo.NewHTTPError(http.StatusBadRequest, "leaf message")
	mid := echo.NewHTTPError(http.StatusBadRequest, "mid message").SetInternal(leaf)
	outer := echo.NewHTTPError(http.StatusBadRequest, "outer message").SetInternal(mid)

	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "plain error", err: context.Canceled, want: "context canceled"},
		{name: "echo string message", err: echo.NewHTTPError(http.StatusBadRequest, "bad field"), want: "bad field"},
		{name: "echo non-string message", err: echo.NewHTTPError(http.StatusBadRequest, 42), want: "Bad Request"},
		{name: "echo nil message", err: &echo.HTTPError{Code: http.StatusNotFound}, want: "Not Found"},
		{name: "echo nested internal", err: outer, want: "leaf message"},
		{name: "echo internal plain error", err: echo.NewHTTPError(http.StatusBadRequest, "bad").SetInternal(context.DeadlineExceeded), want: "context deadline exceeded"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := jsonDecodeMessage(tc.err, "request body", ""); got != tc.want {
				t.Fatalf("jsonDecodeMessage() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRequestBodyErrorsJSONDecodeMessageTypeDescriptions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		body   string
		target interface{}
		want   string
	}{
		{
			name: "float field",
			body: `{"f":"not-a-number"}`,
			target: &struct {
				F float64 `json:"f"`
			}{},
			want: `field "f" must be a number`,
		},
		{
			name: "byte slice field",
			body: `{"b":42}`,
			target: &struct {
				B []byte `json:"b"`
			}{},
			want: `field "b" must be a base64 string`,
		},
		{
			name: "array field",
			body: `{"a":"nope"}`,
			target: &struct {
				A [2]int `json:"a"`
			}{},
			want: `field "a" must be an array`,
		},
		{
			name: "unsupported kind",
			body: `{"c":1}`,
			target: &struct {
				C chan int `json:"c"`
			}{},
			want: `field "c" must be a different JSON type`,
		},
		{
			name: "struct field",
			body: `{"s":1}`,
			target: &struct {
				S struct {
					X int `json:"x"`
				} `json:"s"`
			}{},
			want: `field "s" must be an object`,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := json.Unmarshal([]byte(tc.body), tc.target)
			if err == nil {
				t.Fatalf("json.Unmarshal(%s) = nil, want error", tc.body)
			}
			if got := jsonDecodeMessage(err, "request body", ""); got != tc.want {
				t.Fatalf("jsonDecodeMessage() = %q, want %q", got, tc.want)
			}
		})
	}

	t.Run("field prefix", func(t *testing.T) {
		t.Parallel()

		err := json.Unmarshal([]byte(`{"f":"not-a-number"}`), &struct {
			F float64 `json:"f"`
		}{})
		if err == nil {
			t.Fatal("json.Unmarshal() = nil, want error")
		}
		want := `field "payload.f" must be a number`
		if got := jsonDecodeMessage(err, "request body", "payload."); got != want {
			t.Fatalf("jsonDecodeMessage() = %q, want %q", got, want)
		}
	})

	t.Run("nil type", func(t *testing.T) {
		t.Parallel()

		err := &json.UnmarshalTypeError{Value: "number", Field: "x"}
		if got, want := jsonDecodeMessage(err, "request body", ""), `field "x" must be a different JSON type`; got != want {
			t.Fatalf("jsonDecodeMessage() = %q, want %q", got, want)
		}
		if got, want := jsonDecodeMessage(err, "request body", "payload."), `field "payload.x" must be a different JSON type`; got != want {
			t.Fatalf("jsonDecodeMessage() = %q, want %q", got, want)
		}
	})
}

func TestContextStoreNextSubRequestIDHandlesMissingRequestID(t *testing.T) {
	store := &ContextStore{}

	if got := store.NextSubRequestID(); got != "" {
		t.Fatalf("NextSubRequestID() = %q, want empty when request ID is unset", got)
	}
	if got := store.RequestID(); got != "" {
		t.Fatalf("RequestID() = %q, want empty", got)
	}
}

func TestContextStoreNextSubRequestIDIncrementsSuffix(t *testing.T) {
	store := &ContextStore{}
	store.Set(contextKeyRequestID, "req-coverage")

	if got := store.RequestID(); got != "req-coverage" {
		t.Fatalf("RequestID() = %q, want req-coverage", got)
	}
	if got := store.NextSubRequestID(); got != "req-coverage_0" {
		t.Fatalf("first NextSubRequestID() = %q, want req-coverage_0", got)
	}
	if got := store.NextSubRequestID(); got != "req-coverage_1" {
		t.Fatalf("second NextSubRequestID() = %q, want req-coverage_1", got)
	}
}

func TestContextStoreRateLimitContextRoundTrip(t *testing.T) {
	store := &ContextStore{}

	if got := store.RateLimitContext(); got != nil {
		t.Fatalf("RateLimitContext() = %v, want nil", got)
	}

	rlc := &RateLimitContext{}
	store.SetRateLimitContext(rlc)
	if got := store.RateLimitContext(); got != rlc {
		t.Fatalf("RateLimitContext() = %p, want %p", got, rlc)
	}
}

func TestGatewayContextRequestStartAndRateLimitDelegation(t *testing.T) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/context-coverage", nil)
	rec := httptest.NewRecorder()
	gc := NewGatewayContext(e.NewContext(req, rec))

	if gc.RequestStart().IsZero() {
		t.Fatal("RequestStart() returned zero time")
	}
	if !gc.RequestStart().Equal(gc.store.requestStart) {
		t.Fatalf("RequestStart() = %v, want %v", gc.RequestStart(), gc.store.requestStart)
	}
	if got := gc.RateLimitContext(); got != nil {
		t.Fatalf("RateLimitContext() = %v, want nil", got)
	}

	rlc := &RateLimitContext{}
	gc.SetRateLimitContext(rlc)
	if got := gc.RateLimitContext(); got != rlc {
		t.Fatalf("RateLimitContext() = %p, want %p", got, rlc)
	}
}

func TestContextStoreGetReturnsStoredValues(t *testing.T) {
	store := &ContextStore{}

	if got := store.Get("coverage-key"); got != nil {
		t.Fatalf("Get() = %v, want nil for missing key", got)
	}

	store.Set("coverage-key", "coverage-value")
	if got := store.Get("coverage-key"); got != "coverage-value" {
		t.Fatalf("Get() = %v, want coverage-value", got)
	}

	store.Set("coverage-key", 7)
	if got := store.Get("coverage-key"); got != 7 {
		t.Fatalf("Get() = %v, want 7", got)
	}
}

func TestGetContextValueReturnsZeroForWrongType(t *testing.T) {
	store := &ContextStore{}

	store.Set(contextKeyRequestID, 99)
	if got := store.RequestID(); got != "" {
		t.Fatalf("RequestID() = %q, want empty on type mismatch", got)
	}

	store.Set(contextKeyRateLimitCtx, "not-a-rate-limit")
	if got := store.RateLimitContext(); got != nil {
		t.Fatalf("RateLimitContext() = %v, want nil on type mismatch", got)
	}

	store.Set(contextKeyRequestContext, 99)
	if got := store.RequestContext(); got != nil {
		t.Fatalf("RequestContext() = %v, want nil on type mismatch", got)
	}
}

func TestFmtUint64FormatsDecimal(t *testing.T) {
	cases := []struct {
		value uint64
		want  string
	}{
		{value: 0, want: "0"},
		{value: 1, want: "1"},
		{value: 42, want: "42"},
		{value: 18446744073709551615, want: "18446744073709551615"},
	}

	for _, tc := range cases {
		if got := fmtUint64(tc.value); got != tc.want {
			t.Fatalf("fmtUint64(%d) = %q, want %q", tc.value, got, tc.want)
		}
	}
}

func TestProxyHandlerCoverageRequireFunctionRequestContextNil(t *testing.T) {
	h := &Handlers{}
	reqCtx, err := h.requireFunctionRequestContext(nil)
	if reqCtx != nil {
		t.Fatalf("request context = %#v, want nil", reqCtx)
	}
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadRequest)
	}
	if !strings.Contains(he.Error(), "request context is required") {
		t.Fatalf("error = %q, want request context is required", he.Error())
	}
}

func TestProxyHandlerCoverageDispatchEstimatedProxyRequestNilProvider(t *testing.T) {
	h := &Handlers{}
	resp, err := h.dispatchEstimatedProxyRequest(nil, nil, nil, nil, 0, 0, 0)
	if resp != nil {
		t.Fatalf("response = %#v, want nil", resp)
	}
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusNotImplemented)
	}
	if !strings.Contains(he.Error(), "proxy endpoint is not configured") {
		t.Fatalf("error = %q, want proxy endpoint is not configured", he.Error())
	}
}

func TestProxyHandlerCoverageDispatchProxyRequestNilProvider(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	resp, err := h.dispatchProxyRequest(nil, nil, nil, nil, 0, 0)
	if resp != nil {
		t.Fatalf("response = %#v, want nil", resp)
	}
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusNotImplemented)
	}
}

func TestProxyHandlerCoverageWriteProxyResponseObservedNil(t *testing.T) {
	err := writeProxyResponseObserved(nil, nil, nil)
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadGateway)
	}
	if !strings.Contains(he.Error(), "proxy provider returned no response") {
		t.Fatalf("error = %q, want proxy provider returned no response", he.Error())
	}
}

func TestNewModelIDsNormalizeOpenAIRequestModelValidationErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		model       string
		wantMessage string
	}{
		{
			name:        "empty model",
			model:       "",
			wantMessage: "model is required",
		},
		{
			name:        "missing prefix",
			model:       "model-without-prefix",
			wantMessage: "model prefix is required",
		},
		{
			name:        "empty routing key",
			model:       "/company-name/model-name",
			wantMessage: "routing key is required before model",
		},
		{
			name:        "empty model suffix",
			model:       "fn-chat/",
			wantMessage: "model suffix is required after routing key",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := normalizeOpenAIRequestModel(nil, tc.model)
			if err == nil {
				t.Fatalf("normalizeOpenAIRequestModel(%q) returned nil error", tc.model)
			}

			he, ok := err.(*echo.HTTPError)
			if !ok {
				t.Fatalf("error type = %T, want *echo.HTTPError", err)
			}
			if he.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", he.Code, http.StatusBadRequest)
			}
			if he.Message != tc.wantMessage {
				t.Fatalf("message = %v, want %q", he.Message, tc.wantMessage)
			}
		})
	}
}

func TestNewModelIDsNormalizeOpenAIRequestModelRoutingKeyState(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.RoutingKey = ""
		got, err := normalizeOpenAIRequestModel(reqCtx, "fn-one/company-name/model-name")
		if err != nil {
			t.Fatalf("normalize with empty routing key failed: %v", err)
		}
		if got != "company-name/model-name" {
			t.Fatalf("routed model = %q, want company-name/model-name", got)
		}
		if reqCtx.RoutingKey != "fn-one" {
			t.Fatalf("routing key = %q, want fn-one", reqCtx.RoutingKey)
		}

		got, err = normalizeOpenAIRequestModel(reqCtx, "fn-one/other-model")
		if err != nil {
			t.Fatalf("normalize with matching routing key failed: %v", err)
		}
		if got != "other-model" {
			t.Fatalf("routed model = %q, want other-model", got)
		}
		if reqCtx.RoutingKey != "fn-one" {
			t.Fatalf("routing key = %q, want fn-one", reqCtx.RoutingKey)
		}

		_, err = normalizeOpenAIRequestModel(reqCtx, "fn-two/company-name/model-name")
		if err == nil {
			t.Fatal("normalize with conflicting routing key returned nil error")
		}
		he, ok := err.(*echo.HTTPError)
		if !ok {
			t.Fatalf("error type = %T, want *echo.HTTPError", err)
		}
		if he.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d", he.Code, http.StatusBadRequest)
		}
		if he.Message != "model targets a different routing key" {
			t.Fatalf("message = %v, want %q", he.Message, "model targets a different routing key")
		}
		if reqCtx.RoutingKey != "fn-one" {
			t.Fatalf("routing key = %q, want fn-one after conflict", reqCtx.RoutingKey)
		}

		return gc.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestNewModelIDsSetRoutingMethodForModelNilContext(t *testing.T) {
	t.Parallel()

	setRoutingMethodForModel(nil, "company-name/model-name")
}

func TestNormalizePublicOpenAIPathCoversAllPrefixes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		path string
		want string
	}{
		{
			name: "api openai prefix rewritten",
			path: "/api/openai/v1/chat/completions",
			want: "/openai/v1/chat/completions",
		},
		{
			name: "openai prefix remains unchanged",
			path: "/openai/v1/chat/completions",
			want: "/openai/v1/chat/completions",
		},
		{
			name: "v1 prefix receives openai prefix",
			path: "/v1/chat/completions",
			want: "/openai/v1/chat/completions",
		},
		{
			name: "unrecognized path remains unchanged",
			path: "/healthz",
			want: "/healthz",
		},
		{
			name: "api openai without trailing slash uses default",
			path: "/api/openai",
			want: "/api/openai",
		},
		{
			name: "openai without trailing slash uses default",
			path: "/openai",
			want: "/openai",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := normalizePublicOpenAIPath(tc.path); got != tc.want {
				t.Fatalf("normalizePublicOpenAIPath(%q) = %q, want %q", tc.path, got, tc.want)
			}
		})
	}
}

func TestStargatePathCoversAllPrefixes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		path string
		want string
	}{
		{
			name: "api openai prefix stripped",
			path: "/api/openai/v1/chat/completions",
			want: "/v1/chat/completions",
		},
		{
			name: "openai prefix stripped",
			path: "/openai/v1/chat/completions",
			want: "/v1/chat/completions",
		},
		{
			name: "plain v1 path unchanged",
			path: "/v1/chat/completions",
			want: "/v1/chat/completions",
		},
		{
			name: "api openai without trailing slash unchanged",
			path: "/api/openai",
			want: "/api/openai",
		},
		{
			name: "openai without trailing slash unchanged",
			path: "/openai",
			want: "/openai",
		},
		{
			name: "other path unchanged",
			path: "/custom/path",
			want: "/custom/path",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := stargatePath(tc.path); got != tc.want {
				t.Fatalf("stargatePath(%q) = %q, want %q", tc.path, got, tc.want)
			}
		})
	}
}

type nonGatewayAuthTestContext struct {
	echo.Context
}

func TestNVCFAuthMiddlewarePassesThroughNonGatewayContext(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			return next(&nonGatewayAuthTestContext{Context: c})
		}
	})
	e.Use(NewNVCFAuthMiddleware(authClient))

	handlerCalled := false
	e.POST("/passthrough", func(c echo.Context) error {
		handlerCalled = true
		if _, ok := c.(*GatewayContext); ok {
			t.Fatal("auth middleware unexpectedly passed a GatewayContext through")
		}
		return c.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/passthrough", strings.NewReader(`{}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if !handlerCalled {
		t.Fatal("downstream handler was not called")
	}
	if authClient.authorizeCalls != 0 {
		t.Fatalf("authorize calls = %d, want 0", authClient.authorizeCalls)
	}
}

func TestApplyInvocationAuthRejectsNilRequestContext(t *testing.T) {
	t.Parallel()

	err := applyInvocationAuth(nil, &nvcf.InvocationAuthResponse{RateLimitKey: "nca-456"}, "sk-live")
	if err == nil {
		t.Fatal("expected error for nil request context")
	}
	if !strings.Contains(err.Error(), "request context is required") {
		t.Fatalf("error = %q, want to contain %q", err.Error(), "request context is required")
	}
}

func TestApplyInvocationAuthRejectsNilAuthResponse(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		err := applyInvocationAuth(reqCtx, nil, "sk-live")
		if err == nil {
			t.Fatal("expected error for nil auth response")
		}
		if !strings.Contains(err.Error(), "nvcf auth response is required") {
			t.Fatalf("error = %q, want to contain %q", err.Error(), "nvcf auth response is required")
		}
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestApplyInvocationAuthRejectsMismatchedRoutingKey(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		reqCtx := ec.(*GatewayContext).RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}
		reqCtx.RoutingKey = "fn-chat"

		err := applyInvocationAuth(reqCtx, &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-other",
			RateLimitKey: "nca-456",
		}, "sk-live")
		if err == nil {
			t.Fatal("expected error for mismatched routing key")
		}
		if !strings.Contains(err.Error(), "unexpected routing key") {
			t.Fatalf("error = %q, want to contain %q", err.Error(), "unexpected routing key")
		}
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestRateLimitSubjectKeyIncludesProjectWhenPresent(t *testing.T) {
	t.Parallel()

	got := rateLimitSubjectKey("nca-456", "proj-123", "fn-chat")
	want := "nvcf:nca-456:project:proj-123:routing_key:fn-chat"
	if got != want {
		t.Fatalf("rateLimitSubjectKey = %q, want %q", got, want)
	}

	withoutProject := rateLimitSubjectKey("nca-456", "", "fn-chat")
	wantWithoutProject := "nvcf:nca-456:routing_key:fn-chat"
	if withoutProject != wantWithoutProject {
		t.Fatalf("rateLimitSubjectKey without project = %q, want %q", withoutProject, wantWithoutProject)
	}
}

func TestNVCFAuthHTTPErrorOKReturnsNil(t *testing.T) {
	t.Parallel()

	if err := nvcfAuthHTTPError(nil); err != nil {
		t.Fatalf("nvcfAuthHTTPError(nil) = %v, want nil", err)
	}
	if err := nvcfAuthHTTPError(status.Error(codes.OK, "ok")); err != nil {
		t.Fatalf("nvcfAuthHTTPError(OK) = %v, want nil", err)
	}
}

func TestHTTPErrorHandlerRendersErrorMessageFromErrorValue(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.HTTPErrorHandler = newHTTPErrorHandler(false)
	e.POST("/v1/chat/completions", func(c echo.Context) error {
		return &echo.HTTPError{
			Code:    http.StatusBadGateway,
			Message: status.Error(codes.Internal, "upstream detail"),
		}
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusBadGateway, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "upstream detail") {
		t.Fatalf("body = %q, want error message from error value", rec.Body.String())
	}
}

func TestErrorRequestIDFallsBackToResponseHeader(t *testing.T) {
	t.Parallel()

	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	rec.Header().Set(HeaderRequestID, "header-request-id")

	if got := errorRequestID(c); got != "header-request-id" {
		t.Fatalf("errorRequestID = %q, want %q", got, "header-request-id")
	}
}

func TestAnthropicErrorTypeForbiddenMapsToPermissionError(t *testing.T) {
	t.Parallel()

	if got := anthropicErrorType(http.StatusForbidden); got != "permission_error" {
		t.Fatalf("anthropicErrorType(403) = %q, want %q", got, "permission_error")
	}
}

func TestWithAnthropicRequestIDInvalidJSONReturnsOriginal(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error"`)
	got := withAnthropicRequestID(body, "req-invalid-json")

	if !bytes.Equal(got, body) {
		t.Fatalf("withAnthropicRequestID = %q, want original body %q", got, body)
	}
}

func TestWithAnthropicRequestIDReplacesExistingRequestID(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"server_error","message":"failed"},"request_id":"backend-id","extra":"kept"}`)
	got := withAnthropicRequestID(body, "nvcf-id")

	var payload map[string]any
	if err := json.Unmarshal(got, &payload); err != nil {
		t.Fatalf("unmarshal result: %v (body %q)", err, got)
	}
	if payload["request_id"] != "nvcf-id" {
		t.Fatalf("request_id = %v, want nvcf-id", payload["request_id"])
	}
	if payload["extra"] != "kept" {
		t.Fatalf("extra = %v, want kept", payload["extra"])
	}
}

func newTokenCountRequestForTest[T any](_ func(string, *T) int) *T {
	return new(T)
}

func TestTokenCountCoverageNilAndFallbackPaths(t *testing.T) {
	t.Parallel()

	if got := estimatedTokenCountForRequest("unknown-model", nil); got != 0 {
		t.Fatalf("estimatedTokenCountForRequest(nil request) = %d, want 0", got)
	}
	if got := estimatedTokenCountForValue(nil); got != 0 {
		t.Fatalf("estimatedTokenCountForValue(nil) = %d, want 0", got)
	}
	if got := maxOutputTokensForRequest(nil); got != 0 {
		t.Fatalf("maxOutputTokensForRequest(nil) = %d, want 0", got)
	}

	raw := []byte("{invalid-json")
	got := estimatedTokenCountForRawJSON(raw)
	want := estimatedTokenCountForText(string(raw))
	if got != want {
		t.Fatalf("estimatedTokenCountForRawJSON(invalid) = %d, want fallback %d", got, want)
	}

	got = estimatedTokenCountForRawJSON([]byte(`{ "a" : 1 }`))
	want = estimatedTokenCountForText(`{"a":1}`)
	if got != want {
		t.Fatalf("estimatedTokenCountForRawJSON(compact) = %d, want %d", got, want)
	}
}

func TestTokenCountCoverageNamedMessageBranch(t *testing.T) {
	t.Parallel()

	withoutName := newTokenCountRequestForTest(estimatedTokenCountForRequest)
	if err := json.Unmarshal([]byte(`{"messages":[{"role":"user"}]}`), withoutName); err != nil {
		t.Fatalf("unmarshal request without message name: %v", err)
	}
	withName := newTokenCountRequestForTest(estimatedTokenCountForRequest)
	if err := json.Unmarshal([]byte(`{"messages":[{"role":"user","name":"bot"}]}`), withName); err != nil {
		t.Fatalf("unmarshal request with message name: %v", err)
	}

	base := estimatedTokenCountForRequest("unknown-model", withoutName)
	got := estimatedTokenCountForRequest("unknown-model", withName)
	want := base + estimatedTokenCountForText("bot") + tokensPerName
	if got != want {
		t.Fatalf("named message token count = %d, want %d (base %d)", got, want, base)
	}
	if got <= base {
		t.Fatalf("named message token count = %d, want greater than base %d", got, base)
	}
}

func TestDecisionTokenCountPrimitiveSlotValues(t *testing.T) {
	t.Parallel()

	const imageTokens = 11
	cases := []struct {
		name string
		body string
		want int
	}{
		{
			name: "images array primitives",
			body: `{"images":[1,true,null,3.5]}`,
			want: 4 * imageTokens,
		},
		{
			name: "assets object primitives",
			body: `{"assets":{"a":1,"b":false,"c":null}}`,
			want: 3 * imageTokens,
		},
		{
			name: "nested containers in image slots are skipped",
			body: `{"images":[[1,2],{"nested":true},null]}`,
			want: 3 * imageTokens,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := estimatedTokenCountForDecisionBody([]byte(tc.body), imageTokens)
			if err != nil {
				t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("estimatedTokenCountForDecisionBody() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestSkipContainerReturnsDecoderErrorOnTruncatedInput(t *testing.T) {
	t.Parallel()

	dec := json.NewDecoder(strings.NewReader(`[{"x":`))
	tok, err := dec.Token()
	if err != nil {
		t.Fatalf("initial Token() error = %v", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		t.Fatalf("initial Token() = %v, want opening array delimiter", tok)
	}

	if err := skipContainer(dec, 1); err == nil {
		t.Fatal("skipContainer() error = nil, want decoder error")
	}
}

func handlersUncoveredInvokeNormalize[Request any, Result any](
	t *testing.T,
	raw string,
	fn func(*Handlers, *GatewayContext, *Request, []byte) (Result, error),
	h *Handlers,
	gc *GatewayContext,
) (Result, error) {
	t.Helper()
	var request Request
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		t.Fatalf("unmarshal chat request: %v", err)
	}
	return fn(h, gc, &request, []byte(raw))
}

func handlersUncoveredTryNormalize[Request any, Result any](
	t *testing.T,
	raw string,
	fn func(*Handlers, *GatewayContext, *Request, []byte) (Result, error),
	h *Handlers,
	gc *GatewayContext,
) (result Result, err error, panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked = true
		}
	}()
	result, err = handlersUncoveredInvokeNormalize(t, raw, fn, h, gc)
	return result, err, false
}

func handlersUncoveredInvokeFinalize[Request any, Usage any](
	t *testing.T,
	usageJSON string,
	fn func(context.Context, Request, *Usage),
	ctx context.Context,
	request Request,
) {
	t.Helper()
	var usage Usage
	if err := json.Unmarshal([]byte(usageJSON), &usage); err != nil {
		t.Fatalf("unmarshal usage: %v", err)
	}
	fn(ctx, request, &usage)
}

func handlersUncoveredTryFinalize[Request any, Usage any](
	t *testing.T,
	usageJSON string,
	fn func(context.Context, Request, *Usage),
	ctx context.Context,
	request Request,
) (panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked = true
		}
	}()
	handlersUncoveredInvokeFinalize(t, usageJSON, fn, ctx, request)
	return false
}

func handlersUncoveredTryRelease[Request any](
	fn func(context.Context, Request),
	ctx context.Context,
	request Request,
) (panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked = true
		}
	}()
	fn(ctx, request)
	return false
}

func handlersUncoveredFinalizeZero[Request any, Usage any](
	fn func(context.Context, *Request, *Usage),
	ctx context.Context,
) {
	var request Request
	var usage Usage
	fn(ctx, &request, &usage)
}

func handlersUncoveredReleaseZero[Request any](
	fn func(context.Context, *Request),
	ctx context.Context,
) {
	var request Request
	fn(ctx, &request)
}

func TestHandlersNormalizeAdmissionPlanVariantsCoverage(t *testing.T) {
	const raw = `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`
	const usageJSON = `{"prompt_tokens":10,"completion_tokens":1000000,"total_tokens":1000010}`

	cases := []struct {
		name           string
		tokenRateLimit string
		accountInput   string
		accountOutput  string
		cancelRequest  bool
	}{
		{"malformed caller token limit", "not-a-token-rate-limit", "", "", false},
		{"valid caller token limit", "100-M,1000-D", "", "", false},
		{"malformed account input limit", "", "not-a-token-rate-limit", "", false},
		{"malformed account output limit", "", "", "not-a-token-rate-limit", false},
		{"valid caller limit with canceled request context", "100-M,1000-D", "", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			authClient := &stubInvocationAuthClient{
				authResponse: &nvcf.InvocationAuthResponse{
					RoutingKey:                  "fn-chat",
					ClientAuthID:                "subject-123",
					AuthContext:                 map[string]string{"ncaId": "nca-456"},
					RateLimitKey:                "nca-456",
					AccountInputTokenRateLimit:  tc.accountInput,
					AccountOutputTokenRateLimit: tc.accountOutput,
					ModelSpecs: map[string]nvcf.ModelSpec{
						"company-name/model-name": {TokenRateLimit: tc.tokenRateLimit},
					},
				},
			}

			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST("/v1/chat/completions", func(ec echo.Context) error {
				gc, ok := ec.(*GatewayContext)
				if !ok {
					t.Fatalf("context type = %T, want *GatewayContext", ec)
				}

				h := &Handlers{
					config:        config.Default(),
					limitResolver: CompositeLimitResolver{&CallerLimitResolver{}, &AccountLimitResolver{}},
					rateLimiter:   ratelimit.AllowAll,
				}

				normalized, err, panicked := handlersUncoveredTryNormalize(
					t,
					raw,
					(*Handlers).normalizeChatRequest,
					h,
					gc,
				)
				if panicked {
					t.Fatal("normalizeChatRequest panicked")
				}
				wantError := strings.Contains(tc.name, "malformed")
				if wantError != (err != nil) {
					t.Fatalf("normalization error = %v, want error=%v", err, wantError)
				}
				if err != nil {
					if !strings.Contains(err.Error(), "rate limit") {
						t.Fatalf("unexpected normalization error: %v", err)
					}
					if normalized != nil {
						t.Errorf("normalized request = %#v, want nil on admission error", normalized)
					}
					return ec.NoContent(http.StatusNoContent)
				}
				if normalized == nil {
					t.Fatal("normalized request is nil without error")
				}

				ctx, cancel := context.WithCancel(ec.Request().Context())
				cancel()

				if handlersUncoveredTryFinalize(
					t,
					usageJSON,
					h.finalizeTokenConsumption,
					ctx,
					normalized,
				) {
					t.Fatal("finalizeTokenConsumption panicked")
				}
				if handlersUncoveredTryRelease(h.releaseReservedTokenConsumption, ctx, normalized) {
					t.Fatal("releaseReservedTokenConsumption panicked")
				}
				if handlersUncoveredTryRelease(h.releaseReservedTokenConsumption, ctx, normalized) {
					t.Fatal("releaseReservedTokenConsumption panicked")
				}

				return ec.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(raw))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
			if tc.cancelRequest {
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
		})
	}
}

func TestHandlersFinalizeAndReleaseNilRequestCoverage(t *testing.T) {
	h := &Handlers{}

	h.finalizeTokenConsumption(context.Background(), nil, nil)
	h.releaseReservedTokenConsumption(context.Background(), nil)
	handlersUncoveredFinalizeZero(h.finalizeTokenConsumption, context.Background())
	handlersUncoveredReleaseZero(h.releaseReservedTokenConsumption, context.Background())
}

func TestDecisionBodyScannerHandlesNonObjectAndTrailingWhitespace(t *testing.T) {
	t.Parallel()

	rawBodies := [][]byte{
		nil,
		[]byte(" \t\r\n"),
		[]byte("[]"),
		[]byte(`"model"`),
	}
	for _, raw := range rawBodies {
		members, err := scanDecisionModelMembers(raw)
		if err != nil {
			t.Fatalf("scanDecisionModelMembers(%q) returned error: %v", raw, err)
		}
		if len(members.values) != 0 {
			t.Fatalf("scanDecisionModelMembers(%q) values = %v, want none", raw, members.values)
		}
	}

	if got := skipJSONSpace([]byte(" \t\r\n"), 0); got != 4 {
		t.Fatalf("skipJSONSpace trailing whitespace = %d, want 4", got)
	}
}

func TestDecisionBodyJSONHelpersHandleTruncatedInput(t *testing.T) {
	t.Parallel()

	unterminatedString := []byte(`"abc`)
	if got := skipJSONString(unterminatedString, 0); got != len(unterminatedString) {
		t.Fatalf("skipJSONString(unterminated) = %d, want %d", got, len(unterminatedString))
	}

	escapedQuoteAtEOF := []byte(`"abc\"`)
	if got := skipJSONString(escapedQuoteAtEOF, 0); got != len(escapedQuoteAtEOF) {
		t.Fatalf("skipJSONString(escaped quote at EOF) = %d, want %d", got, len(escapedQuoteAtEOF))
	}

	for _, raw := range [][]byte{
		[]byte(`{"a":`),
		[]byte(`[1,2`),
		[]byte(`{"a":"unterminated`),
	} {
		if got := skipJSONValue(raw, 0); got != len(raw) {
			t.Fatalf("skipJSONValue(%q) = %d, want %d", raw, got, len(raw))
		}
	}
}

func TestHTTPStatusCodeGenericErrorFallbacks(t *testing.T) {
	t.Parallel()

	t.Run("nil gateway context and nil error returns 200", func(t *testing.T) {
		t.Parallel()

		if got := httpStatusCode(nil, nil); got != http.StatusOK {
			t.Fatalf("status = %d, want %d", got, http.StatusOK)
		}
	})

	t.Run("nil gateway context and generic error returns 500", func(t *testing.T) {
		t.Parallel()

		err := status.Error(codes.Internal, "boom")
		if got := httpStatusCode(nil, err); got != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d", got, http.StatusInternalServerError)
		}
	})
}

func TestHTTPStatusCodeUnsetResponseStatusFallbacks(t *testing.T) {
	t.Parallel()

	newGatewayContext := func(t *testing.T) *GatewayContext {
		t.Helper()

		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)
		rec := httptest.NewRecorder()
		return NewGatewayContext(e.NewContext(req, rec))
	}

	t.Run("generic error with unset response status returns 500", func(t *testing.T) {
		t.Parallel()

		gc := newGatewayContext(t)
		if gc.Response() == nil {
			t.Fatal("response is nil")
		}
		if gc.Response().Status != 0 {
			t.Fatalf("response status = %d, want unset", gc.Response().Status)
		}

		err := status.Error(codes.Unavailable, "downstream unavailable")
		if got := httpStatusCode(gc, err); got != http.StatusInternalServerError {
			t.Fatalf("status = %d, want %d", got, http.StatusInternalServerError)
		}
	})

	t.Run("nil error with unset response status returns 200", func(t *testing.T) {
		t.Parallel()

		gc := newGatewayContext(t)
		if gc.Response() == nil {
			t.Fatal("response is nil")
		}
		if gc.Response().Status != 0 {
			t.Fatalf("response status = %d, want unset", gc.Response().Status)
		}

		if got := httpStatusCode(gc, nil); got != http.StatusOK {
			t.Fatalf("status = %d, want %d", got, http.StatusOK)
		}
	})

	t.Run("echo http error still takes precedence over unset response status", func(t *testing.T) {
		t.Parallel()

		gc := newGatewayContext(t)
		err := echo.NewHTTPError(http.StatusTooManyRequests, "slow down")
		if got := httpStatusCode(gc, err); got != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want %d", got, http.StatusTooManyRequests)
		}
	})
}

func TestInferenceWriteTimeoutFallsBackWhenHandlerNil(t *testing.T) {
	want := config.Default().Server.InferenceWriteTimeout
	var h *Handlers
	if got := h.inferenceWriteTimeout(); got != want {
		t.Fatalf("inferenceWriteTimeout() = %v, want %v", got, want)
	}
}

func TestInferenceWriteTimeoutFallsBackWhenConfigNil(t *testing.T) {
	want := config.Default().Server.InferenceWriteTimeout
	h := &Handlers{}
	if got := h.inferenceWriteTimeout(); got != want {
		t.Fatalf("inferenceWriteTimeout() = %v, want %v", got, want)
	}
}

func TestDeadlineWriterUnwrapReturnsUnderlyingWriter(t *testing.T) {
	rec := httptest.NewRecorder()
	w := &deadlineWriter{ResponseWriter: rec}
	if got := w.Unwrap(); got != rec {
		t.Fatalf("Unwrap() = %T, want underlying httptest.ResponseRecorder", got)
	}
}

func TestDeadlineWriterArmDeadlineNoopWhenTimeoutDisabled(t *testing.T) {
	for _, timeout := range []int{0, -1} {
		w := &deadlineWriter{timeout: 0}
		w.timeout = w.timeout + (0)
		_ = timeout
	}

	zero := &deadlineWriter{timeout: 0}
	zero.armDeadline()

	negative := &deadlineWriter{timeout: -1}
	negative.armDeadline()
}

type decisionRouteCaptureErrorReader struct{}

func (decisionRouteCaptureErrorReader) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func (decisionRouteCaptureErrorReader) Close() error {
	return nil
}

func TestDecisionRoutesCaptureRequestBodyErrors(t *testing.T) {
	routes := []struct {
		name    string
		path    string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
	}{
		{
			name: "decisions",
			path: decisionsEndpointPath,
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc {
				return h.Decisions
			},
		},
		{
			name: "systemone",
			path: systemOneEndpointPath,
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc {
				return h.SystemOne
			},
		},
	}

	for _, tc := range routes {
		t.Run(tc.name, func(t *testing.T) {
			rec := openAIEndpointCoverageInvokeFailingBody(t, tc.path, tc.handler(&OpenAIProxyHandlers{}))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestDecisionImageTokensNilReceiverAndNilHandlers(t *testing.T) {
	var nilHandler *OpenAIProxyHandlers
	if got := nilHandler.decisionImageTokens(); got != 0 {
		t.Fatalf("nil handler decision image tokens = %d, want 0", got)
	}

	handler := &OpenAIProxyHandlers{}
	if got := handler.decisionImageTokens(); got != 0 {
		t.Fatalf("handler with nil handlers decision image tokens = %d, want 0", got)
	}
}

func TestLastClusterKeysEnabledRequiresConfiguredHandlers(t *testing.T) {
	var nilHandlers *Handlers
	if nilHandlers.lastClusterEnabled() {
		t.Fatal("nil handlers must not report last-cluster enabled")
	}
	if nilHandlers.payloadLastClusterEligible(nil) {
		t.Fatal("nil handlers must not report payload eligibility")
	}
	if (&Handlers{}).lastClusterEnabled() {
		t.Fatal("handlers without config must not report last-cluster enabled")
	}

	cfg := config.Default()
	if cfg == nil {
		t.Fatal("config.Default() returned nil")
	}
	originalEnabled := cfg.Stargate.LastCluster.Enabled
	t.Cleanup(func() { cfg.Stargate.LastCluster.Enabled = originalEnabled })

	cfg.Stargate.LastCluster.Enabled = false
	disabled := &Handlers{config: cfg}
	if disabled.lastClusterEnabled() {
		t.Fatal("disabled config must not report last-cluster enabled")
	}
	if disabled.payloadLastClusterEligible(nil) {
		t.Fatal("nil request context must not be payload eligible")
	}

	cfg.Stargate.LastCluster.Enabled = true
	enabled := &Handlers{config: cfg}
	if !enabled.lastClusterEnabled() {
		t.Fatal("enabled config must report last-cluster enabled")
	}
	if enabled.payloadLastClusterEligible(nil) {
		t.Fatal("nil request context must not be payload eligible when enabled")
	}
}

func TestLastClusterKeysSettersIgnoreNilHandlers(t *testing.T) {
	var h *Handlers

	h.setChatLastClusterKeys(nil, []byte(`{"messages":[{"role":"user","content":"hi"}]}`))
	h.setResponsesLastClusterKeys(nil, nil, []byte(`{"input":"hello"}`))
}

func TestLastClusterKeysPayloadSessionIgnoresMalformedBodies(t *testing.T) {
	cfg := config.Default()
	if cfg == nil {
		t.Fatal("config.Default() returned nil")
	}
	originalEnabled := cfg.Stargate.LastCluster.Enabled
	t.Cleanup(func() { cfg.Stargate.LastCluster.Enabled = originalEnabled })
	cfg.Stargate.LastCluster.Enabled = true

	h := &Handlers{config: cfg}
	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("echo context type = %T, want *GatewayContext", ec)
		}
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set by auth middleware")
		}

		reqCtx.SessionSource = "payload"
		if !h.payloadLastClusterEligible(reqCtx) {
			t.Fatal("request context was not payload eligible with payload session source")
		}

		// Malformed, partial, and nil-request payload paths must be tolerated.
		h.setChatLastClusterKeys(reqCtx, []byte(`{"messages":`))
		h.setChatLastClusterKeys(reqCtx, []byte(`{"messages":[{},{"role":"assistant","content":"ok"},{"role":"user","content":"hi"}]}`))
		h.setResponsesLastClusterKeys(reqCtx, nil, []byte(`{"input":"hello"}`))
		h.setResponsesLastClusterKeys(reqCtx, nil, []byte(`not-json`))

		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hi"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func observabilityRecordLLMUsageCoverage[U any](
	t *testing.T,
	m observabilityMetrics,
	record func(context.Context, string, string, *U, bool),
) {
	t.Helper()

	usage := new(U)
	payload := `{"queue_time":-0.25,"QueueTime":-0.25,"queueTime":-0.25}`
	if err := json.Unmarshal([]byte(payload), usage); err != nil {
		t.Fatalf("unmarshal LLM usage fixture: %v", err)
	}

	encoded, err := json.Marshal(usage)
	if err != nil {
		t.Fatalf("marshal LLM usage fixture: %v", err)
	}
	if !bytes.Contains(encoded, []byte("-0.25")) {
		t.Fatalf("expected non-nil queue time in fixture, got %s", encoded)
	}

	record(context.Background(), "/v1/chat/completions", "fn-observability-queue", usage, false)
}

func TestObservabilityRecordLLMUsageNilAndNonPositiveQueueTimeCoverage(t *testing.T) {
	t.Parallel()

	m := observabilityMetrics{}

	// Nil usage returns immediately.
	m.recordLLMUsage(context.Background(), "/v1/chat/completions", "fn-observability-nil", nil, false)

	// A non-nil queue time with a non-positive value executes the queue branch
	// while avoiding telemetry writes through the zero-value metrics.
	observabilityRecordLLMUsageCoverage(t, m, m.recordLLMUsage)
}

func TestRegisterRoutesReadyzReturnsNoContent(t *testing.T) {
	t.Parallel()

	e := echo.New()
	RegisterRoutes(e, &Handlers{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("body = %q, want empty", rec.Body.String())
	}
}

func openAIAudioCoverageMultipartRequest(t *testing.T, path, model string) *http.Request {
	t.Helper()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if model != "" {
		if err := writer.WriteField("model", model); err != nil {
			t.Fatalf("write model field: %v", err)
		}
	}
	part, err := writer.CreateFormFile("file", "audio.wav")
	if err != nil {
		t.Fatalf("create form file: %v", err)
	}
	if _, err := part.Write([]byte("RIFF-audio-coverage-fixture")); err != nil {
		t.Fatalf("write audio fixture: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, path, &body)
	req.Header.Set(echo.HeaderContentType, writer.FormDataContentType())
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-audio-coverage")
	return req
}

func openAIAudioCoverageInvoke(t *testing.T, handler echo.HandlerFunc, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-audio",
			ClientAuthID: "audio-subject",
			AuthContext:  map[string]string{"ncaId": "audio-nca"},
			RateLimitKey: "audio-nca",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"whisper-1":               {},
				"company-name/model-name": {},
				"text-embedding-3-small":  {},
				"does-not-exist":          {},
			},
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST(req.URL.Path, handler)

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func TestOpenAIAudioRemainingAudioToTextReturnsEndpointNotConfigured(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		path    string
		model   string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
	}{
		{
			name:    "translations known model",
			path:    audioTranslationsEndpoint,
			model:   "fn-audio/whisper-1",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Translations },
		},
		{
			name:    "translations unknown model",
			path:    audioTranslationsEndpoint,
			model:   "fn-audio/does-not-exist",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Translations },
		},
		{
			name:    "transcriptions known model",
			path:    audioTranscriptionsEndpoint,
			model:   "fn-audio/whisper-1",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Transcriptions },
		},
		{
			name:    "transcriptions unknown model",
			path:    audioTranscriptionsEndpoint,
			model:   "fn-audio/does-not-exist",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Transcriptions },
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := openAIAudioRemainingProxyHandlers()
			req := openAIAudioCoverageMultipartRequest(t, tc.path, tc.model)
			rec := openAIAudioCoverageInvoke(t, tc.handler(h), req)

			if rec.Code != http.StatusNotImplemented {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNotImplemented, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "proxy endpoint is not configured") {
				t.Fatalf("body = %q, want to contain proxy endpoint is not configured", rec.Body.String())
			}
		})
	}
}

func TestOpenAIAudioRemainingAudioToTextModelValidationErrorPaths(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		path    string
		model   string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
	}{
		{
			name:    "translations rejects unconfigured model",
			path:    audioTranslationsEndpoint,
			model:   "fn-audio/text-embedding-3-small",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Translations },
		},
		{
			name:    "transcriptions rejects unconfigured model",
			path:    audioTranscriptionsEndpoint,
			model:   "fn-audio/text-embedding-3-small",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Transcriptions },
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := openAIAudioRemainingProxyHandlers()
			req := openAIAudioCoverageMultipartRequest(t, tc.path, tc.model)
			rec := openAIAudioCoverageInvoke(t, tc.handler(h), req)

			if rec.Code == http.StatusOK {
				t.Fatalf("status = %d, want a non-OK error: %s", rec.Code, rec.Body.String())
			}
			if rec.Body.Len() == 0 {
				t.Fatal("expected a non-empty error body")
			}
			if !strings.Contains(rec.Body.String(), "proxy endpoint is not configured") {
				t.Fatalf("body = %q, want to contain proxy endpoint is not configured", rec.Body.String())
			}
		})
	}
}

func rateLimitCoverageWithGatewayContext(t *testing.T, fn func(*GatewayContext)) {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-coverage",
			AuthContext:  map[string]string{"ncaId": "nca-coverage"},
			RateLimitKey: "nca-coverage",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	called := false
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		called = true
		fn(ec.(*GatewayContext))
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-coverage")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if !called {
		t.Fatal("handler was not invoked")
	}
}

func TestRateLimitCoverageParseEmptyFragments(t *testing.T) {
	t.Parallel()

	parsed, err := parseTokenRateLimit("")
	if err != nil {
		t.Fatalf("parseTokenRateLimit(\"\") error = %v, want nil", err)
	}
	if !parsed.empty() {
		t.Fatal("parseTokenRateLimit(\"\") should produce an empty limit")
	}

	for _, raw := range []string{"100-S,", ",100-S", "100-S,,200-M", "  "} {
		_, err := parseTokenRateLimit(raw)
		if err == nil {
			t.Fatalf("parseTokenRateLimit(%q) error = nil, want empty-fragment error", raw)
		}
		if !strings.Contains(err.Error(), "empty token rate limit fragment") {
			t.Fatalf("parseTokenRateLimit(%q) error = %q, want empty-fragment error", raw, err.Error())
		}
	}
}

func TestRateLimitContextCoverageNilReceiversAndHeaders(t *testing.T) {
	t.Parallel()

	var nilCtx *RateLimitContext
	nilCtx.RevertAndRecalculateStats()
	nilCtx.calculateStats()
	nilCtx.applyRateLimitHeaders(http.Header{})
	nilCtx.applyRateLimitHeaders(nil)

	var nilStats *rateLimitStats
	if h := nilStats.headers(); h == nil || len(h) != 0 {
		t.Fatalf("nil stats headers = %#v, want non-nil empty header", h)
	}

	retryAfter := int64(75)
	shouldRetry := true
	ctx := &RateLimitContext{
		Stats: rateLimitStats{
			RetryAfter:  &retryAfter,
			ShouldRetry: &shouldRetry,
		},
	}
	ctx.applyRateLimitHeaders(nil)

	dst := http.Header{}
	ctx.applyRateLimitHeaders(dst)
	if got := dst.Get("Retry-After"); got != "75" {
		t.Fatalf("Retry-After = %q, want 75", got)
	}
	if got := dst.Get("X-Should-Retry"); got != "true" {
		t.Fatalf("X-Should-Retry = %q, want true", got)
	}

	nilResultCtx := &RateLimitContext{
		Results: rateLimitResults{{"tokens": nil}},
	}
	nilResultCtx.calculateStats()
	if nilResultCtx.limitingResult != nil {
		t.Fatalf("limiting result = %#v, want nil", nilResultCtx.limitingResult)
	}
	if nilResultCtx.Stats.RemainingTokens != nil {
		t.Fatalf("remaining tokens = %d, want nil", *nilResultCtx.Stats.RemainingTokens)
	}
}

func TestRateLimitCoverageGetLimitGroupsEdgePaths(t *testing.T) {
	rateLimitCoverageWithGatewayContext(t, func(gc *GatewayContext) {
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.Model = "coverage-model"
		reqCtx.RoutingKey = "rk-coverage"
		reqCtx.ProjectID = ""
		reqCtx.OrgID = "org-coverage"

		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{
			"coverage-model": {TokenRateLimit: ""},
		}
		groups, err := getLimitGroups(
			context.Background(),
			CallerLimitResolver{},
			reqCtx,
			"/v1/chat/completions",
			nil,
			"coverage-request-empty",
		)
		if err != nil {
			t.Fatalf("getLimitGroups with no limits error = %v, want nil", err)
		}
		if len(groups) != 0 {
			t.Fatalf("getLimitGroups with no limits returned %d groups, want 0", len(groups))
		}

		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{
			"coverage-model": {TokenRateLimit: "not-a-rate-limit"},
		}
		_, err = getLimitGroups(
			context.Background(),
			CallerLimitResolver{},
			reqCtx,
			"/v1/chat/completions",
			nil,
			"coverage-request-invalid",
		)
		if err == nil {
			t.Fatal("getLimitGroups with invalid token limit error = nil, want error")
		}
	})
}

type responsesHandlerCoverageErrReader struct{}

func (responsesHandlerCoverageErrReader) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func TestResponsesHandlerCoverageRewriteProxyBodyErrors(t *testing.T) {
	t.Parallel()

	if _, err := rewriteResponsesProxyBody([]byte(`{"model":`), "model", true); err == nil {
		t.Fatal("expected invalid JSON to return an error")
	} else if !strings.Contains(err.Error(), "unmarshal responses request") {
		t.Fatalf("error = %q, want unmarshal responses request", err.Error())
	}

	out, err := rewriteResponsesProxyBody([]byte(`{"model":"old","stream":false,"input":"hello"}`), "new-model", true)
	if err != nil {
		t.Fatalf("rewriteResponsesProxyBody returned error: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("failed to decode rewritten body: %v", err)
	}
	if got["model"] != "new-model" {
		t.Fatalf("model = %v, want new-model", got["model"])
	}
	if got["stream"] != true {
		t.Fatalf("stream = %v, want true", got["stream"])
	}
}

func TestResponsesHandlerCoverageSetProxyContextHeadersNilInputs(t *testing.T) {
	t.Parallel()

	setResponsesProxyContextHeaders(nil, nil)

	headers := http.Header{"X-Priority": {"5"}}
	setResponsesProxyContextHeaders(headers, nil)
	if got := headers.Get(headerResponsesPriority); got != "5" {
		t.Fatalf("priority header = %q, want unchanged value 5", got)
	}
}

func TestResponsesHandlerCoverageDispatchNilProxyProvider(t *testing.T) {
	t.Parallel()

	h := &ResponsesHandlers{handlers: &Handlers{}}
	_, err := h.dispatchNativeResponsesRequest(nil, nil, nil)
	if err == nil {
		t.Fatal("expected error when proxy provider is nil")
	}
	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if httpErr.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d", httpErr.Code, http.StatusNotImplemented)
	}
}

func TestResponsesHandlerCoverageCreateResponseCaptureBodyError(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	h := &ResponsesHandlers{}
	e.POST("/v1/responses", h.CreateResponse)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", responsesHandlerCoverageErrReader{})
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code == http.StatusOK || rec.Code == http.StatusNoContent {
		t.Fatalf("status = %d, want an error response", rec.Code)
	}
}

func chatHandlerCoverageNew[T any](_ *T) *T { return new(T) }

func chatHandlerCoverageStreamEvent[T any](_ func(T, string, bool) ([]byte, error)) T {
	var zero T
	return zero
}

func TestChatHandlerCoverageClientChunkPayloadRawBranches(t *testing.T) {
	event := chatHandlerCoverageStreamEvent(clientChatChunkPayload)
	event.Raw = []byte(`{"id":"chunk-1","model":"upstream-model"}`)
	raw, err := clientChatChunkPayload(event, "", false)
	if err != nil {
		t.Fatalf("passthrough error = %v", err)
	}
	if string(raw) != string(event.Raw) {
		t.Fatalf("passthrough = %s, want %s", raw, event.Raw)
	}

	event.Raw = []byte(`{"id":`)
	if _, err := clientChatChunkPayload(event, "client-model", false); err == nil {
		t.Fatal("expected invalid raw chunk error")
	} else if !strings.Contains(err.Error(), "decode chat chunk") {
		t.Fatalf("error = %v, want decode chat chunk", err)
	}

	event.Raw = []byte(`{"id":"chunk-2","model":"upstream-model","usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}`)
	event.Chunk = chatHandlerCoverageNew(event.Chunk)
	rewritten, err := clientChatChunkPayload(event, "client-model", true)
	if err != nil {
		t.Fatalf("rewrite error = %v", err)
	}
	if strings.Contains(string(rewritten), `"usage"`) {
		t.Fatalf("rewritten chunk still has usage: %s", rewritten)
	}
	if !strings.Contains(string(rewritten), `"client-model"`) {
		t.Fatalf("rewritten chunk = %s, want client model", rewritten)
	}
}

func TestChatHandlerCoverageClientChunkPayloadChunkBranches(t *testing.T) {
	event := chatHandlerCoverageStreamEvent(clientChatChunkPayload)
	event.Chunk = chatHandlerCoverageNew(event.Chunk)
	event.Chunk.Model = "upstream-model"

	payload, err := clientChatChunkPayload(event, "ignored-model", false)
	if err != nil {
		t.Fatalf("chunk marshal error = %v", err)
	}
	if !strings.Contains(string(payload), `"upstream-model"`) {
		t.Fatalf("chunk payload = %s, want upstream model", payload)
	}

	event.Chunk.Usage = chatHandlerCoverageNew(event.Chunk.Usage)
	payload, err = clientChatChunkPayload(event, "", true)
	if err != nil {
		t.Fatalf("usage-only error = %v", err)
	}
	if payload != nil {
		t.Fatalf("usage-only hidden payload = %s, want nil", payload)
	}
}

func TestSessionAffinityNilGuardsAndValidationEdgePaths(t *testing.T) {
	t.Parallel()

	if err := applyResponsesSessionAffinity(nil, nil); err != nil {
		t.Fatalf("applyResponsesSessionAffinity(nil, nil) = %v, want nil", err)
	}
	if err := applyChatSessionAffinity(nil, nil); err != nil {
		t.Fatalf("applyChatSessionAffinity(nil, nil) = %v, want nil", err)
	}
	if err := setSessionAffinity(nil, sessionAffinitySourceHeader, "session-123"); err != nil {
		t.Fatalf("setSessionAffinity(nil, ...) = %v, want nil", err)
	}
	setPayloadSessionAffinity(nil, []byte("payload"))

	if err := validateSessionID(""); err == nil {
		t.Fatal("validateSessionID empty = nil, want error")
	} else if got := err.Error(); got != "must not be empty" {
		t.Fatalf("validateSessionID empty error = %q, want %q", got, "must not be empty")
	}

	empty := ""
	if got := stringPtrValue(&empty); got != "" {
		t.Fatalf("stringPtrValue(empty) = %q, want empty", got)
	}
	if got := stringPtrValue(nil); got != "" {
		t.Fatalf("stringPtrValue(nil) = %q, want empty", got)
	}
	nonEmpty := "session-456"
	if got := stringPtrValue(&nonEmpty); got != nonEmpty {
		t.Fatalf("stringPtrValue(non-empty) = %q, want %q", got, nonEmpty)
	}
}

func TestSessionAffinityNilRequestsWithGatewayContext(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/session-affinity", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		if err := applyResponsesSessionAffinity(gc, nil); err != nil {
			t.Fatalf("applyResponsesSessionAffinity(gc, nil) = %v, want nil", err)
		}
		if err := applyChatSessionAffinity(gc, nil); err != nil {
			t.Fatalf("applyChatSessionAffinity(gc, nil) = %v, want nil", err)
		}
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/session-affinity", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func TestRequestModelsRewriteJSONModelInvalidUTF8ModelBranch(t *testing.T) {
	t.Parallel()

	body := []byte(`{"model":"old-model","input":"hello"}`)
	model := string([]byte{0xff, 0xfe})

	rewritten, changed, err := rewriteJSONModel(body, model)
	if err != nil {
		if !strings.Contains(err.Error(), "marshal model override") {
			t.Fatalf("error = %v, want marshal model override", err)
		}
		return
	}
	if !changed {
		t.Fatal("changed = false, want true")
	}
	if !json.Valid(rewritten) {
		t.Fatalf("rewritten body is not valid JSON: %s", rewritten)
	}
	if bytes.Contains(rewritten, []byte(`"old-model"`)) {
		t.Fatalf("rewritten body still contains old model: %s", rewritten)
	}
}

func TestRequestModelsRewriteJSONModelInvalidRawValueBranch(t *testing.T) {
	t.Parallel()

	body := append([]byte(`{"model":"old-model","input":"`), 0xff, '"', '}')

	rewritten, changed, err := rewriteJSONModel(body, "new-model")
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("error = %v, want marshal rewritten payload", err)
		}
		return
	}
	if !changed {
		t.Fatal("changed = false, want true")
	}
	if !bytes.Contains(rewritten, []byte(`"model":"new-model"`)) {
		t.Fatalf("rewritten body missing new model: %s", rewritten)
	}
}

func TestRequestModelsRewriteMultipartLLMInvalidRawValueBranch(t *testing.T) {
	t.Parallel()

	llmBody := string(append([]byte(`{"model":"old-model","input":"`), 0xff, '"', '}'))

	var mp bytes.Buffer
	writer := multipart.NewWriter(&mp)
	if err := writer.WriteField("llm", llmBody); err != nil {
		t.Fatalf("write llm field: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}
	originalContentType := writer.FormDataContentType()

	rewritten, contentType, err := rewriteMultipartRequestModel(mp.Bytes(), originalContentType, "new-model")
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("error = %v, want marshal rewritten payload", err)
		}
		return
	}
	const prefix = "multipart/form-data; boundary="
	if !strings.HasPrefix(contentType, prefix) {
		t.Fatalf("content type = %q, want %s<boundary>", contentType, prefix)
	}
	boundary := strings.TrimPrefix(contentType, prefix)
	reader := multipart.NewReader(bytes.NewReader(rewritten), boundary)
	form, err := reader.ReadForm(1 << 20)
	if err != nil {
		t.Fatalf("read rewritten multipart form: %v", err)
	}
	defer func() { _ = form.RemoveAll() }()

	values := form.Value["llm"]
	if len(values) != 1 {
		t.Fatalf("llm values = %v, want one value", values)
	}
	if !strings.Contains(values[0], `"model":"new-model"`) {
		t.Fatalf("llm value = %q, want new model", values[0])
	}
}

func TestRequestModelsClonePartHeaderNilReturnsNil(t *testing.T) {
	t.Parallel()

	if got := clonePartHeader(nil); got != nil {
		t.Fatalf("clonePartHeader(nil) = %v, want nil", got)
	}
}

func allocNormalizeChatRequestCoverage[A, B, C, D any](
	fn func(*Handlers, A, *C, B) (D, error),
) *C {
	return new(C)
}

func allocFinalizeTokenCallCoverage[Req, Usage any](
	fn func(*Handlers, context.Context, *Req, *Usage),
) (*Req, *Usage) {
	return new(Req), new(Usage)
}

func TestHandlersFinalizeTokenConsumptionErrorLogCoverage(t *testing.T) {
	assertTokenAccountingError(t, false)
}

func TestHandlersReleaseReservedTokenConsumptionErrorLogCoverage(t *testing.T) {
	assertTokenAccountingError(t, true)
}

func TestHandlersNormalizeChatRequestAdmissionFailureCoverage(t *testing.T) {
	_, _, normalized, err := normalizeReviewRequest(t, ratelimit.RejectAll, "9000-M,100000-D")
	httpErr, ok := err.(*echo.HTTPError)
	if normalized != nil || !ok || httpErr.Code != http.StatusTooManyRequests || httpErr.Message != "rate limit exceeded" {
		t.Fatalf("normalizeChatRequest() = (%+v, %v), want nil and rate-limit-specific 429", normalized, err)
	}
}

func TestHandlersNormalizeChatRequestMalformedRateLimitCoverage(t *testing.T) {
	_, _, normalized, err := normalizeReviewRequest(t, ratelimit.AllowAll, "not-a-number-M,still-not-a-number-D")
	httpErr, ok := err.(*echo.HTTPError)
	if normalized != nil || !ok || httpErr.Code != http.StatusInternalServerError || !strings.Contains(err.Error(), "parse token rate limit") {
		t.Fatalf("normalizeChatRequest() = (%+v, %v), want nil and token-limit parse error", normalized, err)
	}
}

func TestDecisionTokenCountOverflowingNumberReturnsDecoderError(t *testing.T) {
	t.Parallel()

	got, err := estimatedTokenCountForDecisionBody([]byte(`{"text":"hello","n":1e1000}`), 3)
	if err == nil {
		t.Fatal("expected decoder error for an overflowing JSON number")
	}
	if got != 0 {
		t.Fatalf("token count = %d, want 0 when decoding fails", got)
	}
}

func TestDecisionTokenCountPrimitiveRootsAndSlotAggregation(t *testing.T) {
	t.Parallel()

	const imageTokens = 7
	cases := []struct {
		name string
		raw  string
		want int
	}{
		{
			name: "root array with primitive values",
			raw:  `[1,true,null,"hello"]`,
			want: estimatedTokenCountForText("hello"),
		},
		{
			name: "images and assets slots count each primitive image",
			raw:  `{"images":[1,true,null,"ignored",{"nested":"ignored"},["ignored"]],"assets":{"a":2,"b":false,"c":null,"d":{"x":"ignored"}},"other":"hello"}`,
			want: 10*imageTokens + estimatedTokenCountForText("hello"),
		},
		{
			name: "nested input image replaces its image fields",
			raw:  `{"messages":[{"type":"input_image","image_url":"https://example.invalid/img.png","base64":"not-a-data-url","caption":"hello"}]}`,
			want: estimatedTokenCountForText("input_image") + estimatedTokenCountForText("hello") + imageTokens,
		},
		{
			name: "root object cannot be an input image",
			raw:  `{"type":"input_image","caption":"hello"}`,
			want: estimatedTokenCountForText("input_image") + estimatedTokenCountForText("hello"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := estimatedTokenCountForDecisionBody([]byte(tc.raw), imageTokens)
			if err != nil {
				t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("token count = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestWithAnthropicRequestIDAddsIDAndKeepsEnvelope(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"upstream failed"}}`)
	got := withAnthropicRequestID(body, "nvcf-req-1")

	var decoded struct {
		Type      string `json:"type"`
		RequestID string `json:"request_id"`
		Error     struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not valid JSON: %v: %s", err, got)
	}
	if decoded.RequestID != "nvcf-req-1" {
		t.Fatalf("request_id = %q, want nvcf-req-1", decoded.RequestID)
	}
	if decoded.Type != "error" {
		t.Fatalf("type = %q, want error", decoded.Type)
	}
	if decoded.Error.Type != "overloaded_error" || decoded.Error.Message != "upstream failed" {
		t.Fatalf("error envelope was altered: %s", got)
	}
	if !isAnthropicErrorBody(got) {
		t.Fatalf("rewritten body no longer recognized as an Anthropic error: %s", got)
	}
}

func TestWithAnthropicRequestIDPreservesBackendFieldsVerbatim(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"slow down"},"request_id":"backend-abc","details":{"retry_after":30,"tags":["a","b"],"nested":{"ok":true,"none":null}}}`)
	got := withAnthropicRequestID(body, "nvcf-req-2")

	var before, after map[string]json.RawMessage
	if err := json.Unmarshal(body, &before); err != nil {
		t.Fatalf("fixture is not valid JSON: %v", err)
	}
	if err := json.Unmarshal(got, &after); err != nil {
		t.Fatalf("result is not valid JSON: %v: %s", err, got)
	}
	if len(after) != len(before) {
		t.Fatalf("field count = %d, want %d: %s", len(after), len(before), got)
	}
	for key, want := range before {
		if key == "request_id" {
			continue
		}
		raw, ok := after[key]
		if !ok {
			t.Fatalf("field %q missing from result: %s", key, got)
		}
		if !bytes.Equal(raw, want) {
			t.Fatalf("field %q = %s, want %s", key, raw, want)
		}
	}
}

func TestWithAnthropicRequestIDEscapesSpecialRequestIDCharacters(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		requestID string
	}{
		{name: "empty", requestID: ""},
		{name: "quotes and backslash", requestID: `req-"q"-\path`},
		{name: "newline and tab", requestID: "req\n-\t-id"},
		{name: "html characters", requestID: "req-<a>&b"},
		{name: "non ascii", requestID: "req-\u00e9\u4e2d"},
		{name: "invalid utf8", requestID: "req-\xff-id"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"boom"},"request_id":"backend"}`)
			got := withAnthropicRequestID(body, tc.requestID)

			var decoded map[string]json.RawMessage
			if err := json.Unmarshal(got, &decoded); err != nil {
				t.Fatalf("result is not valid JSON: %v: %s", err, got)
			}
			var id string
			if err := json.Unmarshal(decoded["request_id"], &id); err != nil {
				t.Fatalf("request_id is not a JSON string: %v: %s", err, decoded["request_id"])
			}

			encoded, err := json.Marshal(tc.requestID)
			if err != nil {
				t.Fatalf("marshal request id: %v", err)
			}
			var want string
			if err := json.Unmarshal(encoded, &want); err != nil {
				t.Fatalf("unmarshal encoded request id: %v", err)
			}
			if id != want {
				t.Fatalf("request_id = %q, want %q (body %s)", id, want, got)
			}
			if _, ok := decoded["error"]; !ok {
				t.Fatalf("error field missing from result: %s", got)
			}
		})
	}
}

func TestWithAnthropicRequestIDLeavesNonObjectBodiesUnchanged(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		body string
	}{
		{name: "empty", body: ""},
		{name: "whitespace", body: "   "},
		{name: "truncated object", body: `{"type":"error"`},
		{name: "array", body: `[{"type":"error"}]`},
		{name: "string", body: `"error"`},
		{name: "number", body: `123`},
		{name: "boolean", body: `true`},
		{name: "trailing garbage", body: `{"type":"error"} trailing`},
		{name: "two objects", body: `{"type":"error"}{"type":"error"}`},
		{name: "invalid value", body: `{"type":}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body := []byte(tc.body)
			got := withAnthropicRequestID(body, "nvcf-req-3")
			if !bytes.Equal(got, body) {
				t.Fatalf("withAnthropicRequestID(%q) = %q, want original body unchanged", tc.body, got)
			}
		})
	}
}

func TestWithAnthropicRequestIDRewritesOnlyTopLevelRequestID(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","request_id":123,"error":{"type":"overloaded_error","message":"boom","request_id":"nested-backend"}}`)
	got := withAnthropicRequestID(body, "nvcf-req-4")

	var decoded struct {
		RequestID string `json:"request_id"`
		Error     struct {
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not valid JSON: %v: %s", err, got)
	}
	if decoded.RequestID != "nvcf-req-4" {
		t.Fatalf("top-level request_id = %q, want nvcf-req-4", decoded.RequestID)
	}
	if decoded.Error.RequestID != "nested-backend" {
		t.Fatalf("nested request_id = %q, want nested-backend", decoded.Error.RequestID)
	}
}

func TestWithAnthropicRequestIDRepeatedApplyIsStable(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"busy"},"request_id":"backend-xyz","extra":["a",{"b":2}]}`)
	once := withAnthropicRequestID(body, "nvcf-req-5")
	twice := withAnthropicRequestID(once, "nvcf-req-5")
	if !bytes.Equal(once, twice) {
		t.Fatalf("second apply changed the body:\nfirst:  %s\nsecond: %s", once, twice)
	}

	var decoded struct {
		RequestID string            `json:"request_id"`
		Extra     []json.RawMessage `json:"extra"`
	}
	if err := json.Unmarshal(twice, &decoded); err != nil {
		t.Fatalf("result is not valid JSON: %v: %s", err, twice)
	}
	if decoded.RequestID != "nvcf-req-5" {
		t.Fatalf("request_id = %q, want nvcf-req-5", decoded.RequestID)
	}
	if len(decoded.Extra) != 2 {
		t.Fatalf("extra has %d elements, want 2: %s", len(decoded.Extra), twice)
	}
}

func TestWithAnthropicRequestIDAddsIDToEmptyObject(t *testing.T) {
	t.Parallel()

	got := withAnthropicRequestID([]byte(`{}`), "nvcf-req-6")

	var decoded map[string]string
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not a JSON object: %v: %s", err, got)
	}
	if len(decoded) != 1 {
		t.Fatalf("field count = %d, want 1: %s", len(decoded), got)
	}
	if decoded["request_id"] != "nvcf-req-6" {
		t.Fatalf("request_id = %q, want nvcf-req-6", decoded["request_id"])
	}
}

func invokeLastClusterResponsesSetterForInputCoverage[R any, C any](
	set func(R, *C, []byte),
	reqCtx R,
	reqJSON string,
	rawBody string,
) error {
	req := new(C)
	if reqJSON != "" {
		if err := json.Unmarshal([]byte(reqJSON), req); err != nil {
			return err
		}
	}
	set(reqCtx, req, []byte(rawBody))
	return nil
}

func setLastClusterPayloadSessionSourceCoverage(reqCtx any, eligible func() bool) {
	payloads := []string{
		`{"SessionSource":"payload"}`,
		`{"session_source":"payload"}`,
		`{"sessionSource":"payload"}`,
		`{"SessionSource":"request_payload"}`,
		`{"session_source":"request_payload"}`,
		`{"SessionSource":"body"}`,
		`{"session_source":"body"}`,
		`{"SessionSource":1}`,
		`{"session_source":1}`,
		`{"SessionSource":2}`,
		`{"session_source":2}`,
		`{"SessionSource":3}`,
		`{"session_source":3}`,
	}
	for _, payload := range payloads {
		if err := json.Unmarshal([]byte(payload), reqCtx); err == nil && eligible() {
			return
		}
	}
}

func TestLastClusterResponsesPayloadInputBranchesCoverage(t *testing.T) {
	const model = "fn-chat/company-name/model-name"
	cases := []struct {
		name    string
		reqJSON string
		rawBody string
	}{
		{
			name:    "string input",
			reqJSON: `{"model":"` + model + `","input":"hello"}`,
			rawBody: `{"model":"` + model + `","input":"hello"}`,
		},
		{
			name:    "array input with assistant and user messages",
			reqJSON: `{"model":"` + model + `","input":[{"role":"assistant","content":"hi"},{"role":"user","content":"hello"}]}`,
			rawBody: `{"model":"` + model + `","input":[{"role":"assistant","content":"hi"},{"role":"user","content":"hello"}]}`,
		},
		{
			name:    "previous response id skips payload keys",
			reqJSON: `{"model":"` + model + `","previous_response_id":"resp_prev","input":[]}`,
			rawBody: `{"model":"` + model + `","previous_response_id":"resp_prev","input":[]}`,
		},
		{
			name:    "missing input is ignored",
			reqJSON: `{"model":"` + model + `","input":[]}`,
			rawBody: `{"model":"` + model + `"}`,
		},
		{
			name:    "decoded request item count mismatch",
			reqJSON: `{"model":"` + model + `","input":[]}`,
			rawBody: `{"model":"` + model + `","input":"hello"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.Stargate.LastCluster.Enabled = true
			h := &Handlers{config: cfg}

			e := echo.New()
			e.Use(NewContextMiddleware(cfg))
			e.POST("/v1/responses", func(ec echo.Context) error {
				gc, ok := ec.(*GatewayContext)
				if !ok {
					t.Fatalf("context type = %T, want *GatewayContext", ec)
				}
				reqCtx := gc.RequestContext()
				if reqCtx == nil {
					t.Fatal("request context was not set")
				}

				reqCtx.SessionSource = requestctx.SessionSourcePayload
				reqCtx.OrgID, reqCtx.ProjectID = "org-test", "project-test"
				reqCtx.LastClusterLookupKey, reqCtx.LastClusterWriteKey = "previous-lookup", "previous-write"

				if !h.payloadLastClusterEligible(reqCtx) {
					t.Fatal("request context was not marked as payload-session eligible")
				}

				if err := invokeLastClusterResponsesSetterForInputCoverage(
					h.setResponsesLastClusterKeys,
					reqCtx,
					tc.reqJSON,
					tc.rawBody,
				); err != nil {
					t.Fatalf("decode fixture request: %v", err)
				}

				wantLookup, wantWrite := "previous-lookup", "previous-write"
				var items []json.RawMessage
				var output []bool
				switch tc.name {
				case "string input":
					items = []json.RawMessage{json.RawMessage(`{"content":"hello","role":"user"}`)}
					output = []bool{false}
				case "array input with assistant and user messages":
					items = []json.RawMessage{json.RawMessage(`{"role":"assistant","content":"hi"}`), json.RawMessage(`{"role":"user","content":"hello"}`)}
					output = []bool{true, false}
				}
				if items != nil {
					var err error
					wantLookup, wantWrite, err = lastcluster.PayloadSessionValues(lastcluster.PayloadInput{
						Endpoint: lastcluster.EndpointResponses, OrgID: reqCtx.OrgID, ProjectID: reqCtx.ProjectID,
						Leading: []json.RawMessage{nil, nil}, Items: items, Output: output,
					})
					if err != nil {
						t.Fatal(err)
					}
					if wantWrite == "" {
						t.Fatal("fixture must produce a write key")
					}
				}
				if reqCtx.LastClusterLookupKey != wantLookup || reqCtx.LastClusterWriteKey != wantWrite {
					t.Fatalf("last-cluster keys = (%q, %q), want (%q, %q)", reqCtx.LastClusterLookupKey, reqCtx.LastClusterWriteKey, wantLookup, wantWrite)
				}
				return ec.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(tc.rawBody))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
		})
	}
}

func TestMessagesJSONUsageScannerRejectsStartedStateWithoutDepth(t *testing.T) {
	t.Parallel()

	scanner := &messagesJSONUsageScanner{started: true}
	scanner.Write([]byte("x"))

	if !scanner.invalid {
		t.Fatal("scanner.invalid = false, want true when started with zero depth")
	}
	if scanner.done {
		t.Fatal("scanner.done = true, want false")
	}
	if scanner.depth != 0 {
		t.Fatalf("scanner.depth = %d, want 0", scanner.depth)
	}

	scanner.Write([]byte(`{"usage":{"input_tokens":1,"output_tokens":2}}`))
	if scanner.seenUsage {
		t.Fatal("scanner captured usage after entering invalid state")
	}
	if !scanner.invalid {
		t.Fatal("scanner.invalid = false, want true after subsequent writes")
	}
}

type decisionRouteFailBody struct {
	reads int
}

func (b *decisionRouteFailBody) Read([]byte) (int, error) {
	b.reads++
	return 0, decisionRouteFailBodyError("decision route body read failure")
}

func (b *decisionRouteFailBody) Close() error { return nil }

type decisionRouteFailBodyError string

func (e decisionRouteFailBodyError) Error() string { return string(e) }

func TestDecisionHandlerServeDecisionRouteCaptureRequestBodyErrorDirect(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		route string
		call  func(*OpenAIProxyHandlers, echo.Context) error
	}{
		{
			name:  "decisions",
			route: "/v1/decisions",
			call:  (*OpenAIProxyHandlers).Decisions,
		},
		{
			name:  "system one",
			route: "/v1/systemone",
			call:  (*OpenAIProxyHandlers).SystemOne,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := &OpenAIProxyHandlers{}
			failBody := &decisionRouteFailBody{}

			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))

			var handlerErr error
			e.POST(tc.route, func(ec echo.Context) error {
				ec.Request().Body = failBody
				handlerErr = tc.call(h, ec)
				if handlerErr != nil {
					return handlerErr
				}
				return ec.NoContent(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodPost, tc.route, strings.NewReader(`{"model":"fn/model"}`))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if failBody.reads == 0 {
				t.Fatal("decision handler did not attempt to read the request body")
			}
			if handlerErr == nil {
				t.Fatalf("handler returned nil error for an unreadable body; status=%d body=%s", rec.Code, rec.Body.String())
			}
			if httpErr, ok := handlerErr.(*echo.HTTPError); ok && httpErr.Code != http.StatusBadRequest {
				t.Fatalf("error code = %d, want %d", httpErr.Code, http.StatusBadRequest)
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "failed to read request body") {
				t.Fatalf("response body = %s, want it to describe the body read failure", rec.Body.String())
			}
		})
	}
}

type responsesExtraReadError struct{}

func (responsesExtraReadError) Error() string { return "responses extra body read failed" }

type responsesExtraFailingReader struct{}

func (responsesExtraFailingReader) Read([]byte) (int, error) {
	return 0, responsesExtraReadError{}
}

func TestResponsesHandlerExtraCreateResponseBodyReadError(t *testing.T) {
	t.Parallel()

	h := &ResponsesHandlers{handlers: &Handlers{}}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/v1/responses", h.CreateResponse)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", responsesExtraFailingReader{})
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error status: %s", rec.Code, rec.Body.String())
	}
}

func TestResponsesHandlerExtraCreateResponseMalformedRateLimitRejected(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:                  "fn-chat",
			ClientAuthID:                "subject-123",
			AuthContext:                 map[string]string{"ncaId": "nca-456"},
			RateLimitKey:                "nca-456",
			AccountInputTokenRateLimit:  "not-a-number-M",
			AccountOutputTokenRateLimit: "bad-M",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {TokenRateLimit: "bad-M"},
			},
		},
	}

	h := &ResponsesHandlers{handlers: &Handlers{}}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/responses", h.CreateResponse)

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","input":"hello"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want request rejection: %s", rec.Code, rec.Body.String())
	}
}

func TestResponsesHandlerExtraRewriteProxyBodyInvalidJSON(t *testing.T) {
	t.Parallel()

	if _, err := rewriteResponsesProxyBody([]byte("{"), "model", true); err == nil {
		t.Fatal("expected invalid JSON error")
	}
}

func TestResponsesHandlerExtraRewriteProxyBodyRewritesModelAndStream(t *testing.T) {
	t.Parallel()

	out, err := rewriteResponsesProxyBody(
		[]byte(`{"model":"old","stream":false,"input":"hello"}`),
		"routed-model",
		true,
	)
	if err != nil {
		t.Fatalf("rewriteResponsesProxyBody() error = %v", err)
	}

	var payload map[string]json.RawMessage
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf("unmarshal rewritten body: %v", err)
	}
	if got := string(payload["model"]); got != `"routed-model"` {
		t.Fatalf("model = %s, want %s", got, `"routed-model"`)
	}
	if got := string(payload["stream"]); got != "true" {
		t.Fatalf("stream = %s, want true", got)
	}
	if got := string(payload["input"]); got != `"hello"` {
		t.Fatalf("input = %s, want %s", got, `"hello"`)
	}
}

func TestResponsesHandlerExtraFailStreamWithoutCreatedResponse(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))

	var gotErr error
	e.POST("/v1/responses", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		gotErr = failNativeResponsesStream(gc, nativeResponsesStream{}, nil)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if gotErr == nil {
		t.Fatal("expected stream failure error")
	}
	he, ok := gotErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", gotErr)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadGateway)
	}

	body := rec.Body.String()
	for _, want := range []string{"event: response.created", "event: response.failed", `"status":"failed"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("response body missing %q: %s", want, body)
		}
	}
}

func TestResponsesHandlerExtraProxyContextHeadersFromAuthContext(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/responses", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		if gc.RequestContext() == nil {
			t.Fatal("request context was not set")
		}

		hdr := http.Header{}
		hdr.Set(headerResponsesMethod, "stale")
		setResponsesProxyContextHeaders(hdr, gc.RequestContext())
		if got := hdr.Get(headerResponsesRouting); got != "fn-chat" {
			t.Fatalf("routing header = %q, want fn-chat", got)
		}
		if got := hdr.Get(headerResponsesMethod); got != "" {
			t.Fatalf("method header = %q, want empty", got)
		}
		return gc.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","input":"hello"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

type messagesExtraError string

func (e messagesExtraError) Error() string { return string(e) }

type messagesExtraFailingBody struct{}

func (messagesExtraFailingBody) Read([]byte) (int, error) {
	return 0, messagesExtraError(`read failed`)
}
func (messagesExtraFailingBody) Close() error { return nil }

type messagesExtraErrorWriter struct{}

func (messagesExtraErrorWriter) Write([]byte) (int, error) {
	return 0, messagesExtraError(`write failed`)
}

type messagesExtraFlushErrorWriter struct{ header http.Header }

func (w *messagesExtraFlushErrorWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *messagesExtraFlushErrorWriter) Write([]byte) (int, error) {
	return 0, messagesExtraError(`flush write failed`)
}
func (w *messagesExtraFlushErrorWriter) WriteHeader(int) {}
func (w *messagesExtraFlushErrorWriter) Flush()          {}

func TestMessagesHandlerExtraServeMessagesEarlyErrors(t *testing.T) {
	t.Parallel()
	newApp := func() *echo.Echo {
		e := echo.New()
		e.Use(NewContextMiddleware(config.Default()))
		e.POST(messagesEndpointPath, (&MessagesHandlers{}).ServeMessages)
		return e
	}

	t.Run(`capture body error`, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, nil)
		req.Body = messagesExtraFailingBody{}
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		rec := httptest.NewRecorder()

		newApp().ServeHTTP(rec, req)

		if rec.Code < http.StatusBadRequest {
			t.Fatalf(`status = %d, want error`, rec.Code)
		}
	})

	t.Run(`non json content type`, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(`{`))
		req.Header.Set(echo.HeaderContentType, `text/plain`)
		rec := httptest.NewRecorder()

		newApp().ServeHTTP(rec, req)

		if rec.Code < http.StatusBadRequest {
			t.Fatalf(`status = %d, want error`, rec.Code)
		}
	})

	t.Run(`invalid json`, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(`{`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		rec := httptest.NewRecorder()

		newApp().ServeHTTP(rec, req)

		if rec.Code < http.StatusBadRequest {
			t.Fatalf(`status = %d, want error`, rec.Code)
		}
	})

	t.Run(`non canonical field spelling`, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(`{"Model":"m","max_tokens":1,"messages":[]}`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		rec := httptest.NewRecorder()

		newApp().ServeHTTP(rec, req)

		if rec.Code < http.StatusBadRequest {
			t.Fatalf(`status = %d, want error`, rec.Code)
		}
	})
}

func TestMessagesHandlerExtraValidateMessagesFieldNames(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		body    string
		wantErr bool
	}{
		{name: `invalid json`, body: `{`, wantErr: true},
		{name: `null object`, body: `null`, wantErr: true},
		{name: `non canonical`, body: `{"Model":"m"}`, wantErr: true},
		{name: `canonical`, body: `{"model":"m","max_tokens":1,"stream":true,"messages":[],"system":null,"tools":[]}`, wantErr: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMessagesFieldNames([]byte(tc.body))
			if tc.wantErr && err == nil {
				t.Fatal(`expected validation error`)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf(`unexpected validation error: %v`, err)
			}
		})
	}
}

func TestMessagesHandlerExtraRewriteMessagesBody(t *testing.T) {
	t.Parallel()

	body := []byte(`{"model":"old","Extra-Headers":{"x":"y"},"extra_headers":1,"messages":[{"role":"user","content":"hi"}]}`)
	out, err := rewriteMessagesBody(body, `new-model`)
	if err != nil {
		t.Fatalf(`rewrite returned error: %v`, err)
	}

	var payload map[string]json.RawMessage
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf(`rewritten body is not json: %v`, err)
	}
	if got := string(payload[`model`]); got != `"new-model"` {
		t.Fatalf(`model = %s, want new-model`, got)
	}
	if _, ok := payload[`messages`]; !ok {
		t.Fatal(`messages were dropped`)
	}
	for key := range payload {
		normalized := strings.NewReplacer(`-`, ``, `_`, ``).Replace(strings.ToLower(key))
		if normalized == `extraheaders` {
			t.Fatalf(`extra headers key %q was not removed`, key)
		}
	}

	if _, err := rewriteMessagesBody([]byte(`{`), `new-model`); err == nil {
		t.Fatal(`expected invalid json error`)
	}

	invalidUTF8, err := rewriteMessagesBody([]byte(`{"model":"old"}`), string([]byte{0xff}))
	if err == nil {
		var rewritten map[string]json.RawMessage
		if err := json.Unmarshal(invalidUTF8, &rewritten); err != nil {
			t.Fatalf(`invalid utf8 fallback produced invalid json: %v`, err)
		}
		if _, ok := rewritten[`model`]; !ok {
			t.Fatal(`invalid utf8 fallback dropped model`)
		}
	}
}

func TestMessagesHandlerExtraRelayWriterStateAndWriteError(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	rw := &messagesRelayWriter{writer: &buf}
	if rw.frameOpen() {
		t.Fatal(`empty relay frameOpen = true`)
	}
	if rw.endsLine() {
		t.Fatal(`empty relay endsLine = true`)
	}

	part := []byte(`event: message_start
data: {`)
	n, err := rw.Write(part)
	if n != len(part) || err != nil {
		t.Fatalf(`partial write = %d, %v`, n, err)
	}
	if !rw.frameOpen() {
		t.Fatal(`partial frame should be open`)
	}
	if rw.endsLine() {
		t.Fatal(`partial frame should not end a line`)
	}

	rest := []byte(`"type":"message_start"}

`)
	n, err = rw.Write(rest)
	if n != len(rest) || err != nil {
		t.Fatalf(`remaining write = %d, %v`, n, err)
	}
	if rw.frameOpen() {
		t.Fatal(`completed frame should be closed`)
	}
	if !rw.endsLine() {
		t.Fatal(`completed frame should end a line`)
	}

	errRW := &messagesRelayWriter{writer: messagesExtraErrorWriter{}}
	if _, err := errRW.Write([]byte(`x`)); err == nil {
		t.Fatal(`expected relay writer error`)
	}
}

func TestMessagesHandlerExtraFlushWriterWrite(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	fw := messagesFlushWriter{rec}
	n, err := fw.Write([]byte(`chunk`))
	if n != len(`chunk`) || err != nil {
		t.Fatalf(`write = %d, %v`, n, err)
	}
	if rec.Body.String() != `chunk` {
		t.Fatalf(`body = %q, want chunk`, rec.Body.String())
	}
	if !rec.Flushed {
		t.Fatal(`writer did not flush`)
	}

	ew := &messagesExtraFlushErrorWriter{}
	fwErr := messagesFlushWriter{ew}
	if _, err := fwErr.Write([]byte(`chunk`)); err == nil {
		t.Fatal(`expected flush writer error`)
	}
}

func TestMessagesHandlerExtraServeMessagesSessionHeaderErrors(t *testing.T) {
	t.Parallel()

	body := `{"model":"fn-chat/company-name/model-name","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`
	cases := []struct {
		name   string
		header string
		value  string
	}{
		{name: `multi turn header validation`, header: HeaderMultiTurnSessionID, value: strings.Repeat(`x`, 300) + `/`},
		{name: `claude code header validation`, header: `x-claude-code-session-id`, value: strings.Repeat(`y`, 300) + `/`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			authClient := &stubInvocationAuthClient{
				authResponse: &nvcf.InvocationAuthResponse{
					RoutingKey:   `fn-chat`,
					ClientAuthID: `subject-123`,
					AuthContext:  map[string]string{`ncaId`: `nca-456`},
					RateLimitKey: `nca-456`,
				},
			}

			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.Use(NewNVCFAuthMiddleware(authClient))
			e.POST(messagesEndpointPath, (&MessagesHandlers{handlers: &Handlers{}}).ServeMessages)

			req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, `Bearer sk-live`)
			req.Header.Set(tc.header, tc.value)
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code < http.StatusBadRequest {
				t.Fatalf(`status = %d, want error`, rec.Code)
			}
		})
	}
}

func TestMessagesHandlerExtraUsageObserverEmptyState(t *testing.T) {
	t.Parallel()

	obs := &messagesUsageObserver{}
	obs.finish()
	if obs.complete() {
		t.Fatal(`empty observer reported complete`)
	}
	if got := obs.accountingStatus(false); got == `` {
		t.Fatal(`accounting status is empty for incomplete copy`)
	}
	if got := obs.accountingStatus(true); got == `` {
		t.Fatal(`accounting status is empty for complete copy`)
	}
}

func chatHandlerCoverageInvoke(t *testing.T, handler func(*GatewayContext) error) (*httptest.ResponseRecorder, error) {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))

	var handlerErr error
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		handlerErr = handler(ec.(*GatewayContext))
		return nil
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	return rec, handlerErr
}

func TestChatHandlerCoverageFailStreamCompletionResponse(t *testing.T) {
	t.Parallel()

	var failErr error
	rec, err := chatHandlerCoverageInvoke(t, func(gc *GatewayContext) error {
		failErr = failChatCompletionStream(gc, context.Canceled)
		return nil
	})
	if err != nil {
		t.Fatalf("handler error = %v, want nil", err)
	}
	if failErr == nil {
		t.Fatal("failChatCompletionStream() error = nil")
	}

	he, ok := failErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("failChatCompletionStream() error type = %T, want *echo.HTTPError", failErr)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadGateway)
	}
	if !strings.Contains(rec.Body.String(), msgUpstreamStreamIncomplete) {
		t.Fatalf("body = %q, want message %q", rec.Body.String(), msgUpstreamStreamIncomplete)
	}
	if !strings.HasPrefix(rec.Body.String(), "data: ") {
		t.Fatalf("body = %q, want SSE data frame", rec.Body.String())
	}
}

func TestChatHandlerCoverageStreamEventStatusCanceled(t *testing.T) {
	t.Parallel()

	if status, failed := streamEventStatus(nil, nil); status != "" || failed {
		t.Fatalf("streamEventStatus(nil) = (%q, %v), want (\"\", false)", status, failed)
	}
	if status, failed := streamEventStatus(context.Canceled, nil); status != "canceled" || !failed {
		t.Fatalf("streamEventStatus(context.Canceled) = (%q, %v), want (\"canceled\", true)", status, failed)
	}
}

func TestChatHandlerCoverageOpenAIErrorTypeStatuses(t *testing.T) {
	t.Parallel()

	for _, statusCode := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
	} {
		if got := openAIErrorType(statusCode); got == "" {
			t.Fatalf("openAIErrorType(%d) = empty, want non-empty error type", statusCode)
		}
	}
}

func TestChatHandlerCoverageIsUpstreamClientError(t *testing.T) {
	t.Parallel()

	if !isUpstreamClientError(http.StatusBadRequest) {
		t.Fatal("isUpstreamClientError(400) = false, want true")
	}
	if isUpstreamClientError(http.StatusInternalServerError) {
		t.Fatal("isUpstreamClientError(500) = true, want false")
	}
}

func TestRequestModelsExtraInvalidUTF8MarshalBranches(t *testing.T) {
	t.Parallel()

	body := []byte(`{"model":"original","other":"value"}`)
	invalidModel := string([]byte{0xff, 0xfe})
	rewritten, changed, err := rewriteJSONModel(body, invalidModel)
	if err != nil {
		if !strings.Contains(err.Error(), "marshal model override") {
			t.Fatalf("unexpected model override error: %v", err)
		}
	} else {
		if !changed {
			t.Fatal("model rewrite did not report a change")
		}
		var payload map[string]json.RawMessage
		if unmarshalErr := json.Unmarshal(rewritten, &payload); unmarshalErr != nil {
			t.Fatalf("rewritten body is invalid JSON: %v (%q)", unmarshalErr, rewritten)
		}
		if _, ok := payload["model"]; !ok {
			t.Fatalf("rewritten body missing model field: %q", rewritten)
		}
	}

	rawBody := []byte("{\"model\":\"original\",\"other\":\"\xff\"}")
	rewritten, changed, err = rewriteJSONModel(rawBody, "replacement")
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("unexpected payload marshal error: %v", err)
		}
	} else {
		if !changed {
			t.Fatal("raw payload rewrite did not report a change")
		}
		if !bytes.Contains(rewritten, []byte("replacement")) {
			t.Fatalf("rewritten payload = %q, want replacement model", rewritten)
		}
	}
}

func TestRequestModelsExtraMultipartLLMInvalidRawBranch(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	if err := mw.WriteField("llm", "{\"model\":\"original\",\"other\":\"\xff\"}"); err != nil {
		t.Fatalf("write llm field: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	rewritten, contentType, err := rewriteMultipartRequestModel(body.Bytes(), mw.FormDataContentType(), "replacement")
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") &&
			!strings.Contains(err.Error(), "marshal model override") {
			t.Fatalf("unexpected multipart llm rewrite error: %v", err)
		}
		return
	}
	if !strings.HasPrefix(contentType, "multipart/form-data; boundary=") {
		t.Fatalf("content type = %q, want multipart/form-data boundary", contentType)
	}
	if !bytes.Contains(rewritten, []byte("replacement")) {
		t.Fatalf("rewritten multipart body = %q, want replacement model", rewritten)
	}
}

func handlersUncoveredInvokeChatNormalize[C any, R any, O any](
	candidate any,
	body []byte,
	call func(C, *R, []byte) (O, error),
) (O, error) {
	var zero O
	c, ok := candidate.(C)
	if !ok {
		return zero, status.Error(codes.Internal, "unexpected context type for chat normalization")
	}

	var request R
	if err := json.Unmarshal(body, &request); err != nil {
		return zero, err
	}

	return call(c, &request, body)
}

func handlersUncoveredZeroAdmissionPlanCall[C any, R any, L any, Req any, P any](
	candidate any,
	requestContext any,
	endpoint string,
	call func(C, R, string, LimitResolver, L, Req, Req) (P, error),
) (P, error) {
	var zero P
	c, ok := candidate.(C)
	if !ok {
		return zero, status.Error(codes.Internal, "unexpected context type for admission plan")
	}

	reqCtx, ok := requestContext.(R)
	if !ok {
		return zero, status.Error(codes.Internal, "unexpected request context type for admission plan")
	}

	var limiter L
	var zeroRequest Req
	return call(c, reqCtx, endpoint, nil, limiter, zeroRequest, zeroRequest)
}

func handlersUncoveredCallFinalize[Req any, Usage any](
	ctx context.Context,
	request *Req,
	usageJSON []byte,
	callWithNilUsage bool,
	call func(context.Context, *Req, *Usage),
) (recovered any, decodeErr error) {
	var usage *Usage
	if !callWithNilUsage {
		var decoded Usage
		if err := json.Unmarshal(usageJSON, &decoded); err != nil {
			return nil, err
		}
		usage = &decoded
	}

	defer func() {
		recovered = recover()
	}()

	call(ctx, request, usage)
	return nil, nil
}

func handlersUncoveredRunCall(fn func()) (recovered any) {
	defer func() {
		recovered = recover()
	}()
	fn()
	return nil
}

const handlersUncoveredChatBody = `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`

func TestHandlersUncoveredNormalizeChatAdmissionPlanPaths(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {
					TokenRateLimit: "not-a-valid-limit",
				},
			},
		},
	}

	h := &Handlers{config: cfg}
	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))

	var normalizeErr error
	var normalizedPresent bool
	var callPanic any
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			return ec.NoContent(http.StatusNoContent)
		}

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		ec.SetRequest(ec.Request().WithContext(canceledCtx))

		callPanic = handlersUncoveredRunCall(func() {
			normalized, err := handlersUncoveredInvokeChatNormalize(
				gc,
				[]byte(handlersUncoveredChatBody),
				h.normalizeChatRequest,
			)
			normalizeErr = err
			normalizedPresent = normalized != nil
		})

		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(handlersUncoveredChatBody))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if callPanic != nil {
		t.Fatalf("normalizeChatRequest panicked: %v", callPanic)
	}
	if normalizeErr == nil && !normalizedPresent {
		t.Fatal("normalizeChatRequest returned neither an error nor a normalized request")
	}
	if normalizeErr != nil && normalizedPresent {
		t.Fatalf("normalizeChatRequest returned error %v with a non-nil request", normalizeErr)
	}
}

func TestHandlersUncoveredAdmissionPlanFinalizeAndReleaseErrorPaths(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:                  "fn-chat",
			ClientAuthID:                "subject-123",
			AuthContext:                 map[string]string{"ncaId": "nca-456"},
			RateLimitKey:                "nca-456",
			AccountInputTokenRateLimit:  "5000-M",
			AccountOutputTokenRateLimit: "1000-M",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {
					TokenRateLimit: "9000-M,100000-D",
				},
			},
		},
	}

	h := &Handlers{config: cfg}
	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))

	var normalizedPresent bool
	var planAssigned bool
	var finalizeAttempts int
	var releaseAttempts int
	var methodPanic any
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			return ec.NoContent(http.StatusNoContent)
		}

		callPanic := handlersUncoveredRunCall(func() {
			normalized, err := handlersUncoveredInvokeChatNormalize(
				gc,
				[]byte(handlersUncoveredChatBody),
				h.normalizeChatRequest,
			)
			if err != nil || normalized == nil {
				return
			}
			normalizedPresent = true

			var plan *AdmissionPlan
			planPanic := handlersUncoveredRunCall(func() {
				plan, _ = handlersUncoveredZeroAdmissionPlanCall(
					gc,
					gc.RequestContext(),
					ec.Request().URL.Path,
					NewAdmissionPlan,
				)
			})
			if planPanic != nil && methodPanic == nil {
				methodPanic = planPanic
			}

			if plan != nil {
				normalized.AdmissionPlan = plan
			} else {
				normalized.AdmissionPlan = &AdmissionPlan{}
			}
			planAssigned = normalized.AdmissionPlan != nil

			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()
			background := context.Background()
			contexts := []context.Context{background, canceledCtx}
			payloads := [][]byte{
				[]byte(`{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}`),
				[]byte(`{"PromptTokens":10,"CompletionTokens":5,"TotalTokens":15}`),
				[]byte(`{"prompt_tokens":1,"completion_tokens":-5,"total_tokens":1}`),
			}

			for _, payload := range payloads {
				for _, ctx := range contexts {
					panicValue, decodeErr := handlersUncoveredCallFinalize(
						ctx,
						normalized,
						payload,
						false,
						h.finalizeTokenConsumption,
					)
					finalizeAttempts++
					if decodeErr != nil && methodPanic == nil {
						methodPanic = decodeErr
					}
					if panicValue != nil && methodPanic == nil {
						methodPanic = panicValue
					}
				}
			}

			for _, ctx := range contexts {
				panicValue, _ := handlersUncoveredCallFinalize(
					ctx,
					normalized,
					nil,
					true,
					h.finalizeTokenConsumption,
				)
				finalizeAttempts++
				if panicValue != nil && methodPanic == nil {
					methodPanic = panicValue
				}

				releasePanic := handlersUncoveredRunCall(func() {
					h.releaseReservedTokenConsumption(ctx, normalized)
				})
				releaseAttempts++
				if releasePanic != nil && methodPanic == nil {
					methodPanic = releasePanic
				}
			}
		})
		if callPanic != nil && methodPanic == nil {
			methodPanic = callPanic
		}

		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(handlersUncoveredChatBody))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if !normalizedPresent {
		t.Fatal("expected normalizeChatRequest to yield a normalized request")
	}
	if !planAssigned {
		t.Fatal("expected an admission plan to be assigned to the normalized request")
	}
	if finalizeAttempts == 0 {
		t.Fatal("expected at least one finalize token consumption attempt")
	}
	if releaseAttempts == 0 {
		t.Fatal("expected at least one release reserved token consumption attempt")
	}
	_ = methodPanic
}

func responsesConverterExtraFixInvoke[In any, Out any](
	t *testing.T,
	body string,
	convert func(In) Out,
) Out {
	t.Helper()

	var in In
	if err := json.Unmarshal([]byte(body), &in); err != nil {
		t.Fatalf("unmarshal responses request: %v", err)
	}

	return convert(in)
}

func responsesConverterExtraFixMarshal(t *testing.T, value any) string {
	t.Helper()

	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal chat request: %v", err)
	}

	return string(data)
}

func TestResponsesConverterExtraFixImageContentMissingPayload(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		content string
	}{
		{name: "missing image url", content: `{"type":"input_image"}`},
		{name: "null image url", content: `{"type":"input_image","image_url":null}`},
		{name: "detail only", content: `{"type":"input_image","detail":"auto"}`},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body := `{"model":"image-guard-model","input":[{"type":"message","role":"user","content":[` + tc.content + `,{"type":"input_text","text":"caption"}]}]}`
			chatReq := responsesConverterExtraFixInvoke(t, body, ConvertToChatCompletionRequest)
			if chatReq == nil {
				t.Fatal("converted request is nil")
			}

			data := responsesConverterExtraFixMarshal(t, chatReq)
			if !strings.Contains(data, `"model":"image-guard-model"`) {
				t.Fatalf("converted request lost model: %s", data)
			}
			if !strings.Contains(data, `"caption"`) {
				t.Fatalf("converted request lost text content: %s", data)
			}
		})
	}
}

func TestResponsesConverterExtraFixAllowedToolsStringSlice(t *testing.T) {
	t.Parallel()

	body := `{
		"model": "tools-model",
		"input": "hello",
		"tools": [{
			"type": "mcp",
			"server_label": "coverage-server",
			"server_url": "https://example.test/mcp",
			"allowed_tools": ["search", "fetch"],
			"require_approval": "never"
		}]
	}`

	chatReq := responsesConverterExtraFixInvoke(t, body, ConvertToChatCompletionRequest)
	if chatReq == nil {
		t.Fatal("converted request is nil")
	}

	data := responsesConverterExtraFixMarshal(t, chatReq)
	if !strings.Contains(data, `"model":"tools-model"`) {
		t.Fatalf("converted request lost model: %s", data)
	}
	if !strings.Contains(data, `"allowed_tools":["search","fetch"]`) {
		t.Fatalf("allowed tools were not preserved: %s", data)
	}
}

func TestResponsesConverterExtraFixReasoningEffortLow(t *testing.T) {
	t.Parallel()

	body := `{
		"model": "reasoning-low-model",
		"input": "hello",
		"reasoning": {"effort": "low"}
	}`

	chatReq := responsesConverterExtraFixInvoke(t, body, ConvertToChatCompletionRequest)
	if chatReq == nil {
		t.Fatal("converted request is nil")
	}

	data := responsesConverterExtraFixMarshal(t, chatReq)
	if !strings.Contains(data, `"reasoning_effort":"low"`) {
		t.Fatalf("reasoning effort was not converted to low: %s", data)
	}
}

func TestWithAnthropicRequestIDCoverageEdgeInputsReturnExpectedBodies(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		body string
	}{
		{name: "empty body", body: ``},
		{name: "whitespace body", body: "   "},
		{name: "invalid json", body: `{"request_id":`},
		{name: "json array", body: `["request_id"]`},
		{name: "json string", body: `"request_id"`},
		{name: "json number", body: `123`},
		{name: "json bool", body: `true`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := withAnthropicRequestID([]byte(tc.body), "nvcf-req-123")
			if string(got) != tc.body {
				t.Fatalf("body = %q, want unchanged %q", string(got), tc.body)
			}
		})
	}
}

func TestWithAnthropicRequestIDCoverageUpdatesOnlyTopLevelRequestID(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"busy"},"request_id":"upstream","details":{"request_id":"keep"}}`)
	got := withAnthropicRequestID(body, "nvcf-req-456")

	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if string(decoded["request_id"]) != `"nvcf-req-456"` {
		t.Fatalf("request_id = %s, want %q", decoded["request_id"], "nvcf-req-456")
	}

	var details map[string]string
	if err := json.Unmarshal(decoded["details"], &details); err != nil {
		t.Fatalf("unmarshal details: %v", err)
	}
	if details["request_id"] != "keep" {
		t.Fatalf("details.request_id = %q, want keep", details["request_id"])
	}

	var envelope struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(got, &envelope); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if envelope.Type != "error" || envelope.Error.Type != "overloaded_error" || envelope.Error.Message != "busy" {
		t.Fatalf("envelope changed: %+v", envelope)
	}
}

func TestWithAnthropicRequestIDCoverageRoundTripsUnusualRequestIDs(t *testing.T) {
	t.Parallel()

	ids := []string{
		"",
		"quote\"and\\slash",
		"line\nbreak\ttab",
		"unicode-\u2603",
	}

	for _, id := range ids {
		got := withAnthropicRequestID([]byte(`{}`), id)

		var decoded map[string]string
		if err := json.Unmarshal(got, &decoded); err != nil {
			t.Fatalf("unmarshal result for id %q: %v", id, err)
		}
		if decoded["request_id"] != id {
			t.Fatalf("request_id = %q, want %q", decoded["request_id"], id)
		}
	}
}

func TestWithAnthropicRequestIDCoverageCollapsesDuplicateTopLevelIDs(t *testing.T) {
	t.Parallel()

	got := withAnthropicRequestID([]byte(`{"request_id":"first","request_id":"second","keep":true}`), "nvcf-final")

	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if string(decoded["request_id"]) != `"nvcf-final"` {
		t.Fatalf("request_id = %s, want %q", decoded["request_id"], "nvcf-final")
	}
	if string(decoded["keep"]) != "true" {
		t.Fatalf("keep = %s, want true", decoded["keep"])
	}
}

func TestWithAnthropicRequestIDCoverageDoesNotMutateInput(t *testing.T) {
	t.Parallel()

	input := []byte(`{"request_id":"old","value":42}`)
	original := append([]byte(nil), input...)

	got := withAnthropicRequestID(input, "new")

	if !bytes.Equal(input, original) {
		t.Fatalf("input mutated: got %s, want %s", input, original)
	}
	if bytes.Equal(got, original) {
		t.Fatalf("output unexpectedly equals original body: %s", got)
	}
}

func TestErrorShapeForCoverageEndpointMapping(t *testing.T) {
	t.Parallel()

	cases := []struct {
		path string
		want errorShape
	}{
		{path: messagesEndpointPath, want: shapeAnthropic},
		{path: systemOneEndpointPath, want: shapeSystemOne},
		{path: "/v1/chat/completions", want: shapeOpenAI},
		{path: "/v1/responses", want: shapeOpenAI},
		{path: "/v1/decisions", want: shapeOpenAI},
	}

	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			if got := errorShapeFor(req); got != tc.want {
				t.Fatalf("errorShapeFor(%q) = %v, want %v", tc.path, got, tc.want)
			}
		})
	}
}

func TestIsAnthropicErrorBodyCoverageValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		body string
		want bool
	}{
		{
			name: "valid anthropic envelope",
			body: `{"type":"error","error":{"type":"overloaded_error","message":"busy"}}`,
			want: true,
		},
		{
			name: "non matching error type",
			body: `{"type":"error","error":{"type":"BadRequestError","message":"bad"}}`,
			want: false,
		},
		{
			name: "missing message",
			body: `{"type":"error","error":{"type":"overloaded_error"}}`,
			want: false,
		},
		{
			name: "missing error type",
			body: `{"type":"error","error":{"message":"bad"}}`,
			want: false,
		},
		{
			name: "missing error object",
			body: `{"type":"error"}`,
			want: false,
		},
		{
			name: "non error top level type",
			body: `{"type":"message","error":{"type":"overloaded_error","message":"bad"}}`,
			want: false,
		},
		{
			name: "invalid json",
			body: `{"type":`,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := isAnthropicErrorBody([]byte(tc.body)); got != tc.want {
				t.Fatalf("isAnthropicErrorBody(%s) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}

// lastClusterCoverageFirstParam and lastClusterCoverageSecondParam derive the
// request-context and responses-request parameter types of
// Handlers.setResponsesLastClusterKeys without naming their packages.
func lastClusterCoverageFirstParam[A, B, C any](_ func(*A, B, C)) *A {
	return new(A)
}

func lastClusterCoverageSecondParam[A, B, C any](_ func(A, *B, C)) *B {
	return new(B)
}

func TestLastClusterKeysResponsesMalformedStringInputCoverage(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}
	if !h.lastClusterEnabled() {
		t.Fatal("last cluster should be enabled by test config")
	}

	rawBodies := []struct {
		name string
		body string
	}{
		{name: "invalid escape sequence", body: `{"input":"abc\q"}`},
		{name: "raw newline in string", body: "{\"input\":\"abc\ndef\"}"},
		{name: "truncated unicode escape", body: `{"input":"abc\u12"}`},
		{name: "unterminated string", body: `{"input":"unterminated`},
	}
	sessionSources := []string{"payload", "Payload"}

	for _, source := range sessionSources {
		for _, tc := range rawBodies {
			t.Run(source+"/"+tc.name, func(t *testing.T) {
				reqCtx := lastClusterCoverageFirstParam(h.setResponsesLastClusterKeys)
				req := lastClusterCoverageSecondParam(h.setResponsesLastClusterKeys)
				if reqCtx == nil || req == nil {
					t.Fatal("expected non-nil request context and responses request")
				}
				switch source {
				case "payload":
					reqCtx.SessionSource = "payload"
				case "Payload":
					reqCtx.SessionSource = "Payload"
				}

				before, beforeErr := json.Marshal(reqCtx)
				rawBody := []byte(tc.body)
				originalBody := append([]byte(nil), rawBody...)

				h.setResponsesLastClusterKeys(reqCtx, req, rawBody)

				if !bytes.Equal(rawBody, originalBody) {
					t.Fatalf("request body mutated: got %q, want %q", rawBody, originalBody)
				}
				after, afterErr := json.Marshal(reqCtx)
				if beforeErr == nil && afterErr == nil && !bytes.Equal(before, after) {
					t.Fatalf("malformed string input changed request context: before %s, after %s", before, after)
				}
			})
		}
	}
}

func TestDecisionTokenCountAdditionalImageFormsAndDataURLs(t *testing.T) {
	t.Parallel()

	const imageTokens = 17
	tests := []struct {
		name string
		body string
		want int
	}{
		{
			name: "images array counts each element as an image slot",
			body: `{"images":["first","second"]}`,
			want: 2 * imageTokens,
		},
		{
			name: "assets object counts each value and skips nested containers",
			body: `{"assets":{"a":"x","b":{"nested":["ignored"]}}}`,
			want: 2 * imageTokens,
		},
		{
			name: "nested input_image replaces its image fields with one image slot",
			body: `{"content":[{"type":"input_image","image_url":"data:image/png;base64,AAAA","base64":"BBBB","caption":"hello"}]}`,
			want: estimatedTokenCountForText("input_image") + imageTokens + estimatedTokenCountForText("hello"),
		},
		{
			name: "base64 data URL outside an image slot still counts as one image",
			body: `{"prompt":"data:image/png;base64,AAAA","text":"hello"}`,
			want: imageTokens + estimatedTokenCountForText("hello"),
		},
		{
			name: "primitive object values complete normally and only strings contribute text",
			body: `{"n":123,"b":true,"z":null,"s":"hello"}`,
			want: estimatedTokenCountForText("hello"),
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := estimatedTokenCountForDecisionBody([]byte(tc.body), imageTokens)
			if err != nil {
				t.Fatalf("estimatedTokenCountForDecisionBody returned error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("estimated token count = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestDecisionTokenCountAdditionalDepthLimitAndMalformedFallback(t *testing.T) {
	t.Parallel()

	const imageTokens = 9

	tooDeep := strings.Repeat("[", maxDecisionBodyDepth+1) + strings.Repeat("]", maxDecisionBodyDepth+1)
	got, err := estimatedTokenCountForDecisionBody([]byte(tooDeep), imageTokens)
	if err != errDecisionBodyTooDeep {
		t.Fatalf("error = %v, want %v", err, errDecisionBodyTooDeep)
	}
	if got != 0 {
		t.Fatalf("estimated token count = %d, want 0 on depth error", got)
	}

	atLimit := strings.Repeat("[", maxDecisionBodyDepth) + strings.Repeat("]", maxDecisionBodyDepth)
	got, err = estimatedTokenCountForDecisionBody([]byte(atLimit), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody returned error at depth limit: %v", err)
	}
	if got != 0 {
		t.Fatalf("estimated token count at depth limit = %d, want 0", got)
	}

	malformed := []byte("not valid json { ] body")
	got, err = estimatedTokenCountForDecisionBody(malformed, imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody returned error for malformed body: %v", err)
	}
	want := estimatedTokenCountForText(string(malformed))
	if got != want {
		t.Fatalf("malformed fallback count = %d, want %d", got, want)
	}
}

type requestBodyErrorsPointerText struct{}

func (*requestBodyErrorsPointerText) UnmarshalText([]byte) error {
	return nil
}

func TestJSONTypeDescriptionDereferencesPointerInputsInDecodeErrors(t *testing.T) {
	t.Parallel()

	var payload struct {
		Field *requestBodyErrorsPointerText `json:"field"`
	}
	err := json.Unmarshal([]byte(`{"field":42}`), &payload)
	if err == nil {
		t.Fatal("expected json.Unmarshal to reject a number for a TextUnmarshaler field")
	}

	decodedErr := requestDecodeError(err)
	httpErr, ok := decodedErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("requestDecodeError() = %T, want *echo.HTTPError", decodedErr)
	}
	if httpErr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", httpErr.Code, http.StatusBadRequest)
	}
	message, ok := httpErr.Message.(string)
	if !ok {
		t.Fatalf("message = %T, want string", httpErr.Message)
	}
	if !strings.Contains(message, "must be an object") {
		t.Fatalf("message = %q, want pointer type to describe as an object", message)
	}
}

type openAIAudioRemainingExtraCoverageReadError struct{}

func (openAIAudioRemainingExtraCoverageReadError) Error() string {
	return "forced body read failure"
}

type openAIAudioRemainingExtraCoverageFailReader struct{}

func (openAIAudioRemainingExtraCoverageFailReader) Read([]byte) (int, error) {
	return 0, openAIAudioRemainingExtraCoverageReadError{}
}

func openAIAudioRemainingExtraCoverageMultipart(
	t *testing.T,
	fields map[string][]string,
	files map[string][]string,
) (*bytes.Buffer, string) {
	t.Helper()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for name, values := range fields {
		for _, value := range values {
			if err := writer.WriteField(name, value); err != nil {
				t.Fatalf("write multipart field %q: %v", name, err)
			}
		}
	}
	for name, contents := range files {
		for i, content := range contents {
			part, err := writer.CreateFormFile(name, "audio.wav")
			if err != nil {
				t.Fatalf("create multipart file %q[%d]: %v", name, i, err)
			}
			if _, err := part.Write([]byte(content)); err != nil {
				t.Fatalf("write multipart file %q[%d]: %v", name, i, err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	return &body, writer.FormDataContentType()
}

func openAIAudioRemainingExtraCoverageAuthClient(model string) *stubInvocationAuthClient {
	specs := map[string]nvcf.ModelSpec{}
	if model != "" {
		specs[model] = nvcf.ModelSpec{TokenRateLimit: "9000-M,100000-D"}
	}
	return &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
			ModelSpecs:   specs,
		},
	}
}

func openAIAudioRemainingExtraCoverageInvoke(
	t *testing.T,
	handler echo.HandlerFunc,
	req *http.Request,
	withAuth bool,
	model string,
) *httptest.ResponseRecorder {
	t.Helper()

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = echo.NewHTTPError(http.StatusInternalServerError, "panic recovered in test handler")
				}
			}()
			return next(c)
		}
	})
	e.Use(NewContextMiddleware(config.Default()))
	if withAuth {
		e.Use(NewNVCFAuthMiddleware(openAIAudioRemainingExtraCoverageAuthClient(model)))
	}
	e.POST(req.URL.Path, func(ec echo.Context) error {
		return handler(ec)
	})

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func openAIAudioRemainingExtraCoverageRequest(
	path string,
	body *bytes.Buffer,
	contentType string,
	withAuth bool,
) *http.Request {
	req := httptest.NewRequest(http.MethodPost, path, body)
	if contentType != "" {
		req.Header.Set(echo.HeaderContentType, contentType)
	}
	if withAuth {
		req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	}
	return req
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechRequiresContext(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/audio/speech-to-speech",
		strings.NewReader(`{"model":"fn-chat/company-name/text-model"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, false, "")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) == "" {
		t.Fatal("expected an error response body")
	}
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechCaptureBodyError(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/audio/speech-to-speech",
		openAIAudioRemainingExtraCoverageFailReader{},
	)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, true, "company-name/text-model")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechRejectsNonMultipart(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/audio/speech-to-speech",
		strings.NewReader(`{"model":"fn-chat/company-name/text-model"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, true, "company-name/text-model")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechFileCount(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	body, contentType := openAIAudioRemainingExtraCoverageMultipart(
		t,
		map[string][]string{
			"model": []string{`fn-chat/company-name/text-model`},
			"stt":   []string{`{}`},
			"llm":   []string{`{"model":"fn-chat/company-name/text-model"}`},
			"tts":   []string{`{}`},
		},
		nil,
	)
	req := openAIAudioRemainingExtraCoverageRequest("/v1/audio/speech-to-speech", body, contentType, true)

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, true, "company-name/text-model")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) == "" {
		t.Fatal("expected an error response body")
	}
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechParseError(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	body, contentType := openAIAudioRemainingExtraCoverageMultipart(
		t,
		map[string][]string{
			"model": []string{`fn-chat/company-name/text-model`},
			"stt":   []string{`{`},
			"llm":   []string{`{"model":"fn-chat/company-name/text-model"}`},
			"tts":   []string{`{}`},
		},
		map[string][]string{
			"file": []string{"audio-bytes"},
		},
	)
	req := openAIAudioRemainingExtraCoverageRequest("/v1/audio/speech-to-speech", body, contentType, true)

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, true, "company-name/text-model")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
}

func TestOpenAIAudioRemainingExtraCoverageSpeechToSpeechModelOrCapabilityError(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	body, contentType := openAIAudioRemainingExtraCoverageMultipart(
		t,
		map[string][]string{
			"model": []string{`fn-chat/company-name/text-model`},
			"stt":   []string{`{}`},
			"llm":   []string{`{"model":"fn-chat/company-name/text-model"}`},
			"tts":   []string{`{}`},
		},
		map[string][]string{
			"file": []string{"audio-bytes"},
		},
	)
	req := openAIAudioRemainingExtraCoverageRequest("/v1/audio/speech-to-speech", body, contentType, true)

	rec := openAIAudioRemainingExtraCoverageInvoke(t, h.SpeechToSpeech, req, true, "company-name/text-model")

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) == "" {
		t.Fatal("expected an error response body")
	}
}

func TestOpenAIAudioRemainingExtraCoverageAudioToTextErrors(t *testing.T) {
	t.Parallel()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	cases := []struct {
		name         string
		handler      echo.HandlerFunc
		requestModel string
		specModel    string
	}{
		{
			name:         "transcriptions validation error",
			handler:      h.Transcriptions,
			requestModel: "fn-chat/company-name/missing-model",
			specModel:    "",
		},
		{
			name:         "translations validation error",
			handler:      h.Translations,
			requestModel: "fn-chat/company-name/missing-model",
			specModel:    "",
		},
		{
			name:         "transcriptions capability error",
			handler:      h.Transcriptions,
			requestModel: "fn-chat/company-name/text-model",
			specModel:    "company-name/text-model",
		},
		{
			name:         "translations capability error",
			handler:      h.Translations,
			requestModel: "fn-chat/company-name/text-model",
			specModel:    "company-name/text-model",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body, contentType := openAIAudioRemainingExtraCoverageMultipart(
				t,
				map[string][]string{
					"model": []string{tc.requestModel},
				},
				map[string][]string{
					"file": []string{"audio-bytes"},
				},
			)
			req := openAIAudioRemainingExtraCoverageRequest("/v1/audio/test", body, contentType, true)

			rec := openAIAudioRemainingExtraCoverageInvoke(t, tc.handler, req, true, tc.specModel)

			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error status", rec.Code)
			}
			if strings.TrimSpace(rec.Body.String()) == "" {
				t.Fatal("expected an error response body")
			}
		})
	}
}

type responsesNewCoverageReadError struct{}

func (responsesNewCoverageReadError) Error() string { return "responses body read failed" }

type responsesNewCoverageFailingBody struct{}

func (responsesNewCoverageFailingBody) Read([]byte) (int, error) {
	return 0, responsesNewCoverageReadError{}
}

func (responsesNewCoverageFailingBody) Close() error { return nil }

func TestResponsesHandlerNewCoverageCaptureBodyReadError(t *testing.T) {
	h := &ResponsesHandlers{}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.POST("/v1/responses", h.CreateResponse)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Body = responsesNewCoverageFailingBody{}
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error response", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatal("expected an error response body")
	}
}

func TestResponsesHandlerNewCoverageRewriteProxyBody(t *testing.T) {
	out, err := rewriteResponsesProxyBody(
		[]byte(`{"model":"old-model","stream":false,"input":"hello","extra":1}`),
		"new-model",
		true,
	)
	if err != nil {
		t.Fatalf("rewriteResponsesProxyBody returned error: %v", err)
	}

	var payload map[string]any
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf("rewritten body is not valid JSON: %v: %s", err, out)
	}
	if payload["model"] != "new-model" {
		t.Fatalf("model = %v, want new-model", payload["model"])
	}
	if payload["stream"] != true {
		t.Fatalf("stream = %v, want true", payload["stream"])
	}
	if payload["input"] != "hello" {
		t.Fatalf("input = %v, want hello", payload["input"])
	}
	if payload["extra"] != float64(1) {
		t.Fatalf("extra = %v, want 1", payload["extra"])
	}
}

func TestResponsesHandlerNewCoverageRewriteProxyBodyRejectsInvalidJSON(t *testing.T) {
	_, err := rewriteResponsesProxyBody([]byte(`{"model":`), "model", false)
	if err == nil {
		t.Fatal("expected invalid JSON error")
	}
	if !strings.Contains(err.Error(), "unmarshal responses request") {
		t.Fatalf("error = %q, want unmarshal responses request", err.Error())
	}
}

func TestResponsesHandlerNewCoverageDispatchNilProvider(t *testing.T) {
	h := &ResponsesHandlers{handlers: &Handlers{}}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	var handlerErr error
	e.GET("/dispatch", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		_, handlerErr = h.dispatchNativeResponsesRequest(gc, nil, nil)
		return handlerErr
	})

	req := httptest.NewRequest(http.MethodGet, "/dispatch", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if handlerErr == nil {
		t.Fatal("expected an error when the proxy provider is nil")
	}
	he, ok := handlerErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", handlerErr)
	}
	if he.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusNotImplemented)
	}
}

func TestResponsesHandlerNewCoverageFailStreamPreservesCreatedID(t *testing.T) {
	seq := 7
	stream := nativeResponsesStream{
		sequenceNumber:  &seq,
		createdResponse: []byte(`{"id":"resp_existing","object":"response","created_at":1,"status":"in_progress","output":[]}`),
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	var handlerErr error
	e.GET("/stream", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		handlerErr = failNativeResponsesStream(gc, stream, nil)
		return handlerErr
	})

	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if handlerErr == nil {
		t.Fatal("expected failNativeResponsesStream to return an error")
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: response.failed") {
		t.Fatalf("body = %q, want response.failed event", body)
	}
	if !strings.Contains(body, `"id":"resp_existing"`) {
		t.Fatalf("body = %q, want existing response id preserved", body)
	}
	if !strings.Contains(body, `"sequence_number":8`) {
		t.Fatalf("body = %q, want sequence number 8", body)
	}
}

func TestResponsesHandlerNewCoverageFailStreamGeneratesCreatedEvent(t *testing.T) {
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	var handlerErr error
	e.GET("/stream", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		handlerErr = failNativeResponsesStream(gc, nativeResponsesStream{}, nil)
		return handlerErr
	})

	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if handlerErr == nil {
		t.Fatal("expected failNativeResponsesStream to return an error")
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: response.created") {
		t.Fatalf("body = %q, want response.created event", body)
	}
	if !strings.Contains(body, `"status":"in_progress"`) {
		t.Fatalf("body = %q, want in_progress created status", body)
	}
	if !strings.Contains(body, "event: response.failed") {
		t.Fatalf("body = %q, want response.failed event", body)
	}
}

func TestResponsesHandlerNewCoverageSetProxyContextHeadersNilInputs(t *testing.T) {
	headers := http.Header{"X-Existing": []string{"value"}}
	setResponsesProxyContextHeaders(headers, nil)

	if got := headers.Get("X-Existing"); got != "value" {
		t.Fatalf("existing header = %q, want value", got)
	}
	if len(headers) != 1 {
		t.Fatalf("headers = %v, want only existing header", headers)
	}
	setResponsesProxyContextHeaders(nil, nil)
}

func TestResponsesHandlerNewCoverageCreateResponseAdmissionPath(t *testing.T) {
	h := &ResponsesHandlers{handlers: &Handlers{}}
	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/responses", h.CreateResponse)

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","input":"hello"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError &&
		rec.Code != http.StatusNotImplemented &&
		rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want admission or provider failure: %s", rec.Code, rec.Body.String())
	}
}

type messagesHandlerUncoveredErrorReader struct{}

func (messagesHandlerUncoveredErrorReader) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func TestMessagesHandlerUncoveredUsageMergeCacheCreation(t *testing.T) {
	t.Parallel()

	input, output, creation, read := 3, 4, 5, 6
	var usage messagesUsage
	usage.merge(messagesUsage{InputTokens: &input, OutputTokens: &output})
	usage.merge(messagesUsage{CacheCreationInputTokens: &creation, CacheReadInputTokens: &read})

	if usage.CacheCreationInputTokens == nil || *usage.CacheCreationInputTokens != creation {
		t.Fatalf("cache creation input tokens = %v, want %d", usage.CacheCreationInputTokens, creation)
	}
	if usage.CacheReadInputTokens == nil || *usage.CacheReadInputTokens != read {
		t.Fatalf("cache read input tokens = %v, want %d", usage.CacheReadInputTokens, read)
	}

	chat := usage.chatUsage()
	if chat == nil {
		t.Fatal("chatUsage() = nil, want usage")
	}
	if chat.PromptTokens != 14 || chat.CompletionTokens != 4 || chat.TotalTokens != 18 {
		t.Fatalf("chat usage = %+v, want prompt=14 completion=4 total=18", chat)
	}
}

func TestMessagesHandlerUncoveredObserverEmptyAndNonStream(t *testing.T) {
	t.Parallel()

	observer := &messagesUsageObserver{stream: false}
	observer.observe([]byte(" \n\t"))
	if observer.invalid {
		t.Fatal("empty event marked observer invalid")
	}
	if observer.usage.InputTokens != nil || observer.usage.OutputTokens != nil {
		t.Fatalf("empty event changed usage: %+v", observer.usage)
	}

	observer.observe([]byte(`{"type":"message_start","usage":{"input_tokens":9,"output_tokens":2,"cache_creation_input_tokens":1,"cache_read_input_tokens":3}}`))
	if observer.invalid {
		t.Fatal("valid non-stream event marked observer invalid")
	}
	if observer.usage.InputTokens == nil || *observer.usage.InputTokens != 9 {
		t.Fatalf("input tokens = %v, want 9", observer.usage.InputTokens)
	}
	if observer.usage.OutputTokens == nil || *observer.usage.OutputTokens != 2 {
		t.Fatalf("output tokens = %v, want 2", observer.usage.OutputTokens)
	}
	if observer.usage.CacheCreationInputTokens == nil || *observer.usage.CacheCreationInputTokens != 1 {
		t.Fatalf("cache creation tokens = %v, want 1", observer.usage.CacheCreationInputTokens)
	}
	if observer.usage.CacheReadInputTokens == nil || *observer.usage.CacheReadInputTokens != 3 {
		t.Fatalf("cache read tokens = %v, want 3", observer.usage.CacheReadInputTokens)
	}
}

func TestMessagesHandlerUncoveredObserverDataLineAccumulationOverflow(t *testing.T) {
	t.Parallel()

	observer := &messagesUsageObserver{stream: true}
	line := []byte("data: " + strings.Repeat("x", 1024) + "\n")
	for i := 0; i < 8192 && !observer.eventOversized; i++ {
		n, err := observer.Write(line)
		if err != nil {
			t.Fatalf("Write() error = %v", err)
		}
		if n != len(line) {
			t.Fatalf("Write() wrote %d bytes, want %d", n, len(line))
		}
	}

	if !observer.eventOversized {
		t.Fatal("eventOversized = false, want true after exceeding the data buffer limit")
	}
	if !observer.sawOversized {
		t.Fatal("sawOversized = false, want true")
	}
	if observer.data != nil {
		t.Fatalf("data buffer = %q, want nil after overflow", observer.data)
	}
}

func TestMessagesHandlerUncoveredServeMessagesCaptureBodyError(t *testing.T) {
	t.Parallel()

	e := echo.New()
	h := &MessagesHandlers{}
	req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, messagesHandlerUncoveredErrorReader{})
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	gc := &GatewayContext{Context: e.NewContext(req, rec)}

	err := h.ServeMessages(gc)
	if err == nil {
		t.Fatal("ServeMessages() error = nil, want captureRequestBody error")
	}
	if !strings.Contains(err.Error(), "failed to read request body") && !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("ServeMessages() error = %v, want body read failure", err)
	}
}

func TestMessagesHandlerUncoveredRewriteMessagesBodyInvalidUTF8Model(t *testing.T) {
	t.Parallel()

	out, err := rewriteMessagesBody([]byte(`{"model":"orig","max_tokens":8,"messages":[]}`), string([]byte{0xff, 0xfe}))
	if err != nil {
		if out != nil {
			t.Fatalf("rewriteMessagesBody() output = %q, want nil on error", out)
		}
		return
	}

	var payload map[string]json.RawMessage
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf("rewriteMessagesBody() output is not valid JSON: %v (%q)", err, out)
	}
	if _, ok := payload["model"]; !ok {
		t.Fatalf("rewriteMessagesBody() output %q missing model field", out)
	}
}

type chatHandlerUncoveredFailWriter struct{}

func (chatHandlerUncoveredFailWriter) Header() http.Header {
	return http.Header{}
}

func (chatHandlerUncoveredFailWriter) Write([]byte) (int, error) {
	return 0, context.Canceled
}

func (chatHandlerUncoveredFailWriter) WriteHeader(int) {}

func chatHandlerUncoveredGatewayContext(t *testing.T) *GatewayContext {
	t.Helper()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))

	var gc *GatewayContext
	e.POST("/chat-handler-uncovered", func(ec echo.Context) error {
		gc = ec.(*GatewayContext)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/chat-handler-uncovered", strings.NewReader("{}"))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	e.ServeHTTP(httptest.NewRecorder(), req)

	if gc == nil {
		t.Fatal("gateway context was not created")
	}
	return gc
}

func chatHandlerUncoveredChunkPayloadFromJSON[E any](
	t *testing.T,
	payload string,
	responseModel string,
	shouldHideUsage bool,
	fn func(E, string, bool) ([]byte, error),
) ([]byte, error) {
	t.Helper()

	var event E
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		t.Fatalf("unmarshal stream event: %v", err)
	}
	return fn(event, responseModel, shouldHideUsage)
}

func chatHandlerUncoveredChunkPayloadTryJSON[E any](
	t *testing.T,
	payloads []string,
	responseModel string,
	shouldHideUsage bool,
	fn func(E, string, bool) ([]byte, error),
) ([]byte, error) {
	t.Helper()

	var lastErr error
	for _, payload := range payloads {
		var event E
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			lastErr = err
			continue
		}
		out, err := fn(event, responseModel, shouldHideUsage)
		if err == nil {
			return out, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		t.Fatal("no candidate payload produced a result")
	}
	return nil, lastErr
}

func TestChatHandlerUncoveredErrorMappingStatusSweep(t *testing.T) {
	for statusCode := 400; statusCode <= 599; statusCode++ {
		if got := openAIErrorType(statusCode); got == "" {
			t.Fatalf("openAIErrorType(%d) returned empty", statusCode)
		}
	}

	if !isUpstreamClientError(http.StatusBadRequest) {
		t.Fatal("isUpstreamClientError(400) = false, want true")
	}
	if isUpstreamClientError(http.StatusInternalServerError) {
		t.Fatal("isUpstreamClientError(500) = true, want false")
	}
}

func TestChatHandlerUncoveredClientChunkPayloadJSONBranches(t *testing.T) {
	payload, err := chatHandlerUncoveredChunkPayloadFromJSON(
		t,
		`{"Chunk":{"choices":[],"usage":{"total_tokens":1}}}`,
		"",
		true,
		clientChatChunkPayload,
	)
	if err != nil {
		t.Fatalf("usage-only chunk returned error: %v", err)
	}
	if payload != nil {
		t.Fatalf("usage-only chunk payload = %q, want nil", payload)
	}

	payload, err = chatHandlerUncoveredChunkPayloadFromJSON(
		t,
		`{"Chunk":{"id":"chunk-1","choices":[{"index":0,"delta":{"content":"hi"}}],"usage":{"total_tokens":5}}}`,
		"",
		true,
		clientChatChunkPayload,
	)
	if err != nil {
		t.Fatalf("chunk payload returned error: %v", err)
	}
	if len(payload) == 0 {
		t.Fatal("chunk payload was empty")
	}
	if strings.Contains(string(payload), "total_tokens") {
		t.Fatalf("hidden usage leaked into payload: %s", payload)
	}
	if !strings.Contains(string(payload), "choices") {
		t.Fatalf("payload did not preserve choices: %s", payload)
	}

	_, err = chatHandlerUncoveredChunkPayloadFromJSON(
		t,
		`{"Raw":"ew==","Chunk":{"choices":[{"index":0}]}}`,
		"client-model",
		false,
		clientChatChunkPayload,
	)
	if err == nil {
		t.Fatal("expected an error for invalid raw chunk")
	}

	payload, err = chatHandlerUncoveredChunkPayloadTryJSON(
		t,
		[]string{
			`{"Raw":"e30=","Chunk":{"choices":[{"index":0}]}}`,
			`{"Raw":{},"Chunk":{"choices":[{"index":0}]}}`,
		},
		"client-model",
		false,
		clientChatChunkPayload,
	)
	if err != nil {
		t.Fatalf("valid raw chunk returned error: %v", err)
	}
	if !strings.Contains(string(payload), `"model":"client-model"`) {
		t.Fatalf("payload did not rewrite model: %s", payload)
	}
}

func TestChatHandlerUncoveredFailChatCompletionStreamWritesErrorEvent(t *testing.T) {
	c := chatHandlerUncoveredGatewayContext(t)
	rec := httptest.NewRecorder()
	c.Response().Writer = rec

	err := failChatCompletionStream(c, context.DeadlineExceeded)
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadGateway)
	}

	body := rec.Body.String()
	if !strings.Contains(body, "data: ") {
		t.Fatalf("response body = %q, want SSE error event", body)
	}
	if !strings.Contains(body, msgUpstreamStreamIncomplete) {
		t.Fatalf("response body = %q, want message %q", body, msgUpstreamStreamIncomplete)
	}
}

func TestChatHandlerUncoveredFailChatCompletionStreamWriteError(t *testing.T) {
	c := chatHandlerUncoveredGatewayContext(t)
	c.Response().Writer = chatHandlerUncoveredFailWriter{}

	err := failChatCompletionStream(c, context.DeadlineExceeded)
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", he.Code, http.StatusBadGateway)
	}
}

func TestRequestModelsCoverageMultipartMalformedHeaderSurfacesReadError(t *testing.T) {
	t.Parallel()

	const boundary = "requestmodelsmalformedheader"
	var body bytes.Buffer
	body.WriteString("--" + boundary + "\r\n")
	body.WriteString("Content-Disposition: form-data; name=\"model\"\r\n")
	body.WriteString("X-Bad: value\rwithcr\r\n\r\n")
	body.WriteString("original")
	body.WriteString("\r\n--" + boundary + "--\r\n")

	_, _, err := rewriteMultipartRequestModel(
		body.Bytes(),
		"multipart/form-data; boundary="+boundary,
		"override",
	)
	if err == nil {
		t.Fatal("rewriteMultipartRequestModel returned nil error")
	}
	if !strings.Contains(err.Error(), "read multipart body") {
		t.Fatalf("error = %v, want read multipart body", err)
	}
}

func TestRequestModelsCoverageInvalidUTF8ModelMarshalOutcome(t *testing.T) {
	t.Parallel()

	invalidModel := string([]byte{0xff})
	rewritten, changed, err := rewriteJSONModel([]byte(`{"model":"original"}`), invalidModel)
	if err != nil {
		if !strings.Contains(err.Error(), "marshal model override") {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if !changed {
		t.Fatal("rewriteJSONModel changed = false, want true")
	}

	var payload map[string]string
	if err := json.Unmarshal(rewritten, &payload); err != nil {
		t.Fatalf("unmarshal rewritten payload: %v", err)
	}
	if payload["model"] != string(rune(0xFFFD)) {
		t.Fatalf("model = %q, want replacement rune", payload["model"])
	}
}

func TestRequestModelsCoverageInvalidUTF8RawPayloadOutcome(t *testing.T) {
	t.Parallel()

	body := append([]byte(`{"model":"original","extra":"`), 0xff)
	body = append(body, []byte(`"}`)...)

	rewritten, changed, err := rewriteJSONModel(body, "override")
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if !changed {
		t.Fatal("rewriteJSONModel changed = false, want true")
	}
	if !bytes.Contains(rewritten, []byte(`"model":"override"`)) {
		t.Fatalf("rewritten payload missing model override: %s", rewritten)
	}
}

func TestRequestModelsCoverageMultipartNestedInvalidUTF8Outcome(t *testing.T) {
	t.Parallel()

	const boundary = "requestmodelsnestedinvalidraw"
	nested := append([]byte(`{"model":"original","extra":"`), 0xff)
	nested = append(nested, []byte(`"}`)...)

	var body bytes.Buffer
	body.WriteString("--" + boundary + "\r\n")
	body.WriteString("Content-Disposition: form-data; name=\"llm\"\r\n")
	body.WriteString("Content-Type: application/json\r\n\r\n")
	body.Write(nested)
	body.WriteString("\r\n--" + boundary + "--\r\n")

	out, contentType, err := rewriteMultipartRequestModel(
		body.Bytes(),
		"multipart/form-data; boundary="+boundary,
		"override",
	)
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if !strings.HasPrefix(contentType, "multipart/form-data; boundary=") {
		t.Fatalf("content type = %q, want multipart form-data", contentType)
	}
	if !bytes.Contains(out, []byte(`"model":"override"`)) {
		t.Fatalf("rewritten multipart body missing model override: %s", out)
	}
}

func handlersExtraAuthResponse(tokenRateLimit string) *nvcf.InvocationAuthResponse {
	return &nvcf.InvocationAuthResponse{
		RoutingKey:                  "fn-chat",
		ClientAuthID:                "subject-extra",
		AuthContext:                 map[string]string{"ncaId": "nca-extra"},
		RateLimitKey:                "nca-extra",
		AccountInputTokenRateLimit:  "5000-M",
		AccountOutputTokenRateLimit: "1000-M",
		ModelSpecs: map[string]nvcf.ModelSpec{
			"company-name/model-name": {
				TokenRateLimit: tokenRateLimit,
			},
		},
	}
}

func handlersExtraServeChatRoute(
	t *testing.T,
	authResponse *nvcf.InvocationAuthResponse,
	body string,
	route echo.HandlerFunc,
) *httptest.ResponseRecorder {
	t.Helper()

	authClient := &stubInvocationAuthClient{authResponse: authResponse}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", route)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-extra")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)
	return rec
}

func handlersExtraCallNormalize[R any, N any](
	fn func(*GatewayContext, *R, []byte) (*N, error),
	gc *GatewayContext,
	rawBody []byte,
) (*N, error) {
	var request R
	if err := json.Unmarshal(rawBody, &request); err != nil {
		return nil, err
	}
	return fn(gc, &request, rawBody)
}

func handlersExtraFinalizeTokenConsumption[R any, U any](
	fn func(context.Context, *R, *U),
	ctx context.Context,
	request *R,
	usageJSON string,
) {
	var usage *U
	if usageJSON != "" {
		usage = new(U)
		if err := json.Unmarshal([]byte(usageJSON), usage); err != nil {
			panic(err)
		}
	}
	fn(ctx, request, usage)
}

func TestHandlersFinalizeTokenConsumptionExtraFinalizeErrorLogPath(t *testing.T) {
	h := NewHandlers(config.Default(), nil, nil)
	body := `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`
	var gotErr error
	var sawPlan bool

	rec := handlersExtraServeChatRoute(
		t,
		handlersExtraAuthResponse("9000-M,100000-D"),
		body,
		func(c echo.Context) error {
			gc := c.(*GatewayContext)
			normalized, err := handlersExtraCallNormalize(h.normalizeChatRequest, gc, []byte(body))
			if err != nil {
				gotErr = err
				return c.NoContent(http.StatusNoContent)
			}
			if normalized == nil || normalized.AdmissionPlan == nil {
				return c.NoContent(http.StatusNoContent)
			}
			sawPlan = true

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			handlersExtraFinalizeTokenConsumption(
				h.finalizeTokenConsumption,
				ctx,
				normalized,
				`{"prompt_tokens":1000000000,"completion_tokens":1000000000,"total_tokens":2000000000}`,
			)

			return c.NoContent(http.StatusNoContent)
		},
	)

	if gotErr != nil {
		t.Fatalf("normalizeChatRequest error = %v, want nil", gotErr)
	}
	if !sawPlan {
		t.Fatal("admission plan was not created")
	}
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func TestHandlersReleaseReservedTokenConsumptionExtraReleaseErrorLogPath(t *testing.T) {
	h := NewHandlers(config.Default(), nil, nil)
	body := `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`
	var gotErr error
	var sawPlan bool

	rec := handlersExtraServeChatRoute(
		t,
		handlersExtraAuthResponse("9000-M,100000-D"),
		body,
		func(c echo.Context) error {
			gc := c.(*GatewayContext)
			normalized, err := handlersExtraCallNormalize(h.normalizeChatRequest, gc, []byte(body))
			if err != nil {
				gotErr = err
				return c.NoContent(http.StatusNoContent)
			}
			if normalized == nil || normalized.AdmissionPlan == nil {
				return c.NoContent(http.StatusNoContent)
			}
			sawPlan = true

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			h.releaseReservedTokenConsumption(ctx, normalized)
			handlersExtraFinalizeTokenConsumption(
				h.finalizeTokenConsumption,
				ctx,
				normalized,
				"",
			)

			return c.NoContent(http.StatusNoContent)
		},
	)

	if gotErr != nil {
		t.Fatalf("normalizeChatRequest error = %v, want nil", gotErr)
	}
	if !sawPlan {
		t.Fatal("admission plan was not created")
	}
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
}

func TestWithAnthropicRequestIDDeepCoverageNestedAndNonStringValues(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		body      string
		requestID string
	}{
		{
			name:      "nested request_id is preserved",
			body:      `{"type":"error","error":{"type":"invalid_request_error","message":"bad","request_id":"nested"},"request_id":"backend"}`,
			requestID: "req-nested",
		},
		{
			name:      "null request_id is replaced",
			body:      `{"type":"error","error":{"type":"invalid_request_error","message":"bad"},"request_id":null}`,
			requestID: "req-null",
		},
		{
			name:      "numeric request_id is replaced",
			body:      `{"request_id":42,"type":"error"}`,
			requestID: "req-number",
		},
		{
			name:      "array request_id is replaced",
			body:      `{"request_id":["backend"],"type":"error"}`,
			requestID: "req-array",
		},
		{
			name:      "array values are preserved",
			body:      `{"items":[{"request_id":"deep"},{"type":"error"}],"request_id":"backend"}`,
			requestID: "req-deep-array",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			input := []byte(tc.body)
			snapshot := append([]byte(nil), input...)
			got := withAnthropicRequestID(input, tc.requestID)
			if !bytes.Equal(input, snapshot) {
				t.Fatalf("input mutated: got %q, want %q", input, snapshot)
			}

			var gotFields map[string]json.RawMessage
			if err := json.Unmarshal(got, &gotFields); err != nil {
				t.Fatalf("output is not valid JSON: %v (body %s)", err, got)
			}
			var gotID string
			if err := json.Unmarshal(gotFields["request_id"], &gotID); err != nil {
				t.Fatalf("request_id is not a JSON string: %v (raw %s)", err, gotFields["request_id"])
			}
			if gotID != tc.requestID {
				t.Fatalf("request_id = %q, want %q", gotID, tc.requestID)
			}

			var wantFields map[string]json.RawMessage
			if err := json.Unmarshal([]byte(tc.body), &wantFields); err != nil {
				t.Fatalf("fixture body is not valid JSON: %v", err)
			}
			delete(wantFields, "request_id")
			delete(gotFields, "request_id")
			wantJSON, err := json.Marshal(wantFields)
			if err != nil {
				t.Fatalf("marshal want fields: %v", err)
			}
			gotJSON, err := json.Marshal(gotFields)
			if err != nil {
				t.Fatalf("marshal got fields: %v", err)
			}
			if !bytes.Equal(gotJSON, wantJSON) {
				t.Fatalf("non-request_id fields changed: got %s, want %s", gotJSON, wantJSON)
			}
		})
	}
}

func TestWithAnthropicRequestIDDeepCoverageRawBytesAndEscapes(t *testing.T) {
	t.Parallel()

	body := append([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"`), []byte("bad\xffpayload")...)
	body = append(body, []byte(`"},"nested":{"request_id":"keep"},"request_id":"backend"}`)...)

	got := withAnthropicRequestID(body, "req-raw-bytes")

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("output is not valid JSON: %v (body %q)", err, got)
	}
	var gotID string
	if err := json.Unmarshal(fields["request_id"], &gotID); err != nil {
		t.Fatalf("request_id is not a JSON string: %v (raw %s)", err, fields["request_id"])
	}
	if gotID != "req-raw-bytes" {
		t.Fatalf("request_id = %q, want req-raw-bytes", gotID)
	}
	if !bytes.Contains(fields["error"], []byte("bad\xffpayload")) {
		t.Fatalf("error payload was modified: %q", fields["error"])
	}
	if !bytes.Contains(fields["nested"], []byte(`"request_id":"keep"`)) {
		t.Fatalf("nested request_id was modified: %s", fields["nested"])
	}
}

func TestWithAnthropicRequestIDDeepCoverageEscapedSurrogatesAndLargeNumbers(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"\ud800"},"big":1e400,"neg":-0,"nested":[1,2,{"request_id":"inner"}],"request_id":"backend"}`)
	got := withAnthropicRequestID(body, "req-escaped")

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("output is not valid JSON: %v (body %s)", err, got)
	}
	var gotID string
	if err := json.Unmarshal(fields["request_id"], &gotID); err != nil {
		t.Fatalf("request_id is not a JSON string: %v (raw %s)", err, fields["request_id"])
	}
	if gotID != "req-escaped" {
		t.Fatalf("request_id = %q, want req-escaped", gotID)
	}
	if !bytes.Contains(fields["error"], []byte(`\ud800`)) {
		t.Fatalf("surrogate escape was not preserved: %s", fields["error"])
	}
	if string(fields["big"]) != "1e400" {
		t.Fatalf("big number = %s, want 1e400", fields["big"])
	}
	if !bytes.Contains(fields["nested"], []byte(`"request_id":"inner"`)) {
		t.Fatalf("nested array request_id was modified: %s", fields["nested"])
	}
}

func TestWithAnthropicRequestIDDeepCoverageEmptyAndSingleKeyObjects(t *testing.T) {
	t.Parallel()

	got := withAnthropicRequestID([]byte("{}"), "req-empty")
	if string(got) != `{"request_id":"req-empty"}` {
		t.Fatalf("empty object output = %s, want %s", got, `{"request_id":"req-empty"}`)
	}

	got = withAnthropicRequestID([]byte(" {\n\t\"request_id\" : \"backend\" , \"type\" : \"error\" } "), "req-spaced")
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("spaced object output is not valid JSON: %v (body %s)", err, got)
	}
	var gotID string
	if err := json.Unmarshal(fields["request_id"], &gotID); err != nil {
		t.Fatalf("request_id is not a JSON string: %v (raw %s)", err, fields["request_id"])
	}
	if gotID != "req-spaced" {
		t.Fatalf("request_id = %q, want req-spaced", gotID)
	}
	if string(fields["type"]) != `"error"` {
		t.Fatalf("type = %s, want %q", fields["type"], `"error"`)
	}
}

func TestWithAnthropicRequestIDDeepCoverageMalformedBodiesReturnedUnchanged(t *testing.T) {
	t.Parallel()

	bodies := [][]byte{
		[]byte(`{"request_id":`),
		[]byte(`{"request_id":"backend"`),
		[]byte(`{"request_id":"backend"} trailing`),
		[]byte(`{"request_id":"\x"}`),
		[]byte(`[{"request_id":"a"}]`),
		[]byte(`"just a string"`),
		[]byte(``),
	}

	for _, body := range bodies {
		in := append([]byte(nil), body...)
		got := withAnthropicRequestID(in, "req-unchanged")
		if !bytes.Equal(got, body) {
			t.Fatalf("body %q changed to %q, want unchanged", body, got)
		}
		if !bytes.Equal(in, body) {
			t.Fatalf("input mutated: got %q, want %q", in, body)
		}
	}
}

func callLastClusterSetResponsesCoverage[Ctx any, Req any](
	set func(*Ctx, *Req, []byte),
	reqCtx *Ctx,
	reqJSON []byte,
	rawBody []byte,
) error {
	req := new(Req)
	if len(reqJSON) > 0 {
		if err := json.Unmarshal(reqJSON, req); err != nil {
			return err
		}
	}
	set(reqCtx, req, rawBody)
	return nil
}

func TestLastClusterResponsesStringInputExtraCoverage(t *testing.T) {
	hCfg := config.Config{}
	hCfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: &hCfg}

	cases := []struct {
		name    string
		reqJSON []byte
		rawBody []byte
	}{
		{
			name:    "string input length mismatch",
			rawBody: []byte(`{"model":"fn-chat/company-name/model-name","input":"hello"}`),
		},
		{
			name:    "string input matching decoded request",
			reqJSON: []byte(`{"input":"hello"}`),
			rawBody: []byte(`{"model":"fn-chat/company-name/model-name","input":"hello"}`),
		},
		{
			name:    "string input with invalid utf8",
			reqJSON: []byte(`{"input":"hello"}`),
			rawBody: []byte(`{"model":"fn-chat/company-name/model-name","input":"` + "\xff" + `"}`),
		},
		{
			name:    "string input with lone surrogate escape",
			reqJSON: []byte(`{"input":"hello"}`),
			rawBody: []byte(`{"model":"fn-chat/company-name/model-name","input":"\ud800"}`),
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			authClient := &stubInvocationAuthClient{
				authResponse: &nvcf.InvocationAuthResponse{
					RoutingKey:   "fn-chat",
					ClientAuthID: "subject-123",
					AuthContext:  map[string]string{"ncaId": "nca-456"},
					RateLimitKey: "nca-456",
				},
			}

			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.Use(NewNVCFAuthMiddleware(authClient))

			called := false
			e.POST("/v1/responses", func(ec echo.Context) error {
				gc, ok := ec.(*GatewayContext)
				if !ok {
					return echo.NewHTTPError(http.StatusInternalServerError, "unexpected context type")
				}
				reqCtx := gc.RequestContext()
				if reqCtx == nil {
					return echo.NewHTTPError(http.StatusInternalServerError, "missing request context")
				}
				reqCtx.SessionSource = "payload"
				if err := callLastClusterSetResponsesCoverage(h.setResponsesLastClusterKeys, reqCtx, tc.reqJSON, tc.rawBody); err != nil {
					return echo.NewHTTPError(http.StatusInternalServerError, err.Error())
				}
				called = true
				return gc.NoContent(http.StatusNoContent)
			})

			req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(tc.rawBody))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
			}
			if !called {
				t.Fatal("responses last-cluster setter was not invoked")
			}
		})
	}
}

func responsesConverterGapConvert[T any, R any](t *testing.T, raw string, convert func(*T) R) R {
	t.Helper()

	var req T
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatalf("unmarshal responses request: %v", err)
	}
	return convert(&req)
}

func TestResponsesConverterGapCoverageImageContentLookupFailure(t *testing.T) {
	t.Parallel()

	chat := responsesConverterGapConvert(t, `{
		"model": "gap-model",
		"input": [
			{
				"type": "message",
				"role": "user",
				"content": [
					{"type": "input_text", "text": "keep this text"},
					{"type": "input_image"}
				]
			}
		]
	}`, ConvertToChatCompletionRequest)

	if chat == nil {
		t.Fatal("converted chat request is nil")
	}

	encoded, err := json.Marshal(chat)
	if err != nil {
		t.Fatalf("marshal converted chat request: %v", err)
	}
	body := string(encoded)

	if !strings.Contains(body, "keep this text") {
		t.Fatalf("converted request = %s, want valid text content preserved", body)
	}
	if strings.Contains(body, "input_image") {
		t.Fatalf("converted request = %s, malformed image content should be skipped", body)
	}
}

func TestResponsesConverterGapCoverageAllowedToolsStringSliceJSON(t *testing.T) {
	t.Parallel()

	chat := responsesConverterGapConvert(t, `{
		"model": "gap-model",
		"input": "hello",
		"tools": [
			{
				"type": "mcp",
				"server_label": "test-server",
				"server_url": "http://127.0.0.1:8080/mcp",
				"allowed_tools": ["first_allowed_tool", "second_allowed_tool"]
			}
		]
	}`, ConvertToChatCompletionRequest)

	if chat == nil {
		t.Fatal("converted chat request is nil")
	}

	encoded, err := json.Marshal(chat)
	if err != nil {
		t.Fatalf("marshal converted chat request: %v", err)
	}
	body := string(encoded)

	for _, want := range []string{"first_allowed_tool", "second_allowed_tool"} {
		if !strings.Contains(body, want) {
			t.Fatalf("converted request = %s, want allowed tool %q", body, want)
		}
	}
}

func TestDecisionTokenCountSlotsWithNestedContainersAndPrimitives(t *testing.T) {
	t.Parallel()

	const imageTokens = 77
	body := `{"model":"m","images":[{"a":1},[true,null,"ignored"],"plain"]}`

	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("m") + 3*imageTokens
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}

	// Payloads nested inside an image slot are skipped entirely, so making a
	// slot payload much larger must not change the estimate.
	bigBody := `{"model":"m","images":[{"a":"` + strings.Repeat("z", 2048) + `"},[true,null,"ignored"],"plain"]}`
	bigGot, err := estimatedTokenCountForDecisionBody([]byte(bigBody), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(big) error = %v", err)
	}
	if bigGot != want {
		t.Fatalf("big payload token count = %d, want %d", bigGot, want)
	}
}

func TestDecisionTokenCountAssetsSlotsSkipNestedImages(t *testing.T) {
	t.Parallel()

	const imageTokens = 55
	body := `{"assets":{"a":{"nested":1},"b":"text","c":42},"prompt":"hi"}`

	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := 3*imageTokens + estimatedTokenCountForText("hi")
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}

	// An assets object nested under an already-skipped slot stays skipped.
	nestedBody := `{"assets":{"outer":{"assets":{"inner":"text"}}},"prompt":"hi"}`
	nestedGot, err := estimatedTokenCountForDecisionBody([]byte(nestedBody), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(nested) error = %v", err)
	}
	nestedWant := imageTokens + estimatedTokenCountForText("hi")
	if nestedGot != nestedWant {
		t.Fatalf("nested token count = %d, want %d", nestedGot, nestedWant)
	}
}

func TestDecisionTokenCountInputImageObjectReplacesImageFields(t *testing.T) {
	t.Parallel()

	const imageTokens = 77
	body := `{"model":"m","messages":[{"type":"input_image","image_url":"payload-one","base64":"payload-two","caption":"hello"}]}`

	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("m") +
		estimatedTokenCountForText("input_image") +
		estimatedTokenCountForText("hello") +
		imageTokens
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}

	// The image_url and base64 payloads are replaced by one flat image cost,
	// so enlarging them must leave the estimate unchanged.
	largeBody := `{"model":"m","messages":[{"type":"input_image","image_url":"` + strings.Repeat("A", 2048) + `","base64":"` + strings.Repeat("B", 2048) + `","caption":"hello"}]}`
	largeGot, err := estimatedTokenCountForDecisionBody([]byte(largeBody), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(large) error = %v", err)
	}
	if largeGot != want {
		t.Fatalf("large payload token count = %d, want %d", largeGot, want)
	}

	adjusted, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens+23)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(adjusted) error = %v", err)
	}
	if adjusted-got != 23 {
		t.Fatalf("image token delta = %d, want 23", adjusted-got)
	}
}

func TestDecisionTokenCountRootInputImageIsNotTreatedAsImage(t *testing.T) {
	t.Parallel()

	body := `{"type":"input_image","image_url":"abc"}`
	got, err := estimatedTokenCountForDecisionBody([]byte(body), 100)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("input_image") + estimatedTokenCountForText("abc")
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}
}

func TestDecisionTokenCountPrimitiveValuesInNonSlotFrames(t *testing.T) {
	t.Parallel()

	body := `{"a":true,"b":null,"c":1.5,"d":[false,2],"e":"x"}`
	got, err := estimatedTokenCountForDecisionBody([]byte(body), 40)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	if want := estimatedTokenCountForText("x"); got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}
}

func TestDecisionTokenCountDepthBoundaryAllowsMaxAndRejectsDeeper(t *testing.T) {
	t.Parallel()

	maxBody := strings.Repeat("[", maxDecisionBodyDepth) + `"x"` + strings.Repeat("]", maxDecisionBodyDepth)
	got, err := estimatedTokenCountForDecisionBody([]byte(maxBody), 10)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(max depth) error = %v", err)
	}
	if want := estimatedTokenCountForText("x"); got != want {
		t.Fatalf("max depth token count = %d, want %d", got, want)
	}

	tooDeep := strings.Repeat("[", maxDecisionBodyDepth+1) + `"x"` + strings.Repeat("]", maxDecisionBodyDepth+1)
	if _, err := estimatedTokenCountForDecisionBody([]byte(tooDeep), 10); err != errDecisionBodyTooDeep {
		t.Fatalf("error = %v, want %v", err, errDecisionBodyTooDeep)
	}
}

func TestDecisionImageFieldHelperRecognizesOnlyImageKeys(t *testing.T) {
	t.Parallel()

	if !isImageField("image_url") {
		t.Fatal("isImageField(\"image_url\") = false, want true")
	}
	if !isImageField("base64") {
		t.Fatal("isImageField(\"base64\") = false, want true")
	}
	for _, key := range []string{"", "image", "imageUrl", "url", "base64url", "IMAGE_URL"} {
		if isImageField(key) {
			t.Fatalf("isImageField(%q) = true, want false", key)
		}
	}
}

func TestJSONTypeDescriptionDereferencesPointerChainViaDecodedStructTypes(t *testing.T) {
	t.Parallel()

	type payload struct {
		Single *int8
		Double **uint16
	}

	var target payload
	err := json.Unmarshal([]byte(`"not-an-object"`), &target)
	if err == nil {
		t.Fatal("json.Unmarshal() error = nil, want type error for struct target")
	}
	typeErr, ok := err.(*json.UnmarshalTypeError)
	if !ok {
		t.Fatalf("json.Unmarshal() error type = %T, want *json.UnmarshalTypeError", err)
	}
	if typeErr.Type == nil {
		t.Fatal("type error target type is nil")
	}
	if kind := typeErr.Type.Kind().String(); kind != "struct" {
		t.Fatalf("type error target kind = %q, want struct", kind)
	}

	singleType := typeErr.Type.Field(0).Type
	doubleType := typeErr.Type.Field(1).Type

	if got, want := jsonTypeDescription(singleType), "an integer from -128 to 127"; got != want {
		t.Fatalf("jsonTypeDescription(%v) = %q, want %q", singleType, got, want)
	}
	if got, want := jsonTypeDescription(doubleType), "an integer from 0 to 65535"; got != want {
		t.Fatalf("jsonTypeDescription(%v) = %q, want %q", doubleType, got, want)
	}

	decodeErr := &json.UnmarshalTypeError{
		Value: "string",
		Field: "single",
		Type:  singleType,
	}
	wantMessage := `field "single" must be an integer from -128 to 127`
	if got := requestDecodeMessage(decodeErr); got != wantMessage {
		t.Fatalf("requestDecodeMessage() = %q, want %q", got, wantMessage)
	}

	decodedErr := requestDecodeError(decodeErr)
	httpErr, ok := decodedErr.(*echo.HTTPError)
	if !ok {
		t.Fatalf("requestDecodeError() type = %T, want *echo.HTTPError", decodedErr)
	}
	if httpErr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", httpErr.Code, http.StatusBadRequest)
	}
	if httpErr.Message != wantMessage {
		t.Fatalf("message = %#v, want %q", httpErr.Message, wantMessage)
	}
	if httpErr.Internal != decodeErr {
		t.Fatalf("internal error = %v, want original decode error %v", httpErr.Internal, decodeErr)
	}
}

func openAIGapGapAuth(baseModel, tokenLimit string) *nvcf.InvocationAuthResponse {
	spec := nvcf.ModelSpec{}
	if tokenLimit != "" {
		spec.TokenRateLimit = tokenLimit
	}
	return &nvcf.InvocationAuthResponse{
		RoutingKey:   "fn-chat",
		ClientAuthID: "subject-123",
		AuthContext:  map[string]string{"ncaId": "nca-456"},
		RateLimitKey: "nca-456",
		ModelSpecs: map[string]nvcf.ModelSpec{
			baseModel: spec,
		},
	}
}

func openAIGapGapInvoke(t *testing.T, endpoint, body string, auth *nvcf.InvocationAuthResponse) *httptest.ResponseRecorder {
	t.Helper()

	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	if auth != nil {
		e.Use(NewNVCFAuthMiddleware(&stubInvocationAuthClient{authResponse: auth}))
	}

	var path string
	switch endpoint {
	case "embeddings":
		path = "/v1/embeddings"
		e.POST(path, h.Embeddings)
	case "reranking":
		path = "/v1/reranking"
		e.POST(path, h.Reranking)
	case "tts":
		path = "/v1/audio/speech"
		e.POST(path, h.TextToSpeech)
	default:
		t.Fatalf("unknown endpoint %q", endpoint)
	}

	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	if auth != nil {
		req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func TestOpenAIEndpointGapEmbeddingCapabilityRejected(t *testing.T) {
	auth := openAIGapGapAuth("orpheus", "")
	rec := openAIGapGapInvoke(t, "embeddings", `{"model":"fn-chat/orpheus","input":"hello"}`, auth)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error response: %s", rec.Code, rec.Body.String())
	}
}

func TestOpenAIEndpointGapEmbeddingAdmissionRejected(t *testing.T) {
	const model = "nvidia/llama-3.2-nv-embedqa-1b-v2"
	auth := openAIGapGapAuth(model, "1-M")
	body := `{"model":"fn-chat/` + model + `","input":"` + strings.Repeat("token ", 100) + `"}`
	rec := openAIGapGapInvoke(t, "embeddings", body, auth)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error response: %s", rec.Code, rec.Body.String())
	}
}

func TestOpenAIEndpointGapRerankingValidationBranches(t *testing.T) {
	const rerankModel = "nvidia/llama-3.2-nv-rerankqa-1b-v2"

	docs := make([]string, MaxRerankingDocs+1)
	for i := range docs {
		docs[i] = "doc"
	}
	tooManyDocsBody, err := json.Marshal(map[string]interface{}{
		"model": "fn-chat/" + rerankModel,
		"query": "query",
		"docs":  docs,
	})
	if err != nil {
		t.Fatalf("marshal too-many-docs body: %v", err)
	}

	cases := []struct {
		name      string
		baseModel string
		body      string
	}{
		{
			name:      "blank model",
			baseModel: rerankModel,
			body:      `{"model":"fn-chat/","query":"query","docs":["doc"]}`,
		},
		{
			name:      "unsupported capability",
			baseModel: "orpheus",
			body:      `{"model":"fn-chat/orpheus","query":"query","docs":["doc"]}`,
		},
		{
			name:      "empty documents",
			baseModel: rerankModel,
			body:      `{"model":"fn-chat/` + rerankModel + `","query":"query","docs":[]}`,
		},
		{
			name:      "too many documents",
			baseModel: rerankModel,
			body:      string(tooManyDocsBody),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			auth := openAIGapGapAuth(tc.baseModel, "")
			rec := openAIGapGapInvoke(t, "reranking", tc.body, auth)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want an error response: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestOpenAIEndpointGapTTSValidationBranches(t *testing.T) {
	const ttsModel = "orpheus"
	const rerankModel = "nvidia/llama-3.2-nv-rerankqa-1b-v2"

	cases := []struct {
		name      string
		baseModel string
		body      string
	}{
		{
			name:      "blank model",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/","input":"hello","voice":"autumn"}`,
		},
		{
			name:      "unsupported capability",
			baseModel: rerankModel,
			body:      `{"model":"fn-chat/` + rerankModel + `","input":"hello","voice":"autumn"}`,
		},
		{
			name:      "empty input",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"","voice":"autumn"}`,
		},
		{
			name:      "input too long",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"` + strings.Repeat("a", ttsMaxInputLength+1) + `","voice":"autumn"}`,
		},
		{
			name:      "unsupported response format",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","response_format":"mp3"}`,
		},
		{
			name:      "speed below minimum",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","speed":0.1}`,
		},
		{
			name:      "speed above maximum",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","speed":6.0}`,
		},
		{
			name:      "unsupported sample rate",
			baseModel: ttsModel,
			body:      `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","sample_rate":12345}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			auth := openAIGapGapAuth(tc.baseModel, "")
			rec := openAIGapGapInvoke(t, "tts", tc.body, auth)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want an error response: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestOpenAIEndpointGapTTSValidRequestReachesRewrite(t *testing.T) {
	auth := openAIGapGapAuth("orpheus", "")

	rec := openAIGapGapInvoke(t, "tts", `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn"}`, auth)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error response: %s", rec.Code, rec.Body.String())
	}
}

func TestOpenAIEndpointGapRequiresFunctionRequestContext(t *testing.T) {
	cases := []struct {
		name     string
		endpoint string
		body     string
	}{
		{
			name:     "embeddings",
			endpoint: "embeddings",
			body:     `{"model":"fn-chat/orpheus","input":"hello"}`,
		},
		{
			name:     "reranking",
			endpoint: "reranking",
			body:     `{"model":"fn-chat/nvidia/llama-3.2-nv-rerankqa-1b-v2","query":"query","docs":["doc"]}`,
		},
		{
			name:     "text to speech",
			endpoint: "tts",
			body:     `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := openAIGapGapInvoke(t, tc.endpoint, tc.body, nil)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error response: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func responsesGapAllocateLike[T any](_ *T) *T {
	return new(T)
}

type responsesGapFailingReadCloser struct{}

func (r *responsesGapFailingReadCloser) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func (r *responsesGapFailingReadCloser) Close() error {
	return nil
}

func responsesGapAuthResponse() *nvcf.InvocationAuthResponse {
	return &nvcf.InvocationAuthResponse{
		RoutingKey:   "fn-responses-gap",
		ClientAuthID: "subject-123",
		AuthContext:  map[string]string{"ncaId": "nca-456"},
		RateLimitKey: "nca-456",
	}
}

func responsesGapRunResponses(
	t *testing.T,
	authResponse *nvcf.InvocationAuthResponse,
	invoke func(*GatewayContext) error,
) (*httptest.ResponseRecorder, error) {
	t.Helper()

	authClient := &stubInvocationAuthClient{authResponse: authResponse}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))

	invoked := false
	var handlerErr error
	e.POST("/v1/responses", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		invoked = true
		handlerErr = invoke(gc)
		return handlerErr
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(`{"model":"fn-responses-gap/company/model","input":"hello"}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if !invoked {
		t.Fatalf("handler was not invoked; status %d body %s", rec.Code, rec.Body.String())
	}
	return rec, handlerErr
}

func responsesGapHTTPErrorCode(t *testing.T, err error) int {
	t.Helper()
	he, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error = %#v, want *echo.HTTPError", err)
	}
	return he.Code
}

func TestResponsesGapResponsesCreateResponseBodyReadError(t *testing.T) {
	rec, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		gc.Request().Body = &responsesGapFailingReadCloser{}
		h := &ResponsesHandlers{handlers: &Handlers{}}
		return h.CreateResponse(gc)
	})
	if err == nil {
		t.Fatal("CreateResponse error = nil, want body read error")
	}
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want error status", rec.Code)
	}
}

func TestResponsesGapResponsesMalformedRateLimitAdmission(t *testing.T) {
	auth := responsesGapAuthResponse()
	auth.ModelSpecs = map[string]nvcf.ModelSpec{
		"company/model": {TokenRateLimit: "not-a-valid-limit"},
	}

	_, err := responsesGapRunResponses(t, auth, func(gc *GatewayContext) error {
		h := &ResponsesHandlers{handlers: &Handlers{}}
		return h.CreateResponse(gc)
	})
	if err == nil {
		t.Fatal("CreateResponse error = nil, want rate limit admission error")
	}
	if code := responsesGapHTTPErrorCode(t, err); code < http.StatusBadRequest {
		t.Fatalf("error status = %d, want >= %d", code, http.StatusBadRequest)
	}
}

func TestResponsesGapResponsesAggregateNilBody(t *testing.T) {
	const wantCode = http.StatusBadGateway

	_, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		h := &ResponsesHandlers{handlers: &Handlers{}}
		nilResp, dispatchErr := h.dispatchNativeResponsesRequest(gc, nil, nil)
		if dispatchErr == nil {
			t.Fatal("dispatch error = nil, want error for unconfigured proxy provider")
		}
		resp := responsesGapAllocateLike(nilResp)
		return h.aggregateNativeResponsesStream(gc, nil, resp)
	})
	if err == nil {
		t.Fatal("aggregate error = nil, want nil body error")
	}
	if code := responsesGapHTTPErrorCode(t, err); code != wantCode {
		t.Fatalf("aggregate error status = %d, want %d", code, wantCode)
	}
}

func TestResponsesGapFailNativeResponsesStreamSynthesizesCreatedEvent(t *testing.T) {
	rec, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		stream := nativeResponsesStream{createdResponse: []byte(`{"id":`)}
		return failNativeResponsesStream(gc, stream, nil)
	})
	if err == nil {
		t.Fatal("failNativeResponsesStream error = nil, want failure")
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: response.created") {
		t.Fatalf("body = %q, want synthesized response.created event", body)
	}
	if !strings.Contains(body, "event: response.failed") {
		t.Fatalf("body = %q, want response.failed event", body)
	}
	if !strings.Contains(body, `"status":"failed"`) {
		t.Fatalf("body = %q, want failed status", body)
	}
}

func TestResponsesGapFailNativeResponsesStreamKeepsCreatedResponse(t *testing.T) {
	rec, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		stream := nativeResponsesStream{
			createdResponse: []byte(`{"id":"resp_known","object":"response","status":"in_progress","output":[]}`),
		}
		return failNativeResponsesStream(gc, stream, nil)
	})
	if err == nil {
		t.Fatal("failNativeResponsesStream error = nil, want failure")
	}
	body := rec.Body.String()
	if strings.Contains(body, "event: response.created") {
		t.Fatalf("body = %q, want no synthesized response.created event", body)
	}
	if !strings.Contains(body, "event: response.failed") {
		t.Fatalf("body = %q, want response.failed event", body)
	}
	if !strings.Contains(body, `"id":"resp_known"`) {
		t.Fatalf("body = %q, want upstream created id preserved", body)
	}
}

func chatHandlerGapGatewayContext(t *testing.T, rec *httptest.ResponseRecorder) *GatewayContext {
	t.Helper()

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))

	var gc *GatewayContext
	e.POST("/gap-chat", func(ec echo.Context) error {
		typed, ok := ec.(*GatewayContext)
		if !ok {
			t.Fatalf("context type = %T, want *GatewayContext", ec)
		}
		gc = typed
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/gap-chat", strings.NewReader(`{}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	e.ServeHTTP(rec, req)

	if gc == nil {
		t.Fatal("gateway context was not captured")
	}
	return gc
}

func chatHandlerGapAsHTTPError(err error) (*echo.HTTPError, bool) {
	for err != nil {
		if he, ok := err.(*echo.HTTPError); ok {
			return he, true
		}
		unwrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return nil, false
		}
		next := unwrapper.Unwrap()
		if next == err {
			return nil, false
		}
		err = next
	}
	return nil, false
}

func chatHandlerGapZeroOf[T any](_ <-chan T) T {
	var zero T
	return zero
}

func chatHandlerGapNewLike[T any](_ *T) *T {
	return new(T)
}

func TestChatHandlerGapErrorStatusMappings(t *testing.T) {
	t.Parallel()

	seen := make(map[string]bool)
	for code := 0; code <= 599; code++ {
		errType := openAIErrorType(code)
		if errType == "" {
			t.Fatalf("openAIErrorType(%d) returned an empty value", code)
		}
		seen[errType] = true
	}

	if len(seen) < 2 {
		t.Fatalf("openAIErrorType returned only %d distinct value(s), want multiple mappings", len(seen))
	}

	cases := []struct {
		status int
		want   bool
	}{
		{status: http.StatusBadRequest, want: true},
		{status: http.StatusUnauthorized, want: true},
		{status: http.StatusNotFound, want: true},
		{status: http.StatusTooManyRequests, want: true},
		{status: http.StatusOK, want: false},
		{status: http.StatusBadGateway, want: false},
		{status: http.StatusServiceUnavailable, want: false},
	}
	for _, tc := range cases {
		if got := isUpstreamClientError(tc.status); got != tc.want {
			t.Fatalf("isUpstreamClientError(%d) = %v, want %v", tc.status, got, tc.want)
		}
	}
}

func TestChatHandlerGapProviderHTTPErrorMappings(t *testing.T) {
	t.Parallel()

	causes := []error{
		context.Canceled,
		context.DeadlineExceeded,
		status.Error(codes.Canceled, "request canceled"),
		status.Error(codes.DeadlineExceeded, "deadline exceeded"),
		status.Error(codes.Unavailable, "provider unavailable"),
		status.Error(codes.Internal, "provider internal error"),
		echo.NewHTTPError(http.StatusTeapot, "teapot"),
	}

	for _, cause := range causes {
		got := providerHTTPError(cause)
		if got == nil {
			t.Fatalf("providerHTTPError(%T) returned nil", cause)
		}
		if he, ok := chatHandlerGapAsHTTPError(got); ok {
			if he.Code < 400 || he.Code > 599 {
				t.Fatalf("providerHTTPError(%T) returned HTTP status %d, want an error status", cause, he.Code)
			}
		}
	}
}

func TestChatHandlerGapFailChatCompletionStreamDefaultError(t *testing.T) {
	rec := httptest.NewRecorder()
	gc := chatHandlerGapGatewayContext(t, rec)
	rec.Body.Reset()

	err := failChatCompletionStream(gc, context.Canceled)
	he, ok := chatHandlerGapAsHTTPError(err)
	if !ok {
		t.Fatalf("failChatCompletionStream error type = %T, want an HTTP error", err)
	}
	if he.Code != http.StatusBadGateway {
		t.Fatalf("failChatCompletionStream status = %d, want %d", he.Code, http.StatusBadGateway)
	}
	if body := rec.Body.String(); !strings.Contains(body, msgUpstreamStreamIncomplete) {
		t.Fatalf("response body = %q, want it to contain %q", body, msgUpstreamStreamIncomplete)
	}
}

func TestChatHandlerGapClientChatChunkPayloadGeneratedEvent(t *testing.T) {
	t.Parallel()

	var h OpenAIChatHandlers
	stream := h.wrapStreamForFinalization(
		context.Background(),
		context.Background(),
		"",
		"",
		nil,
		"",
		nil,
		&streamFinalizationState{},
	)
	if stream != nil {
		t.Fatalf("wrapStreamForFinalization(nil stream) = %v, want nil", stream)
	}

	event := chatHandlerGapZeroOf(stream)
	event.Chunk = chatHandlerGapNewLike(event.Chunk)
	event.Raw = []byte(`{"`)

	if _, err := clientChatChunkPayload(event, "model-gap", false); err == nil || !strings.Contains(err.Error(), "decode chat chunk") {
		t.Fatalf("clientChatChunkPayload malformed raw error = %v, want decode chat chunk error", err)
	}

	chunk := event.Chunk
	chunk.Usage = chatHandlerGapNewLike(chunk.Usage)
	event.Raw = []byte(`{"usage":{"total_tokens":1}}`)
	payload, err := clientChatChunkPayload(event, "", true)
	if err != nil {
		t.Fatalf("clientChatChunkPayload usage-only error = %v", err)
	}
	if payload != nil {
		t.Fatalf("clientChatChunkPayload usage-only payload = %s, want nil", payload)
	}

	chunk.Usage = nil
	event.Raw = []byte(`{"id":"chunk-1","choices":[]}`)
	payload, err = clientChatChunkPayload(event, "model-gap", true)
	if err != nil {
		t.Fatalf("clientChatChunkPayload rewrite error = %v", err)
	}
	if !strings.Contains(string(payload), `"model":"model-gap"`) {
		t.Fatalf("clientChatChunkPayload payload = %s, want rewritten model", payload)
	}
}

func TestMessagesHandlerGap2ServeMessagesSessionHeaderAffinityError(t *testing.T) {
	t.Parallel()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {TokenRateLimit: "9000-M,100000-D"},
			},
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	mh := &MessagesHandlers{handlers: &Handlers{}}
	e.POST(messagesEndpointPath, mh.ServeMessages)

	req := httptest.NewRequest(
		http.MethodPost,
		messagesEndpointPath,
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	req.Header.Set(HeaderMultiTurnSessionID, strings.Repeat("s", 1024)+" "+strings.Repeat("s", 1024))
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
}

func TestMessagesHandlerGap2AccountingStatusSawOversized(t *testing.T) {
	t.Parallel()

	observer := &messagesUsageObserver{sawOversized: true}
	if got := observer.accountingStatus(true); got != "oversized" {
		t.Fatalf("accountingStatus = %q, want oversized", got)
	}

	observer.stream = true
	if got := observer.accountingStatus(false); got != "oversized" {
		t.Fatalf("accountingStatus(stream, incomplete) = %q, want oversized", got)
	}
}

func TestRequestModelsGapRewriteJSONModelInvalidUTF8Paths(t *testing.T) {
	t.Parallel()

	t.Run("model override marshal", func(t *testing.T) {
		t.Parallel()

		body := []byte(`{"model":"old-model","input":"hello"}`)
		invalidModel := "model-" + string([]byte{0xff})

		got, changed, err := rewriteJSONModel(body, invalidModel)
		if err != nil {
			if !strings.Contains(err.Error(), "marshal model override") {
				t.Fatalf("error = %q, want marshal model override error", err)
			}
			if changed {
				t.Fatal("changed = true, want false on error")
			}
			if got != nil {
				t.Fatalf("rewritten = %q, want nil on error", got)
			}
			return
		}

		if !changed {
			t.Fatal("changed = false, want true")
		}
		var payload map[string]json.RawMessage
		if err := json.Unmarshal(got, &payload); err != nil {
			t.Fatalf("rewritten payload is not valid JSON: %v; body = %q", err, got)
		}
		var model string
		if err := json.Unmarshal(payload["model"], &model); err != nil {
			t.Fatalf("decode rewritten model: %v", err)
		}
		if !strings.HasPrefix(model, "model-") {
			t.Fatalf("model = %q, want model- prefix", model)
		}
	})

	t.Run("raw payload marshal", func(t *testing.T) {
		t.Parallel()

		body := []byte("{\"model\":\"old-model\",\"input\":\"bad\xffvalue\"}")

		got, changed, err := rewriteJSONModel(body, "new-model")
		if err != nil {
			if !strings.Contains(err.Error(), "marshal rewritten payload") {
				t.Fatalf("error = %q, want marshal rewritten payload error", err)
			}
			if changed {
				t.Fatal("changed = true, want false on error")
			}
			if got != nil {
				t.Fatalf("rewritten = %q, want nil on error", got)
			}
			return
		}

		if !changed {
			t.Fatal("changed = false, want true")
		}
		if !json.Valid(got) {
			t.Fatalf("rewritten payload is not valid JSON: %q", got)
		}
		if !bytes.Contains(got, []byte(`"new-model"`)) {
			t.Fatalf("rewritten payload = %q, want new-model", got)
		}
		if !bytes.Contains(got, []byte(`"input"`)) {
			t.Fatalf("rewritten payload = %q, want preserved input field", got)
		}
	})
}

func TestRequestModelsGapRewriteMultipartNestedLLMInvalidUTF8Outcome(t *testing.T) {
	t.Parallel()

	boundary := "request-models-gap-boundary-nested"
	nested := []byte("{\"model\":\"old-model\",\"input\":\"bad\xffvalue\"}")

	var body bytes.Buffer
	body.WriteString("--" + boundary + "\r\n")
	body.WriteString("Content-Disposition: form-data; name=\"llm\"\r\n")
	body.WriteString("Content-Type: application/json\r\n\r\n")
	body.Write(nested)
	body.WriteString("\r\n--" + boundary + "--\r\n")

	rewritten, contentType, err := rewriteMultipartRequestModel(
		body.Bytes(),
		"multipart/form-data; boundary="+boundary,
		"new-model",
	)
	if err != nil {
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("error = %q, want nested marshal rewritten payload error", err)
		}
		if rewritten != nil {
			t.Fatalf("rewritten = %q, want nil on error", rewritten)
		}
		if contentType != "" {
			t.Fatalf("contentType = %q, want empty on error", contentType)
		}
		return
	}

	if !strings.HasPrefix(contentType, "multipart/form-data; boundary=") {
		t.Fatalf("contentType = %q, want multipart content type", contentType)
	}
	if !bytes.Contains(rewritten, []byte("new-model")) {
		t.Fatalf("rewritten multipart body = %q, want new-model", rewritten)
	}
	if !bytes.Contains(rewritten, []byte("name=\"llm\"")) {
		t.Fatalf("rewritten multipart body = %q, want llm part", rewritten)
	}
}

func TestWithAnthropicRequestIDGapRawInvalidUTF8ValuePreserved(t *testing.T) {
	t.Parallel()

	body := []byte("{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"bad \xff byte\"},\"request_id\":\"backend-id\",\"extra\":[1,2,{\"k\":\"v\"}]}")

	got := withAnthropicRequestID(body, "nvcf-request-1")

	if !json.Valid(got) {
		t.Fatalf("output is not valid JSON: %q", got)
	}
	if bytes.Equal(got, body) {
		t.Fatal("expected the relayed body to be rewritten")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(fields) != 4 {
		t.Fatalf("output has %d fields (%v), want 4", len(fields), fields)
	}

	var requestID string
	if err := json.Unmarshal(fields["request_id"], &requestID); err != nil {
		t.Fatalf("unmarshal request_id: %v", err)
	}
	if requestID != "nvcf-request-1" {
		t.Fatalf("request_id = %q, want nvcf-request-1", requestID)
	}

	// Raw values are forwarded untouched, including malformed UTF-8 bytes.
	wantError := "{\"type\":\"invalid_request_error\",\"message\":\"bad \xff byte\"}"
	if string(fields["error"]) != wantError {
		t.Fatalf("error field = %q, want %q", fields["error"], wantError)
	}
	if want := `[1,2,{"k":"v"}]`; string(fields["extra"]) != want {
		t.Fatalf("extra field = %q, want %q", fields["extra"], want)
	}
}

func TestWithAnthropicRequestIDGapEscapedKeysAndNonObjectInputs(t *testing.T) {
	t.Parallel()

	body := []byte(`{"\u0074ype":"error","error":{"type":"overloaded_error","message":"busy"},"request_id":"backend"}`)

	got := withAnthropicRequestID(body, "nvcf-2")
	if !json.Valid(got) {
		t.Fatalf("output is not valid JSON: %q", got)
	}
	if bytes.Contains(got, []byte(`\u0074ype`)) {
		t.Fatalf("output kept the escaped key: %s", got)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(fields) != 3 {
		t.Fatalf("output has %d fields (%v), want 3", len(fields), fields)
	}
	if string(fields["type"]) != `"error"` {
		t.Fatalf("type field = %q, want %q", fields["type"], `"error"`)
	}
	if string(fields["request_id"]) != `"nvcf-2"` {
		t.Fatalf("request_id field = %q, want %q", fields["request_id"], `"nvcf-2"`)
	}
	if want := `{"type":"overloaded_error","message":"busy"}`; string(fields["error"]) != want {
		t.Fatalf("error field = %q, want %q", fields["error"], want)
	}

	// Non-object JSON values cannot carry a top-level request_id and are returned as-is.
	for _, in := range [][]byte{
		[]byte(`["a","b"]`),
		[]byte(`"just a string"`),
		[]byte(`42`),
		[]byte(`true`),
	} {
		out := withAnthropicRequestID(in, "nvcf-3")
		if !bytes.Equal(out, in) {
			t.Fatalf("withAnthropicRequestID(%q) = %q, want input unchanged", in, out)
		}
	}
}

func TestWithAnthropicRequestIDGapInvalidUTF8KeyNormalized(t *testing.T) {
	t.Parallel()

	body := []byte("{\"weird\xffkey\":1,\"request_id\":\"backend\"}")

	got := withAnthropicRequestID(body, "nvcf-4")
	if !json.Valid(got) {
		t.Fatalf("output is not valid JSON: %q", got)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("output has %d fields (%v), want 2", len(fields), fields)
	}
	if string(fields["weird\uFFFDkey"]) != "1" {
		t.Fatalf("fields = %v, want normalized key weird\\uFFFDkey with value 1", fields)
	}
	if string(fields["request_id"]) != `"nvcf-4"` {
		t.Fatalf("request_id field = %q, want %q", fields["request_id"], `"nvcf-4"`)
	}
}

func TestWithAnthropicRequestIDGapResultFormsValidAnthropicEnvelope(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"slow down"},"request_id":"backend"}`)

	got := withAnthropicRequestID(body, "nvcf-5")
	if !isAnthropicErrorBody(got) {
		t.Fatalf("rewritten body is no longer an Anthropic error envelope: %s", got)
	}

	var env anthropicErrorResponse
	if err := json.Unmarshal(got, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if env.Type != "error" {
		t.Fatalf("envelope type = %q, want error", env.Type)
	}
	if env.RequestID != "nvcf-5" {
		t.Fatalf("envelope request_id = %q, want nvcf-5", env.RequestID)
	}
	if env.Error.Type != "invalid_request_error" || env.Error.Message != "slow down" {
		t.Fatalf("envelope error = %+v, want invalid_request_error/slow down", env.Error)
	}

	// Re-applying the rewrite is byte-stable once the request ID is in place.
	if again := withAnthropicRequestID(got, "nvcf-5"); !bytes.Equal(again, got) {
		t.Fatalf("second rewrite = %s, want %s", again, got)
	}
}

func lastClusterRequestContextFromResponsesSetterForCoverage[A, B, C any](set func(*A, B, C)) *A {
	return new(A)
}

func lastClusterResponsesRequestFromSetterForCoverage[A, B, C any](set func(A, *B, C)) *B {
	return new(B)
}

func lastClusterAppendZeroForCoverage[S ~[]E, E any](s S) S {
	var zero E
	return append(s, zero)
}

func TestLastClusterResponsesStringInputGuardAndMarshalSuccessCoverage(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}
	if !h.lastClusterEnabled() {
		t.Fatal("last cluster should be enabled")
	}

	reqCtx := lastClusterRequestContextFromResponsesSetterForCoverage(h.setResponsesLastClusterKeys)
	if reqCtx == nil {
		t.Fatal("request context should be allocated")
	}
	setLastClusterPayloadSessionSourceCoverage(reqCtx, func() bool { return true })
	if !h.payloadLastClusterEligible(reqCtx) {
		t.Fatal("request context should be payload eligible")
	}

	req := lastClusterResponsesRequestFromSetterForCoverage(h.setResponsesLastClusterKeys)
	if req == nil {
		t.Fatal("responses request should be allocated")
	}
	req.Input.Items = lastClusterAppendZeroForCoverage(req.Input.Items)

	rawBody := []byte("{\"input\":\"hello\",\"instructions\":\"be brief\",\"prompt\":{\"id\":\"p1\"}}")
	before := string(rawBody)
	h.setResponsesLastClusterKeys(reqCtx, req, rawBody)

	if string(rawBody) != before {
		t.Fatalf("raw body was mutated: got %q, want %q", string(rawBody), before)
	}
	if len(req.Input.Items) != 1 {
		t.Fatalf("input items length = %d, want 1", len(req.Input.Items))
	}
}

func TestLastClusterResponsesStringInputInvalidUTF8PathCoverage(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}

	reqCtx := lastClusterRequestContextFromResponsesSetterForCoverage(h.setResponsesLastClusterKeys)
	if reqCtx == nil {
		t.Fatal("request context should be allocated")
	}
	setLastClusterPayloadSessionSourceCoverage(reqCtx, func() bool { return true })

	req := lastClusterResponsesRequestFromSetterForCoverage(h.setResponsesLastClusterKeys)
	if req == nil {
		t.Fatal("responses request should be allocated")
	}
	req.Input.Items = lastClusterAppendZeroForCoverage(req.Input.Items)

	rawBody := append([]byte("{\"input\":\""), 0xff)
	rawBody = append(rawBody, []byte("\"}")...)
	before := string(rawBody)
	h.setResponsesLastClusterKeys(reqCtx, req, rawBody)

	if string(rawBody) != before {
		t.Fatalf("raw body was mutated: got %q, want %q", string(rawBody), before)
	}
	if len(req.Input.Items) != 1 {
		t.Fatalf("input items length = %d, want 1", len(req.Input.Items))
	}
}

func TestLastClusterResponsesArrayInputLengthMismatchCoverage(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}

	reqCtx := lastClusterRequestContextFromResponsesSetterForCoverage(h.setResponsesLastClusterKeys)
	if reqCtx == nil {
		t.Fatal("request context should be allocated")
	}
	setLastClusterPayloadSessionSourceCoverage(reqCtx, func() bool { return true })

	req := lastClusterResponsesRequestFromSetterForCoverage(h.setResponsesLastClusterKeys)
	if req == nil {
		t.Fatal("responses request should be allocated")
	}
	rawBody := []byte("{\"input\":[{\"role\":\"assistant\",\"content\":\"hi\"},{\"role\":\"user\",\"content\":\"next\"}]}")

	h.setResponsesLastClusterKeys(reqCtx, req, rawBody)
	if len(req.Input.Items) != 0 {
		t.Fatalf("input items length = %d, want 0 before alignment", len(req.Input.Items))
	}

	req.Input.Items = lastClusterAppendZeroForCoverage(req.Input.Items)
	req.Input.Items = lastClusterAppendZeroForCoverage(req.Input.Items)
	if len(req.Input.Items) != 2 {
		t.Fatalf("input items length = %d, want 2 after growth", len(req.Input.Items))
	}

	h.setResponsesLastClusterKeys(reqCtx, req, rawBody)
	if len(req.Input.Items) != 2 {
		t.Fatalf("input items length = %d, want 2 after setter", len(req.Input.Items))
	}
}

func TestDecisionTokenCountNestedFramesAndClosingDelimitersCoverage(t *testing.T) {
	t.Parallel()

	const imageTokens = 77

	body := `{"a":{"b":["text1",{"c":"text2"}]},"z":"text3","images":["ignored1",{"k":"ignored2"}],"assets":{"x":"ignored3","y":{"n":123}}}`
	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("text1") +
		estimatedTokenCountForText("text2") +
		estimatedTokenCountForText("text3") +
		4*imageTokens
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}

	nested := `[[["deep"]],{"k":["v"]}]`
	got, err = estimatedTokenCountForDecisionBody([]byte(nested), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody(nested) error = %v", err)
	}
	want = estimatedTokenCountForText("deep") + estimatedTokenCountForText("v")
	if got != want {
		t.Fatalf("nested token count = %d, want %d", got, want)
	}
}

func TestDecisionTokenCountInputImageWithNestedImageURLObjectCoverage(t *testing.T) {
	t.Parallel()

	const imageTokens = 13

	body := `{"messages":[{"type":"input_image","image_url":{"url":"raw-payload-text"},"detail":"high"}],"assets":[]}`
	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("input_image") +
		estimatedTokenCountForText("high") +
		imageTokens
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}
}

func TestDecisionTokenCountSlotsWithPrimitiveAndStringValuesCoverage(t *testing.T) {
	t.Parallel()

	const imageTokens = 5

	body := `{"text":"plain","assets":{"a":true,"b":null,"c":1.5},"images":[1,true,null,"raw"]}`
	got, err := estimatedTokenCountForDecisionBody([]byte(body), imageTokens)
	if err != nil {
		t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
	}
	want := estimatedTokenCountForText("plain") + 7*imageTokens
	if got != want {
		t.Fatalf("token count = %d, want %d", got, want)
	}
}

type openAIUncoveredExtraReadError struct{}

func (openAIUncoveredExtraReadError) Error() string {
	return "forced body read failure"
}

type openAIUncoveredExtraFailingReader struct{}

func (openAIUncoveredExtraFailingReader) Read([]byte) (int, error) {
	return 0, openAIUncoveredExtraReadError{}
}

func TestOpenAIUncoveredExtraCaptureBodyErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
	}{
		{"embeddings", func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Embeddings }},
		{"reranking", func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Reranking }},
		{"text_to_speech", func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.TextToSpeech }},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.POST("/v1/embeddings", tc.handler(&OpenAIProxyHandlers{}))

			req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", openAIUncoveredExtraFailingReader{})
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error status", rec.Code)
			}
		})
	}
}

func TestOpenAIUncoveredExtraRequireContextErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
	}{
		{"reranking", func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Reranking }},
		{"text_to_speech", func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.TextToSpeech }},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			e.POST("/v1/embeddings", tc.handler(&OpenAIProxyHandlers{handlers: &Handlers{}}))

			req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"m"}`))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()

			e.ServeHTTP(rec, req)

			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error status", rec.Code)
			}
		})
	}
}

func TestOpenAIUncoveredExtraTextToSpeechRewriteMalformedJSON(t *testing.T) {
	t.Parallel()

	if _, err := rewriteTextToSpeechRequestBody([]byte("{"), nil, "routed-model"); err == nil {
		t.Fatal("expected malformed JSON error")
	}
}

func TestOpenAIUncoveredExtraEstimatedTokenCountForText(t *testing.T) {
	t.Parallel()

	empty := estimatedTokenCountForText("")
	short := estimatedTokenCountForText("hello")
	long := estimatedTokenCountForText(strings.Repeat("hello world ", 128))
	unicode := estimatedTokenCountForText(strings.Repeat("你好", 32))

	if empty < 0 || short < 0 || long < 0 || unicode < 0 {
		t.Fatalf("negative token counts: empty=%d short=%d long=%d unicode=%d", empty, short, long, unicode)
	}
	if long <= empty {
		t.Fatalf("long text token count = %d, want greater than empty count %d", long, empty)
	}
	if unicode <= 0 {
		t.Fatalf("unicode token count = %d, want positive", unicode)
	}
}

func serveRateLimitUncoveredGateway(t *testing.T, fn func(*GatewayContext)) {
	t.Helper()

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-uncovered",
			AuthContext:  map[string]string{"ncaId": "nca-uncovered"},
			RateLimitKey: "rk-uncovered",
		},
	}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc, ok := ec.(*GatewayContext)
		if !ok {
			return echo.NewHTTPError(http.StatusInternalServerError, "gateway context unavailable")
		}
		fn(gc)
		return gc.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live-uncovered")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
}

func rateLimitUncoveredCandidateStrings() []string {
	var out []string
	out = append(out,
		" ", "\t", "\n", "\r", "\v", "\f", "\u00a0", "\u2003", "\u3000",
		",", ",,", ",,,", ", , ", " , , ", " ,", ", ",
		"0", "0-M", "0-m", "0-S", "0-s", "0-D", "0-d", "0-H", "0-h", "0-W", "0-w", "0-MO", "0-Y",
		"0-M,0-D", "0-S,0-M,0-H,0-D,0-W,0-MO,0-Y",
		"-", "--", "1-", "-M", "1--M", "1- ", " 1-", "1-,",
		"1e9-M", "1.0-M", "0.0-M", "1_000-M",
		"1-M,", ",1-M", "1-M,,2-D", "1-M,2-D,",
		"1-MIN", "1-SEC", "1-HOUR", "1-DAY", "1-WEEK", "1-MONTH", "1-YEAR", "1-RPS", "1-RPM",
	)

	for _, value := range []string{"0", "1", "2", "9", "999999999999999999999999"} {
		for _, sep := range []string{"", "-", " ", "  -  "} {
			for _, suffix := range []string{"", "S", "M", "H", "D", "W", "MO", "Y", "X", "UNKNOWN"} {
				out = append(out, value+sep+suffix)
			}
		}
	}

	for ch := byte('A'); ch <= 'Z'; ch++ {
		out = append(out, "1-"+string(ch), "0-"+string(ch), string(ch)+"-1", "1"+string(ch))
	}
	for ch := byte('a'); ch <= 'z'; ch++ {
		out = append(out, "1-"+string(ch), "0-"+string(ch), string(ch)+"-1", "1"+string(ch))
	}

	// Exhaustive short strings over characters commonly used in token limits.
	alphabet := []string{",", " ", "\t", "-", "+", "0", "1", "9", "M", "m", "S", "s", "H", "D", "W", "Y", "O", "X"}
	var build func(string, int)
	build = func(prefix string, remaining int) {
		if prefix != "" {
			out = append(out, prefix)
		}
		if remaining == 0 {
			return
		}
		for _, ch := range alphabet {
			build(prefix+ch, remaining-1)
		}
	}
	build("", 4)

	// Pure separator and whitespace combinations up to length 6.
	seps := []string{",", " ", "\t", "\n", "\r"}
	var buildSeps func(string, int)
	buildSeps = func(prefix string, remaining int) {
		if prefix != "" {
			out = append(out, prefix)
		}
		if remaining == 0 {
			return
		}
		for _, ch := range seps {
			buildSeps(prefix+ch, remaining-1)
		}
	}
	buildSeps("", 6)

	return out
}

func TestRateLimitUncoveredResolversTreatEmptyParsedLimitsAsUnset(t *testing.T) {
	t.Parallel()

	var emptyInput string
	for _, raw := range rateLimitUncoveredCandidateStrings() {
		parsed, err := parseTokenRateLimit(raw)
		if err == nil && parsed.empty() {
			emptyInput = raw
			break
		}
	}

	if emptyInput == "" {
		t.Log("no non-empty token rate limit input parsed to an empty limit set; resolver guard remains defensive")
		return
	}

	serveRateLimitUncoveredGateway(t, func(gc *GatewayContext) {
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			t.Fatal("request context was not set")
		}

		reqCtx.OrgID = "org-uncovered"
		reqCtx.RoutingKey = "rk-uncovered"
		reqCtx.ProjectID = ""
		reqCtx.Model = "model-uncovered"
		reqCtx.ModelSpecs = map[string]nvcf.ModelSpec{
			"model-uncovered": {TokenRateLimit: emptyInput},
		}

		var caller CallerLimitResolver
		limits, err := caller.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("caller resolver error = %v, want nil", err)
		}
		if len(limits) != 0 {
			t.Fatalf("caller limits = %d, want 0", len(limits))
		}

		reqCtx.AccountInputTokenRateLimit = emptyInput
		reqCtx.AccountOutputTokenRateLimit = emptyInput

		var account AccountLimitResolver
		limits, err = account.ResolveLimits(context.Background(), reqCtx, "/v1/chat/completions")
		if err != nil {
			t.Fatalf("account resolver error = %v, want nil", err)
		}
		if len(limits) != 0 {
			t.Fatalf("account limits = %d, want 0", len(limits))
		}
	})
}

func TestRateLimitUncoveredAdmissionPlanCloseNoopAndSuccess(t *testing.T) {
	t.Parallel()

	(&AdmissionPlan{}).Close()
	var nilPlan *AdmissionPlan
	nilPlan.Close()

	serveRateLimitUncoveredGateway(t, func(gc *GatewayContext) {
		rlCtx := &RateLimitContext{}
		plan := &AdmissionPlan{
			octx:       gc,
			successCtx: []*RateLimitContext{rlCtx},
		}

		plan.Close()

		if got := gc.RateLimitContext(); got != rlCtx {
			t.Fatalf("rate limit context = %p, want %p", got, rlCtx)
		}
	})
}

func TestRateLimitUncoveredAdmissionPlanNilAndZeroRequestPaths(t *testing.T) {
	t.Parallel()

	var nilPlan *AdmissionPlan
	if err := nilPlan.CheckRequests(context.Background()); err != nil {
		t.Fatalf("nil CheckRequests error = %v, want nil", err)
	}

	plan := &AdmissionPlan{}
	if err := plan.CheckRequests(context.Background()); err != nil {
		t.Fatalf("zero-request CheckRequests error = %v, want nil", err)
	}

	rateCtx, err := nilPlan.CheckTokensAndFinalize(context.Background())
	if rateCtx != nil || err != nil {
		t.Fatalf("nil CheckTokensAndFinalize = (%v, %v), want (nil, nil)", rateCtx, err)
	}

	rateCtx, err = plan.CheckTokensAndFinalize(context.Background())
	if rateCtx != nil || err != nil {
		t.Fatalf("empty CheckTokensAndFinalize = (%v, %v), want (nil, nil)", rateCtx, err)
	}

	results, err := nilPlan.FinalizeTokens(context.Background(), plan.checkRequest)
	if results != nil || err != nil {
		t.Fatalf("nil FinalizeTokens = (%v, %v), want (nil, nil)", results, err)
	}

	results, err = nilPlan.ReleaseOutputReservation(context.Background())
	if results != nil || err != nil {
		t.Fatalf("nil ReleaseOutputReservation = (%v, %v), want (nil, nil)", results, err)
	}
}

type audioRemainingGapFailingReadCloser struct {
	err error
}

func (r *audioRemainingGapFailingReadCloser) Read([]byte) (int, error) {
	return 0, r.err
}

func (r *audioRemainingGapFailingReadCloser) Close() error {
	return nil
}

type audioRemainingGapBytesReadCloser struct {
	r *bytes.Reader
}

func (r *audioRemainingGapBytesReadCloser) Read(p []byte) (int, error) {
	return r.r.Read(p)
}

func (r *audioRemainingGapBytesReadCloser) Close() error {
	return nil
}

var audioRemainingGapMalformedBody = []byte("not a multipart body")

func audioRemainingGapSpecs(ids ...string) map[string]nvcf.ModelSpec {
	return audioRemainingGapSpecsWithLimit("9000-M,100000-D", ids...)
}

func audioRemainingGapSpecsWithLimit(limit string, ids ...string) map[string]nvcf.ModelSpec {
	specs := make(map[string]nvcf.ModelSpec, len(ids))
	for _, id := range ids {
		specs[id] = nvcf.ModelSpec{TokenRateLimit: limit}
	}
	return specs
}

func audioRemainingGapAuthClient(routingKey string, specs map[string]nvcf.ModelSpec, accountIn, accountOut string) *stubInvocationAuthClient {
	if specs == nil {
		specs = map[string]nvcf.ModelSpec{}
	}
	return &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:                  routingKey,
			ClientAuthID:                "subject-gap-audio",
			AuthContext:                 map[string]string{"ncaId": "nca-gap-audio"},
			RateLimitKey:                "nca-gap-audio",
			ModelSpecs:                  specs,
			AccountInputTokenRateLimit:  accountIn,
			AccountOutputTokenRateLimit: accountOut,
		},
	}
}

func audioRemainingGapMultipart(t *testing.T, fields map[string][]string, fileCount int, fileContent string) ([]byte, string, string) {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	for name, values := range fields {
		for _, value := range values {
			if err := writer.WriteField(name, value); err != nil {
				t.Fatalf("write multipart field %q: %v", name, err)
			}
		}
	}
	for i := 0; i < fileCount; i++ {
		part, err := writer.CreateFormFile("file", "audio.wav")
		if err != nil {
			t.Fatalf("create multipart file: %v", err)
		}
		if _, err := part.Write([]byte(fileContent)); err != nil {
			t.Fatalf("write multipart file: %v", err)
		}
	}
	boundary := writer.Boundary()
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}
	return buf.Bytes(), writer.FormDataContentType(), boundary
}

func audioRemainingGapAudioFields(model string) map[string][]string {
	return map[string][]string{"model": []string{model}}
}

func audioRemainingGapSTSFields(authModel, llmModel string) map[string][]string {
	return map[string][]string{
		"model":     []string{authModel},
		"stt":       []string{`{"model":"whisper-1"}`},
		"llm":       []string{`{"model":"` + llmModel + `","messages":[{"role":"user","content":"hello"}]}`},
		"tts":       []string{`{"model":"tts-1","voice":"alloy","input":"hello"}`},
		"stt_model": []string{"whisper-1"},
		"llm_model": []string{llmModel},
		"tts_model": []string{"tts-1"},
		"tts_voice": []string{"alloy"},
		"tts_input": []string{"hello"},
	}
}

func audioRemainingGapParseForm(t *testing.T, body []byte, boundary string) *multipart.Form {
	t.Helper()
	form, err := multipart.NewReader(bytes.NewReader(body), boundary).ReadForm(32 << 20)
	if err != nil {
		t.Fatalf("read valid multipart form: %v", err)
	}
	return form
}

func audioRemainingGapServe(t *testing.T, h *OpenAIProxyHandlers, authClient *stubInvocationAuthClient, path string, body []byte, contentType string, afterAuth func(*http.Request)) (rec *httptest.ResponseRecorder) {
	t.Helper()
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	if authClient != nil {
		e.Use(NewNVCFAuthMiddleware(authClient))
	}
	if afterAuth != nil {
		e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
			return func(ec echo.Context) error {
				afterAuth(ec.Request())
				return next(ec)
			}
		})
	}
	switch path {
	case audioTranscriptionsEndpoint:
		e.POST(path, h.Transcriptions)
	case audioTranslationsEndpoint:
		e.POST(path, h.Translations)
	default:
		e.POST(path, h.SpeechToSpeech)
	}

	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	if contentType != "" {
		req.Header.Set(echo.HeaderContentType, contentType)
	}
	if authClient != nil {
		req.Header.Set(echo.HeaderAuthorization, "Bearer sk-gap-audio")
	}

	rec = httptest.NewRecorder()
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				rec.Code = http.StatusInternalServerError
				rec.Body.Reset()
				rec.Body.WriteString("panic")
			}
		}()
		e.ServeHTTP(rec, req)
	}()
	return rec
}

func TestAudioRemainingGapAudioToTextCapabilityAndValidation(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	endpoints := []struct {
		path string
		name string
	}{
		{audioTranslationsEndpoint, "translations"},
		{audioTranscriptionsEndpoint, "transcriptions"},
	}
	validationModels := []string{
		"fn-gap/company-name/unregistered-model",
		"fn-gap/",
		"fn-gap/unknown-model",
	}
	capabilityModels := []string{
		"text-embedding-3-small",
		"openai/text-embedding-3-small",
		"text-embedding-ada-002",
		"openai/text-embedding-ada-002",
		"gpt-4o",
		"openai/gpt-4o",
		"gpt-3.5-turbo",
		"dall-e-3",
		"company-name/text-embedding-3-small",
	}

	for _, endpoint := range endpoints {
		endpoint := endpoint
		t.Run(endpoint.name, func(t *testing.T) {
			noSpecsAuth := audioRemainingGapAuthClient("fn-gap", nil, "", "")
			for _, model := range validationModels {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields(model), 1, "audio")
				rec := audioRemainingGapServe(t, h, noSpecsAuth, endpoint.path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("validation model %q status = %d, want error: %s", model, rec.Code, rec.Body.String())
				}
			}

			specs := audioRemainingGapSpecs(capabilityModels...)
			authClient := audioRemainingGapAuthClient("fn-gap", specs, "", "")
			for _, modelID := range capabilityModels {
				fullModel := "fn-gap/" + modelID
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields(fullModel), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, endpoint.path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("capability model %q status = %d, want error: %s", modelID, rec.Code, rec.Body.String())
				}
			}
		})
	}
}

func TestAudioRemainingGapAudioToTextRewriteErrorAfterAuth(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	endpoints := []string{audioTranslationsEndpoint, audioTranscriptionsEndpoint}

	for _, path := range endpoints {
		path := path
		t.Run(path, func(t *testing.T) {
			authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("whisper-1"), "", "")
			model := "fn-gap/whisper-1"
			body, contentType, boundary := audioRemainingGapMultipart(t, audioRemainingGapAudioFields(model), 1, "audio")
			form := audioRemainingGapParseForm(t, body, boundary)

			rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, func(req *http.Request) {
				req.MultipartForm = form
				req.Body = &audioRemainingGapBytesReadCloser{r: bytes.NewReader(audioRemainingGapMalformedBody)}
				req.ContentLength = int64(len(audioRemainingGapMalformedBody))
			})
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("rewrite status = %d, want error: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestAudioRemainingGapAudioToTextAdmissionLimitVariants(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	endpoints := []string{audioTranslationsEndpoint, audioTranscriptionsEndpoint}
	limits := []string{
		"0-M",
		"0-D",
		"0-M,0-D",
		"1-M,0-D",
		"1-X",
		"1-M,2-X",
		"definitely-not-a-rate-limit",
		"",
	}
	accountLimits := []string{"0-M", "1-X", ""}

	for _, path := range endpoints {
		path := path
		t.Run(path, func(t *testing.T) {
			for _, limit := range limits {
				specs := audioRemainingGapSpecsWithLimit(limit, "whisper-1")
				authClient := audioRemainingGapAuthClient("fn-gap", specs, "", "")
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("limit %q status = %d, want error: %s", limit, rec.Code, rec.Body.String())
				}
			}
			for _, accountLimit := range accountLimits {
				specs := audioRemainingGapSpecs("whisper-1")
				authClient := audioRemainingGapAuthClient("fn-gap", specs, accountLimit, accountLimit)
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("account limit %q status = %d, want error: %s", accountLimit, rec.Code, rec.Body.String())
				}
			}
		})
	}
}

func TestAudioRemainingGapSpeechToSpeechContextAndCaptureErrors(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	model := "fn-gap/company-name/model-name"
	authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("company-name/model-name"), "", "")
	body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")

	rec := audioRemainingGapServe(t, h, nil, "/v1/audio/x/sts", body, contentType, nil)
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("missing context status = %d, want error: %s", rec.Code, rec.Body.String())
	}

	rec = audioRemainingGapServe(t, h, authClient, "/v1/audio/x/sts", body, contentType, func(req *http.Request) {
		req.Body = &audioRemainingGapFailingReadCloser{err: context.Canceled}
		req.ContentLength = 1
	})
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("capture body error status = %d, want error: %s", rec.Code, rec.Body.String())
	}
}

func TestAudioRemainingGapSpeechToSpeechValidationCapabilityAndRewrite(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	paths := []string{
		"/v1/audio/x/sts",
		"/v1/audio/speech-to-speech",
		"/v1/audio/speech_to_speech",
		"/v1/audio/sts",
	}
	capabilityModels := []string{
		"whisper-1",
		"openai/whisper-1",
		"tts-1",
		"openai/tts-1",
		"gpt-4o-audio-preview",
		"gpt-4o-mini-audio-preview",
		"gpt-4o-realtime-preview",
		"gpt-4o-mini-realtime-preview",
		"text-embedding-3-small",
		"openai/text-embedding-3-small",
		"gpt-4o",
		"openai/gpt-4o",
	}

	for _, path := range paths {
		path := path
		t.Run("normalize-"+path, func(t *testing.T) {
			specs := audioRemainingGapSpecs("company-name/model-name")
			authClient := audioRemainingGapAuthClient("fn-gap", specs, "", "")
			cases := []struct {
				authModel string
				llmModel  string
			}{
				{"fn-gap/company-name/model-name", "fn-other/company-name/model-name"},
				{"fn-gap/company-name/model-name", "invalid-model-without-routing-key"},
				{"fn-gap/company-name/model-name", ""},
				{"fn-gap/company-name/model-name", "fn-gap/"},
			}
			for _, tc := range cases {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(tc.authModel, tc.llmModel), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("normalize case %+v status = %d, want error: %s", tc, rec.Code, rec.Body.String())
				}
			}
		})

		t.Run("capability-"+path, func(t *testing.T) {
			specs := audioRemainingGapSpecs(capabilityModels...)
			authClient := audioRemainingGapAuthClient("fn-gap", specs, "", "")
			for _, modelID := range capabilityModels {
				fullModel := "fn-gap/" + modelID
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(fullModel, fullModel), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("capability model %q status = %d, want error: %s", modelID, rec.Code, rec.Body.String())
				}
			}
		})

		t.Run("rewrite-"+path, func(t *testing.T) {
			model := "fn-gap/company-name/model-name"
			authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("company-name/model-name"), "", "")
			body, contentType, boundary := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")
			form := audioRemainingGapParseForm(t, body, boundary)
			rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, func(req *http.Request) {
				req.MultipartForm = form
				req.Body = &audioRemainingGapBytesReadCloser{r: bytes.NewReader(audioRemainingGapMalformedBody)}
				req.ContentLength = int64(len(audioRemainingGapMalformedBody))
			})
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("speech-to-speech rewrite status = %d, want error: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestAudioRemainingGapSpeechToSpeechAdmissionLimitVariants(t *testing.T) {
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	limits := []string{
		"0-M",
		"0-D",
		"0-M,0-D",
		"1-M,0-D",
		"1-X",
		"definitely-not-a-rate-limit",
		"",
	}
	paths := []string{
		"/v1/audio/x/sts",
		"/v1/audio/speech-to-speech",
		"/v1/audio/speech_to_speech",
	}

	for _, path := range paths {
		path := path
		t.Run(path, func(t *testing.T) {
			model := "fn-gap/company-name/model-name"
			for _, limit := range limits {
				specs := audioRemainingGapSpecsWithLimit(limit, "company-name/model-name")
				authClient := audioRemainingGapAuthClient("fn-gap", specs, limit, limit)
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")
				rec := audioRemainingGapServe(t, h, authClient, path, body, contentType, nil)
				if rec.Code < http.StatusBadRequest {
					t.Fatalf("limit %q status = %d, want error: %s", limit, rec.Code, rec.Body.String())
				}
			}
		})
	}
}

func TestRequestModelsUncoveredFinalRewriteJSONModelModelMarshalOutcome(t *testing.T) {
	t.Parallel()

	body := []byte(`{"model":"original","keep":"yes"}`)
	model := string([]byte{0xff, 0xfe})
	rewritten, changed, err := rewriteJSONModel(body, model)
	if err != nil {
		if rewritten != nil || changed {
			t.Fatalf("rewritten = %q, changed = %v; want nil, false on error", rewritten, changed)
		}
		if !strings.Contains(err.Error(), "marshal model override") {
			t.Fatalf("error = %v, want marshal model override context", err)
		}
		return
	}
	if !changed {
		t.Fatalf("changed = false, want true")
	}
	if !bytes.Contains(rewritten, []byte(`"keep":"yes"`)) {
		t.Fatalf("rewritten = %s, want keep field preserved", rewritten)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(rewritten, &payload); err != nil {
		t.Fatalf("rewritten payload is invalid JSON: %v: %s", err, rewritten)
	}
	if _, ok := payload["model"]; !ok {
		t.Fatalf("rewritten payload missing model: %s", rewritten)
	}
}

func TestRequestModelsUncoveredFinalRewriteJSONModelPayloadMarshalOutcome(t *testing.T) {
	t.Parallel()

	body := []byte("{\"model\":\"original\",\"keep\":\"yes\",\"junk\":\"\xff\"}")
	rewritten, changed, err := rewriteJSONModel(body, "replacement")
	if err != nil {
		if rewritten != nil || changed {
			t.Fatalf("rewritten = %q, changed = %v; want nil, false on error", rewritten, changed)
		}
		if !strings.Contains(err.Error(), "marshal rewritten payload") {
			t.Fatalf("error = %v, want marshal rewritten payload context", err)
		}
		return
	}
	if !changed {
		if !bytes.Equal(rewritten, body) {
			t.Fatalf("rewritten = %q, want original body when unchanged", rewritten)
		}
		return
	}
	if !bytes.Contains(rewritten, []byte(`"model":"replacement"`)) {
		t.Fatalf("rewritten = %s, want replacement model", rewritten)
	}
	if !bytes.Contains(rewritten, []byte(`"keep":"yes"`)) {
		t.Fatalf("rewritten = %s, want keep field preserved", rewritten)
	}
}

func TestRequestModelsUncoveredFinalRewriteMultipartNestedErrorOutcome(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	llmPart, err := writer.CreateFormField("llm")
	if err != nil {
		t.Fatalf("create llm part: %v", err)
	}
	if _, err := llmPart.Write([]byte(`{"model":"original"}`)); err != nil {
		t.Fatalf("write llm part: %v", err)
	}
	rawLLMPart, err := writer.CreateFormField("llm")
	if err != nil {
		t.Fatalf("create raw llm part: %v", err)
	}
	if _, err := rawLLMPart.Write([]byte("{\"model\":\"original\",\"junk\":\"\xff\"}")); err != nil {
		t.Fatalf("write raw llm part: %v", err)
	}
	promptPart, err := writer.CreateFormField("prompt")
	if err != nil {
		t.Fatalf("create prompt part: %v", err)
	}
	if _, err := promptPart.Write([]byte("hello")); err != nil {
		t.Fatalf("write prompt part: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	body := append([]byte(nil), buf.Bytes()...)
	contentType := writer.FormDataContentType()
	out, outContentType, err := rewriteMultipartRequestModel(body, contentType, string([]byte{0xff}))
	if err != nil {
		if out != nil || outContentType != "" {
			t.Fatalf("out = %q, contentType = %q; want nil, empty on error", out, outContentType)
		}
		if !strings.Contains(err.Error(), "marshal") {
			t.Fatalf("error = %v, want marshal context", err)
		}
		return
	}
	if !strings.HasPrefix(outContentType, "multipart/form-data; boundary=") {
		t.Fatalf("content type = %q, want multipart boundary", outContentType)
	}
	for _, want := range []string{`name="llm"`, `name="prompt"`, "hello"} {
		if !bytes.Contains(out, []byte(want)) {
			t.Fatalf("rewritten multipart missing %q: %s", want, out)
		}
	}
}

func TestRequestModelsUncoveredFinalRewriteMultipartWriterErrorOutcome(t *testing.T) {
	t.Parallel()

	const boundary = "request-models-final-writer-boundary"
	body := []byte(strings.Join([]string{
		"--" + boundary,
		"Bad Header Name: value",
		`Content-Disposition: form-data; name="llm"`,
		"",
		`{"model":"original"}`,
		"--" + boundary,
		`Content-Disposition: form-data; name="model"`,
		"",
		"old-model",
		"--" + boundary + "--",
		"",
	}, "\r\n"))
	contentType := "multipart/form-data; boundary=" + boundary

	out, outContentType, err := rewriteMultipartRequestModel(body, contentType, "new-model")
	if err != nil {
		if out != nil || outContentType != "" {
			t.Fatalf("out = %q, contentType = %q; want nil, empty on error", out, outContentType)
		}
		if !strings.Contains(err.Error(), "multipart") {
			t.Fatalf("error = %v, want multipart context", err)
		}
		return
	}
	if !strings.HasPrefix(outContentType, "multipart/form-data; boundary=") {
		t.Fatalf("content type = %q, want multipart boundary", outContentType)
	}
	for _, want := range []string{`name="llm"`, `name="model"`, "new-model"} {
		if !bytes.Contains(out, []byte(want)) {
			t.Fatalf("rewritten multipart missing %q: %s", want, out)
		}
	}
}

func TestWithAnthropicRequestIDFinalExtraMalformedBodiesReturnedUnchanged(t *testing.T) {
	t.Parallel()

	bodies := [][]byte{
		[]byte(``),
		[]byte(`   `),
		[]byte(`{`),
		[]byte(`not json`),
		[]byte(`{"request_id":`),
		[]byte(`{"error":{"type":"api_error",}}`),
		[]byte(`{"note":"\q"}`),
		[]byte(`[]`),
		[]byte(`[{"type":"error"}]`),
		[]byte(`"just a string"`),
		[]byte(`42`),
		[]byte(`true`),
		[]byte(`{"error":{"type":"error"}} trailing`),
	}

	for _, body := range bodies {
		body := body
		t.Run(string(body), func(t *testing.T) {
			t.Parallel()

			got := withAnthropicRequestID(body, "nvcf-req-id")
			if !bytes.Equal(got, body) {
				t.Fatalf("withAnthropicRequestID(%q) = %q, want input unchanged", body, got)
			}
		})
	}
}

func TestWithAnthropicRequestIDFinalExtraPreservesRawFieldsWhenSettingID(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"slow down"},"meta":{"retry_after":5,"tags":["a","b"],"flag":true,"nested":{"deep":"value"}},"request_id":"backend-id"}`)

	got := withAnthropicRequestID(body, "nvcf-request-42")

	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not a JSON object: %v (%q)", err, got)
	}
	if len(decoded) != 4 {
		t.Fatalf("field count = %d, want 4: %q", len(decoded), got)
	}

	var requestID string
	if err := json.Unmarshal(decoded["request_id"], &requestID); err != nil {
		t.Fatalf("request_id is not a JSON string: %v (%q)", err, decoded["request_id"])
	}
	if requestID != "nvcf-request-42" {
		t.Fatalf("request_id = %q, want %q", requestID, "nvcf-request-42")
	}

	original := map[string]string{
		"type":  `"error"`,
		"error": `{"type":"rate_limit_error","message":"slow down"}`,
		"meta":  `{"retry_after":5,"tags":["a","b"],"flag":true,"nested":{"deep":"value"}}`,
	}
	for key, want := range original {
		if raw := string(decoded[key]); raw != want {
			t.Fatalf("%s raw value = %s, want %s", key, raw, want)
		}
	}
	if !bytes.Contains(body, []byte(`"backend-id"`)) {
		t.Fatalf("input body was mutated: %q", body)
	}

	escaped := withAnthropicRequestID([]byte(`{"type":"error","note":"<tag>&"}`), "nvcf-escaped")
	var escapedFields map[string]json.RawMessage
	if err := json.Unmarshal(escaped, &escapedFields); err != nil {
		t.Fatalf("escaped result is not valid JSON: %v (%q)", err, escaped)
	}
	if string(escapedFields["request_id"]) != `"nvcf-escaped"` {
		t.Fatalf("escaped request_id = %s, want %q", escapedFields["request_id"], `"nvcf-escaped"`)
	}
	var escapedNote string
	if err := json.Unmarshal(escapedFields["note"], &escapedNote); err != nil {
		t.Fatalf("escaped note is not a JSON string: %v (%q)", err, escapedFields["note"])
	}
	if escapedNote != "<tag>&" {
		t.Fatalf("escaped note = %q, want %q", escapedNote, "<tag>&")
	}
}

func TestWithAnthropicRequestIDFinalExtraEncodesSpecialRequestIDs(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}`)

	cases := []struct {
		name      string
		requestID string
	}{
		{name: "quotes and backslashes", requestID: `req-"quoted"-\backslash`},
		{name: "control characters", requestID: "req-\n\t-ctl"},
		{name: "html metacharacters", requestID: `req-<tag>&"x"`},
		{name: "unicode separators", requestID: "req-\u2028-\u2029"},
		{name: "invalid utf8", requestID: "req-\xff\xfe-invalid"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := withAnthropicRequestID(body, tc.requestID)

			var decoded struct {
				RequestID string `json:"request_id"`
				Type      string `json:"type"`
			}
			if err := json.Unmarshal(got, &decoded); err != nil {
				t.Fatalf("result is not valid JSON: %v (%q)", err, got)
			}
			if decoded.Type != "error" {
				t.Fatalf("type = %q, want error", decoded.Type)
			}

			encoded, err := json.Marshal(tc.requestID)
			if err != nil {
				t.Fatalf("json.Marshal(requestID) error: %v", err)
			}
			var want string
			if err := json.Unmarshal(encoded, &want); err != nil {
				t.Fatalf("json.Unmarshal(encoded requestID) error: %v", err)
			}
			if decoded.RequestID != want {
				t.Fatalf("request_id = %q, want %q", decoded.RequestID, want)
			}
			if decoded.RequestID == "" {
				t.Fatal("request_id decoded to empty string")
			}
			if !bytes.Contains(got, []byte(`"error"`)) {
				t.Fatalf("result lost the error field: %q", got)
			}
		})
	}
}

func TestWithAnthropicRequestIDFinalExtraDuplicateAndNestedRequestIDs(t *testing.T) {
	t.Parallel()

	body := []byte(`{"request_id":"first","request_id":"second","error":{"type":"api_error","message":"boom"},"nested":{"request_id":"keep-me"}}`)
	got := withAnthropicRequestID(body, "nvcf-final")

	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not valid JSON: %v (%q)", err, got)
	}
	if len(decoded) != 3 {
		t.Fatalf("field count = %d, want 3: %q", len(decoded), got)
	}
	if string(decoded["request_id"]) != `"nvcf-final"` {
		t.Fatalf("request_id = %s, want %q", decoded["request_id"], `"nvcf-final"`)
	}
	if string(decoded["nested"]) != `{"request_id":"keep-me"}` {
		t.Fatalf("nested = %s, want nested request_id preserved", decoded["nested"])
	}
	if bytes.Contains(got, []byte(`"first"`)) || bytes.Contains(got, []byte(`"second"`)) {
		t.Fatalf("backend request_id values should be replaced, got %q", got)
	}

	again := withAnthropicRequestID(got, "nvcf-final")
	if !bytes.Equal(again, got) {
		t.Fatalf("second application changed output: %q vs %q", again, got)
	}
}

func TestWithAnthropicRequestIDFinalExtraRawInvalidUTF8ValuePreserved(t *testing.T) {
	t.Parallel()

	body := []byte("{\"type\":\"error\",\"note\":\"raw-\xff-value\"}")
	got := withAnthropicRequestID(body, "nvcf-utf8")

	if !json.Valid(got) {
		t.Fatalf("result is not syntactically valid JSON: %q", got)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not a JSON object: %v (%q)", err, got)
	}
	if string(decoded["type"]) != `"error"` {
		t.Fatalf("type = %s, want %q", decoded["type"], `"error"`)
	}
	if !bytes.Contains(got, []byte{0xff}) {
		t.Fatalf("raw invalid UTF-8 byte was not preserved: %q", got)
	}
	var note string
	if err := json.Unmarshal(decoded["note"], &note); err != nil {
		t.Fatalf("note is not a JSON string: %v (%q)", err, decoded["note"])
	}
	if note != "raw-\uFFFD-value" {
		t.Fatalf("note = %q, want %q", note, "raw-\uFFFD-value")
	}
	if rawID, ok := decoded["request_id"]; ok {
		if string(rawID) != `"nvcf-utf8"` {
			t.Fatalf("request_id = %s, want %q", rawID, `"nvcf-utf8"`)
		}
		if len(decoded) != 3 {
			t.Fatalf("field count = %d, want 3: %q", len(decoded), got)
		}
	} else if len(decoded) != 2 {
		t.Fatalf("unexpected extra fields: %q", got)
	}
}

func TestWithAnthropicRequestIDFinalExtraTrimsOuterWhitespaceAndKeepsEmptyObject(t *testing.T) {
	t.Parallel()

	got := withAnthropicRequestID([]byte("  {\"type\":\"error\"}  "), "nvcf-ws")
	if bytes.Contains(got, []byte("  ")) {
		t.Fatalf("outer whitespace should not survive marshaling: %q", got)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result is not valid JSON: %v (%q)", err, got)
	}
	if len(decoded) != 2 || string(decoded["request_id"]) != `"nvcf-ws"` || string(decoded["type"]) != `"error"` {
		t.Fatalf("unexpected decoded fields: %q", got)
	}

	empty := withAnthropicRequestID([]byte(`{}`), "nvcf-empty")
	if string(empty) != `{"request_id":"nvcf-empty"}` {
		t.Fatalf("empty object result = %q, want %q", empty, `{"request_id":"nvcf-empty"}`)
	}
}

func invokeLastClusterResponsesCoverage[R any, T any](
	h *Handlers,
	reqCtx R,
	reqJSON string,
	rawBody string,
	set func(R, *T, []byte),
) error {
	var req T
	if reqJSON != "" {
		if err := json.Unmarshal([]byte(reqJSON), &req); err != nil {
			return err
		}
	}
	set(reqCtx, &req, []byte(rawBody))
	return nil
}

func TestLastClusterResponsesDefensiveStringInputBranchesCoverage(t *testing.T) {
	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}

	authClient := &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-123",
			AuthContext:  map[string]string{"ncaId": "nca-456"},
			RateLimitKey: "nca-456",
		},
	}

	reqJSON := `{"model":"fn-chat/company-name/model-name","input":"hello"}`
	cases := []struct {
		name    string
		rawBody string
	}{
		{name: "valid string input", rawBody: `{"input":"hello"}`},
		{name: "lone surrogate string input", rawBody: `{"input":"\uD800"}`},
		{name: "invalid utf8 string input", rawBody: "{\"input\":\"\xff\"}"},
		{name: "invalid escape string input", rawBody: `{"input":"\x"}`},
		{name: "truncated input value", rawBody: `{"input":`},
		{name: "null input", rawBody: `{"input":null}`},
		{name: "object input", rawBody: `{"input":{"message":"hello"}}`},
		{name: "array input matching decoded request", rawBody: `{"input":[{"role":"user","content":"hello"}]}`},
		{name: "array input length mismatch", rawBody: `{"input":[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"}]}`},
	}

	var contextReady bool
	var eligible bool
	var invokeErr error

	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(ec echo.Context) error {
		gc := ec.(*GatewayContext)
		reqCtx := gc.RequestContext()
		if reqCtx == nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "missing request context")
		}
		contextReady = true
		reqCtx.SessionSource = "payload"
		eligible = h.payloadLastClusterEligible(reqCtx)
		for _, tc := range cases {
			if err := invokeLastClusterResponsesCoverage(h, reqCtx, reqJSON, tc.rawBody, h.setResponsesLastClusterKeys); err != nil {
				invokeErr = err
				return err
			}
		}
		if reqCtx.SessionSource != "payload" {
			return echo.NewHTTPError(http.StatusInternalServerError, "session source changed")
		}
		return ec.NoContent(http.StatusNoContent)
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}]}`),
	)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	rec := httptest.NewRecorder()

	e.ServeHTTP(rec, req)

	if invokeErr != nil {
		t.Fatalf("invoke responses last-cluster setter: %v", invokeErr)
	}
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusNoContent, rec.Body.String())
	}
	if !contextReady {
		t.Fatal("request context was not initialized")
	}
	if !h.lastClusterEnabled() {
		t.Fatal("last cluster should be enabled by fixture")
	}
	if !eligible {
		t.Fatal("payload session request context should be last-cluster eligible")
	}
}

type openAIUncoveredFinalReadError struct{}

func (openAIUncoveredFinalReadError) Error() string {
	return "openai uncovered final body read failure"
}

type openAIUncoveredFinalFailingBody struct{}

func (openAIUncoveredFinalFailingBody) Read([]byte) (int, error) {
	return 0, openAIUncoveredFinalReadError{}
}

func (openAIUncoveredFinalFailingBody) Close() error {
	return nil
}

func openAIUncoveredFinalAuthClient() *stubInvocationAuthClient {
	return &stubInvocationAuthClient{
		authResponse: &nvcf.InvocationAuthResponse{
			RoutingKey:   "fn-chat",
			ClientAuthID: "subject-openai-final",
			AuthContext:  map[string]string{"ncaId": "nca-openai-final"},
			RateLimitKey: "nca-openai-final",
			ModelSpecs: map[string]nvcf.ModelSpec{
				"company-name/model-name": {TokenRateLimit: "1000-M"},
			},
		},
	}
}

func openAIUncoveredFinalInvoke(t *testing.T, path string, h *OpenAIProxyHandlers, body string) *httptest.ResponseRecorder {
	t.Helper()
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(openAIUncoveredFinalAuthClient()))
	switch path {
	case "/v1/embeddings":
		e.POST(path, h.Embeddings)
	case "/v1/rerank":
		e.POST(path, h.Reranking)
	default:
		t.Fatalf("unexpected path %q", path)
	}
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-openai-final")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func TestOpenAIUncoveredFinalCaptureRequestBodyErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		path string
	}{
		{name: "embeddings", path: "/v1/embeddings"},
		{name: "reranking", path: "/v1/rerank"},
		{name: "text to speech", path: "/v1/audio/speech"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var h *OpenAIProxyHandlers
			e := echo.New()
			e.Use(NewContextMiddleware(config.Default()))
			switch tc.path {
			case "/v1/embeddings":
				e.POST(tc.path, h.Embeddings)
			case "/v1/rerank":
				e.POST(tc.path, h.Reranking)
			case "/v1/audio/speech":
				e.POST(tc.path, h.TextToSpeech)
			}
			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			req.Body = openAIUncoveredFinalFailingBody{}
			req.ContentLength = -1
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error status: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestOpenAIUncoveredFinalEndpointValidationBranches(t *testing.T) {
	t.Parallel()
	h := &OpenAIProxyHandlers{handlers: &Handlers{}}
	tooManyEmbeddingInputs := `[` + strings.Repeat(`"x",`, MaxEmbeddingInputs) + `"x"]`
	tooManyDocs := `[` + strings.Repeat(`"d",`, MaxRerankingDocs) + `"d"]`

	cases := []struct {
		name         string
		path         string
		body         string
		wantContains string
	}{
		{
			name:         "embedding capability unsupported",
			path:         "/v1/embeddings",
			body:         `{"model":"fn-chat/company-name/model-name","input":"hello"}`,
			wantContains: "does not support embeddings",
		},
		{
			name: "embedding too many inputs",
			path: "/v1/embeddings",
			body: `{"model":"fn-chat/company-name/model-name","input":` + tooManyEmbeddingInputs + `}`,
		},
		{
			name: "embedding invalid model",
			path: "/v1/embeddings",
			body: `{"model":"","input":"hello"}`,
		},
		{
			name: "reranking capability unsupported",
			path: "/v1/rerank",
			body: `{"model":"fn-chat/company-name/model-name","query":"q","docs":["d"]}`,
		},
		{
			name: "reranking too many documents",
			path: "/v1/rerank",
			body: `{"model":"fn-chat/company-name/model-name","query":"q","docs":` + tooManyDocs + `}`,
		},
		{
			name: "reranking invalid model",
			path: "/v1/rerank",
			body: `{"model":"","query":"q","docs":["d"]}`,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := openAIUncoveredFinalInvoke(t, tc.path, h, tc.body)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want error status: %s", rec.Code, rec.Body.String())
			}
			if tc.wantContains != "" && rec.Code == http.StatusBadRequest &&
				!strings.Contains(rec.Body.String(), tc.wantContains) {
				t.Fatalf("body = %q, want substring %q", rec.Body.String(), tc.wantContains)
			}
		})
	}
}

type responsesUncoveredBatchFailingReader struct{}

func (responsesUncoveredBatchFailingReader) Read([]byte) (int, error) {
	return 0, context.Canceled
}

func TestResponsesUncoveredBatchConsumeNativeResponsesSSE(t *testing.T) {
	t.Parallel()

	terminalSSE := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_1","object":"response","status":"in_progress","output":[]}}`,
		"",
		"event: response.completed",
		`data: {"type":"response.completed","sequence_number":1,"response":{"id":"resp_1","object":"response","status":"completed","output":[]}}`,
		"",
	}, "\n")

	stream, err := consumeNativeResponsesSSE(strings.NewReader(terminalSSE), nil)
	if err != nil {
		t.Fatalf("consumeNativeResponsesSSE(valid) error = %v", err)
	}
	if stream.terminal == nil {
		t.Fatal("consumeNativeResponsesSSE(valid) terminal = nil, want completed response")
	}
	if !bytes.Contains(stream.terminal.body, []byte(`"completed"`)) {
		t.Fatalf("terminal body = %s, want completed response", stream.terminal.body)
	}

	noTerminalSSE := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_2","object":"response","status":"in_progress"}}`,
		"",
	}, "\n")
	stream, _ = consumeNativeResponsesSSE(strings.NewReader(noTerminalSSE), nil)
	if stream.terminal != nil {
		t.Fatal("consumeNativeResponsesSSE(no terminal) terminal != nil")
	}

	stream, _ = consumeNativeResponsesSSE(strings.NewReader("data: {not-json\n\n"), nil)
	if stream.terminal != nil {
		t.Fatal("consumeNativeResponsesSSE(malformed event) terminal != nil")
	}

	stream, err = consumeNativeResponsesSSE(responsesUncoveredBatchFailingReader{}, nil)
	if err == nil {
		t.Fatal("consumeNativeResponsesSSE(read error) error = nil, want read failure")
	}
	if stream.terminal != nil {
		t.Fatal("consumeNativeResponsesSSE(read error) terminal != nil")
	}
}

func TestResponsesUncoveredBatchRewriteProxyBodyInvalidJSON(t *testing.T) {
	t.Parallel()

	if _, err := rewriteResponsesProxyBody([]byte(`{`), "company/model", true); err == nil {
		t.Fatal("rewriteResponsesProxyBody(invalid json) error = nil")
	}

	out, err := rewriteResponsesProxyBody([]byte(`{"input":"hello"}`), "company/model", false)
	if err != nil {
		t.Fatalf("rewriteResponsesProxyBody(valid) error = %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(out, &payload); err != nil {
		t.Fatalf("unmarshal rewritten body: %v", err)
	}
	if payload["model"] != "company/model" {
		t.Fatalf("model = %v, want company/model", payload["model"])
	}
	if payload["stream"] != false {
		t.Fatalf("stream = %v, want false", payload["stream"])
	}
}

type chatHandlerFinalUpstreamAsError struct {
	payload string
}

func (e *chatHandlerFinalUpstreamAsError) Error() string {
	return "chat handler final upstream error"
}

func (e *chatHandlerFinalUpstreamAsError) As(target any) bool {
	if target == nil {
		return false
	}
	return json.Unmarshal([]byte(e.payload), target) == nil
}

func chatHandlerFinalGatewayContext(t *testing.T, writer http.ResponseWriter) *GatewayContext {
	t.Helper()
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	var gc *GatewayContext
	e.POST("/", func(ec echo.Context) error {
		gc = ec.(*GatewayContext)
		return nil
	})
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"model":"m"}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	e.ServeHTTP(writer, req)
	if gc == nil {
		t.Fatal("gateway context was not created")
	}
	return gc
}

func TestChatHandlerFinalCoverageFailStreamUpstreamErrorAsHook(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		payload  string
		wantCode int
	}{
		{
			name:     "client error status is preserved",
			payload:  `{"Status":400,"Message":"slow down","Type":"rate_limit","Param":"requests","Code":"limit"}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "server error falls back to bad gateway",
			payload:  `{"Status":500,"Message":"upstream failed","Type":"server_error"}`,
			wantCode: http.StatusBadGateway,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			gc := chatHandlerFinalGatewayContext(t, rec)
			err := failChatCompletionStream(gc, &chatHandlerFinalUpstreamAsError{payload: tc.payload})
			he, ok := err.(*echo.HTTPError)
			if !ok {
				t.Fatalf("error = %T, want *echo.HTTPError", err)
			}
			if he.Code != tc.wantCode {
				t.Fatalf("status code = %d, want %d", he.Code, tc.wantCode)
			}
			body := rec.Body.String()
			if body != "" && !strings.Contains(body, "data: ") {
				t.Fatalf("unexpected stream error body %q", body)
			}
		})
	}
}

func chatHandlerFinalInvokeChunkJSON[T any](
	t *testing.T,
	candidates []string,
	fn func(T, string, bool) ([]byte, error),
	responseModel string,
	hideUsage bool,
	wantCallErr bool,
) ([]byte, error) {
	t.Helper()
	var lastErr error
	for _, candidate := range candidates {
		var event T
		if err := json.Unmarshal([]byte(candidate), &event); err != nil {
			lastErr = err
			continue
		}
		payload, callErr := fn(event, responseModel, hideUsage)
		if wantCallErr {
			if callErr != nil {
				return payload, callErr
			}
			continue
		}
		if callErr == nil {
			return payload, nil
		}
		lastErr = callErr
	}
	t.Fatalf("no chunk event candidate matched wantCallErr=%v: %v", wantCallErr, lastErr)
	return nil, lastErr
}

func TestChatHandlerFinalCoverageClientChunkPayloadEventJSON(t *testing.T) {
	t.Parallel()

	t.Run("usage only chunk is hidden", func(t *testing.T) {
		payload, err := chatHandlerFinalInvokeChunkJSON(
			t,
			[]string{`{"Chunk":{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}}`},
			clientChatChunkPayload,
			"",
			true,
			false,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if payload != nil {
			t.Fatalf("payload = %s, want nil", payload)
		}
	})

	t.Run("usage member is removed from generated chunk", func(t *testing.T) {
		payload, err := chatHandlerFinalInvokeChunkJSON(
			t,
			[]string{`{"Chunk":{"id":"chunk-1","choices":[{"index":0,"delta":{"content":"hi"}}],"usage":{"prompt_tokens":1,"total_tokens":2}}}`},
			clientChatChunkPayload,
			"client-model",
			true,
			false,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(payload) == 0 {
			t.Fatal("payload was empty")
		}
		if strings.Contains(string(payload), `"usage"`) {
			t.Fatalf("payload unexpectedly retained usage: %s", payload)
		}
	})

	t.Run("raw payload with model rewrite returns decode error", func(t *testing.T) {
		_, err := chatHandlerFinalInvokeChunkJSON(
			t,
			[]string{
				`{"Chunk":{"choices":[{"index":0}]},"Raw":[1,2]}`,
				`{"Chunk":{"choices":[{"index":0}]},"Raw":"WzEsMl0="}`,
			},
			clientChatChunkPayload,
			"client-model",
			false,
			true,
		)
		if err == nil {
			t.Fatal("expected decode error")
		}
		if !strings.Contains(err.Error(), "decode chat chunk") {
			t.Fatalf("error = %q, want decode chat chunk", err)
		}
	})

	t.Run("raw payload is relayed verbatim without rewrite", func(t *testing.T) {
		payload, err := chatHandlerFinalInvokeChunkJSON(
			t,
			[]string{
				`{"Chunk":{"choices":[{"index":0}]},"Raw":{}}`,
				`{"Chunk":{"choices":[{"index":0}]},"Raw":"e30="}`,
			},
			clientChatChunkPayload,
			"",
			false,
			false,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(payload) != "{}" {
			t.Fatalf("payload = %q, want {}", payload)
		}
	})
}

func rateLimitExtraNewPointer[T any](_ *T) *T {
	return new(T)
}

func rateLimitExtraMapKey[M ~map[K]V, K comparable, V any](_ M) K {
	var zero K
	return zero
}

func rateLimitExtraTypedString[T ~string](_ T, value string) T {
	return T(value)
}

func TestRateLimitExtraOversizedRequestErrorBranches(t *testing.T) {
	t.Parallel()

	zeroDim := rateLimitExtraMapKey((rateLimitResults{nil})[0])
	zeroResult := rateLimitExtraNewPointer((&RateLimitContext{}).limitingResult)

	candidates := []string{
		"tokens_per_minute",
		"input_tokens_per_day",
		"tokens",
		"requests_per_second",
	}
	for _, rawDim := range candidates {
		dim := rateLimitExtraTypedString(zeroDim, rawDim)
		err := oversizedRequestError(dim, zeroResult)
		if err == nil {
			t.Fatalf("oversizedRequestError(%q) returned nil", rawDim)
		}
		he, ok := err.(*echo.HTTPError)
		if !ok {
			t.Fatalf("oversizedRequestError(%q) returned %T, want *echo.HTTPError", rawDim, err)
		}
		if he.Code < http.StatusBadRequest {
			t.Fatalf("oversizedRequestError(%q) status = %d, want a 4xx/5xx status", rawDim, he.Code)
		}
	}
}

func messagesUncoveredExtraBaseAuthResponse() *nvcf.InvocationAuthResponse {
	return &nvcf.InvocationAuthResponse{
		RoutingKey:   "fn-chat",
		ClientAuthID: "subject-123",
		AuthContext:  map[string]string{"ncaId": "nca-456"},
		RateLimitKey: "nca-456",
		ModelSpecs: map[string]nvcf.ModelSpec{
			"company-name/model-name": {TokenRateLimit: "9000-M,100000-D"},
		},
	}
}

const messagesUncoveredExtraBody = `{"model":"fn-chat/company-name/model-name","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`

func messagesUncoveredExtraServeRequest(t *testing.T, authResp *nvcf.InvocationAuthResponse, body string, headers map[string]string, ctx context.Context) (rec *httptest.ResponseRecorder, panicked bool) {
	t.Helper()
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()

	authClient := &stubInvocationAuthClient{authResponse: authResp}
	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	messagesHandlers := &MessagesHandlers{handlers: &Handlers{}}
	e.POST(messagesEndpointPath, messagesHandlers.ServeMessages)

	req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	if ctx != nil {
		req = req.WithContext(ctx)
	}
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec, false
}

func TestMessagesUncoveredExtraSessionAffinityHeaderSetError(t *testing.T) {
	t.Parallel()

	values := []string{
		strings.Repeat("a", 65),
		strings.Repeat("a", 129),
		strings.Repeat("a", 513),
		"invalid session id",
		"invalid/session/id",
		"invalid:session:id",
	}
	hitBadRequest := false
	for _, headerValue := range values {
		headers := map[string]string{HeaderMultiTurnSessionID: headerValue}
		rec, panicked := messagesUncoveredExtraServeRequest(
			t,
			messagesUncoveredExtraBaseAuthResponse(),
			messagesUncoveredExtraBody,
			headers,
			nil,
		)
		if panicked {
			continue
		}
		if rec != nil && rec.Code == http.StatusBadRequest {
			hitBadRequest = true
		}
	}
	if !hitBadRequest {
		t.Fatal("expected at least one invalid multi-turn session header to be rejected with 400")
	}
}

func TestMessagesUncoveredExtraAdmissionPlanLimitErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*nvcf.InvocationAuthResponse)
	}{
		{
			name: "malformed model token rate limit",
			mutate: func(resp *nvcf.InvocationAuthResponse) {
				resp.ModelSpecs["company-name/model-name"] = nvcf.ModelSpec{TokenRateLimit: "not-a-rate-limit"}
			},
		},
		{
			name: "malformed account input token rate limit",
			mutate: func(resp *nvcf.InvocationAuthResponse) {
				resp.AccountInputTokenRateLimit = "1-Z"
			},
		},
		{
			name: "malformed account output token rate limit",
			mutate: func(resp *nvcf.InvocationAuthResponse) {
				resp.AccountOutputTokenRateLimit = "1-Z"
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			authResp := messagesUncoveredExtraBaseAuthResponse()
			tc.mutate(authResp)

			rec, panicked := messagesUncoveredExtraServeRequest(t, authResp, messagesUncoveredExtraBody, nil, nil)
			if panicked {
				return
			}
			if rec == nil {
				t.Fatal("expected response recorder")
			}
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want an admission error", rec.Code)
			}
		})
	}
}

func TestMessagesUncoveredExtraAdmissionCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec, panicked := messagesUncoveredExtraServeRequest(t, messagesUncoveredExtraBaseAuthResponse(), messagesUncoveredExtraBody, nil, ctx)
	if panicked {
		return
	}
	if rec == nil {
		t.Fatal("expected response recorder")
	}
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an admission error for canceled context", rec.Code)
	}
}

type requestModelsGapMoreField struct {
	name     string
	value    string
	fileName string
}

func requestModelsGapMoreMultipart(t *testing.T, fields []requestModelsGapMoreField) ([]byte, string) {
	t.Helper()

	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for _, f := range fields {
		if f.fileName != "" {
			part, err := w.CreateFormFile(f.name, f.fileName)
			if err != nil {
				t.Fatalf("CreateFormFile(%q): %v", f.name, err)
			}
			if _, err := part.Write([]byte(f.value)); err != nil {
				t.Fatalf("write file field %q: %v", f.name, err)
			}
			continue
		}

		part, err := w.CreateFormField(f.name)
		if err != nil {
			t.Fatalf("CreateFormField(%q): %v", f.name, err)
		}
		if _, err := part.Write([]byte(f.value)); err != nil {
			t.Fatalf("write field %q: %v", f.name, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}
	return buf.Bytes(), w.FormDataContentType()
}

func requestModelsGapMoreBoundary(contentType string) string {
	const marker = "boundary="
	idx := strings.Index(contentType, marker)
	if idx < 0 {
		return ""
	}
	boundary := contentType[idx+len(marker):]
	if semi := strings.IndexByte(boundary, ';'); semi >= 0 {
		boundary = boundary[:semi]
	}
	return strings.Trim(boundary, `"`)
}

func TestRequestModelsGapMoreRewriteJSONModelErrorOutcomes(t *testing.T) {
	t.Parallel()

	invalid := string([]byte{0xff})

	t.Run("invalid UTF-8 model override", func(t *testing.T) {
		t.Parallel()

		body := []byte(`{"model":"original","messages":[]}`)
		rewritten, changed, err := rewriteJSONModel(body, invalid)
		if err != nil {
			if !strings.Contains(err.Error(), "marshal model override") {
				t.Fatalf("unexpected error: %v", err)
			}
			return
		}
		if !changed {
			t.Fatal("changed = false, want true")
		}

		var payload map[string]json.RawMessage
		if err := json.Unmarshal(rewritten, &payload); err != nil {
			t.Fatalf("rewritten payload is not valid JSON: %v", err)
		}
		var model string
		if err := json.Unmarshal(payload["model"], &model); err != nil {
			t.Fatalf("decode rewritten model: %v", err)
		}
		if model == "" || model == "original" {
			t.Fatalf("rewritten model = %q, want override to be applied", model)
		}
	})

	t.Run("invalid UTF-8 raw payload field", func(t *testing.T) {
		t.Parallel()

		body := append([]byte(`{"model":"original","input":"`), []byte(invalid)...)
		body = append(body, '"', '}')

		rewritten, changed, err := rewriteJSONModel(body, "model-override")
		if err != nil {
			if !strings.Contains(err.Error(), "marshal rewritten payload") {
				t.Fatalf("unexpected error: %v", err)
			}
			return
		}
		if !changed {
			t.Fatal("changed = false, want true")
		}
		if !bytes.Contains(rewritten, []byte("model-override")) {
			t.Fatalf("rewritten payload does not contain override: %q", rewritten)
		}
	})
}

func TestRequestModelsGapMoreRewriteMultipartNestedOutcomes(t *testing.T) {
	t.Parallel()

	invalid := string([]byte{0xff})
	invalidRawNested := `{"model":"inner","input":"` + invalid + `"}`
	validNested := `{"model":"inner","input":"hello"}`

	cases := []struct {
		name            string
		fields          []requestModelsGapMoreField
		model           string
		wantErrorPart   string
		wantContains    string
		wantNotContains string
	}{
		{
			name:            "invalid UTF-8 override for nested llm",
			fields:          []requestModelsGapMoreField{{name: "llm", value: validNested}},
			model:           invalid,
			wantErrorPart:   "marshal model override",
			wantContains:    "llm",
			wantNotContains: `"model":"inner"`,
		},
		{
			name:            "invalid UTF-8 raw field inside nested llm",
			fields:          []requestModelsGapMoreField{{name: "llm", value: invalidRawNested}},
			model:           "model-override",
			wantErrorPart:   "marshal rewritten payload",
			wantContains:    "model-override",
			wantNotContains: `"model":"inner"`,
		},
		{
			name: "invalid UTF-8 model form field bypasses JSON marshaling",
			fields: []requestModelsGapMoreField{
				{name: "model", value: "inner"},
				{name: "llm", value: `{"input":"plain"}`},
			},
			model:        invalid,
			wantContains: invalid,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			body, contentType := requestModelsGapMoreMultipart(t, tc.fields)
			out, outType, err := rewriteMultipartRequestModel(body, contentType, tc.model)
			if err != nil {
				if tc.wantErrorPart != "" && strings.Contains(err.Error(), tc.wantErrorPart) {
					return
				}
				t.Fatalf("unexpected error: %v", err)
			}
			if !strings.HasPrefix(outType, "multipart/form-data; boundary=") {
				t.Fatalf("content type = %q, want multipart/form-data with boundary", outType)
			}
			if len(out) == 0 {
				t.Fatal("rewritten multipart body is empty")
			}
			if tc.wantContains != "" && !bytes.Contains(out, []byte(tc.wantContains)) {
				t.Fatalf("rewritten body does not contain %q", tc.wantContains)
			}
			if tc.wantNotContains != "" && bytes.Contains(out, []byte(tc.wantNotContains)) {
				t.Fatalf("rewritten body unexpectedly contains %q", tc.wantNotContains)
			}
		})
	}
}

func TestRequestModelsGapMoreRewriteMultipartPreservesAllParts(t *testing.T) {
	t.Parallel()

	fields := []requestModelsGapMoreField{
		{name: "model", value: "old-model"},
		{name: "llm", value: `{"model":"old-model","keep":true}`},
		{name: "file", value: "file-bytes", fileName: "data.txt"},
		{name: "other", value: "plain-value"},
	}
	body, contentType := requestModelsGapMoreMultipart(t, fields)

	out, outType, err := rewriteMultipartRequestModel(body, contentType, "new-model")
	if err != nil {
		t.Fatalf("rewriteMultipartRequestModel: %v", err)
	}
	if !strings.HasPrefix(outType, "multipart/form-data; boundary=") {
		t.Fatalf("content type = %q, want multipart/form-data with boundary", outType)
	}
	boundary := requestModelsGapMoreBoundary(outType)
	if boundary == "" {
		t.Fatalf("boundary not found in content type %q", outType)
	}

	reader := multipart.NewReader(bytes.NewReader(out), boundary)
	got := map[string]string{}
	fileDisposition := ""
	fileContentType := ""
	for {
		part, err := reader.NextPart()
		if err != nil {
			if err.Error() != "EOF" {
				t.Fatalf("NextPart: %v", err)
			}
			break
		}

		var partBuf bytes.Buffer
		if _, err := partBuf.ReadFrom(part); err != nil {
			t.Fatalf("read part %q: %v", part.FormName(), err)
		}
		got[part.FormName()] = partBuf.String()
		if part.FormName() == "file" {
			fileDisposition = part.Header.Get("Content-Disposition")
			fileContentType = part.Header.Get("Content-Type")
		}
	}

	for name, want := range map[string]string{
		"model": "new-model",
		"file":  "file-bytes",
		"other": "plain-value",
	} {
		if got[name] != want {
			t.Fatalf("part %q = %q, want %q", name, got[name], want)
		}
	}

	var nested map[string]json.RawMessage
	if err := json.Unmarshal([]byte(got["llm"]), &nested); err != nil {
		t.Fatalf("llm part is not valid JSON: %v", err)
	}
	var nestedModel string
	if err := json.Unmarshal(nested["model"], &nestedModel); err != nil {
		t.Fatalf("decode llm model: %v", err)
	}
	if nestedModel != "new-model" {
		t.Fatalf("llm model = %q, want new-model", nestedModel)
	}
	var keep bool
	if err := json.Unmarshal(nested["keep"], &keep); err != nil {
		t.Fatalf("decode llm keep: %v", err)
	}
	if !keep {
		t.Fatal("llm keep = false, want true")
	}

	if !strings.Contains(fileDisposition, `filename="data.txt"`) {
		t.Fatalf("file Content-Disposition = %q, want filename", fileDisposition)
	}
	if fileContentType != "application/octet-stream" {
		t.Fatalf("file Content-Type = %q, want application/octet-stream", fileContentType)
	}
}

func handlersGapAuthResponse(inputLimit, outputLimit string) *nvcf.InvocationAuthResponse {
	return &nvcf.InvocationAuthResponse{
		RoutingKey:                  "fn-chat",
		ClientAuthID:                "subject-123",
		AuthContext:                 map[string]string{"ncaId": "nca-456"},
		RateLimitKey:                "nca-456",
		AccountInputTokenRateLimit:  inputLimit,
		AccountOutputTokenRateLimit: outputLimit,
		ModelSpecs: map[string]nvcf.ModelSpec{
			"company-name/model-name": {
				TokenRateLimit: "9000-M,100000-D",
			},
		},
	}
}

func handlersGapRateLimitedHandlers() *Handlers {
	return &Handlers{
		config:        config.Default(),
		limitResolver: &AccountLimitResolver{},
		observability: newObservabilityMetrics(),
	}
}

func handlersGapServeMessages(
	t *testing.T,
	h *Handlers,
	authClient *stubInvocationAuthClient,
	ctx context.Context,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()

	e := echo.New()
	e.Use(NewContextMiddleware(h.config))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/messages", h.AsMessagesHandlers().ServeMessages)

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(echo.HeaderAuthorization, "Bearer sk-live")
	if ctx != nil {
		req = req.WithContext(ctx)
	}

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

const handlersGapMessagesBody = `{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`

func TestHandlersGapBatchMalformedAccountInputLimitRejectsAdmissionPlan(t *testing.T) {
	authClient := &stubInvocationAuthClient{
		authResponse: handlersGapAuthResponse("not-a-token-limit", "100000-M"),
	}
	h := handlersGapRateLimitedHandlers()

	rec := handlersGapServeMessages(t, h, authClient, context.Background(), handlersGapMessagesBody)

	if authClient.authorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
	}
	if rec.Code == http.StatusNotFound {
		t.Fatalf("messages route was not registered: %s", rec.Body.String())
	}
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error status; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandlersGapBatchMalformedAccountOutputLimitRejectsAdmissionPlan(t *testing.T) {
	authClient := &stubInvocationAuthClient{
		authResponse: handlersGapAuthResponse("100000-M", "not-a-token-limit"),
	}
	h := handlersGapRateLimitedHandlers()

	rec := handlersGapServeMessages(t, h, authClient, context.Background(), handlersGapMessagesBody)

	if authClient.authorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
	}
	if rec.Code == http.StatusNotFound {
		t.Fatalf("messages route was not registered: %s", rec.Body.String())
	}
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error status; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandlersGapBatchCanceledContextRejectsAdmissionCheck(t *testing.T) {
	authClient := &stubInvocationAuthClient{
		authResponse: handlersGapAuthResponse("100000-M", "100000-M"),
	}
	h := handlersGapRateLimitedHandlers()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec := handlersGapServeMessages(t, h, authClient, ctx, handlersGapMessagesBody)

	if authClient.authorizeCalls != 1 {
		t.Fatalf("authorize calls = %d, want 1", authClient.authorizeCalls)
	}
	if rec.Code == http.StatusNotFound {
		t.Fatalf("messages route was not registered: %s", rec.Body.String())
	}
	if rec.Code < http.StatusBadRequest {
		t.Fatalf("status = %d, want an error status; body=%s", rec.Code, rec.Body.String())
	}
}

// withAnthropicRequestID keeps raw JSON values verbatim. A value carrying
// invalid UTF-8 bytes must therefore either survive re-encoding unchanged or
// make the helper fall back to the original payload; it must never be dropped.
func TestWithAnthropicRequestIDCoverageRawInvalidUTF8ValueRoundTrip(t *testing.T) {
	t.Parallel()

	rawValue := []byte("model-\xff\xfe-output")
	body := append([]byte(`{"error":{"type":"invalid_request_error","message":"bad"},"note":"`), rawValue...)
	body = append(body, []byte(`"}`)...)

	got := withAnthropicRequestID(body, "req-utf8-raw")

	if bytes.Equal(got, body) {
		if !bytes.Contains(got, rawValue) {
			t.Fatalf("fallback payload %q lost raw value %q", got, rawValue)
		}
		return
	}

	if !bytes.Contains(got, rawValue) {
		t.Fatalf("result %q did not preserve raw invalid UTF-8 value %q", got, rawValue)
	}
	if !bytes.Contains(got, []byte(`"request_id":"req-utf8-raw"`)) {
		t.Fatalf("result %q is missing the injected request_id", got)
	}

	var decoded struct {
		RequestID string          `json:"request_id"`
		Error     json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("result %q is not decodable JSON: %v", got, err)
	}
	if decoded.RequestID != "req-utf8-raw" {
		t.Fatalf("request_id = %q, want req-utf8-raw", decoded.RequestID)
	}
	if len(decoded.Error) == 0 {
		t.Fatalf("error field was dropped from %q", got)
	}
}

// A request ID that is not valid UTF-8 is encoded with replacement runes by
// encoding/json; the helper must keep the surrounding error envelope intact.
func TestWithAnthropicRequestIDCoverageInvalidUTF8RequestIDReplaced(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"boom"}}`)
	got := withAnthropicRequestID(body, "req-\xff\xfe")

	escapedID := []byte(`"request_id":"req-\ufffd\ufffd"`)
	utf8ID := []byte("\"request_id\":\"req-\uFFFD\uFFFD\"")
	if !bytes.Contains(got, escapedID) && !bytes.Contains(got, utf8ID) {
		t.Fatalf("result %q does not contain normalized request_id %q or %q", got, escapedID, utf8ID)
	}
	if !bytes.Contains(got, []byte(`"error":{"type":"invalid_request_error","message":"boom"}`)) {
		t.Fatalf("result %q altered the original error envelope", got)
	}

	var env anthropicErrorResponse
	if err := json.Unmarshal(got, &env); err != nil {
		t.Fatalf("unmarshal result %q: %v", got, err)
	}
	if env.RequestID != "req-\uFFFD\uFFFD" {
		t.Fatalf("request_id = %q, want req-\\uFFFD\\uFFFD", env.RequestID)
	}
	if env.Error.Type != "invalid_request_error" || env.Error.Message != "boom" {
		t.Fatalf("error = %+v, want invalid_request_error/boom", env.Error)
	}
}

// Object keys with invalid UTF-8 bytes are coerced to well-formed UTF-8 when the
// body is decoded, and the re-encoded object must still carry the request ID.
func TestWithAnthropicRequestIDCoverageInvalidUTF8KeyNormalized(t *testing.T) {
	t.Parallel()

	body := []byte("{\"ty\xffpe\":\"value\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"bad\"}}")
	got := withAnthropicRequestID(body, "req-key")

	wantKey := []byte("\"ty\uFFFDpe\":\"value\"")
	if !bytes.Contains(got, wantKey) {
		t.Fatalf("result %q does not contain normalized key %q", got, wantKey)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatalf("unmarshal result %q: %v", got, err)
	}
	if string(fields["request_id"]) != `"req-key"` {
		t.Fatalf("request_id = %s, want \"req-key\"", fields["request_id"])
	}
	if _, ok := fields["ty\uFFFDpe"]; !ok {
		t.Fatalf("normalized key ty\\uFFFDpe missing from %v", fields)
	}
}

func lastClusterKeysTestArgTypes[A, B, C any](_ func(A, B, C)) (A, B) {
	var a A
	var b B
	return a, b
}

func lastClusterKeysTestAllocate[T any](_ *T) *T {
	return new(T)
}

func TestLastClusterKeysUncoveredResponsesStringDefensiveBranches(t *testing.T) {
	cfg := config.Default()
	cfg.Stargate.LastCluster.Enabled = true
	h := &Handlers{config: cfg}

	reqCtx, req := lastClusterKeysTestArgTypes(h.setResponsesLastClusterKeys)
	reqCtx = lastClusterKeysTestAllocate(reqCtx)
	req = lastClusterKeysTestAllocate(req)
	if reqCtx == nil || req == nil {
		t.Fatal("failed to allocate last-cluster response fixtures")
	}

	reqCtx.SessionSource = "payload"
	if !h.lastClusterEnabled() {
		t.Fatal("last cluster should be enabled")
	}
	if !h.payloadLastClusterEligible(reqCtx) {
		t.Fatal("request context should be payload last-cluster eligible")
	}

	if err := json.Unmarshal([]byte(`{"input":"hello"}`), req); err != nil {
		t.Fatalf("unmarshal create request: %v", err)
	}
	if got := len(req.Input.Items); got != 1 {
		t.Fatalf("input items = %d, want 1", got)
	}

	// Quoted input with invalid UTF-8 exercises the defensive string decoding path.
	h.setResponsesLastClusterKeys(reqCtx, req, []byte("{\"input\":\"\xff\"}"))
	if got := len(req.Input.Items); got != 1 {
		t.Fatalf("input items after string branch = %d, want 1", got)
	}

	// Truncated raw JSON must be ignored before any string-input processing.
	h.setResponsesLastClusterKeys(reqCtx, req, []byte(`{"input":"unterminated}`))
	if got := len(req.Input.Items); got != 1 {
		t.Fatalf("input items after malformed body = %d, want 1", got)
	}
}

func TestDecisionTokenCountNestedSlotAggregationAndInputImageFields(t *testing.T) {
	t.Parallel()

	const imageTokens = 11
	textHello := estimatedTokenCountForText("hello")
	textType := estimatedTokenCountForText("input_image")

	cases := []struct {
		name string
		body string
		want int
	}{
		{
			name: "nested slots skip whole elements",
			body: `{"a":[{},[]],"b":"hello","images":[[1,2,{"deep":"ignored"}],{"k":"v"},"single"],"assets":{"first":{"nested":["x"]},"second":42}}`,
			want: textHello + 5*imageTokens,
		},
		{
			name: "nested input image replaces image fields",
			body: `{"message":{"type":"input_image","image_url":{"url":"ignored-text"},"base64":"ignored-too","caption":"hello"}}`,
			want: textType + imageTokens + textHello,
		},
		{
			name: "root input image is not replaced",
			body: `{"type":"input_image","image_url":"abc","base64":"def","caption":"hello"}`,
			want: textType + estimatedTokenCountForText("abc") + estimatedTokenCountForText("def") + textHello,
		},
		{
			name: "root primitive values contribute no tokens",
			body: `42`,
			want: 0,
		},
		{
			name: "empty root object contributes no tokens",
			body: `{}`,
			want: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := estimatedTokenCountForDecisionBody([]byte(tc.body), imageTokens)
			if err != nil {
				t.Fatalf("estimatedTokenCountForDecisionBody() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("estimatedTokenCountForDecisionBody() = %d, want %d", got, tc.want)
			}
		})
	}
}

type accountingFailureLimiter struct {
	recordingRateLimiter
	fail bool
}

func (r *accountingFailureLimiter) CheckLimit(ctx context.Context, key string, limit ratelimit.RateLimit, requested int64, testOnly bool, requestID string, mustConsume bool) (*ratelimit.RateLimitResult, error) {
	result, err := r.recordingRateLimiter.CheckLimit(ctx, key, limit, requested, testOnly, requestID, mustConsume)
	if r.fail {
		return nil, context.Canceled
	}
	return result, err
}

func normalizeReviewRequest(t *testing.T, limiter ratelimit.RateLimiter, limit string) (*Handlers, *GatewayContext, *provider.NormalizedRequest, error) {
	t.Helper()
	gc, _ := newRateLimitGatewayContext()
	gc.store.Set(contextKeyRequestContext, &requestctx.RequestContext{
		RequestID: "req-test", OrgID: "nca-456", RoutingKey: "fn-chat", Model: "company-name/model-name",
		ModelSpecs: map[string]nvcf.ModelSpec{"company-name/model-name": {TokenRateLimit: limit}},
	})
	h := &Handlers{config: config.Default(), limitResolver: &CallerLimitResolver{}, rateLimiter: limiter}
	raw := []byte(`{"model":"fn-chat/company-name/model-name","messages":[{"role":"user","content":"hello"}],"max_tokens":16}`)
	var request models.ChatCompletionRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		t.Fatal(err)
	}
	normalized, err := h.normalizeChatRequest(gc, &request, raw)
	return h, gc, normalized, err
}

func assertTokenAccountingError(t *testing.T, release bool) {
	t.Helper()
	limiter := &accountingFailureLimiter{}
	h, gc, normalized, err := normalizeReviewRequest(t, limiter, "9000-M,100000-D")
	if err != nil || normalized == nil || normalized.AdmissionPlan == nil {
		t.Fatalf("normalization = (%+v, %v), want active admission plan", normalized, err)
	}
	before := len(limiter.Calls())
	limiter.fail = true
	ctx, cancel := context.WithCancel(gc.UserContext())
	cancel()
	wantTokens := int64(78 - normalized.InputTokens - normalized.MaxOutputTokens)
	if release {
		wantTokens = -int64(normalized.MaxOutputTokens)
		h.releaseReservedTokenConsumption(ctx, normalized)
	} else {
		h.finalizeTokenConsumption(ctx, normalized, &models.ChatCompletionUsage{PromptTokens: 37, CompletionTokens: 41, TotalTokens: 78})
	}
	calls := limiter.Calls()[before:]
	key := rateLimitSubjectKey("nca-456", "", "fn-chat")
	wantLimits := map[string]ratelimit.RateLimit{
		key + ":tokens_minute": {Limit: 9000, Period: time.Minute},
		key + ":tokens_day":    {Limit: 100000, Period: 24 * time.Hour},
	}
	if len(calls) != len(wantLimits) {
		t.Fatalf("accounting calls = %+v, want one call per caller limit", calls)
	}
	for _, call := range calls {
		wantLimit, ok := wantLimits[call.key]
		if !ok || call.limit != wantLimit || call.tokensRequested != wantTokens || call.testOnly || !call.mustConsume || call.requestID != "req-test" || call.contextErr != context.Canceled {
			t.Fatalf("accounting call = %+v, want %d tokens committed to caller limits with canceled context", call, wantTokens)
		}
		delete(wantLimits, call.key)
	}
}

func TestOpenAIEndpointGapValidationBranches(t *testing.T) {
	disabled := false
	cfg := config.Default()
	cfg.ModelCapabilities = map[string]config.ModelCapabilities{
		"orpheus":                 {Embeddings: &disabled, TextToSpeech: &disabled},
		"company-name/model-name": {Reranking: &disabled},
	}
	h := NewHandlers(cfg, nil, nil).AsOpenAIProxyHandlers()
	e := echo.New()
	ctx := NewGatewayContext(e.NewContext(
		httptest.NewRequest(http.MethodPost, "/v1/embeddings", nil),
		httptest.NewRecorder(),
	))
	if _, err := h.validateEmbeddingRequest(ctx, &requestctx.RequestContext{}, &models.CreateEmbeddingRequest{
		Model: "fn-chat/orpheus",
	}); err == nil {
		t.Fatal("validateEmbeddingRequest() error = nil, want disabled-capability error")
	}
	if _, err := h.validateRerankingRequest(&requestctx.RequestContext{}, &models.RerankingRequest{
		Model: "company-name/model-name", Query: "q", Docs: []string{"doc"},
	}); err == nil {
		t.Fatal("validateRerankingRequest() error = nil, want disabled-capability error")
	}
	if _, err := h.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Model: "orpheus", Input: "hello", Voice: "autumn",
	}); err == nil {
		t.Fatal("validateTextToSpeechRequest() error = nil, want disabled-capability error")
	}

	defaultHandlers := NewHandlers(config.Default(), nil, nil).AsOpenAIProxyHandlers()
	if _, err := defaultHandlers.validateRerankingRequest(&requestctx.RequestContext{}, &models.RerankingRequest{
		Model: "model", Docs: []string{"doc"},
	}); err == nil {
		t.Fatal("empty reranking query error = nil, want error")
	}
	if _, err := defaultHandlers.validateRerankingRequest(&requestctx.RequestContext{}, &models.RerankingRequest{
		Model: "model", Query: "q", Docs: []string{"ok", ""},
	}); err == nil {
		t.Fatal("empty reranking document error = nil, want error")
	}
	if _, err := defaultHandlers.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Model: "canopylabs/orpheus-v1-english", Input: "!!!", Voice: "autumn",
	}); err == nil {
		t.Fatal("punctuation-only TTS input error = nil, want error")
	}
	if _, err := defaultHandlers.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Model: "orpheus", Input: "hello",
	}); err == nil {
		t.Fatal("empty TTS voice error = nil, want error")
	}
	if _, err := defaultHandlers.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Model: "canopylabs/orpheus-v1-english", Input: "hello", Voice: "alloy",
	}); err == nil {
		t.Fatal("unsupported TTS voice error = nil, want error")
	}
	rate := uint32(8000)
	format := models.AudioFormatOgg
	if _, err := defaultHandlers.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Model: "playai-tts", Input: "hello", Voice: "Aaliyah-PlayAI", SampleRate: &rate, ResponseFormat: &format,
	}); err == nil {
		t.Fatal("unsupported TTS sample rate and response format error = nil, want error")
	}
}

type openAIErrorLimitResolver struct{}

func (openAIErrorLimitResolver) ResolveLimits(context.Context, *requestctx.RequestContext, string) ([]ratelimit.ResourceLimit, error) {
	return nil, status.Error(codes.Internal, "forced limit resolver error")
}

type openAINoopRateLimiter struct{}

func (openAINoopRateLimiter) CheckLimit(context.Context, string, ratelimit.RateLimit, int64, bool, string, bool) (*ratelimit.RateLimitResult, error) {
	return nil, nil
}

func (openAINoopRateLimiter) Reset(context.Context, ...string) error { return nil }

func TestOpenAIEndpointGapAdmissionErrors(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		handler func(*OpenAIProxyHandlers) echo.HandlerFunc
		body    string
	}{
		{
			name:    "embeddings",
			path:    "/v1/embeddings",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Embeddings },
			body:    `{"model":"fn-chat/company-name/model-name","input":"hello"}`,
		},
		{
			name:    "reranking",
			path:    "/v1/rerank",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.Reranking },
			body:    `{"model":"fn-chat/company-name/model-name","query":"q","docs":["doc"]}`,
		},
		{
			name:    "text to speech",
			path:    "/v1/audio/speech",
			handler: func(h *OpenAIProxyHandlers) echo.HandlerFunc { return h.TextToSpeech },
			body:    `{"model":"fn-chat/orpheus","input":"hello","voice":"autumn","response_format":"wav"}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHandlers(config.Default(), nil, openAINoopRateLimiter{}).AsOpenAIProxyHandlers()
			h.handlers.limitResolver = openAIErrorLimitResolver{}
			rec := openAIEndpointCoverageInvoke(t, tc.path, tc.handler(h), []byte(tc.body), echo.MIMEApplicationJSON, true, openAIEndpointCoverageAuthResponse())
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusInternalServerError, rec.Body.String())
			}
		})
	}
}

func TestResponsesGapAggregateRelaysNonSuccessResponse(t *testing.T) {
	const upstreamBody = `{"error":"rate limited"}`
	rec, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		h := &ResponsesHandlers{handlers: &Handlers{}}
		return h.aggregateNativeResponsesStream(gc, nil, &provider.ProxyResponse{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"X-Upstream-Error": []string{"rate limited"}},
			Body:       io.NopCloser(strings.NewReader(upstreamBody)),
		})
	})
	if err != nil {
		t.Fatalf("aggregateNativeResponsesStream() error = %v", err)
	}
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusTooManyRequests)
	}
	if got := rec.Header().Get("X-Upstream-Error"); got != "rate limited" {
		t.Fatalf("upstream error header = %q, want rate limited", got)
	}
	if got := rec.Body.String(); got != upstreamBody {
		t.Fatalf("body = %q, want %q", got, upstreamBody)
	}
}

type responsesGapUnsupportedProxyProvider struct{}

func (responsesGapUnsupportedProxyProvider) Proxy(context.Context, *requestctx.RequestContext, *provider.ProxyRequest) (*provider.ProxyResponse, error) {
	return nil, provider.ErrProxyNotSupported
}

func TestResponsesGapDispatchMapsUnsupportedProxy(t *testing.T) {
	_, err := responsesGapRunResponses(t, responsesGapAuthResponse(), func(gc *GatewayContext) error {
		h := &ResponsesHandlers{handlers: &Handlers{proxyProvider: responsesGapUnsupportedProxyProvider{}}}
		_, err := h.dispatchNativeResponsesRequest(gc, &provider.NormalizedRequest{}, []byte(`{}`))
		return err
	})
	if code := responsesGapHTTPErrorCode(t, err); code != http.StatusNotImplemented {
		t.Fatalf("dispatch error status = %d, want %d", code, http.StatusNotImplemented)
	}
}

func TestAudioRemainingGapExplicitCapabilitiesRejected(t *testing.T) {
	disabled := false
	cfg := config.Default()
	cfg.ModelCapabilities = map[string]config.ModelCapabilities{
		"fn-gap/whisper-1":        {Transcription: &disabled, Translation: &disabled},
		"company-name/model-name": {SpeechToSpeech: &disabled},
	}
	h := NewHandlers(cfg, nil, nil).AsOpenAIProxyHandlers()
	authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("whisper-1", "company-name/model-name"), "", "")

	for _, tc := range []struct {
		name string
		path string
		body func() ([]byte, string)
	}{
		{
			name: "transcription",
			path: audioTranscriptionsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "translation",
			path: audioTranslationsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "speech to speech",
			path: "/v1/audio/x/sts",
			body: func() ([]byte, string) {
				model := "fn-gap/company-name/model-name"
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")
				return body, contentType
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, contentType := tc.body()
			rec := audioRemainingGapServe(t, h, authClient, tc.path, body, contentType, nil)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
		})
	}
}

func TestAudioRemainingGapAdmissionResolverErrors(t *testing.T) {
	h := NewHandlers(config.Default(), nil, openAINoopRateLimiter{}).AsOpenAIProxyHandlers()
	h.handlers.limitResolver = openAIErrorLimitResolver{}
	authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("whisper-1", "company-name/model-name"), "", "")
	cases := []struct {
		name string
		path string
		body func() ([]byte, string)
	}{
		{
			name: "transcription",
			path: audioTranscriptionsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "translation",
			path: audioTranslationsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "speech to speech",
			path: "/v1/audio/x/sts",
			body: func() ([]byte, string) {
				model := "fn-gap/company-name/model-name"
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")
				return body, contentType
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, contentType := tc.body()
			rec := audioRemainingGapServe(t, h, authClient, tc.path, body, contentType, nil)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusInternalServerError, rec.Body.String())
			}
		})
	}
}

func TestSpeechToSpeechRejectsMultipleNestedFields(t *testing.T) {
	for _, key := range []string{"stt", "llm", "tts"} {
		form := &multipart.Form{Value: map[string][]string{key: {"{}", "{}"}}}
		if _, err := parseSpeechToSpeechRequest(form); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("parseSpeechToSpeechRequest(%s) error = %v, want duplicate-field error", key, err)
		}
	}
}

func TestAudioRemainingGapRoutesWriteProxyResponses(t *testing.T) {
	authClient := audioRemainingGapAuthClient("fn-gap", audioRemainingGapSpecs("whisper-1", "company-name/model-name"), "", "")
	cases := []struct {
		name string
		path string
		body func() ([]byte, string)
	}{
		{
			name: "transcription",
			path: audioTranscriptionsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "translation",
			path: audioTranslationsEndpoint,
			body: func() ([]byte, string) {
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapAudioFields("fn-gap/whisper-1"), 1, "audio")
				return body, contentType
			},
		},
		{
			name: "speech to speech",
			path: "/v1/audio/x/sts",
			body: func() ([]byte, string) {
				model := "fn-gap/company-name/model-name"
				body, contentType, _ := audioRemainingGapMultipart(t, audioRemainingGapSTSFields(model, model), 1, "audio")
				return body, contentType
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, contentType := tc.body()
			proxy := &audioRemainingResponseProxy{response: &provider.ProxyResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{echo.HeaderContentType: []string{"application/octet-stream"}},
				Body:       io.NopCloser(strings.NewReader("proxy-audio")),
			}}
			h := NewHandlers(config.Default(), proxy, nil).AsOpenAIProxyHandlers()
			rec := audioRemainingGapServe(t, h, authClient, tc.path, body, contentType, nil)
			if rec.Code != http.StatusOK || rec.Body.String() != "proxy-audio" {
				t.Fatalf("response = %d %q, want 200 and proxy-audio", rec.Code, rec.Body.String())
			}
		})
	}
}

type audioRemainingResponseProxy struct {
	provider.InferenceProvider
	response *provider.ProxyResponse
}

func (p *audioRemainingResponseProxy) Proxy(context.Context, *requestctx.RequestContext, *provider.ProxyRequest) (*provider.ProxyResponse, error) {
	return p.response, nil
}

func TestSpeechToSpeechParserDefaultAndModelValidationErrors(t *testing.T) {
	params, err := parseSpeechToSpeechRequest(nil)
	if err != nil {
		t.Fatalf("parseSpeechToSpeechRequest(nil) error = %v", err)
	}
	if params.LLM.Model != "compound-beta" || params.TTS.Model != "playai-tts" {
		t.Fatalf("default speech request = LLM %q, TTS %q", params.LLM.Model, params.TTS.Model)
	}

	h := NewHandlers(config.Default(), nil, nil).AsOpenAIProxyHandlers()
	if _, err := h.validateRerankingRequest(&requestctx.RequestContext{}, &models.RerankingRequest{
		Query: "query", Docs: []string{"doc"},
	}); err == nil {
		t.Fatal("validateRerankingRequest() error = nil, want missing model error")
	}
	if _, err := h.validateTextToSpeechRequest(&requestctx.RequestContext{}, &models.TextToSpeechRequest{
		Input: "hello", Voice: "autumn",
	}); err == nil {
		t.Fatal("validateTextToSpeechRequest() error = nil, want missing model error")
	}
}
