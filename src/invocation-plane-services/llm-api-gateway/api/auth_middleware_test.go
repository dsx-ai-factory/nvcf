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
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	echo "github.com/labstack/echo/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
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
