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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

const earlyAuthRequestID = "0b9f5c1e-6a4f-4a8e-9a39-7c7b8c1d2e3f"

var earlyAuthRoutes = []struct{ name, path, body string }{
	{"chat", chatCompletionsEndpointPath, `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"hi"}]}`},
	{"responses", responsesEndpointPath, `{"model":"fn-alpha/company-name/model-name","input":"hi"}`},
	{"embeddings", embeddingsEndpointPath, `{"model":"fn-alpha/company-name/model-name","input":"hi"}`},
	{"messages", messagesEndpointPath, `{"model":"fn-alpha/company-name/model-name","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`},
	{"decisions", decisionsEndpointPath, `{"model":"fn-alpha/company/decision-model","input":"hi","questions":[{"type":"predicate","name":"escalate"}]}`},
	{"system one", systemOneEndpointPath, `{"model":"fn-alpha/company/decision-model","input":"hi","questions":[{"type":"predicate","name":"escalate"}]}`},
}

// readCountingBody records whether anything read the request body.
type readCountingBody struct {
	r     io.Reader
	reads atomic.Int64
}

func (b *readCountingBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.r.Read(p)
}

func (b *readCountingBody) Close() error { return nil }

// earlyAuthTestAPI registers every route behind the context and auth
// middleware, as the server does.
func earlyAuthTestAPI(t *testing.T, cfg *config.Config, upstream string, opts ...ContextOption) (*echo.Echo, *stubInvocationAuthClient) {
	t.Helper()
	p, err := provider.NewStargateProvider(config.StargateConfig{URL: upstream, RequestTimeout: cfg.Stargate.RequestTimeout})
	require.NoError(t, err)
	auth := &stubInvocationAuthClient{authResponse: &nvcf.InvocationAuthResponse{
		RoutingKey: "fn-alpha", RateLimitKey: "org-test", AuthContext: map[string]string{"ncaId": "org-test"},
		ModelSpecs: map[string]nvcf.ModelSpec{"company-name/model-name": {TokenRateLimit: "10000-M", RoutingMethod: "random"}},
	}}
	e := echo.New()
	e.Use(NewContextMiddleware(cfg, opts...))
	e.Use(NewNVCFAuthMiddleware(auth))
	RegisterRoutes(e, NewHandlers(cfg, p, nil))
	return e, auth
}

// unexpectedUpstream fails the test if the gateway forwards anything.
func unexpectedUpstream(t *testing.T) *httptest.Server {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("backend called for %s", r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(upstream.Close)
	return upstream
}

func serveWithoutCredential(e *echo.Echo, path string, body io.ReadCloser, length int64) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.ContentLength = length
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(HeaderRequestID, earlyAuthRequestID)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func TestMissingCredentialRejectedBeforeBodyRead(t *testing.T) {
	t.Parallel()

	for _, route := range earlyAuthRoutes {
		t.Run(route.name, func(t *testing.T) {
			t.Parallel()
			cfg := config.Default()
			upstream := unexpectedUpstream(t)
			early, earlyAuth := earlyAuthTestAPI(t, cfg, upstream.URL, RequireCredential())
			late, _ := earlyAuthTestAPI(t, cfg, upstream.URL)

			body := &readCountingBody{r: strings.NewReader(route.body)}
			rec := serveWithoutCredential(early, route.path, body, int64(len(route.body)))
			lateRec := serveWithoutCredential(late, route.path, io.NopCloser(strings.NewReader(route.body)), int64(len(route.body)))

			require.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
			require.Zero(t, body.reads.Load(), "the credential check must run before the body is read")
			require.Zero(t, earlyAuth.authorizeCalls)
			require.Equal(t, earlyAuthRequestID, rec.Header().Get(HeaderRequestID))
			require.Equal(t, "close", rec.Header().Get("Connection"), "an HTTP/1 reply to an unread body closes the connection")
			// The same reply the auth middleware gives once it has the body.
			require.Equal(t, http.StatusUnauthorized, lateRec.Code, lateRec.Body.String())
			require.Equal(t, lateRec.Body.String(), rec.Body.String())
		})
	}
}

func TestMissingCredentialTakesPrecedenceOverBodyErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		body       string
		lateStatus int
	}{
		{
			name:       "body over the limit",
			body:       `{"model":"fn-alpha/company-name/model-name","messages":[{"role":"user","content":"` + strings.Repeat("a", 128) + `"}]}`,
			lateStatus: http.StatusRequestEntityTooLarge,
		},
		{name: "no model prefix", body: `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, lateStatus: http.StatusBadRequest},
		{name: "malformed JSON", body: `{`, lateStatus: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := config.Default()
			cfg.Server.MaxRequestBodyBytes = 64
			upstream := unexpectedUpstream(t)
			early, _ := earlyAuthTestAPI(t, cfg, upstream.URL, RequireCredential())
			late, _ := earlyAuthTestAPI(t, cfg, upstream.URL)

			rec := serveWithoutCredential(early, chatCompletionsEndpointPath, io.NopCloser(strings.NewReader(tc.body)), int64(len(tc.body)))
			lateRec := serveWithoutCredential(late, chatCompletionsEndpointPath, io.NopCloser(strings.NewReader(tc.body)), int64(len(tc.body)))

			require.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
			require.Equal(t, tc.lateStatus, lateRec.Code, "without the early check this request fails differently")
		})
	}
}

// Requests that are not POSTs to an inference route answer the same with and
// without the early check, even without a credential.
func TestEarlyCredentialCheckLeavesOtherRoutesAlone(t *testing.T) {
	t.Parallel()

	upstream := unexpectedUpstream(t)
	early, _ := earlyAuthTestAPI(t, config.Default(), upstream.URL, RequireCredential())
	late, _ := earlyAuthTestAPI(t, config.Default(), upstream.URL)
	serve := func(e *echo.Echo, method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set(HeaderRequestID, earlyAuthRequestID)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/healthz"},
		{http.MethodGet, "/readyz"},
		{http.MethodGet, "/info"},
		{http.MethodPost, "/info"},
		{http.MethodPost, "/v1/unknown"},
		{http.MethodGet, chatCompletionsEndpointPath},
		{http.MethodPut, messagesEndpointPath},
	} {
		rec := serve(early, tc.method, tc.path)
		lateRec := serve(late, tc.method, tc.path)
		require.NotEqual(t, http.StatusUnauthorized, lateRec.Code, "%s %s", tc.method, tc.path)
		require.Equal(t, lateRec.Code, rec.Code, "%s %s", tc.method, tc.path)
		require.Equal(t, lateRec.Body.String(), rec.Body.String(), "%s %s", tc.method, tc.path)
	}
}

func TestMessagesAPIKeyPassesEarlyCredentialCheck(t *testing.T) {
	t.Parallel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		_, _ = io.WriteString(w, `{"type":"message","content":[],"usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	t.Cleanup(upstream.Close)
	e, auth := earlyAuthTestAPI(t, config.Default(), upstream.URL, RequireCredential())

	body := `{"model":"fn-alpha/company-name/model-name","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, messagesEndpointPath, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	req.Header.Set(headerAPIKey, "caller-key")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, 1, auth.authorizeCalls)
	require.Equal(t, "caller-key", auth.authorizeToken)
}

// The early checks apply to exactly the inference routes. A new POST route
// must be added to inferenceRoutePaths or registered outside the group on
// purpose.
func TestInferenceRoutesAreTheRegisteredPOSTRoutes(t *testing.T) {
	t.Parallel()

	p, err := provider.NewStargateProvider(config.StargateConfig{URL: "http://127.0.0.1:1"})
	require.NoError(t, err)
	e := echo.New()
	RegisterRoutes(e, NewHandlers(config.Default(), p, nil))

	var registered []string
	for _, route := range e.Routes() {
		if route.Method == http.MethodPost && route.Path != "/info" {
			registered = append(registered, route.Path)
		}
	}
	var listed []string
	for path := range inferenceRoutePaths {
		listed = append(listed, path)
	}
	require.ElementsMatch(t, registered, listed)
}
