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
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/telemetry"
)

const authBodySentinel = "sentinel-auth-proxy-body-7f3a9c"

// nonGRPCAuthClient calls a real gRPC client against an HTTP/2 server that
// answers like a proxy error page instead of a gRPC service.
type nonGRPCAuthClient struct {
	conn    *grpc.ClientConn
	lastErr error
}

func (c *nonGRPCAuthClient) AuthorizeInvocation(ctx context.Context, _, _ string) (*nvcf.InvocationAuthResponse, error) {
	c.lastErr = c.conn.Invoke(ctx, "/nvcf.test.Auth/Authorize", wrapperspb.String("req"), &wrapperspb.StringValue{})
	return nil, c.lastErr
}

func startNonGRPCServer(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream proxy error " + authBodySentinel))
		}),
		Protocols:         &protocols,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })
	return lis.Addr().String()
}

func TestNVCFAuthMiddlewareSpanOmitsNonGRPCResponseBody(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	defer func() {
		_ = tracerProvider.Shutdown(context.Background())
	}()
	oldTracer := telemetry.Tracer
	telemetry.Tracer = sync.OnceValue(func() trace.Tracer {
		return tracerProvider.Tracer("test")
	})
	defer func() {
		telemetry.Tracer = oldTracer
	}()

	conn, err := grpc.NewClient(startNonGRPCServer(t), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()
	authClient := &nonGRPCAuthClient{conn: conn}

	e := echo.New()
	e.Use(NewContextMiddleware(config.Default()))
	e.Use(NewNVCFAuthMiddleware(authClient))
	e.POST("/v1/chat/completions", func(echo.Context) error {
		t.Fatal("handler must not run when auth fails")
		return nil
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

	// The test only proves something if the gRPC error really carries the body.
	if authClient.lastErr == nil || !strings.Contains(authClient.lastErr.Error(), authBodySentinel) {
		t.Fatalf("gRPC error does not carry the response body; got %v", authClient.lastErr)
	}
	if strings.Contains(rec.Body.String(), authBodySentinel) {
		t.Fatalf("response leaks the auth response body: %s", rec.Body.String())
	}

	var authSpan sdktrace.ReadOnlySpan
	for _, span := range spanRecorder.Ended() {
		if span.Name() == "llm-api-gateway.auth" {
			authSpan = span
		}
	}
	if authSpan == nil {
		t.Fatal("auth span was not recorded")
	}

	code := status.Code(authClient.lastErr)
	if code == codes.OK {
		t.Fatalf("unexpected OK code for %v", authClient.lastErr)
	}
	if authSpan.Status().Code != otelcodes.Error || authSpan.Status().Description != "nvcf auth failed" {
		t.Fatalf("span status = %+v", authSpan.Status())
	}
	if strings.Contains(authSpan.Status().Description, authBodySentinel) {
		t.Fatalf("span status leaks the response body: %q", authSpan.Status().Description)
	}

	attrs := append([]attribute.KeyValue{}, authSpan.Attributes()...)
	for _, event := range authSpan.Events() {
		if strings.Contains(event.Name, authBodySentinel) {
			t.Fatalf("span event name leaks the response body: %q", event.Name)
		}
		attrs = append(attrs, event.Attributes...)
	}
	var sawCode bool
	for _, kv := range attrs {
		if strings.Contains(kv.Value.Emit(), authBodySentinel) {
			t.Fatalf("span attribute %s leaks the response body: %q", kv.Key, kv.Value.Emit())
		}
		if kv.Key == "rpc.grpc.status_code" && kv.Value.AsInt64() == int64(code) {
			sawCode = true
		}
	}
	if !sawCode {
		t.Fatalf("span does not record rpc.grpc.status_code=%d: %v", code, attrs)
	}
}

func TestRecordAuthErrorKeepsOnlyTheStatusCode(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	defer func() {
		_ = tracerProvider.Shutdown(context.Background())
	}()

	_, span := tracerProvider.Tracer("test").Start(context.Background(), "auth")
	recordAuthError(span, status.Error(codes.Unavailable, "dial tcp 10.0.0.5:9090: "+authBodySentinel))
	span.End()

	ended := spanRecorder.Ended()
	if len(ended) != 1 || len(ended[0].Events()) != 1 {
		t.Fatalf("want one span with one error event, got %d spans", len(ended))
	}
	for _, kv := range ended[0].Events()[0].Attributes {
		if kv.Key == "exception.message" && kv.Value.AsString() != "nvcf auth failed: Unavailable" {
			t.Fatalf("exception.message = %q", kv.Value.AsString())
		}
		if strings.Contains(kv.Value.Emit(), authBodySentinel) || strings.Contains(kv.Value.Emit(), "10.0.0.5") {
			t.Fatalf("event attribute %s leaks the error text: %q", kv.Key, kv.Value.Emit())
		}
	}
}
