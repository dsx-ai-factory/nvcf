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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/telemetry"
)

// Before the gateway reads a body over the default limit, it asks NVCF whether
// the caller may invoke the listed function. These tests run that check with
// the middlewares the server installs.

const largeBodyCaller = "caller-token"

// invocationAuthFunc answers AuthorizeInvocation with a function.
type invocationAuthFunc func(ctx context.Context, token, routingKey string) (*nvcf.InvocationAuthResponse, error)

func (f invocationAuthFunc) AuthorizeInvocation(ctx context.Context, token, routingKey string) (*nvcf.InvocationAuthResponse, error) {
	return f(ctx, token, routingKey)
}

// admitLargeBodies lets every caller past the check, for tests of what
// happens after it.
func admitLargeBodies() ContextOption {
	return AuthorizeLargeBodies(invocationAuthFunc(func(context.Context, string, string) (*nvcf.InvocationAuthResponse, error) {
		return &nvcf.InvocationAuthResponse{}, nil
	}))
}

type authCall struct{ token, routingKey string }

// scriptedAuth answers the first call with errs[0], the second with errs[1]
// and so on, repeating the last one, and records the calls.
type scriptedAuth struct {
	errs []error

	mu    sync.Mutex
	calls []authCall
}

func (a *scriptedAuth) AuthorizeInvocation(_ context.Context, token, routingKey string) (*nvcf.InvocationAuthResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var err error
	if len(a.errs) > 0 {
		err = a.errs[min(len(a.calls), len(a.errs)-1)]
	}
	a.calls = append(a.calls, authCall{token, routingKey})
	if err != nil {
		return nil, err
	}
	return &nvcf.InvocationAuthResponse{
		RoutingKey: routingKey, RateLimitKey: "org-test", AuthContext: map[string]string{"ncaId": "org-test"},
	}, nil
}

func (a *scriptedAuth) Close() error { return nil }

func (a *scriptedAuth) recorded() []authCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]authCall(nil), a.calls...)
}

// largeBodyCall is a request with a body for path that counts what is read.
type largeBodyCall struct {
	path          string
	body          string
	unknownLength bool
	header        http.Header
}

func (c largeBodyCall) serve(e *echo.Echo) (*httptest.ResponseRecorder, int) {
	counted := &countingReader{reader: strings.NewReader(c.body)}
	req := httptest.NewRequest(http.MethodPost, c.path, counted)
	req.ContentLength = int64(len(c.body))
	if c.unknownLength {
		req.ContentLength = -1
	}
	req.Header = c.header.Clone()
	if req.Header == nil {
		req.Header = http.Header{echo.HeaderAuthorization: {"Bearer " + largeBodyCaller}}
	}
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec, counted.read
}

// A caller that NVCF does not admit is answered before its large body is read
// or, without a Content-Length, once the body passes the default limit. A
// caller that may not invoke the function gets the 413 that a body for any
// other function gets, and other failures get the reply they get from the
// authorization after the read.
func TestRefusedCallerIsAnsweredBeforeItsLargeBodyIsRead(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		code codes.Code
		want int
	}{
		{codes.PermissionDenied, http.StatusRequestEntityTooLarge},
		{codes.NotFound, http.StatusRequestEntityTooLarge},
		{codes.Unauthenticated, http.StatusUnauthorized},
		{codes.InvalidArgument, http.StatusBadRequest},
		{codes.DeadlineExceeded, http.StatusGatewayTimeout},
		{codes.Unavailable, http.StatusServiceUnavailable},
		{codes.Internal, http.StatusBadGateway},
	} {
		for _, route := range largeBodyRejectedRoutes() {
			for _, unknownLength := range []bool{false, true} {
				t.Run(tc.code.String()+"/"+route.name+lengthCaseName(unknownLength), func(t *testing.T) {
					t.Parallel()

					auth := &scriptedAuth{errs: []error{status.Error(tc.code, "dial tcp 10.0.0.5:9090")}}
					e := largeBodyAuthAPI(t, unexpectedUpstream(t).URL, auth, nil)

					rec, read := largeBodyCall{
						path: route.path, body: largeBodyRequest(t, route.path, largeBodyListedFunction, 2<<20), unknownLength: unknownLength,
					}.serve(e)
					require.Equal(t, tc.want, rec.Code, rec.Body.String())
					require.Equal(t, []authCall{{largeBodyCaller, largeBodyListedFunction}}, auth.recorded())
					wantRead := 0
					if unknownLength {
						wantRead = largeBodyDefaultLimit + 1
					}
					require.Equal(t, wantRead, read, "bytes read")
					require.Equal(t, "close", rec.Header().Get("Connection"), "an HTTP/1 reply to an unread body closes the connection")
					require.Empty(t, rec.Header().Get("Retry-After"))

					requestID := rec.Header().Get(HeaderRequestID)
					want := want413Body(t, route.path, requestID)
					if tc.want != http.StatusRequestEntityTooLarge {
						// The same failure after the read of a body within the default limit.
						header := http.Header{echo.HeaderAuthorization: {"Bearer " + largeBodyCaller}}
						header.Set(HeaderRequestID, requestID)
						late, _ := largeBodyCall{
							path: route.path, body: largeBodyRequest(t, route.path, largeBodyListedFunction, 1024), header: header,
						}.serve(e)
						require.Equal(t, tc.want, late.Code, late.Body.String())
						want = late.Body.String()
					}
					require.JSONEq(t, want, rec.Body.String())
				})
			}
		}
	}
}

// The check only decides whether the body is read. The request is then
// authorized for the function its body names, as every request is.
func TestAdmittedCallerIsStillAuthorizedAfterTheRead(t *testing.T) {
	t.Parallel()

	denied := status.Error(codes.PermissionDenied, "denied")
	degraded := status.Error(codes.FailedPrecondition, "degraded")
	twice := []authCall{{largeBodyCaller, largeBodyListedFunction}, {largeBodyCaller, largeBodyListedFunction}}
	for _, tc := range []struct {
		name           string
		errs           []error
		functionID     string
		want           int
		wantRetryAfter string
		wantCalls      []authCall
	}{
		{name: "admitted and authorized", functionID: largeBodyListedFunction, want: http.StatusOK, wantCalls: twice},
		{name: "authorization denied after the read", errs: []error{nil, denied}, functionID: largeBodyListedFunction, want: http.StatusForbidden, wantCalls: twice},
		// NVCF reports a degraded function only to a caller that may invoke it.
		{name: "degraded function", errs: []error{degraded}, functionID: largeBodyListedFunction, want: http.StatusServiceUnavailable, wantRetryAfter: "30", wantCalls: twice},
		{name: "body for another function", functionID: largeBodyUnlistedFunction, want: http.StatusRequestEntityTooLarge, wantCalls: twice[:1]},
	} {
		for _, unknownLength := range []bool{false, true} {
			t.Run(tc.name+lengthCaseName(unknownLength), func(t *testing.T) {
				t.Parallel()

				auth := &scriptedAuth{errs: tc.errs}
				upstream := newPassthroughUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
				e := largeBodyAuthAPI(t, upstream.server.URL, auth, nil)

				body := largeBodyRequest(t, chatCompletionsEndpointPath, tc.functionID, 2<<20)
				rec, read := largeBodyCall{path: chatCompletionsEndpointPath, body: body, unknownLength: unknownLength}.serve(e)
				require.Equal(t, tc.want, rec.Code, rec.Body.String())
				require.Equal(t, tc.wantRetryAfter, rec.Header().Get("Retry-After"))
				require.Equal(t, len(body), read, "bytes read")
				require.Equal(t, tc.wantCalls, auth.recorded())
			})
		}
	}
}

// Requests that never reach a large read are not checked.
func TestCallerIsNotCheckedWithoutALargeRead(t *testing.T) {
	t.Parallel()

	bearer := http.Header{echo.HeaderAuthorization: {"Bearer " + largeBodyCaller}}
	for _, tc := range []struct {
		name          string
		path          string
		functionID    string
		size          int
		unknownLength bool
		header        http.Header
		want          int
		wantRead      int
		wantCalls     []authCall
	}{
		{
			name: "declared length over the large limit", path: chatCompletionsEndpointPath, functionID: largeBodyListedFunction, size: largeBodyLargeLimit + 1, header: bearer,
			want: http.StatusRequestEntityTooLarge,
		},
		{
			name: "body at the default limit", path: chatCompletionsEndpointPath, functionID: largeBodyUnlistedFunction, size: largeBodyDefaultLimit, header: bearer,
			want: http.StatusOK, wantRead: largeBodyDefaultLimit, wantCalls: []authCall{{largeBodyCaller, largeBodyUnlistedFunction}},
		},
		{
			name: "body at the default limit without Content-Length", path: chatCompletionsEndpointPath, functionID: largeBodyUnlistedFunction, size: largeBodyDefaultLimit, unknownLength: true, header: bearer,
			want: http.StatusOK, wantRead: largeBodyDefaultLimit, wantCalls: []authCall{{largeBodyCaller, largeBodyUnlistedFunction}},
		},
		{
			name: "no credential", path: chatCompletionsEndpointPath, functionID: largeBodyListedFunction, size: 2 << 20, header: http.Header{},
			want: http.StatusUnauthorized,
		},
		{
			name: "no credential and a declared length over the large limit", path: chatCompletionsEndpointPath, functionID: largeBodyListedFunction, size: largeBodyLargeLimit + 1, header: http.Header{},
			want: http.StatusUnauthorized,
		},
		{
			// A present Authorization header decides, even when it holds no token.
			name: "Messages with an API key behind a malformed Authorization", path: messagesEndpointPath, functionID: largeBodyListedFunction, size: 2 << 20,
			header: http.Header{echo.HeaderAuthorization: {"Basic abc"}, headerAPIKey: {"caller-key"}},
			want:   http.StatusUnauthorized,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			auth := &scriptedAuth{}
			upstream := newPassthroughUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
			e := largeBodyAuthAPI(t, upstream.server.URL, auth, nil)

			rec, read := largeBodyCall{
				path: tc.path, body: largeBodyRequest(t, tc.path, tc.functionID, tc.size), unknownLength: tc.unknownLength, header: tc.header,
			}.serve(e)
			require.Equal(t, tc.want, rec.Code, rec.Body.String())
			require.Equal(t, tc.wantRead, read, "bytes read")
			require.Equal(t, tc.wantCalls, auth.recorded())
		})
	}
}

// Anthropic clients send their key in X-Api-Key, so the check uses it as the
// authorization does.
func TestMessagesAPIKeyIsCheckedBeforeALargeRead(t *testing.T) {
	t.Parallel()

	auth := &scriptedAuth{errs: []error{status.Error(codes.PermissionDenied, "denied")}}
	e := largeBodyAuthAPI(t, unexpectedUpstream(t).URL, auth, nil)

	rec, read := largeBodyCall{
		path: messagesEndpointPath, body: largeBodyRequest(t, messagesEndpointPath, largeBodyListedFunction, 2<<20),
		header: http.Header{headerAPIKey: {"caller-key"}},
	}.serve(e)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	require.Zero(t, read)
	require.Equal(t, []authCall{{"caller-key", largeBodyListedFunction}}, auth.recorded())
}

// Without a client to check callers with, no request gets the large limit.
func TestLargeBodiesStayOffWithoutACallerCheck(t *testing.T) {
	t.Parallel()

	e := echo.New()
	e.Use(NewContextMiddleware(largeBodyConfig()))
	e.POST(chatCompletionsEndpointPath, func(c echo.Context) error { return c.NoContent(http.StatusOK) })

	rec, read := largeBodyCall{
		path: chatCompletionsEndpointPath, body: largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyDefaultLimit+1),
	}.serve(e)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	require.Zero(t, read)
}

// With the auth cache, the check and the authorization of the listed function
// cost one call to NVCF. An answer that the function is degraded is not
// cached, so it costs two.
func TestCallerCheckSharesItsAnswerWithTheAuthorization(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		errs      []error
		want      int
		wantCalls int
	}{
		{name: "authorized", want: http.StatusOK, wantCalls: 1},
		{name: "degraded", errs: []error{status.Error(codes.FailedPrecondition, "degraded")}, want: http.StatusServiceUnavailable, wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			auth := &scriptedAuth{errs: tc.errs}
			upstream := newPassthroughUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
			e := largeBodyAuthAPI(t, upstream.server.URL, nvcf.NewCachedClient(auth), nil)

			rec, _ := largeBodyCall{
				path: chatCompletionsEndpointPath, body: largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, 2<<20),
			}.serve(e)
			require.Equal(t, tc.want, rec.Code, rec.Body.String())
			require.Len(t, auth.recorded(), tc.wantCalls)
		})
	}
}

// The check comes before the reservation: a caller that is refused holds no
// memory while NVCF answers, and is not told to retry when the pool is full.
func TestRefusedCallerTakesNoShareOfTheReservation(t *testing.T) {
	reader := installDecisionMetricReader(t)
	var usedDuringCheck []int64
	refuse := false
	auth := invocationAuthFunc(func(context.Context, string, string) (*nvcf.InvocationAuthResponse, error) {
		if refuse {
			usedDuringCheck = append(usedDuringCheck, reservationUsedBytes(t, reader))
			return nil, status.Error(codes.PermissionDenied, "denied")
		}
		return &nvcf.InvocationAuthResponse{}, nil
	})
	e, held := newHeldLargeBodyAPIWithAuth(t, reservationConfig(), auth)

	refuse = true
	for _, unknownLength := range []bool{false, true} {
		rec := serveNow(e, newLargeBodyChatRequest(t, 2<<20, unknownLength, false))
		require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	}
	require.Equal(t, []int64{0, 0}, usedDuringCheck)

	refuse = false
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))
	refuse = true
	for _, unknownLength := range []bool{false, true} {
		rec := serveNow(e, newLargeBodyChatRequest(t, 2<<20, unknownLength, false))
		require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, "a full pool must not hide the refusal")
	}
	close(held.release)
	requireFinished(t, first, http.StatusOK)
}

// A request without Content-Length has sent a body up to the default limit by
// the time it is refused. The server can hold a refused request until its
// client hangs up, so the request must not hold on to those bytes.
func TestRefusedRequestDropsTheBodyItSent(t *testing.T) {
	t.Parallel()

	refusals := map[string]func(t *testing.T) *echo.Echo{
		"caller refused": func(t *testing.T) *echo.Echo {
			e, _ := newHeldLargeBodyAPIWithAuth(t, reservationConfig(), &scriptedAuth{errs: []error{status.Error(codes.PermissionDenied, "denied")}})
			return e
		},
		"reservation full": func(t *testing.T) *echo.Echo {
			e, held := newHeldLargeBodyAPI(t)
			serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))
			return e
		},
	}
	for name, newAPI := range refusals {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e := newAPI(t)
			req := newLargeBodyChatRequest(t, 2<<20, true, false)
			sent := req.Body
			rec := serveNow(e, req)
			require.NotEqual(t, http.StatusOK, rec.Code)
			require.True(t, req.Body == sent, "the request holds a copy of what was read")
		})
	}
}

// readDeadlineRecorder records the read deadlines set on the connection.
type readDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (r *readDeadlineRecorder) SetReadDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return nil
}

// The check runs inside the upload's time limit: the limit starts before the
// check and is not started again after it.
func TestCallerCheckDoesNotRestartTheUploadTimeLimit(t *testing.T) {
	t.Parallel()

	for _, unknownLength := range []bool{false, true} {
		t.Run("admitted"+lengthCaseName(unknownLength), func(t *testing.T) {
			t.Parallel()

			rec := &readDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
			setBeforeCheck := 0
			auth := invocationAuthFunc(func(context.Context, string, string) (*nvcf.InvocationAuthResponse, error) {
				setBeforeCheck = len(rec.deadlines)
				return &nvcf.InvocationAuthResponse{}, nil
			})
			e, _ := newHeldLargeBodyAPIWithAuth(t, reservationConfig(), auth)

			e.ServeHTTP(rec, newLargeBodyChatRequest(t, 2<<20, unknownLength, false))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, 1, setBeforeCheck, "read deadlines set before the check")
			require.Len(t, rec.deadlines, 1, "read deadlines set for the request")
		})
	}
}

// The check stops when the request does, so a client that leaves does not
// keep a call to NVCF open.
func TestCallerCheckEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	auth := invocationAuthFunc(func(ctx context.Context, _, _ string) (*nvcf.InvocationAuthResponse, error) {
		cancel()
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-time.After(10 * time.Second):
			t.Error("the check outlived its request")
			return &nvcf.InvocationAuthResponse{}, nil
		}
	})
	e, _ := newHeldLargeBodyAPIWithAuth(t, reservationConfig(), auth)

	rec := serveNow(e, newLargeBodyChatRequest(t, 2<<20, false, false).WithContext(ctx))
	require.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
}

// A refused caller is counted and logged with its outcome, and its span says
// which call refused it without the auth service's message.
func TestRefusedCallersAreCountedLoggedAndTraced(t *testing.T) {
	for _, tc := range []struct {
		name          string
		code          codes.Code
		unknownLength bool
		wantStatus    int
		wantCount     string
	}{
		{name: "denied", code: codes.PermissionDenied, wantStatus: http.StatusRequestEntityTooLarge, wantCount: "rejected_auth le_32MiB"},
		{name: "denied without Content-Length", code: codes.PermissionDenied, unknownLength: true, wantStatus: http.StatusRequestEntityTooLarge, wantCount: "rejected_auth unknown"},
		{name: "auth service down", code: codes.Unavailable, wantStatus: http.StatusServiceUnavailable, wantCount: "rejected_auth le_32MiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			var logs bytes.Buffer
			oldLogger := zlog.Logger
			zlog.Logger = zerolog.New(&logs)
			t.Cleanup(func() { zlog.Logger = oldLogger })
			spans := tracetest.NewSpanRecorder()
			tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
			oldTracer := telemetry.Tracer
			telemetry.Tracer = sync.OnceValue(func() trace.Tracer { return tracerProvider.Tracer("test") })
			t.Cleanup(func() {
				telemetry.Tracer = oldTracer
				_ = tracerProvider.Shutdown(context.Background())
			})

			const secret = "dial tcp 10.0.0.5:9090"
			auth := &scriptedAuth{errs: []error{status.Error(tc.code, secret)}}
			e, _ := newHeldLargeBodyAPIWithAuth(t, reservationConfig(), auth)
			rec := serveNow(e, newLargeBodyChatRequest(t, 2<<20, tc.unknownLength, false))
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())

			require.Equal(t, map[string]int64{tc.wantCount: 1}, largeBodyCounts(t, reader))

			logged := &syncBuffer{}
			_, _ = logged.Write(logs.Bytes())
			entries := logged.takeLargeBodyLogs(t)
			require.Len(t, entries, 1, logs.String())
			require.Equal(t, "info", entries[0]["level"])
			require.Equal(t, "rejected_auth", entries[0]["outcome"])
			require.EqualValues(t, tc.wantStatus, entries[0]["status"])
			require.NotContains(t, logs.String(), "failed to read request body")
			require.NotContains(t, logs.String(), secret)

			var check, request sdktrace.ReadOnlySpan
			for _, span := range spans.Ended() {
				if span.Name() == "llm-api-gateway.large_body_auth" {
					check = span
				} else {
					request = span
				}
				for _, event := range span.Events() {
					for _, kv := range event.Attributes {
						require.NotContains(t, kv.Value.Emit(), secret)
					}
				}
			}
			require.NotNil(t, check, "the check has no span")
			require.NotNil(t, request)
			require.Equal(t, request.SpanContext().SpanID(), check.Parent().SpanID(), "the check runs in the request's trace")
			require.Equal(t, otelcodes.Error, check.Status().Code)
			require.Contains(t, check.Attributes(), attribute.Int("rpc.grpc.status_code", int(tc.code)))
			require.Contains(t, check.Attributes(), attribute.String("nvcf.function.id", largeBodyListedFunction))
		})
	}
}
