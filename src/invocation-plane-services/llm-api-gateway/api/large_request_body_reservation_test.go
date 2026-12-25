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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/nvcf"
)

// The pool in these tests fits one body of the 3 MiB large limit with up to 64
// JSON values, or two bodies one byte over the 1 MiB default limit.

const headerHoldInHandler = "X-Test-Hold"

func reservationConfig() *config.Config {
	cfg := largeBodyConfig()
	cfg.Server.LargeRequestBodyReservationBytes = config.RequestBodyReservationBytes(largeBodyLargeLimit, 64)
	return cfg
}

// heldHandler keeps every request that carries headerHoldInHandler in the
// handler until release is closed.
type heldHandler struct {
	entered chan struct{}
	release chan struct{}
}

func newHeldLargeBodyAPI(t *testing.T) (*echo.Echo, *heldHandler) {
	t.Helper()

	return newHeldLargeBodyAPIWithConfig(t, reservationConfig())
}

func newHeldLargeBodyAPIWithConfig(t *testing.T, cfg *config.Config) (*echo.Echo, *heldHandler) {
	t.Helper()

	return newHeldLargeBodyAPIWithAuth(t, cfg, invocationAuthFunc(func(context.Context, string, string) (*nvcf.InvocationAuthResponse, error) {
		return &nvcf.InvocationAuthResponse{}, nil
	}))
}

// newHeldLargeBodyAPIWithAuth checks callers with auth before a large read.
func newHeldLargeBodyAPIWithAuth(t *testing.T, cfg *config.Config, auth InvocationAuthClient) (*echo.Echo, *heldHandler) {
	t.Helper()

	held := &heldHandler{entered: make(chan struct{}, 8), release: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-held.release:
		default:
			close(held.release)
		}
	})
	e := echo.New()
	e.Use(NewContextMiddleware(cfg, AuthorizeLargeBodies(auth)))
	e.POST(chatCompletionsEndpointPath, func(c echo.Context) error {
		if c.Request().Header.Get(headerHoldInHandler) != "" {
			held.entered <- struct{}{}
			<-held.release
		}
		return c.NoContent(http.StatusOK)
	})
	return e, held
}

func newLargeBodyChatRequest(t *testing.T, size int, unknownLength, hold bool) *http.Request {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, size)))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	if unknownLength {
		req.ContentLength = -1
	}
	if hold {
		req.Header.Set(headerHoldInHandler, "1")
	}
	return req
}

// serveInBackground serves req and returns the status code on the channel. It
// waits until the request is held in the handler.
func serveInBackground(t *testing.T, e *echo.Echo, held *heldHandler, req *http.Request) <-chan *httptest.ResponseRecorder {
	t.Helper()

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		done <- rec
	}()
	select {
	case <-held.entered:
	case rec := <-done:
		t.Fatalf("request finished with %d before it was held: %s", rec.Code, rec.Body.String())
	case <-time.After(10 * time.Second):
		t.Fatal("request was not held")
	}
	return done
}

func serveNow(e *echo.Echo, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func requireFinished(t *testing.T, done <-chan *httptest.ResponseRecorder, wantStatus int) {
	t.Helper()

	select {
	case rec := <-done:
		require.Equal(t, wantStatus, rec.Code, rec.Body.String())
	case <-time.After(10 * time.Second):
		t.Fatal("held request did not finish")
	}
}

func requireReservationFull(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()

	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	require.Equal(t, "10", rec.Header().Get("Retry-After"))
}

func TestLargeBodyGets503WhenTheReservationIsFull(t *testing.T) {
	t.Parallel()

	e, held := newHeldLargeBodyAPI(t)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))

	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, false, false)))
	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, true, false)))

	close(held.release)
	requireFinished(t, first, http.StatusOK)
	require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, false)).Code, "the reservation was not released")
}

// A declared length reserves for that length, so smaller large bodies share
// the pool.
func TestDeclaredLengthReservesForItsSize(t *testing.T) {
	t.Parallel()

	e, held := newHeldLargeBodyAPI(t)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, false, true))
	second := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, false, true))

	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, false, false)))

	close(held.release)
	requireFinished(t, first, http.StatusOK)
	requireFinished(t, second, http.StatusOK)
}

// Without a declared length, a body that passes the default limit reserves
// for the large limit, so it can always finish its read.
func TestUndeclaredLengthReservesForTheLargeLimit(t *testing.T) {
	t.Parallel()

	e, held := newHeldLargeBodyAPI(t)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, true, true))

	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit+1, false, false)))

	close(held.release)
	requireFinished(t, first, http.StatusOK)
}

func TestBodiesWithinTheDefaultLimitDoNotReserve(t *testing.T) {
	t.Parallel()

	e, held := newHeldLargeBodyAPI(t)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))

	require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit, false, false)).Code)
	require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyDefaultLimit, true, false)).Code)

	close(held.release)
	requireFinished(t, first, http.StatusOK)
}

// A declared length over the large limit gets 413 before it is weighed
// against the pool.
func TestDeclaredLengthOverTheLargeLimitGets413EvenWhenTheReservationIsFull(t *testing.T) {
	t.Parallel()

	e, held := newHeldLargeBodyAPI(t)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))

	rec := serveNow(e, newLargeBodyChatRequest(t, largeBodyLargeLimit+1, false, false))
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())

	close(held.release)
	requireFinished(t, first, http.StatusOK)
}

type errorAfterReader struct {
	reader io.Reader
	err    error
}

func (r *errorAfterReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if errors.Is(err, io.EOF) {
		return n, r.err
	}
	return n, err
}

// Every way a large request ends gives its share back: each case below
// reserves the whole pool, and a request for the whole pool must succeed
// after it.
func TestReservationIsReleasedWhenTheRequestEnds(t *testing.T) {
	t.Parallel()

	partBody := func(t *testing.T, err error) *http.Request {
		body := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit)
		req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, &errorAfterReader{reader: strings.NewReader(body[:largeBodyLargeLimit/2]), err: err})
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		req.ContentLength = largeBodyLargeLimit
		return req
	}
	tests := []struct {
		name string
		req  func(t *testing.T) *http.Request
	}{
		{name: "handler error", req: func(t *testing.T) *http.Request {
			req := newLargeBodyChatRequest(t, largeBodyLargeLimit, false, false)
			req.Header.Set("X-Test-Fail", "1")
			return req
		}},
		{name: "function not listed", req: func(t *testing.T) *http.Request {
			body := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyUnlistedFunction, largeBodyLargeLimit)
			req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			return req
		}},
		{name: "over the large limit while reading", req: func(t *testing.T) *http.Request {
			return newLargeBodyChatRequest(t, largeBodyLargeLimit+1, true, false)
		}},
		{name: "client gone during the read", req: func(t *testing.T) *http.Request {
			return partBody(t, io.ErrUnexpectedEOF)
		}},
		{name: "read deadline", req: func(t *testing.T) *http.Request {
			return partBody(t, errors.New("read tcp 10.0.0.1:8080: i/o timeout"))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := echo.New()
			e.Use(NewContextMiddleware(reservationConfig(), admitLargeBodies()))
			e.POST(chatCompletionsEndpointPath, func(c echo.Context) error {
				if c.Request().Header.Get("X-Test-Fail") != "" {
					return echo.NewHTTPError(http.StatusInternalServerError, "failed")
				}
				return c.NoContent(http.StatusOK)
			})

			rec := serveNow(e, tt.req(t))
			require.NotEqual(t, http.StatusOK, rec.Code, rec.Body.String())
			require.NotEqual(t, http.StatusServiceUnavailable, rec.Code, "the case must reserve, not be refused")
			require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, false)).Code, "the reservation was not released")
		})
	}
}

// heldUpstream answers each request only after release is closed.
func newHeldUpstream(t *testing.T, contentType, body string) (*httptest.Server, chan struct{}, chan struct{}) {
	t.Helper()

	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		entered <- struct{}{}
		<-release
		w.Header().Set(echo.HeaderContentType, contentType)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		server.Close()
	})
	return server, entered, release
}

// The 503 for a full reservation comes in each route's error format.
func TestReservationFull503IsInRouteFormat(t *testing.T) {
	t.Parallel()

	upstream, entered, release := newHeldUpstream(t, "text/event-stream", passthroughChatUpstreamSSE)
	cfg := reservationConfig()
	e := newPassthroughAPIWithConfig(t, upstream.URL, cfg)

	firstBody := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit)
	done := make(chan int, 1)
	go func() {
		done <- serveLargeBodyRequest(e, chatCompletionsEndpointPath, firstBody, false).Code
	}()
	select {
	case <-entered:
	case code := <-done:
		t.Fatalf("first request finished with %d before it reached the upstream", code)
	case <-time.After(10 * time.Second):
		t.Fatal("first request did not reach the upstream")
	}

	for _, route := range largeBodyRejectedRoutes() {
		t.Run(route.name, func(t *testing.T) {
			body := largeBodyRequest(t, route.path, largeBodyListedFunction, largeBodyDefaultLimit+1)
			refused := make(chan *httptest.ResponseRecorder, 1)
			go func() { refused <- serveLargeBodyRequest(e, route.path, body, false) }()
			var rec *httptest.ResponseRecorder
			select {
			case rec = <-refused:
			case <-time.After(10 * time.Second):
				t.Fatal("the request was not refused; it is waiting on the upstream")
			}
			requireReservationFull(t, rec)
			var envelope map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope), rec.Body.String())
			if route.path == messagesEndpointPath {
				require.JSONEq(t, `"error"`, string(envelope["type"]), rec.Body.String())
			}
			require.Contains(t, envelope, "error", rec.Body.String())
		})
	}

	close(release)
	select {
	case code := <-done:
		require.Equal(t, http.StatusOK, code)
	case <-time.After(10 * time.Second):
		t.Fatal("first request did not finish")
	}
}

// brokenStreamWriter takes the response headers and fails every body write,
// as when the client has left.
type brokenStreamWriter struct {
	header http.Header
}

func (w *brokenStreamWriter) Header() http.Header       { return w.header }
func (w *brokenStreamWriter) WriteHeader(int)           {}
func (w *brokenStreamWriter) Write([]byte) (int, error) { return 0, errors.New("write: broken pipe") }
func (w *brokenStreamWriter) Flush()                    {}

// When the client leaves a chat stream, the handler returns at once, but the
// stream goroutine keeps the request and its body until the upstream stream
// ends. The body's share of the reservation is held until then.
func TestChatStreamKeepsItsReservationUntilTheStreamEnds(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set(echo.HeaderContentType, "text/event-stream")
		// The gateway streams every chat request from the upstream, so the
		// held request is marked in its content.
		if !strings.Contains(string(body), "HOLD") {
			_, _ = io.WriteString(w, passthroughChatUpstreamSSE)
			return
		}
		first, rest, _ := strings.Cut(passthroughChatUpstreamSSE, "\n\n")
		_, _ = io.WriteString(w, first+"\n\n")
		w.(http.Flusher).Flush()
		<-release
		_, _ = io.WriteString(w, rest)
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		upstream.Close()
	})
	e := newPassthroughAPIWithConfig(t, upstream.URL, reservationConfig())

	streamBody := strings.Replace(largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit), `"stream":false`, `"stream":true`, 1)
	streamBody = strings.Replace(streamBody, "aaaa", "HOLD", 1)
	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(streamBody))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	served := make(chan struct{})
	go func() {
		e.ServeHTTP(&brokenStreamWriter{header: http.Header{}}, req)
		close(served)
	}()
	select {
	case <-served:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler did not return after the client write failed")
	}

	fullBody := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, largeBodyLargeLimit)
	refused := make(chan *httptest.ResponseRecorder, 1)
	go func() { refused <- serveLargeBodyRequest(e, chatCompletionsEndpointPath, fullBody, false) }()
	select {
	case rec := <-refused:
		requireReservationFull(t, rec)
	case <-time.After(10 * time.Second):
		t.Fatal("the request did not finish")
	}

	close(release)
	require.Eventually(t, func() bool {
		return serveLargeBodyRequest(e, chatCompletionsEndpointPath, fullBody, false).Code == http.StatusOK
	}, 10*time.Second, 20*time.Millisecond, "the stream did not give its share back after it ended")
}
