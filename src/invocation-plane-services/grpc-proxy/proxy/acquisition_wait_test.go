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
package proxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"nvcf-grpc-proxy/proxy/consts"
	"nvcf-grpc-proxy/proxy/internal/echo"
	"nvcf-grpc-proxy/proxy/invocation"
	"nvcf-grpc-proxy/proxy/metrics"
	"nvcf-grpc-proxy/proxy/worker"
)

func TestRequestedAcquisitionWait(t *testing.T) {
	tests := []struct {
		name        string
		pollSeconds *string
		grpcTimeout string
		wsProtocol  string
		want        time.Duration
		wantClamped bool
		wantInvalid bool
	}{
		{name: "omitted keeps the default"},
		{name: "empty keeps the default", pollSeconds: pollValue("")},
		{name: "zero keeps the default", pollSeconds: pollValue("0")},
		{name: "the nvcf-cli hold-open default does not shorten the wait", pollSeconds: pollValue("5")},
		{name: "the default itself", pollSeconds: pollValue("30")},
		{name: "one second over the default", pollSeconds: pollValue("31"), want: 31 * time.Second},
		{name: "longer wait", pollSeconds: pollValue("60"), want: 60 * time.Second},
		{name: "surrounding whitespace", pollSeconds: pollValue(" 60 "), want: 60 * time.Second},
		{name: "maximum", pollSeconds: pollValue("300"), want: 300 * time.Second},
		{name: "over the maximum is clamped", pollSeconds: pollValue("301"), want: 300 * time.Second, wantClamped: true},
		{name: "far over the maximum is clamped", pollSeconds: pollValue("99999999999"), want: 300 * time.Second, wantClamped: true},
		{name: "too large to parse is clamped", pollSeconds: pollValue("99999999999999999999999"), want: 300 * time.Second, wantClamped: true},
		{name: "clamped value is still capped by the caller deadline", pollSeconds: pollValue("600"), grpcTimeout: "45S", want: 45 * time.Second, wantClamped: true},
		{name: "clamped value under a short caller deadline keeps the default", pollSeconds: pollValue("600"), grpcTimeout: "10S", wantClamped: true},
		{name: "negative", pollSeconds: pollValue("-1"), wantInvalid: true},
		{name: "explicit sign", pollSeconds: pollValue("+60"), wantInvalid: true},
		{name: "fractional", pollSeconds: pollValue("1.5"), wantInvalid: true},
		{name: "not a number", pollSeconds: pollValue("abc"), wantInvalid: true},
		{name: "duration syntax", pollSeconds: pollValue("60s"), wantInvalid: true},
		{name: "earlier caller deadline caps the wait", pollSeconds: pollValue("60"), grpcTimeout: "45S", want: 45 * time.Second},
		{name: "caller deadline in milliseconds", pollSeconds: pollValue("60"), grpcTimeout: "40000m", want: 40 * time.Second},
		{name: "caller deadline under the default keeps the default", pollSeconds: pollValue("60"), grpcTimeout: "10S"},
		{name: "later caller deadline does not extend the wait", pollSeconds: pollValue("60"), grpcTimeout: "2M", want: 60 * time.Second},
		{name: "malformed caller deadline is ignored", pollSeconds: pollValue("60"), grpcTimeout: "soon", want: 60 * time.Second},
		{name: "caller deadline alone changes nothing", grpcTimeout: "2M"},
		{name: "invalid value is rejected even with a deadline", pollSeconds: pollValue("abc"), grpcTimeout: "2M", wantInvalid: true},
		{name: "browser websocket protocol fallback", wsProtocol: "nvcf-poll-seconds.60", want: 60 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			headers := http.Header{}
			if tc.pollSeconds != nil {
				headers.Set("nvcf-poll-seconds", *tc.pollSeconds)
			}
			if tc.grpcTimeout != "" {
				headers.Set("grpc-timeout", tc.grpcTimeout)
			}
			if tc.wsProtocol != "" {
				headers.Set("Sec-WebSocket-Protocol", tc.wsProtocol)
			}
			got, err := requestedAcquisitionWait(headers, parseWebSocketProtocol(headers))
			if tc.wantInvalid {
				require.Error(t, err)
				st, ok := status.FromError(err)
				require.True(t, ok, "error %v carries no gRPC status", err)
				assert.Equal(t, codes.InvalidArgument, st.Code())
				assert.Contains(t, st.Message(), "nvcf-poll-seconds")
				assert.Equal(t, metrics.AcquisitionWaitInvalid, got.outcome)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.wait)
			wantOutcome := metrics.AcquisitionWaitDefault
			switch {
			case tc.wantClamped:
				wantOutcome = metrics.AcquisitionWaitClamped
			case tc.want > 0:
				wantOutcome = metrics.AcquisitionWaitExtended
			}
			assert.Equal(t, wantOutcome, got.outcome)
		})
	}
}

func TestParseGrpcTimeout(t *testing.T) {
	tests := []struct {
		value  string
		want   time.Duration
		wantOk bool
	}{
		{value: "1H", want: time.Hour, wantOk: true},
		{value: "2M", want: 2 * time.Minute, wantOk: true},
		{value: "45S", want: 45 * time.Second, wantOk: true},
		{value: "1500m", want: 1500 * time.Millisecond, wantOk: true},
		{value: "10u", want: 10 * time.Microsecond, wantOk: true},
		{value: "99999999n", want: 99999999 * time.Nanosecond, wantOk: true},
		{value: "99999999H", want: time.Duration(1<<63 - 1), wantOk: true},
		{value: ""},
		{value: "S"},
		{value: "10"},
		{value: "10s"},
		{value: "-1S"},
		{value: "123456789S"},
	}
	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			got, ok := parseGrpcTimeout(tc.value)
			assert.Equal(t, tc.wantOk, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

// An expired token must still be recognisable as one this pod issued, so the
// diagnostic record has to outlive the longest wait.
func TestMaxAcquisitionWaitFitsTokenDiagnostics(t *testing.T) {
	assert.Less(t, maxAcquisitionWait, issuedTokenRetention)
}

func setAcquisitionDefault(t *testing.T, d time.Duration) {
	t.Helper()
	original := consts.Timeout
	consts.Timeout = d
	t.Cleanup(func() { consts.Timeout = original })
}

// queuedInvoker mints one token for one request and reports the work as queued,
// so expiry exercises the same departure purge a real abandoned request does.
type queuedInvoker struct {
	*recordingPurger
	invoked atomic.Int32
	// lastRequestId is the request most recently queued.
	lastRequestId atomic.Pointer[uuid.UUID]
	// dispatchDelay is how long dispatch takes after the token is minted,
	// standing in for a slow work queue publish.
	dispatchDelay time.Duration
	// dispatchErr fails dispatch after the token is minted.
	dispatchErr error
}

func newQueuedInvoker() *queuedInvoker {
	return &queuedInvoker{recordingPurger: newRecordingPurger()}
}

func (q *queuedInvoker) InvokeStatefulFunction(_ context.Context, _ net.Conn, _, _, _ string, _ *uuid.UUID, onWorkerAuth func(invocation.WorkerAuth)) (invocation.Result, context.CancelFunc, error) {
	q.invoked.Add(1)
	requestId := uuid.New()
	q.lastRequestId.Store(&requestId)
	onWorkerAuth(invocation.WorkerAuth{Token: testWorkerToken, RequestId: requestId, FunctionId: testFunctionId, FunctionVersionId: testFunctionVersionId})
	time.Sleep(q.dispatchDelay)
	if q.dispatchErr != nil {
		return invocation.Result{}, nil, q.dispatchErr
	}
	return invocation.Result{RequestId: requestId, WorkerAuthorizationToken: testWorkerToken, QueuedToWorkStream: true}, nil, nil
}

func openPendingSession(t *testing.T, director *StreamDirector, wait time.Duration) (*worker.WorkerConnection, *worker.ConnectionTrackingConn) {
	t.Helper()
	client, _ := net.Pipe()
	tracking := worker.NewConnectionTrackingConn(client)
	wc, err := director.getAndInitWorkerConnection(t.Context(), tracking, "client-auth", testFunctionId, "", nil, acquisitionWindow{wait: wait})
	require.NoError(t, err)
	return wc, tracking
}

func waitResult(wc *worker.WorkerConnection, within time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	_, ok := wc.WaitForConnection(ctx)
	return ok
}

// The reported failure: a worker that frees up after the default but inside
// the requested wait must still be able to take the session.
func TestLongerAcquisitionWaitAcceptsLateWorker(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	wc, _ := openPendingSession(t, director, 800*time.Millisecond)
	assert.Equal(t, 800*time.Millisecond, wc.AcquisitionWait)

	time.Sleep(300 * time.Millisecond)
	token := director.workerAuth.Get(testWorkerToken)
	require.NotNil(t, token, "the token expired with the default instead of the requested wait")
	assert.Equal(t, 800*time.Millisecond, token.Value().acquisitionWait)

	workerLink, _ := net.Pipe()
	require.NoError(t, director.RegisterWorker(t.Context(), testWorkerToken, token.Value(), workerLink))
	require.True(t, waitResult(wc, time.Second), "late worker did not attach")
	assert.Empty(t, invoker.purgedRequests())
}

// The same through a real gRPC client and worker: the call waits past the
// default for a worker that attaches late, and the attached session then
// outlives the wait. consts.Timeout also sets the tunnel's transport idle
// timeouts, so the stream keeps traffic flowing rather than sitting idle.
func TestE2ELateWorkerWithinRequestedWait(t *testing.T) {
	setAcquisitionDefault(t, 500*time.Millisecond)
	env := newE2EEnv(t)
	ctx := metadata.AppendToOutgoingContext(clientCtx(), "nvcf-poll-seconds", "1")
	errs := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := env.client.EchoMessage(ctx, &echo.EchoRequest{Message: "late"})
		errs <- err
	}()
	env.waitFor(t, eventTypeWorkDispatched)
	time.Sleep(700*time.Millisecond - time.Since(start))
	require.NotNil(t, env.director.workerAuth.Get(testWorkerToken), "worker token expired at the default instead of the requested wait")
	env.attachWorker(t)
	require.NoError(t, callResult(t, errs))

	stream, err := env.client.EchoMessageStreaming(clientCtx())
	require.NoError(t, err)
	for time.Since(start) < 1500*time.Millisecond {
		echoOnce(t, stream)
		time.Sleep(100 * time.Millisecond)
	}
	require.NoError(t, stream.CloseSend())
}

func TestE2ELateWorkerWithoutRequestedWait(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	env := newE2EEnv(t)
	start := time.Now()
	err := callResult(t, unaryInBackground(env.client))
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "failed to establish link to worker")
	assert.Less(t, time.Since(start), 700*time.Millisecond)
}

// Persistent exhaustion: the session still ends, at the requested wait, and the
// queued work is dropped like any other abandoned request.
func TestLongerAcquisitionWaitExpiresAndPurges(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	start := time.Now()
	wc, _ := openPendingSession(t, director, 500*time.Millisecond)
	assert.False(t, waitResult(wc, 2*time.Second), "pending session never expired")
	assert.GreaterOrEqual(t, time.Since(start), 400*time.Millisecond, "pending session expired before the requested wait")
	assert.Nil(t, director.workerAuth.Get(testWorkerToken), "token outlived its pending session")
	waitForAttempt(t, invoker.recordingPurger, 1)
	assert.Contains(t, invoker.purgedRequests(), *invoker.lastRequestId.Load())
}

func TestDefaultAcquisitionWaitUnchanged(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	start := time.Now()
	wc, _ := openPendingSession(t, director, 0)
	assert.Zero(t, wc.AcquisitionWait)
	assert.False(t, waitResult(wc, 2*time.Second))
	assert.Less(t, time.Since(start), 400*time.Millisecond, "default wait was extended")
	assert.Nil(t, director.workerAuth.Get(testWorkerToken))
}

// A worker arriving after its client left is recognised for as long as its
// token was valid, not just for the default.
func TestDepartedTokenLastsAsLongAsTheWait(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	wc, tracking := openPendingSession(t, director, 800*time.Millisecond)
	require.NoError(t, tracking.Close())
	assert.False(t, waitResult(wc, time.Second))

	time.Sleep(300 * time.Millisecond)
	assert.True(t, director.departedTokens.Has(testWorkerToken))
}

// The RPC that opens a session fixes its wait. A later RPC on the same
// connection shares the session and cannot change it.
func TestAcquisitionWaitFixedBySessionOpener(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	wc, tracking := openPendingSession(t, director, 800*time.Millisecond)
	again, err := director.getAndInitWorkerConnection(t.Context(), tracking, "client-auth", testFunctionId, "", nil, acquisitionWindow{})
	require.NoError(t, err)
	assert.Same(t, wc, again)
	assert.Equal(t, int32(1), invoker.invoked.Load())
	assert.Equal(t, 800*time.Millisecond, again.AcquisitionWait)
}

// End to end through the HTTP/2 listener: the metadata reaches the director,
// bounds the failure time, and invalid values fail before any work is queued.
func TestAcquisitionWaitMetadata(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	proxyListener, proxyAddr := bindEphemeral(t)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })
	health, err := healthManager("http://"+proxyAddr, nil)
	require.NoError(t, err)
	t.Cleanup(serveProxy(t, createHttp2Server(director, "", health), proxyListener))

	call := func(t *testing.T, headers map[string]string) (codes.Code, time.Duration) {
		t.Helper()
		request, _ := http.NewRequest(http.MethodPost, "http://"+proxyAddr+"/echo.Echo/EchoMessage", nil)
		request.Header.Set("authorization", "Bearer client")
		request.Header.Set("function-id", testFunctionId)
		request.Header.Set("Content-Type", "application/grpc")
		for k, v := range headers {
			request.Header.Set(k, v)
		}
		// A fresh connection per call, so each call opens its own session.
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		start := time.Now()
		response, err := client.Do(request)
		require.NoError(t, err)
		_ = response.Body.Close()
		code, err := strconv.Atoi(response.Header.Get("grpc-status"))
		require.NoError(t, err)
		return codes.Code(code), time.Since(start)
	}

	t.Run("omitted keeps the default", func(t *testing.T) {
		code, elapsed := call(t, nil)
		assert.Equal(t, codes.DeadlineExceeded, code)
		assert.Less(t, elapsed, 700*time.Millisecond)
	})
	t.Run("requested wait is honoured", func(t *testing.T) {
		code, elapsed := call(t, map[string]string{"nvcf-poll-seconds": "1"})
		assert.Equal(t, codes.DeadlineExceeded, code)
		assert.GreaterOrEqual(t, elapsed, 900*time.Millisecond)
	})
	t.Run("caller deadline caps the wait", func(t *testing.T) {
		code, elapsed := call(t, map[string]string{"nvcf-poll-seconds": "1", "grpc-timeout": "300m"})
		assert.Equal(t, codes.DeadlineExceeded, code)
		assert.GreaterOrEqual(t, elapsed, 250*time.Millisecond)
		assert.Less(t, elapsed, 900*time.Millisecond)
	})
	t.Run("invalid value is rejected before dispatch", func(t *testing.T) {
		before := invoker.invoked.Load()
		invalid := testutil.ToFloat64(metrics.AcquisitionWaitRequestsTotal.WithLabelValues(metrics.AcquisitionWaitInvalid))
		code, elapsed := call(t, map[string]string{"nvcf-poll-seconds": "abc"})
		assert.Equal(t, codes.InvalidArgument, code)
		assert.Less(t, elapsed, 500*time.Millisecond)
		assert.Equal(t, before, invoker.invoked.Load())
		assert.Equal(t, invalid+1, testutil.ToFloat64(metrics.AcquisitionWaitRequestsTotal.WithLabelValues(metrics.AcquisitionWaitInvalid)))
	})
	// Clients sent values above the maximum before the proxy read this
	// metadata, and those calls must keep working.
	t.Run("value above the maximum is clamped, not rejected", func(t *testing.T) {
		before := invoker.invoked.Load()
		clamped := testutil.ToFloat64(metrics.AcquisitionWaitRequestsTotal.WithLabelValues(metrics.AcquisitionWaitClamped))
		code, elapsed := call(t, map[string]string{"nvcf-poll-seconds": "301", "grpc-timeout": "300m"})
		assert.Equal(t, codes.DeadlineExceeded, code)
		assert.GreaterOrEqual(t, elapsed, 250*time.Millisecond)
		assert.Equal(t, before+1, invoker.invoked.Load())
		assert.Equal(t, clamped+1, testutil.ToFloat64(metrics.AcquisitionWaitRequestsTotal.WithLabelValues(metrics.AcquisitionWaitClamped)))
	})
}

// The token and its pending slot share one deadline. A slow dispatch used to
// start the slot's clock late, leaving a slot no worker could claim.
func TestSlowDispatchDoesNotOutliveTheToken(t *testing.T) {
	setAcquisitionDefault(t, 300*time.Millisecond)
	invoker := newQueuedInvoker()
	invoker.dispatchDelay = 200 * time.Millisecond
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	start := time.Now()
	wc, _ := openPendingSession(t, director, 0)
	assert.False(t, waitResult(wc, 2*time.Second))
	// Token expiry is 300ms after mint. A slot started after dispatch would
	// last until about 500ms.
	assert.Less(t, time.Since(start), 450*time.Millisecond, "pending slot outlived its token")
}

// An extended wait runs from when the request began, so a slow dispatch does
// not push the session past the caller's deadline.
func TestExtendedWaitRunsFromRequestStart(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	invoker.dispatchDelay = 300 * time.Millisecond
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	start := time.Now()
	wc, _ := openPendingSession(t, director, 800*time.Millisecond)
	assert.False(t, waitResult(wc, 2*time.Second))
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 700*time.Millisecond, "pending session expired before the requested wait")
	assert.Less(t, elapsed, 1000*time.Millisecond, "dispatch time was added to the requested wait")
}

// When every RPC waiting on a long wait has gone, the session keeps waiting
// only as long as a default session would. It is not ended outright: a
// client retrying on the same connection keeps its place in the queue.
func TestAbandonedLongWaitFallsBackToTheDefault(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	wc, _ := openPendingSession(t, director, 5*time.Second)
	wc.AddWaiter()
	left := time.Now()
	wc.RemoveWaiter()
	require.NotNil(t, director.workerAuth.Get(testWorkerToken), "an abandoned session ended at once instead of falling back to the default")

	assert.False(t, waitResult(wc, 2*time.Second), "abandoned session kept waiting for the requested wait")
	assert.Less(t, time.Since(left), 400*time.Millisecond)
	assert.Nil(t, director.workerAuth.Get(testWorkerToken), "token outlived its abandoned session")
	waitForAttempt(t, invoker.recordingPurger, 1)
	assert.Contains(t, invoker.purgedRequests(), *invoker.lastRequestId.Load())
	require.Eventually(t, func() bool { return director.workerAuth.Len() == 0 }, time.Second, 10*time.Millisecond,
		"the shortened token stayed in memory until its original deadline")
}

// An RPC can find the session just before the last waiter leaves. When it
// starts waiting, the session's own wait applies again.
func TestRejoiningRequestRestoresTheWait(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	wc, _ := openPendingSession(t, director, 800*time.Millisecond)
	wc.AddWaiter()
	wc.RemoveWaiter()
	wc.AddWaiter()
	time.Sleep(300 * time.Millisecond)
	token := director.workerAuth.Get(testWorkerToken)
	require.NotNil(t, token, "a rejoining request was held to the abandoned session's default")

	workerLink, _ := net.Pipe()
	require.NoError(t, director.RegisterWorker(t.Context(), testWorkerToken, token.Value(), workerLink))
	require.True(t, waitResult(wc, time.Second))
	wc.RemoveWaiter()
}

// A slot created after its token expired cannot be claimed, so it is not
// given a fresh lifetime.
func TestSlotForAnExpiredTokenExpiresAtOnce(t *testing.T) {
	setAcquisitionDefault(t, 200*time.Millisecond)
	invoker := newQueuedInvoker()
	invoker.dispatchDelay = 300 * time.Millisecond
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	wc, _ := openPendingSession(t, director, 0)
	opened := time.Now()
	assert.False(t, waitResult(wc, 2*time.Second))
	assert.Less(t, time.Since(opened), 150*time.Millisecond, "a slot for an expired token was given a fresh lifetime")
	waitForAttempt(t, invoker.recordingPurger, 1)
}

// A worker whose CONNECT was checked just before its token expired does not
// get a fresh slot once the token has expired.
func TestWorkerRegisteringAfterTheTokenExpiredIsRefused(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	_, _ = openPendingSession(t, director, 0)
	token := director.workerAuth.Get(testWorkerToken)
	require.NotNil(t, token)
	info := token.Value()
	waitForAttempt(t, invoker.recordingPurger, 1)
	require.Equal(t, 0, director.workers.Len())

	workerLink, _ := net.Pipe()
	require.Error(t, director.RegisterWorker(t.Context(), testWorkerToken, info, workerLink))
	assert.Equal(t, 0, director.workers.Len(), "a worker with an expired token was given a fresh slot")
}

// A failed dispatch leaves no session to shorten a long token, so it is held
// to the default directly. It is not revoked: the work may still have been
// delivered.
func TestFailedDispatchTokenFallsBackToTheDefault(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	invoker := newQueuedInvoker()
	invoker.dispatchErr = errors.New("publish acknowledgement lost")
	director := NewStreamDirector(invoker)
	t.Cleanup(func() { _ = director.Close() })

	client, _ := net.Pipe()
	_, err := director.getAndInitWorkerConnection(t.Context(), worker.NewConnectionTrackingConn(client), "client-auth", testFunctionId, "", nil,
		acquisitionWindow{wait: 5 * time.Second})
	require.Error(t, err)
	require.NotNil(t, director.workerAuth.Get(testWorkerToken), "a failed dispatch revoked a token that may still be claimed")
	require.Eventually(t, func() bool { return director.workerAuth.Get(testWorkerToken) == nil }, time.Second, 10*time.Millisecond,
		"a failed dispatch kept its long token")
}

// The wait runs from when the request arrived, not from when the session's
// setup got past the connection lock.
func TestExtendedWaitRunsFromArrival(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	client, _ := net.Pipe()
	wc, err := director.getAndInitWorkerConnection(t.Context(), worker.NewConnectionTrackingConn(client), "client-auth", testFunctionId, "", nil,
		acquisitionWindow{wait: 800 * time.Millisecond, startedAt: time.Now().Add(-500 * time.Millisecond)})
	require.NoError(t, err)
	opened := time.Now()
	assert.False(t, waitResult(wc, 2*time.Second))
	assert.Less(t, time.Since(opened), 500*time.Millisecond, "time before setup was not counted against the wait")
}

// One RPC leaving says nothing while another still waits on the session.
func TestLongWaitContinuesWhileAnotherRpcWaits(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	wc, _ := openPendingSession(t, director, 800*time.Millisecond)
	wc.AddWaiter()
	wc.AddWaiter()
	wc.RemoveWaiter()
	time.Sleep(300 * time.Millisecond)
	token := director.workerAuth.Get(testWorkerToken)
	require.NotNil(t, token, "session was shortened while an RPC was still waiting")

	workerLink, _ := net.Pipe()
	require.NoError(t, director.RegisterWorker(t.Context(), testWorkerToken, token.Value(), workerLink))
	require.True(t, waitResult(wc, time.Second))
	wc.RemoveWaiter()
}

// Abandonment never lengthens a session that was already due to end sooner,
// which is every default session.
func TestAbandonmentDoesNotExtendTheDefault(t *testing.T) {
	setAcquisitionDefault(t, 200*time.Millisecond)
	director := NewStreamDirector(newQueuedInvoker())
	t.Cleanup(func() { _ = director.Close() })

	start := time.Now()
	wc, _ := openPendingSession(t, director, 0)
	time.Sleep(100 * time.Millisecond)
	wc.AddWaiter()
	wc.RemoveWaiter()
	assert.False(t, waitResult(wc, 2*time.Second))
	assert.Less(t, time.Since(start), 280*time.Millisecond, "abandonment extended a default session")
}

// Through a real gRPC client: a caller that cancels a long wait without a
// deadline does not leave its token and queued work held for the full wait.
func TestE2ECancelledLongWaitIsNotHeld(t *testing.T) {
	setAcquisitionDefault(t, 100*time.Millisecond)
	env := newE2EEnv(t)
	ctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(clientCtx(), "nvcf-poll-seconds", "5"))
	errs := make(chan error, 1)
	go func() {
		_, err := env.client.EchoMessage(ctx, &echo.EchoRequest{Message: "gone"})
		errs <- err
	}()
	env.waitFor(t, eventTypeWorkDispatched)
	require.NotNil(t, env.director.workerAuth.Get(testWorkerToken))
	cancel()
	assert.Equal(t, codes.Canceled, status.Code(callResult(t, errs)))
	require.Eventually(t, func() bool { return env.director.workerAuth.Get(testWorkerToken) == nil },
		time.Second, 10*time.Millisecond, "cancelled long wait kept its token for the full wait")
}

func pollValue(s string) *string { return &s }
