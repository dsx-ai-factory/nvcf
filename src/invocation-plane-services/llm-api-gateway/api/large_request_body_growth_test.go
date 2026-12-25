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
)

// largeBodyWithEscapes returns a chat request body for the listed function of
// size bytes whose message content starts with escapes '<' characters.
// json.Marshal writes each as a 6-byte escape, so the body grows by 5 bytes
// for each when the gateway encodes its messages again.
func largeBodyWithEscapes(t *testing.T, size, escapes int) string {
	t.Helper()

	body := largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyListedFunction, size)
	start := strings.Index(body, `"content":"`) + len(`"content":"`)
	require.LessOrEqual(t, start+escapes, len(body)-len(`"}]}`))
	return body[:start] + strings.Repeat("<", escapes) + body[start+escapes:]
}

// largeBodyEscapesWeight is the share a body from largeBodyWithEscapes holds
// once it is read.
func largeBodyEscapesWeight(size, escapes int) int64 {
	return config.RequestBodyReservationBytes(int64(size+5*escapes), chatLargeBodyValues)
}

func largeBodyEscapesRequest(t *testing.T, size, escapes int, unknownLength, hold bool) *http.Request {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(largeBodyWithEscapes(t, size, escapes)))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	if unknownLength {
		req.ContentLength = -1
	}
	if hold {
		req.Header.Set(headerHoldInHandler, "1")
	}
	return req
}

// Once a body over the default limit is read, the request holds the share for
// its size grown by what the gateway's escapes add to its strings. A body
// without a declared length already holds the share for the large limit and
// takes more only when its growth needs it.
func TestLargeBodyReservesForItsStringGrowth(t *testing.T) {
	const size = largeBodyDefaultLimit + 1
	largeLimitShare := config.RequestBodyReservationBytes(largeBodyLargeLimit, 0)
	require.Less(t, largeBodyEscapesWeight(size, 100_000), largeLimitShare)
	require.Greater(t, largeBodyEscapesWeight(size, 500_000), largeLimitShare)

	tests := []struct {
		name          string
		escapes       int
		unknownLength bool
		want          int64
	}{
		{"declared length", 100_000, false, largeBodyEscapesWeight(size, 100_000)},
		{"undeclared length within the large limit's share", 100_000, true, largeLimitShare},
		{"undeclared length over the large limit's share", 500_000, true, largeBodyEscapesWeight(size, 500_000)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			cfg := largeBodyConfig()
			cfg.Server.LargeRequestBodyReservationBytes = 1 << 30
			e, held := newHeldLargeBodyAPIWithConfig(t, cfg)

			done := serveInBackground(t, e, held, largeBodyEscapesRequest(t, size, tt.escapes, tt.unknownLength, true))
			require.Equal(t, tt.want, reservationUsedBytes(t, reader))

			close(held.release)
			requireFinished(t, done, http.StatusOK)
			require.Zero(t, reservationUsedBytes(t, reader))
		})
	}
}

// A body whose string growth fits the pool but not what is free now gets 503,
// and gets through once the pool has room. The pool here fits two bodies of
// the large limit; the held request leaves room for the share of each request
// below, but not for its growth.
func TestLargeBodyGets503WhenItsStringGrowthDoesNotFitNow(t *testing.T) {
	t.Parallel()

	const size = largeBodyDefaultLimit + 1
	const escapes = 900_000
	cfg := largeBodyConfig()
	pool := 2 * config.RequestBodyReservationBytes(largeBodyLargeLimit, 0)
	cfg.Server.LargeRequestBodyReservationBytes = pool
	require.Greater(t, largeBodyEscapesWeight(size, escapes), pool-largeBodyEscapesWeight(size, 0))
	require.LessOrEqual(t, largeBodyEscapesWeight(size, escapes), pool)

	e, held := newHeldLargeBodyAPIWithConfig(t, cfg)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, size, false, true))
	for _, tt := range []struct {
		name          string
		unknownLength bool
	}{{"declared length", false}, {"undeclared length", true}} {
		t.Run(tt.name, func(t *testing.T) {
			requireReservationFull(t, serveNow(e, largeBodyEscapesRequest(t, size, escapes, tt.unknownLength, false)))
		})
	}

	close(held.release)
	requireFinished(t, first, http.StatusOK)
	require.Equal(t, http.StatusOK, serveNow(e, largeBodyEscapesRequest(t, size, escapes, true, false)).Code)
}

// A body whose string growth can never fit the pool gets 413 that says why,
// and gives its share back.
func TestLargeBodyGets413WhenItsStringGrowthCanNeverFit(t *testing.T) {
	t.Parallel()

	const size = largeBodyDefaultLimit + 1
	const escapes = 500_000
	require.Greater(t, largeBodyEscapesWeight(size, escapes), reservationConfig().Server.LargeRequestBodyReservationBytes)

	e, _ := newHeldLargeBodyAPI(t)
	for _, tt := range []struct {
		name          string
		unknownLength bool
	}{{"declared length", false}, {"undeclared length", true}} {
		t.Run(tt.name, func(t *testing.T) {
			rec := serveNow(e, largeBodyEscapesRequest(t, size, escapes, tt.unknownLength, false))
			require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), "request body needs more memory than the gateway allows")
		})
	}
	require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, false)).Code, "the share was not given back")
}
