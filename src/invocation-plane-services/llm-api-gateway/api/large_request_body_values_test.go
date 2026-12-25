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

// largeBodyWithValues returns a request for the listed function of size bytes
// in which the gateway counts values JSON values: a number array, then a
// string that pads the body to size.
func largeBodyWithValues(t *testing.T, size, values int) string {
	t.Helper()

	// '{', ',' and '[' come before the numbers and ',' after them.
	numbers := values - 4
	require.Positive(t, numbers)
	prefix := `{"model":"` + largeBodyListedFunction + `/company-name/model-name","x":[`
	body := prefix + strings.TrimSuffix(strings.Repeat("0,", numbers+1), ",")
	// numbers+1 zeros have numbers commas.
	middle := `],"pad":"`
	suffix := `"}`
	padding := size - len(body) - len(middle) - len(suffix)
	require.GreaterOrEqual(t, padding, 0)
	return body + middle + strings.Repeat("a", padding) + suffix
}

func largeBodyValuesRequest(t *testing.T, size, values int, unknownLength, hold bool) *http.Request {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(largeBodyWithValues(t, size, values)))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	if unknownLength {
		req.ContentLength = -1
	}
	if hold {
		req.Header.Set(headerHoldInHandler, "1")
	}
	return req
}

func TestLargeBodyWithValuesHasTheValuesItNames(t *testing.T) {
	body := largeBodyWithValues(t, largeBodyDefaultLimit+1, 1000)
	require.Len(t, body, largeBodyDefaultLimit+1)
	req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, nil)
	require.EqualValues(t, 1000, measureRequestBody(req, []byte(body)).values)
}

// Once a body over the default limit is read, the request holds the share for
// its size and its JSON values. A body without a declared length already holds
// the share for the large limit and takes more only when its values need it.
func TestLargeBodyReservesForItsJSONValues(t *testing.T) {
	const size = largeBodyDefaultLimit + 1
	tests := []struct {
		name          string
		values        int
		unknownLength bool
		want          int64
	}{
		{"declared length", 10_000, false, config.RequestBodyReservationBytes(size, 10_000)},
		{"undeclared length within the large limit's share", 10_000, true, config.RequestBodyReservationBytes(largeBodyLargeLimit, 0)},
		{"undeclared length over the large limit's share", 100_000, true, config.RequestBodyReservationBytes(size, 100_000)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			cfg := largeBodyConfig()
			cfg.Server.LargeRequestBodyReservationBytes = 1 << 30
			e, held := newHeldLargeBodyAPIWithConfig(t, cfg)

			done := serveInBackground(t, e, held, largeBodyValuesRequest(t, size, tt.values, tt.unknownLength, true))
			require.Equal(t, tt.want, reservationUsedBytes(t, reader))

			close(held.release)
			requireFinished(t, done, http.StatusOK)
			require.Zero(t, reservationUsedBytes(t, reader))
		})
	}
}

// A body whose values fit the pool but not what is free now gets 503, like
// one whose bytes do not fit, and gets through once the pool has room. The
// pool here fits two bodies of the large limit; the held request leaves room
// for the share of each request below, but not for its values.
func TestLargeBodyGets503WhenItsValuesDoNotFitNow(t *testing.T) {
	t.Parallel()

	const size = largeBodyDefaultLimit + 1
	const values = 150_000
	cfg := largeBodyConfig()
	pool := 2 * config.RequestBodyReservationBytes(largeBodyLargeLimit, 0)
	cfg.Server.LargeRequestBodyReservationBytes = pool
	require.Greater(t, config.RequestBodyReservationBytes(size, values), pool-config.RequestBodyReservationBytes(size, chatLargeBodyValues))
	require.LessOrEqual(t, config.RequestBodyReservationBytes(size, values), pool)

	e, held := newHeldLargeBodyAPIWithConfig(t, cfg)
	first := serveInBackground(t, e, held, newLargeBodyChatRequest(t, size, false, true))

	for _, tt := range []struct {
		name          string
		unknownLength bool
	}{{"declared length", false}, {"undeclared length", true}} {
		t.Run(tt.name, func(t *testing.T) {
			requireReservationFull(t, serveNow(e, largeBodyValuesRequest(t, size, values, tt.unknownLength, false)))
		})
	}

	close(held.release)
	requireFinished(t, first, http.StatusOK)
	require.Equal(t, http.StatusOK, serveNow(e, largeBodyValuesRequest(t, size, values, true, false)).Code)
}

// A body whose values can never fit the pool gets 413 that says why, and
// gives its share back.
func TestLargeBodyGets413WhenItsValuesCanNeverFit(t *testing.T) {
	t.Parallel()

	e, _ := newHeldLargeBodyAPI(t)
	for _, tt := range []struct {
		name          string
		unknownLength bool
	}{{"declared length", false}, {"undeclared length", true}} {
		t.Run(tt.name, func(t *testing.T) {
			rec := serveNow(e, largeBodyValuesRequest(t, largeBodyDefaultLimit+1, 100_000, tt.unknownLength, false))
			require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), "request body needs more memory than the gateway allows")
		})
	}
	require.Equal(t, http.StatusOK, serveNow(e, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, false)).Code, "the share was not given back")
}
