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
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

// These tests replace the global meter provider or logger, so they do not
// run in parallel.

const headerReplyStatus = "X-Test-Status"

// newLargeBodyStatusAPI serves chat with 200, or with the error status a
// request names in headerReplyStatus.
func newLargeBodyStatusAPI(cfg *config.Config) *echo.Echo {
	e := echo.New()
	e.Use(NewContextMiddleware(cfg, admitLargeBodies()))
	e.POST(chatCompletionsEndpointPath, func(c echo.Context) error {
		if status := c.Request().Header.Get(headerReplyStatus); status != "" {
			code, err := strconv.Atoi(status)
			if err != nil {
				return err
			}
			return echo.NewHTTPError(code)
		}
		return c.NoContent(http.StatusOK)
	})
	return e
}

// largeBodyCounts returns request_body_large_total by "outcome size", leaving
// out series at zero.
func largeBodyCounts(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	counts := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "llm_api_gateway_request_body_large_total" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Value == 0 {
					continue
				}
				outcome, _ := dp.Attributes.Value("outcome")
				size, _ := dp.Attributes.Value("size")
				counts[outcome.AsString()+" "+size.AsString()] += dp.Value
			}
		}
	}
	return counts
}

func reservationUsedBytes(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var used int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "llm_api_gateway_request_body_reservation_used_bytes" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				used += dp.Value
			}
		}
	}
	return used
}

func TestLargeBodyOutcomesAreCountedBySize(t *testing.T) {
	noFunctionList := largeBodyConfig()
	noFunctionList.Server.LargeRequestBodyFunctionID = ""

	for _, tc := range []struct {
		name          string
		cfg           *config.Config
		functionID    string
		size          int
		values        int
		unknownLength bool
		replyStatus   int
		want          map[string]int64
	}{
		{
			name: "listed function completes", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 2 << 20,
			want: map[string]int64{"completed_2xx le_32MiB": 1},
		},
		{
			name: "listed function completes without a declared length", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 2 << 20, unknownLength: true,
			want: map[string]int64{"completed_2xx le_32MiB": 1},
		},
		{
			name: "listed function gets a 4xx", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 2 << 20, replyStatus: http.StatusBadRequest,
			want: map[string]int64{"completed_4xx le_32MiB": 1},
		},
		{
			name: "listed function gets a 5xx", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 2 << 20, replyStatus: http.StatusBadGateway,
			want: map[string]int64{"completed_5xx le_32MiB": 1},
		},
		{
			name: "unlisted function over the default limit", cfg: largeBodyConfig(), functionID: largeBodyUnlistedFunction, size: 2 << 20,
			want: map[string]int64{"rejected_buffered le_32MiB": 1},
		},
		{
			name: "listed function's JSON values can never fit", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 2 << 20, values: 400_000,
			want: map[string]int64{"rejected_buffered le_32MiB": 1},
		},
		{
			name: "declared length over the large limit", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 4 << 20,
			want: map[string]int64{"rejected_unread le_32MiB": 1},
		},
		{
			name: "undeclared length over the large limit", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 4 << 20, unknownLength: true,
			want: map[string]int64{"rejected_buffered unknown": 1},
		},
		{
			name: "body within the default limit is not counted", cfg: largeBodyConfig(), functionID: largeBodyListedFunction, size: 512 << 10,
			want: map[string]int64{},
		},
		{
			name: "declared length over the limit without a function list", cfg: noFunctionList, functionID: largeBodyListedFunction, size: 2 << 20,
			want: map[string]int64{"rejected_unread le_32MiB": 1},
		},
		{
			name: "undeclared length over the limit without a function list", cfg: noFunctionList, functionID: largeBodyListedFunction, size: 2 << 20, unknownLength: true,
			want: map[string]int64{"rejected_buffered unknown": 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := installDecisionMetricReader(t)
			e := newLargeBodyStatusAPI(tc.cfg)

			body := largeBodyRequest(t, chatCompletionsEndpointPath, tc.functionID, tc.size)
			if tc.values > 0 {
				body = largeBodyWithValues(t, tc.size, tc.values)
			}
			req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			if tc.unknownLength {
				req.ContentLength = -1
			}
			if tc.replyStatus != 0 {
				req.Header.Set(headerReplyStatus, strconv.Itoa(tc.replyStatus))
			}
			serveNow(e, req)

			require.Equal(t, tc.want, largeBodyCounts(t, reader))
		})
	}
}

func TestReservationFullIsCountedBySize(t *testing.T) {
	reader := installDecisionMetricReader(t)
	e, held := newHeldLargeBodyAPI(t)

	done := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))
	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, 2<<20, false, false)))
	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, 2<<20, true, false)))
	close(held.release)
	requireFinished(t, done, http.StatusOK)

	require.Equal(t, map[string]int64{
		"completed_2xx le_32MiB":        1,
		"rejected_reservation le_32MiB": 1,
		"rejected_reservation unknown":  1,
	}, largeBodyCounts(t, reader))
}

func TestReservationUsedBytesFollowsTheRequestsThatHoldIt(t *testing.T) {
	reader := installDecisionMetricReader(t)
	e, held := newHeldLargeBodyAPI(t)

	done := serveInBackground(t, e, held, newLargeBodyChatRequest(t, 2<<20, false, true))
	require.Equal(t, config.RequestBodyReservationBytes(2<<20, chatLargeBodyValues), reservationUsedBytes(t, reader))

	close(held.release)
	requireFinished(t, done, http.StatusOK)
	require.Zero(t, reservationUsedBytes(t, reader))
}

// syncBuffer lets requests served in the background write logs while the
// test reads them.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// takeLargeBodyLogs returns the large request body log entries written so
// far and clears the buffer.
func (b *syncBuffer) takeLargeBodyLogs(t *testing.T) []map[string]any {
	t.Helper()

	b.mu.Lock()
	defer b.mu.Unlock()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if !strings.Contains(line, `"message":"large request body"`) {
			continue
		}
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		entries = append(entries, entry)
	}
	b.buf.Reset()
	return entries
}

func TestLargeBodyOutcomesAreLogged(t *testing.T) {
	logs := &syncBuffer{}
	oldLogger := zlog.Logger
	zlog.Logger = zerolog.New(logs)
	t.Cleanup(func() { zlog.Logger = oldLogger })

	e, held := newHeldLargeBodyAPI(t)

	unlisted := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, strings.NewReader(largeBodyRequest(t, chatCompletionsEndpointPath, largeBodyUnlistedFunction, 2<<20)))
	unlisted.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	unlisted.Header.Set(HeaderRequestID, "large-body-unlisted")
	require.Equal(t, http.StatusRequestEntityTooLarge, serveNow(e, unlisted).Code)

	entries := logs.takeLargeBodyLogs(t)
	require.Len(t, entries, 1)
	require.Equal(t, "info", entries[0]["level"])
	require.Equal(t, "rejected_buffered", entries[0]["outcome"])
	require.Equal(t, "le_32MiB", entries[0]["size"])
	require.EqualValues(t, 2<<20, entries[0]["content_length"])
	require.EqualValues(t, http.StatusRequestEntityTooLarge, entries[0]["status"])
	require.Equal(t, largeBodyUnlistedFunction, entries[0]["routing_key"])
	require.Equal(t, "large-body-unlisted", entries[0]["request_id"])

	done := serveInBackground(t, e, held, newLargeBodyChatRequest(t, largeBodyLargeLimit, false, true))
	requireReservationFull(t, serveNow(e, newLargeBodyChatRequest(t, 2<<20, true, false)))

	entries = logs.takeLargeBodyLogs(t)
	require.Len(t, entries, 1)
	require.Equal(t, "warn", entries[0]["level"])
	require.Equal(t, "rejected_reservation", entries[0]["outcome"])
	require.Equal(t, "unknown", entries[0]["size"])
	require.NotContains(t, entries[0], "content_length")

	close(held.release)
	requireFinished(t, done, http.StatusOK)

	entries = logs.takeLargeBodyLogs(t)
	require.Len(t, entries, 1)
	require.Equal(t, "info", entries[0]["level"])
	require.Equal(t, "completed_2xx", entries[0]["outcome"])
	require.EqualValues(t, largeBodyLargeLimit, entries[0]["content_length"])
	require.Equal(t, largeBodyListedFunction, entries[0]["routing_key"])
}
