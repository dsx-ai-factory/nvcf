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

package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/must"
)

// Outcomes of a request whose body is over the default limit.
const (
	// The declared length was over the limit, so no body byte was read.
	RequestBodyRejectedUnread = "rejected_unread"
	// The caller did not pass the check before a large read, so at most one
	// byte over the default limit was read.
	RequestBodyRejectedAuth = "rejected_auth"
	// The body passed its limit while it was read, or once the function it
	// names was known.
	RequestBodyRejectedBuffered = "rejected_buffered"
	// The large body reservation had no room for the request.
	RequestBodyRejectedReservation = "rejected_reservation"
	// The request was served and ended with a status in the class.
	RequestBodyCompleted2xx = "completed_2xx"
	RequestBodyCompleted4xx = "completed_4xx"
	RequestBodyCompleted5xx = "completed_5xx"
)

var requestBodyLargeOutcomes = []string{
	RequestBodyRejectedUnread,
	RequestBodyRejectedAuth,
	RequestBodyRejectedBuffered,
	RequestBodyRejectedReservation,
	RequestBodyCompleted2xx,
	RequestBodyCompleted4xx,
	RequestBodyCompleted5xx,
}

// requestBodySizeBuckets are exclusive ranges of the body size. They extend
// the ranges of the vanity gateway's request_body_large counter.
var requestBodySizeBuckets = []string{"le_32MiB", "le_64MiB", "le_128MiB", "le_256MiB", "gt_256MiB", "unknown"}

func requestBodyLarge() otelmetric.Int64Counter {
	return must.Get(Meter().Int64Counter(
		metricPrefix+"request_body_large_total",
		otelmetric.WithDescription("Requests with a body over the default limit, by outcome and body size."),
	))
}

// RequestBodyReservationUsedBytes is the part of the large request body
// reservation that requests in flight hold.
func RequestBodyReservationUsedBytes() otelmetric.Int64UpDownCounter {
	return must.Get(Meter().Int64UpDownCounter(
		metricPrefix+"request_body_reservation_used_bytes",
		otelmetric.WithUnit("By"),
		otelmetric.WithDescription("Bytes of the large request body reservation that requests in flight hold."),
	))
}

// RecordRequestBodyLarge counts a request whose body is over the default
// limit. bodyBytes is the body size, or -1 when it is not known.
func RecordRequestBodyLarge(ctx context.Context, outcome string, bodyBytes int64) {
	requestBodyLarge().Add(ctx, 1, otelmetric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("size", RequestBodySizeBucket(bodyBytes)),
	))
}

// RequestBodySizeBucket names the range of a body size, or unknown for a
// negative size.
func RequestBodySizeBucket(bodyBytes int64) string {
	const mib = 1 << 20
	switch {
	case bodyBytes < 0:
		return "unknown"
	case bodyBytes <= 32*mib:
		return "le_32MiB"
	case bodyBytes <= 64*mib:
		return "le_64MiB"
	case bodyBytes <= 128*mib:
		return "le_128MiB"
	case bodyBytes <= 256*mib:
		return "le_256MiB"
	default:
		return "gt_256MiB"
	}
}

func preInitRequestBodyMetrics() {
	ctx := context.Background()
	counter := requestBodyLarge()
	for _, outcome := range requestBodyLargeOutcomes {
		for _, size := range requestBodySizeBuckets {
			counter.Add(ctx, 0, otelmetric.WithAttributes(
				attribute.String("outcome", outcome),
				attribute.String("size", size),
			))
		}
	}
	RequestBodyReservationUsedBytes().Add(ctx, 0)
}
