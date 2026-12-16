// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package middleware

import (
	"context"
	"fmt"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"

	otelmetric "go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/requestid"
)

const requestIDReplacementsMetricName = "nvcf_vanity_gateway_caller_request_ids_replaced"

type requestIDMetrics struct {
	replacements otelmetric.Int64Counter
}

var requestIDMetricsRef atomic.Pointer[requestIDMetrics]

func init() {
	requestIDMetricsRef.Store(&requestIDMetrics{replacements: metricnoop.Int64Counter{}})
}

func setupRequestIDMetrics(meter otelmetric.Meter) error {
	counter, err := meter.Int64Counter(requestIDReplacementsMetricName,
		otelmetric.WithDescription("Caller request IDs replaced by reason; missing IDs are excluded."))
	if err != nil {
		return fmt.Errorf("create caller request ID replacement counter: %w", err)
	}
	for _, reason := range []requestid.Reason{requestid.TooLong, requestid.InvalidCharacter} {
		counter.Add(context.Background(), 0, otelmetric.WithAttributes(attribute.String("reason", string(reason))))
	}
	requestIDMetricsRef.Store(&requestIDMetrics{replacements: counter})
	return nil
}

func recordRequestIDReplacement(ctx context.Context, reason requestid.Reason) {
	if reason != requestid.TooLong && reason != requestid.InvalidCharacter {
		return
	}
	requestIDMetricsRef.Load().replacements.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("reason", string(reason))))
}
