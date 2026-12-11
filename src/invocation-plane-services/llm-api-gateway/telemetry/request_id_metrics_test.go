// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
)

func TestCallerRequestIDMetricsStartAtZero(t *testing.T) {
	series := firstScrapeSeries(t, "llm_api_gateway_caller_request_ids_replaced_total")
	require.Equal(t, map[attribute.Distinct]int64{
		labels("reason", "too_long"):          0,
		labels("reason", "invalid_character"): 0,
	}, series)
}

func TestCallerRequestIDMetricsPrometheusExposition(t *testing.T) {
	provider, gatherer, err := newMeterProvider(context.Background(), "", resource.Empty(), true, "")
	require.NoError(t, err)
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	InitializeMetrics()
	families, err := gatherer.Gather()
	require.NoError(t, err)
	counts := map[string]float64{}
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), "llm_api_gateway_caller_request_ids_replaced") {
			continue
		}
		require.Equal(t, "llm_api_gateway_caller_request_ids_replaced_total", family.GetName())
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 1)
			require.Equal(t, "reason", metric.Label[0].GetName())
			counts[metric.Label[0].GetValue()] = metric.GetCounter().GetValue()
		}
	}
	require.Equal(t, map[string]float64{"too_long": 0, "invalid_character": 0}, counts)
}
