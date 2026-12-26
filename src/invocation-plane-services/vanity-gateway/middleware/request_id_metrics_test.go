// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func installRequestIDMetrics(t *testing.T, reader sdkmetric.Reader) {
	t.Helper()
	provider := newHTTPMeterProvider(reader)
	previous := requestIDMetricsRef.Load()
	t.Cleanup(func() {
		requestIDMetricsRef.Store(previous)
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	require.NoError(t, setupRequestIDMetrics(provider.Meter("ai-api-gateway-service/middleware")))
}

func requestIDReplacementCounts(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	counts := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != requestIDReplacementsMetricName {
				continue
			}
			for _, point := range metric.Data.(metricdata.Sum[int64]).DataPoints {
				require.Equal(t, 1, point.Attributes.Len())
				reason, ok := point.Attributes.Value("reason")
				require.True(t, ok)
				counts[reason.AsString()] = point.Value
			}
		}
	}
	return counts
}

func TestRequestIDMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	installRequestIDMetrics(t, reader)
	want := map[string]int64{"too_long": 0, "invalid_character": 0}
	require.Equal(t, want, requestIDReplacementCounts(t, reader), "both series must exist before traffic")
	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, tc := range []struct {
		name   string
		ids    []string
		reason string
	}{
		{"missing", nil, ""},
		{"empty", []string{""}, ""},
		{"valid", []string{"valid._:-1"}, ""},
		{"too long", []string{strings.Repeat("a", 129)}, "too_long"},
		{"length first", []string{strings.Repeat("+", 129)}, "too_long"},
		{"invalid", []string{"bad+id"}, "invalid_character"},
		{"raw byte", []string{"abc\xff"}, "invalid_character"},
		{"good first", []string{"valid", "bad+id"}, ""},
		{"bad first", []string{"bad+id", "valid"}, "invalid_character"},
		{"empty first", []string{"", "valid"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			for _, id := range tc.ids {
				req.Header.Add(RequestIDHeader, id)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
			if tc.reason != "" {
				want[tc.reason]++
			}
			require.Equal(t, want, requestIDReplacementCounts(t, reader))
		})
	}
	_ = NewRequestID()
	require.Equal(t, want, requestIDReplacementCounts(t, reader), "non-caller UUID generation is not counted")
}

func TestRequestIDMetricsPrometheusExposition(t *testing.T) {
	registry := prometheus.NewRegistry()
	exporter, err := otelprom.New(otelprom.WithRegisterer(registry))
	require.NoError(t, err)
	installRequestIDMetrics(t, exporter)
	families, err := registry.Gather()
	require.NoError(t, err)
	counts := map[string]float64{}
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), requestIDReplacementsMetricName) {
			continue
		}
		require.Equal(t, "nvcf_vanity_gateway_caller_request_ids_replaced_total", family.GetName())
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "reason" {
					counts[label.GetValue()] = metric.GetCounter().GetValue()
				}
			}
		}
	}
	require.Equal(t, map[string]float64{"too_long": 0, "invalid_character": 0}, counts)
}
