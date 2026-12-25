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
	"math"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestRequestBodySizeBucket(t *testing.T) {
	const mib = 1 << 20
	for _, tc := range []struct {
		bytes int64
		want  string
	}{
		{bytes: -1, want: "unknown"},
		{bytes: 0, want: "le_32MiB"},
		{bytes: 32 * mib, want: "le_32MiB"},
		{bytes: 32*mib + 1, want: "le_64MiB"},
		{bytes: 64 * mib, want: "le_64MiB"},
		{bytes: 64*mib + 1, want: "le_128MiB"},
		{bytes: 128 * mib, want: "le_128MiB"},
		{bytes: 128*mib + 1, want: "le_256MiB"},
		{bytes: 256 * mib, want: "le_256MiB"},
		{bytes: 256*mib + 1, want: "gt_256MiB"},
		{bytes: math.MaxInt64, want: "gt_256MiB"},
	} {
		if got := RequestBodySizeBucket(tc.bytes); got != tc.want {
			t.Errorf("RequestBodySizeBucket(%d) = %q, want %q", tc.bytes, got, tc.want)
		}
	}
}

// Every outcome and size series exists at zero before the first request, so
// rate() and absent() work from the first scrape.
func TestRequestBodyLargeSeriesStartAtZero(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	oldProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(oldProvider)
		_ = provider.Shutdown(context.Background())
	})

	InitializeMetrics()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	got := map[string]int64{}
	var usedBytes []int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "llm_api_gateway_request_body_large_total":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					outcome, _ := dp.Attributes.Value("outcome")
					size, _ := dp.Attributes.Value("size")
					got[outcome.AsString()+" "+size.AsString()] = dp.Value
				}
			case "llm_api_gateway_request_body_reservation_used_bytes":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					usedBytes = append(usedBytes, dp.Value)
				}
			}
		}
	}

	want := map[string]int64{}
	for _, outcome := range []string{"rejected_unread", "rejected_auth", "rejected_buffered", "rejected_reservation", "completed_2xx", "completed_4xx", "completed_5xx"} {
		for _, size := range []string{"le_32MiB", "le_64MiB", "le_128MiB", "le_256MiB", "gt_256MiB", "unknown"} {
			want[outcome+" "+size] = 0
		}
	}
	if len(got) != len(want) {
		t.Fatalf("request_body_large_total series = %v, want %v", got, want)
	}
	for series := range want {
		if value, ok := got[series]; !ok || value != 0 {
			t.Fatalf("request_body_large_total series = %v, want %v", got, want)
		}
	}
	if len(usedBytes) != 1 || usedBytes[0] != 0 {
		t.Fatalf("request_body_reservation_used_bytes = %v, want one series at 0", usedBytes)
	}
}
