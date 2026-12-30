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
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func collectSecretLabels(t *testing.T, labelSecretPaths bool, path string) []string {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	inst, err := newInstruments(instrumentsParams{
		meter:            provider.Meter("test"),
		tags:             map[string]string{"ess_agent_id": "agent"},
		labelSecretPaths: labelSecretPaths,
	})
	if err != nil {
		t.Fatal(err)
	}

	inst.CounterTemplateSecretFetchFailures.Add(context.Background(), 1,
		inst.Labels(map[string]string{
			"id":     "template",
			"secret": inst.SecretLabel(path),
			"status": "success",
		}))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}

	var values []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "ess.templates_request" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("unexpected data type %T", m.Data)
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value("secret"); ok {
					values = append(values, v.AsString())
				}
			}
		}
	}
	if len(values) != 1 {
		t.Fatalf("expected one secret label, got %v", values)
	}
	return values
}

func TestSecretLabelHashesPathByDefault(t *testing.T) {
	const path = "kv2/data/payments/db-password"
	got := collectSecretLabels(t, false, path)[0]
	if strings.Contains(got, "payments") || got == path {
		t.Fatalf("secret path leaked into metric label: %q", got)
	}
	if !strings.HasPrefix(got, "sha256:") {
		t.Fatalf("expected hashed label, got %q", got)
	}
	if again := collectSecretLabels(t, false, path)[0]; again != got {
		t.Fatalf("expected stable hash, got %q and %q", got, again)
	}
}

func TestSecretLabelKeepsPathWhenEnabled(t *testing.T) {
	const path = "kv2/data/payments/db-password"
	if got := collectSecretLabels(t, true, path)[0]; got != path {
		t.Fatalf("expected plain path label, got %q", got)
	}
}
