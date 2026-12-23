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

import "testing"

func TestCanonicalGRPCStatusClampsUnknownCodes(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"OK", "OK"},
		{"DeadlineExceeded", "DeadlineExceeded"},
		{"PermissionDenied", "PermissionDenied"},
		{"Unauthenticated", "Unauthenticated"},
		{"Unimplemented", "Unimplemented"},
		{"DataLoss", "DataLoss"},
		// "Other" is itself canonical (the fallback bucket) so it passes
		// through rather than being re-clamped.
		{"Other", "Other"},
		// Non-canonical status strings returned by status.Code(err).String()
		// for codes outside the standard set must collapse to "Other" so the
		// counter does not gain unbounded label cardinality.
		{"Code(42)", "Other"},
		{"Code(99)", "Other"},
		{"", "Other"},
		{"NotAGRPCStatus", "Other"},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			if got := canonicalGRPCStatus(tc.input); got != tc.want {
				t.Fatalf("canonicalGRPCStatus(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestAuthResultLabel(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"OK", "ok"},
		{"DeadlineExceeded", "error"},
		{"Unknown", "error"},
		// The function maps purely on string identity, not on canonical-ness,
		// so an unmapped input still routes to "error". Callers should clamp
		// through canonicalGRPCStatus first.
		{"Code(42)", "error"},
		{"", "error"},
		// "Other" (the canonical fallback bucket) is also tagged as error.
		{"Other", "error"},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			if got := authResultLabel(tc.input); got != tc.want {
				t.Fatalf("authResultLabel(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestCanonicalGRPCStatusesCoversStandardSet(t *testing.T) {
	// Lock in the canonical set so future changes to the map are intentional.
	// The 17 standard gRPC codes plus the "Other" fallback bucket; "Other"
	// is required so preInitAuthMetrics emits a zero sample for it on cold
	// start (matching the runtime label canonicalGRPCStatus can produce).
	want := []string{
		"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded",
		"NotFound", "AlreadyExists", "PermissionDenied", "ResourceExhausted",
		"FailedPrecondition", "Aborted", "OutOfRange", "Unimplemented",
		"Internal", "Unavailable", "DataLoss", "Unauthenticated",
		"Other",
	}
	if got, expect := len(canonicalGRPCStatuses), len(want); got != expect {
		t.Fatalf("canonicalGRPCStatuses size = %d, want %d", got, expect)
	}
	for _, code := range want {
		if _, ok := canonicalGRPCStatuses[code]; !ok {
			t.Errorf("canonicalGRPCStatuses missing %q", code)
		}
	}
}

func TestRuntimeInitFromEnvInvalidMetricsPort(t *testing.T) {
	t.Setenv("METRICS_PORT", "not-a-port")

	rt, err := InitFromEnv(t.Context())
	if err == nil {
		t.Fatal("InitFromEnv() error = nil, want invalid METRICS_PORT error")
	}
	if rt != nil {
		t.Fatalf("InitFromEnv() runtime = %#v, want nil", rt)
	}
}

func TestRuntimeInitFromEnvZeroMetricsPort(t *testing.T) {
	t.Setenv("METRICS_PORT", "0")
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")

	rt, err := InitFromEnv(t.Context())
	if err != nil {
		t.Fatalf("InitFromEnv() error = %v, want nil", err)
	}
	if rt == nil {
		t.Fatal("InitFromEnv() runtime = nil, want non-nil")
	}
	if err := rt.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown() error = %v, want nil", err)
	}
}

func TestRuntimeInitPropagatesTracingError(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "bogus")
	t.Setenv("OTEL_METRICS_EXPORTER", "none")

	rt, err := Init(t.Context(), RuntimeConfig{})
	if err == nil {
		t.Fatal("Init() error = nil, want tracing exporter error")
	}
	if rt != nil {
		t.Fatalf("Init() runtime = %#v, want nil", rt)
	}
}

func TestRuntimeInitPropagatesMetricsError(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "bogus")

	rt, err := Init(t.Context(), RuntimeConfig{})
	if err == nil {
		t.Fatal("Init() error = nil, want metrics exporter error")
	}
	if rt != nil {
		t.Fatalf("Init() runtime = %#v, want nil", rt)
	}
}

func TestRuntimeInitTracingSuccess(t *testing.T) {
	var lastErr error
	for _, exporter := range []string{"stdout", "console"} {
		t.Setenv("OTEL_TRACES_EXPORTER", exporter)
		t.Setenv("OTEL_METRICS_EXPORTER", "none")

		rt, err := Init(t.Context(), RuntimeConfig{})
		if err != nil {
			lastErr = err
			continue
		}
		if rt == nil {
			t.Fatalf("Init() with exporter %q returned nil runtime", exporter)
		}
		if rt.tracerProvider == nil {
			t.Fatalf("Init() with exporter %q did not set tracerProvider", exporter)
		}
		if err := rt.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown() with exporter %q error = %v, want nil", exporter, err)
		}
		return
	}
	t.Fatalf("Init() failed for all supported stdout exporters: %v", lastErr)
}

func TestRuntimeInitTracingDisabledExporter(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "none")

	rt := &Runtime{}
	if err := rt.initTracing(t.Context(), ""); err != nil {
		t.Fatalf("initTracing() error = %v, want nil", err)
	}
	if rt.tracerProvider != nil {
		t.Fatal("initTracing() set tracerProvider despite disabled exporter")
	}
}

func TestRuntimeInitMetricsDisabledExporter(t *testing.T) {
	for _, exporter := range []string{"", "none"} {
		t.Setenv("OTEL_METRICS_EXPORTER", exporter)

		rt := &Runtime{}
		if err := rt.initMetrics(t.Context(), RuntimeConfig{MetricsPort: 0}); err != nil {
			t.Fatalf("initMetrics(%q) error = %v, want nil", exporter, err)
		}
		if rt.meterProvider != nil {
			t.Fatalf("initMetrics(%q) set meterProvider despite disabled metrics", exporter)
		}
	}
}

func TestRuntimeNewResource(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "invalid")
	res, err := newResource()
	if err != nil {
		t.Fatalf("newResource() with malformed attributes error = %v, want nil", err)
	}
	if res == nil {
		t.Fatal("newResource() with malformed attributes = nil, want non-nil")
	}

	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	res, err = newResource()
	if err != nil {
		t.Fatalf("newResource() error = %v, want nil", err)
	}
	if res == nil {
		t.Fatal("newResource() = nil, want non-nil")
	}
}

func TestRuntimeProviderConstructionAndShutdown(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")

	res, err := newResource()
	if err != nil {
		t.Fatalf("newResource() error = %v, want nil", err)
	}
	if res == nil {
		t.Fatal("newResource() = nil, want non-nil")
	}

	tp, err := newTracerProvider(t.Context(), "stdout", res, "")
	if err != nil {
		tp, err = newTracerProvider(t.Context(), "console", res, "")
	}
	if err != nil {
		t.Fatalf("newTracerProvider() error = %v, want nil", err)
	}
	if tp == nil {
		t.Fatal("newTracerProvider() = nil, want non-nil provider")
	}

	mp, gatherer, err := newMeterProvider(t.Context(), "none", res, true, "")
	if err != nil {
		t.Fatalf("newMeterProvider() error = %v, want nil", err)
	}
	if mp == nil {
		t.Fatal("newMeterProvider() provider = nil, want non-nil provider")
	}
	if gatherer == nil {
		t.Fatal("newMeterProvider() gatherer = nil, want Prometheus gatherer")
	}

	rt := &Runtime{
		tracerProvider:  tp,
		meterProvider:   mp,
		metricsGatherer: gatherer,
	}
	if err := rt.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown() error = %v, want nil", err)
	}
}

func TestRuntimeShutdownEmpty(t *testing.T) {
	rt := &Runtime{}
	if err := rt.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown() error = %v, want nil", err)
	}
}

func TestRegisterRateLimitSynchronizerQueueLengthNilObserverResets(t *testing.T) {
	queueLengthMu.Lock()
	previous := append([]func() int64(nil), queueLengthObservers...)
	queueLengthMu.Unlock()
	t.Cleanup(func() {
		queueLengthMu.Lock()
		queueLengthObservers = previous
		queueLengthMu.Unlock()
	})

	RegisterRateLimitSynchronizerQueueLength(func() int64 { return 3 })
	RegisterRateLimitSynchronizerQueueLength(func() int64 { return 4 })

	if got := observedRateLimitSynchronizerQueueLength(); got != 7 {
		t.Fatalf("observedRateLimitSynchronizerQueueLength() = %d, want 7", got)
	}

	RegisterRateLimitSynchronizerQueueLength(nil)

	queueLengthMu.RLock()
	if queueLengthObservers != nil {
		queueLengthMu.RUnlock()
		t.Fatalf("queueLengthObservers = %#v, want nil after registering nil observer", queueLengthObservers)
	}
	queueLengthMu.RUnlock()

	if got := observedRateLimitSynchronizerQueueLength(); got != -1 {
		t.Fatalf("observedRateLimitSynchronizerQueueLength() = %d, want -1 after reset", got)
	}
}

func TestRegisterRateLimitSynchronizerQueueLengthNilWhenEmpty(t *testing.T) {
	queueLengthMu.Lock()
	previous := append([]func() int64(nil), queueLengthObservers...)
	queueLengthObservers = nil
	queueLengthMu.Unlock()
	t.Cleanup(func() {
		queueLengthMu.Lock()
		queueLengthObservers = previous
		queueLengthMu.Unlock()
	})

	RegisterRateLimitSynchronizerQueueLength(nil)

	queueLengthMu.RLock()
	defer queueLengthMu.RUnlock()
	if queueLengthObservers != nil {
		t.Fatalf("queueLengthObservers = %#v, want nil", queueLengthObservers)
	}
	if got := observedRateLimitSynchronizerQueueLength(); got != -1 {
		t.Fatalf("observedRateLimitSynchronizerQueueLength() = %d, want -1", got)
	}
}
