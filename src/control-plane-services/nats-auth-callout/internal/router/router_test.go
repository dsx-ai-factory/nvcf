/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
)

func TestNew(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
	}

	router := New(logger, config)

	if router == nil {
		t.Fatal("Expected router to be created, but got nil")
	}

	if router.engine == nil {
		t.Fatal("Expected gin engine to be created, but got nil")
	}

	if router.logger != logger {
		t.Fatal("Expected logger to be set correctly")
	}

	if router.config != config {
		t.Fatal("Expected config to be set correctly")
	}
}

func TestHandlePing(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
	}

	router := New(logger, config)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/v1/ping", nil)

	router.engine.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status code %d, but got %d", http.StatusOK, w.Code)
	}

	// Parse response body
	var response map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatalf("Failed to parse response body: %v", err)
	}

	// Check message
	if response["message"] != "pong" {
		t.Errorf("Expected message 'pong', but got '%v'", response["message"])
	}

	// Check service name
	if response["service"] != "test-service" {
		t.Errorf("Expected service 'test-service', but got '%v'", response["service"])
	}

	// Check timestamp exists
	if _, exists := response["timestamp"]; !exists {
		t.Error("Expected timestamp field to exist in response")
	}
}

func TestHandleRoot(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
	}

	router := New(logger, config)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/", nil)

	router.engine.ServeHTTP(w, req)

	if w.Code != http.StatusMovedPermanently {
		t.Errorf("Expected status code %d, but got %d", http.StatusMovedPermanently, w.Code)
	}

	// Check redirect location
	location := w.Header().Get("Location")
	if location != "/v1/ping" {
		t.Errorf("Expected redirect location '/v1/ping', but got '%s'", location)
	}
}

func TestEngine(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
	}

	router := New(logger, config)
	engine := router.Engine()

	if engine == nil {
		t.Fatal("Expected engine to be returned, but got nil")
	}

	if engine != router.engine {
		t.Fatal("Expected returned engine to match internal engine")
	}
}

// Benchmark tests
func BenchmarkHandlePing(b *testing.B) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
	}

	router := New(logger, config)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/ping", nil)
		router.engine.ServeHTTP(w, req)
	}
}

func TestMetricsDisabled(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	config := &Config{
		ServiceName: "test-service",
		Metrics: &MetricsConfig{
			Enabled: false,
			Port:    "9090",
		},
	}

	router := New(logger, config)

	// Test that metrics endpoint returns 404 when disabled
	w := httptest.NewRecorder()
	req, _ := http.NewRequest("GET", "/metrics", nil)
	router.engine.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Errorf("Expected status code %d for disabled metrics endpoint, but got %d", http.StatusNotFound, w.Code)
	}

	// Test that healthz still works
	w = httptest.NewRecorder()
	req, _ = http.NewRequest("GET", "/healthz", nil)
	router.engine.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("Expected status code %d for healthz endpoint, but got %d", http.StatusOK, w.Code)
	}
}

type fakeNATSStatus nats.Status

func (f fakeNATSStatus) Status() nats.Status { return nats.Status(f) }

func TestHealthProbes_FollowNATSStatus(t *testing.T) {
	tests := []struct {
		name        string
		nats        NATSStatusSource
		wantHealthz int
		wantReadyz  int
	}{
		{"no NATS dependency", nil, http.StatusOK, http.StatusOK},
		{"connected", fakeNATSStatus(nats.CONNECTED), http.StatusOK, http.StatusOK},
		{"connecting", fakeNATSStatus(nats.CONNECTING), http.StatusOK, http.StatusServiceUnavailable},
		{"reconnecting", fakeNATSStatus(nats.RECONNECTING), http.StatusOK, http.StatusServiceUnavailable},
		{"disconnected", fakeNATSStatus(nats.DISCONNECTED), http.StatusOK, http.StatusServiceUnavailable},
		{"draining", fakeNATSStatus(nats.DRAINING_SUBS), http.StatusOK, http.StatusServiceUnavailable},
		{"closed", fakeNATSStatus(nats.CLOSED), http.StatusServiceUnavailable, http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			router := New(zap.NewNop(), &Config{ServiceName: "test-service", NATS: tt.nats})
			// Existing deployments probe liveness on /health, so it must follow /healthz.
			for path, want := range map[string]int{"/healthz": tt.wantHealthz, "/readyz": tt.wantReadyz, "/health": tt.wantHealthz} {
				w := httptest.NewRecorder()
				router.engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
				if w.Code != want {
					t.Errorf("GET %s = %d, want %d", path, w.Code, want)
				}
			}
		})
	}
}

func TestPrometheusMiddleware_ProbePaths_CountedExceptHealthz(t *testing.T) {
	router := New(zap.NewNop(), &Config{ServiceName: "test-service", Metrics: &MetricsConfig{Enabled: true}})
	tests := []struct {
		path        string
		wantCounted bool
	}{
		{"/healthz", false},
		{"/readyz", true},
		{"/health", true},
		{"/v1/ping", true},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			counter := RequestCounter.WithLabelValues(tt.path, http.MethodGet, "200")
			before := testutil.ToFloat64(counter)
			router.engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tt.path, nil))
			if counted := testutil.ToFloat64(counter) > before; counted != tt.wantCounted {
				t.Errorf("GET %s counted = %v, want %v", tt.path, counted, tt.wantCounted)
			}
		})
	}
}

func TestPrometheusMiddleware_UnmatchedPathsShareOneSeries(t *testing.T) {
	router := New(zap.NewNop(), &Config{ServiceName: "test-service", Metrics: &MetricsConfig{Enabled: true}})

	unmatched := RequestCounter.WithLabelValues(unmatchedRouteLabel, http.MethodGet, "404")
	before := testutil.ToFloat64(unmatched)
	seriesBefore := testutil.CollectAndCount(RequestCounter)

	for _, path := range []string{"/no-such-path-a", "/no-such-path-b", "/v1/no-such-path-c"} {
		router.engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	if got := testutil.ToFloat64(unmatched) - before; got != 3 {
		t.Errorf("unmatched counter increased by %v, want 3", got)
	}
	if got := testutil.CollectAndCount(RequestCounter); got > seriesBefore+1 {
		t.Errorf("requests_total series grew from %d to %d, want at most one new series", seriesBefore, got)
	}
}

func TestPrometheusMiddleware_UsesRouteTemplateAndBoundedMethod(t *testing.T) {
	router := New(zap.NewNop(), &Config{ServiceName: "test-service", Metrics: &MetricsConfig{Enabled: true}})

	swagger := RequestCounter.WithLabelValues("/swagger/*any", http.MethodGet, "404")
	before := testutil.ToFloat64(swagger)
	router.engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/swagger/unique-file-name", nil))
	if got := testutil.ToFloat64(swagger) - before; got != 1 {
		t.Errorf("route template counter increased by %v, want 1", got)
	}

	other := RequestCounter.WithLabelValues(unmatchedRouteLabel, otherMethodLabel, "404")
	before = testutil.ToFloat64(other)
	router.engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("CUSTOMVERB", "/v1/ping", nil))
	if got := testutil.ToFloat64(other) - before; got != 1 {
		t.Errorf("non-standard method counter increased by %v, want 1", got)
	}
}
