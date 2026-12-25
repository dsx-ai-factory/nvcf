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

package config

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDefaultSetsExpectedDefaults(t *testing.T) {
	cfg := Default()

	if cfg.Telemetry.ServiceName != "llm-api-gateway" {
		t.Fatalf("service name = %q, want llm-api-gateway", cfg.Telemetry.ServiceName)
	}
	if cfg.Telemetry.MetricsPort != 9464 {
		t.Fatalf("metrics port = %d, want 9464", cfg.Telemetry.MetricsPort)
	}
	if cfg.DefaultTPM != 0 {
		t.Fatalf("default tpm = %d, want 0", cfg.DefaultTPM)
	}
	if cfg.DefaultRPM != 0 {
		t.Fatalf("default rpm = %d, want 0", cfg.DefaultRPM)
	}
	if cfg.Server.InferenceWriteTimeout <= 0 {
		t.Fatalf("inference write timeout = %s, want a positive stall bound", cfg.Server.InferenceWriteTimeout)
	}
	want := LastClusterConfig{
		Enabled:         false,
		TTL:             10 * time.Minute,
		LookupTimeout:   20 * time.Millisecond,
		LocalMaxEntries: 100000,
	}
	if cfg.Stargate.LastCluster != want {
		t.Fatalf("last cluster = %+v, want %+v", cfg.Stargate.LastCluster, want)
	}
}

func TestLoadFromEnvReadsLastCluster(t *testing.T) {
	t.Setenv("STARGATE_LAST_CLUSTER_ENABLED", "true")
	t.Setenv("STARGATE_LAST_CLUSTER_TTL", "90s")
	t.Setenv("STARGATE_LAST_CLUSTER_LOOKUP_TIMEOUT", "5ms")
	t.Setenv("STARGATE_LAST_CLUSTER_LOCAL_MAX_ENTRIES", "42")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	want := LastClusterConfig{
		Enabled:         true,
		TTL:             90 * time.Second,
		LookupTimeout:   5 * time.Millisecond,
		LocalMaxEntries: 42,
	}
	if cfg.Stargate.LastCluster != want {
		t.Fatalf("last cluster = %+v, want %+v", cfg.Stargate.LastCluster, want)
	}
}

func TestLoadFromEnvRejectsInvalidLastCluster(t *testing.T) {
	for key, value := range map[string]string{
		"STARGATE_LAST_CLUSTER_TTL":               "0s",
		"STARGATE_LAST_CLUSTER_LOOKUP_TIMEOUT":    "-1ms",
		"STARGATE_LAST_CLUSTER_LOCAL_MAX_ENTRIES": "0",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("LoadFromEnv() error = %v, want one naming %s", err, key)
			}
		})
	}
}

func TestLoadFromEnvReadsInferenceWriteTimeout(t *testing.T) {
	t.Setenv("NVCF_GATEWAY_INFERENCE_WRITE_TIMEOUT", "0s")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Server.InferenceWriteTimeout != 0 {
		t.Fatalf("inference write timeout = %s, want 0s", cfg.Server.InferenceWriteTimeout)
	}
}

func TestLoadFromEnvReadsInferenceReadTimeout(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{name: "unset keeps the server read timeout", value: "", want: 15 * time.Second},
		{name: "override", value: "2m", want: 2 * time.Minute},
		{name: "zero is rejected", value: "0s", wantErr: true},
		{name: "negative is rejected", value: "-1s", wantErr: true},
		{name: "not a duration", value: "abc", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("NVCF_GATEWAY_INFERENCE_READ_TIMEOUT", tt.value)

			cfg, err := LoadFromEnv()
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "NVCF_GATEWAY_INFERENCE_READ_TIMEOUT") {
					t.Fatalf("LoadFromEnv() error = %v, want one naming NVCF_GATEWAY_INFERENCE_READ_TIMEOUT", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadFromEnv() error = %v", err)
			}
			if cfg.Server.InferenceReadTimeout != tt.want {
				t.Fatalf("inference read timeout = %s, want %s", cfg.Server.InferenceReadTimeout, tt.want)
			}
		})
	}
}

func TestLoadFromEnvReadsMetricsPort(t *testing.T) {
	t.Setenv("METRICS_PORT", "0")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Telemetry.MetricsPort != 0 {
		t.Fatalf("metrics port = %d, want 0", cfg.Telemetry.MetricsPort)
	}
}

func TestLoadFromEnvReadsTracingAccessToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secrets.json")
	if err := os.WriteFile(path, []byte(`{"id":"x","secret":"y","tracingAccessToken":"tok-123"}`), 0o600); err != nil {
		t.Fatalf("write secrets: %v", err)
	}
	t.Setenv("SECRETS_PATH", path)

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Telemetry.TracingAccessToken != "tok-123" {
		t.Fatalf("tracing access token = %q, want tok-123", cfg.Telemetry.TracingAccessToken)
	}
}

func TestLoadFromEnvTracingAccessTokenBestEffort(t *testing.T) {
	// Missing secrets file must leave the token empty, not fail startup.
	t.Setenv("SECRETS_PATH", filepath.Join(t.TempDir(), "does-not-exist.json"))

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Telemetry.TracingAccessToken != "" {
		t.Fatalf("tracing access token = %q, want empty", cfg.Telemetry.TracingAccessToken)
	}
}

func TestLoadFromEnvReadsOAuth2ProviderHost(t *testing.T) {
	t.Setenv("OAUTH2_PROVIDER_HOST", "https://oauth.example.test")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.NVCF.OAuth2ProviderHost != "https://oauth.example.test" {
		t.Fatalf("oauth2 provider host = %q, want https://oauth.example.test", cfg.NVCF.OAuth2ProviderHost)
	}
}

func TestLoadFromEnvRejectsInvalidMetricsPort(t *testing.T) {
	t.Setenv("METRICS_PORT", "disabled")

	_, err := LoadFromEnv()
	if err == nil {
		t.Fatal("LoadFromEnv() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "METRICS_PORT") {
		t.Fatalf("error %q does not mention METRICS_PORT", err.Error())
	}
}

func TestLoadFromEnvReadsDefaultTPMAndRPM(t *testing.T) {
	t.Setenv("NVCF_DEFAULT_TPM", "240000")
	t.Setenv("NVCF_DEFAULT_RPM", "120")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.DefaultTPM != 240000 {
		t.Fatalf("default tpm = %d, want 240000", cfg.DefaultTPM)
	}
	if cfg.DefaultRPM != 120 {
		t.Fatalf("default rpm = %d, want 120", cfg.DefaultRPM)
	}
}

func TestLoadFromEnvReadsModelCapabilities(t *testing.T) {
	t.Setenv("NVCF_MODEL_CAPABILITIES", `{"embed-model":{"embeddings":true,"reranking":false}}`)

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.ModelCapabilities == nil {
		t.Fatal("model capabilities is nil")
	}
	caps, ok := cfg.ModelCapabilities["embed-model"]
	if !ok {
		t.Fatal("embed-model not found in model capabilities")
	}
	if !caps.SupportsEmbeddings() {
		t.Fatal("embed-model should support embeddings")
	}
	if caps.SupportsReranking() {
		t.Fatal("embed-model should not support reranking")
	}
}

func TestModelCapabilitiesDefaultsToAllEnabled(t *testing.T) {
	var caps ModelCapabilities

	if !caps.SupportsEmbeddings() {
		t.Fatal("zero-value capabilities should support embeddings")
	}
	if !caps.SupportsReranking() {
		t.Fatal("zero-value capabilities should support reranking")
	}
	if !caps.SupportsTextToSpeech() {
		t.Fatal("zero-value capabilities should support text to speech")
	}
	if !caps.SupportsTranscription() {
		t.Fatal("zero-value capabilities should support transcription")
	}
	if !caps.SupportsTranslation() {
		t.Fatal("zero-value capabilities should support translation")
	}
	if !caps.SupportsSpeechToSpeech() {
		t.Fatal("zero-value capabilities should support speech to speech")
	}
}

func TestLoadFromEnvRateLimitSyncNATS(t *testing.T) {
	t.Setenv("RATE_LIMIT_SYNC_TRANSPORT", "nats")
	t.Setenv("RATE_LIMIT_SYNC_CLUSTER_NAME", "cluster-a")
	t.Setenv("RATE_LIMIT_SYNC_APPLY_REMOTE", "false")
	t.Setenv("RATE_LIMIT_SYNC_NATS_URL", "nats://127.0.0.1:4222")
	t.Setenv("RATE_LIMIT_SYNC_NATS_SUBJECT", "rate-limit.test")
	t.Setenv("RATE_LIMIT_SYNC_NATS_CONNECT_TIMEOUT", "7s")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.RateLimitSync.Transport != "nats" {
		t.Fatalf("transport = %q, want nats", cfg.RateLimitSync.Transport)
	}

	if cfg.RateLimitSync.ClusterName != "cluster-a" {
		t.Fatalf("cluster name = %q, want cluster-a", cfg.RateLimitSync.ClusterName)
	}

	if cfg.RateLimitSync.ApplyRemote {
		t.Fatal("apply remote = true, want false")
	}

	if cfg.RateLimitSync.NATS.URL != "nats://127.0.0.1:4222" {
		t.Fatalf("nats url = %q, want nats://127.0.0.1:4222", cfg.RateLimitSync.NATS.URL)
	}

	if cfg.RateLimitSync.NATS.Subject != "rate-limit.test" {
		t.Fatalf("nats subject = %q, want rate-limit.test", cfg.RateLimitSync.NATS.Subject)
	}

	if cfg.RateLimitSync.NATS.ConnectTimeout.Seconds() != 7 {
		t.Fatalf("connect timeout = %s, want 7s", cfg.RateLimitSync.NATS.ConnectTimeout)
	}
}

// TestLoadFromEnvFailsOnInvalidDuration is the fail-loud guard the previous
// silent fallback was missing: a typo like "30" (missing unit) should stop
// the process at startup, not quietly fall back to the default.
func TestLoadFromEnvFailsOnInvalidDuration(t *testing.T) {
	t.Setenv("OLRIC_STARTUP_TIMEOUT", "30")

	_, err := LoadFromEnv()
	if err == nil {
		t.Fatal("LoadFromEnv() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "OLRIC_STARTUP_TIMEOUT") {
		t.Fatalf("error %q does not mention the offending key", err.Error())
	}
}

// TestLoadFromEnvFailsOnInvalidBool sanity-checks the same fail-loud behaviour
// for bool parsing.
func TestLoadFromEnvFailsOnInvalidBool(t *testing.T) {
	t.Setenv("OLRIC_ENABLED", "yeah")

	_, err := LoadFromEnv()
	if err == nil {
		t.Fatal("LoadFromEnv() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "OLRIC_ENABLED") {
		t.Fatalf("error %q does not mention the offending key", err.Error())
	}
}

// TestLoadFromEnvFailsOnInvalidJSON covers the same fail-loud contract for
// NVCF_MODEL_CAPABILITIES.
func TestLoadFromEnvFailsOnInvalidJSON(t *testing.T) {
	t.Setenv("NVCF_MODEL_CAPABILITIES", "not-json")

	_, err := LoadFromEnv()
	if err == nil {
		t.Fatal("LoadFromEnv() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "NVCF_MODEL_CAPABILITIES") {
		t.Fatalf("error %q does not mention the offending key", err.Error())
	}
}

func TestLoadFromEnvReadsMaxRequestBodyBytes(t *testing.T) {
	t.Setenv("NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", "1048576")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Server.MaxRequestBodyBytes != 1048576 {
		t.Fatalf("max request body bytes = %d, want 1048576", cfg.Server.MaxRequestBodyBytes)
	}
}

func TestLoadFromEnvDefaultsMaxRequestBodyBytesTo50MiB(t *testing.T) {
	t.Setenv("NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", "")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Server.MaxRequestBodyBytes != 50<<20 {
		t.Fatalf("max request body bytes = %d, want %d", cfg.Server.MaxRequestBodyBytes, 50<<20)
	}
}

func TestLoadFromEnvZeroMaxRequestBodyBytesDisablesLimit(t *testing.T) {
	t.Setenv("NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", "0")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Server.MaxRequestBodyBytes != 0 {
		t.Fatalf("max request body bytes = %d, want 0", cfg.Server.MaxRequestBodyBytes)
	}
}

func TestLoadFromEnvRejectsInvalidMaxRequestBodyBytes(t *testing.T) {
	for _, value := range []string{"-1", "10MB"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", value)

			_, err := LoadFromEnv()
			if err == nil {
				t.Fatal("LoadFromEnv() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES") {
				t.Fatalf("error %q does not mention NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", err.Error())
			}
		})
	}
}

func TestLoadFromEnvReadsExposeRouterErrorCodes(t *testing.T) {
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.ExposeRouterErrorCodes {
		t.Fatal("router error codes are exposed by default")
	}

	t.Setenv("NVCF_GATEWAY_EXPOSE_ROUTER_ERROR_CODES", "true")
	cfg, err = LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if !cfg.ExposeRouterErrorCodes {
		t.Fatal("NVCF_GATEWAY_EXPOSE_ROUTER_ERROR_CODES=true was not applied")
	}
}

func TestLoadFromEnvDecisionImageTokens(t *testing.T) {
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.DecisionImageTokens <= 0 {
		t.Fatalf("default decision image tokens = %d, want a positive default", cfg.DecisionImageTokens)
	}

	t.Setenv("NVCF_DECISION_IMAGE_TOKENS", "2048")
	cfg, err = LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.DecisionImageTokens != 2048 {
		t.Fatalf("decision image tokens = %d, want 2048", cfg.DecisionImageTokens)
	}

	t.Setenv("NVCF_DECISION_IMAGE_TOKENS", "0")
	cfg, err = LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.DecisionImageTokens != 0 {
		t.Fatalf("decision image tokens = %d, want 0 (images not counted)", cfg.DecisionImageTokens)
	}
}

func TestLoadFromEnvRejectsInvalidDecisionImageTokens(t *testing.T) {
	for _, value := range []string{"-1", "many"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("NVCF_DECISION_IMAGE_TOKENS", value)

			_, err := LoadFromEnv()
			if err == nil {
				t.Fatal("LoadFromEnv() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "NVCF_DECISION_IMAGE_TOKENS") {
				t.Fatalf("error %q does not mention NVCF_DECISION_IMAGE_TOKENS", err.Error())
			}
		})
	}
}

const (
	testLargeBodyFunctionA = "0f0e5c4d-1a2b-4c3d-8e9f-001122334455"
	testLargeBodyFunctionB = "a1b2c3d4-e5f6-4a5b-9c8d-7e6f5a4b3c2d"
)

func TestLoadFromEnvIgnoresLargeRequestBodySettingsWithoutFunctionList(t *testing.T) {
	for name, maxBody := range map[string]string{"default limit": "", "no limit": "0", "custom higher limit": "104857600"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES", maxBody)
			t.Setenv("NVCF_GATEWAY_LARGE_REQUEST_BODY_BYTES", "1")
			t.Setenv("NVCF_GATEWAY_LARGE_REQUEST_BODY_RESERVATION_BYTES", "0")
			t.Setenv("NVCF_GRPC_ADDR", "")
			t.Setenv("NVCF_GRPC_TIMEOUT", "0s")

			cfg, err := LoadFromEnv()
			if err != nil {
				t.Fatalf("LoadFromEnv() error = %v", err)
			}
			if cfg.Server.LargeRequestBodyFunctionID != "" {
				t.Fatalf("large request body function = %q, want none", cfg.Server.LargeRequestBodyFunctionID)
			}
		})
	}
}

func TestLoadFromEnvReadsLargeRequestBodySettings(t *testing.T) {
	reservation := RequestBodyReservationBytes(256<<20, 0)
	t.Setenv("NVCF_GRPC_ADDR", "nvcf-api.example:9090")
	t.Setenv("NVCF_GATEWAY_LARGE_REQUEST_BODY_FUNCTION_IDS", " "+testLargeBodyFunctionA+", ")
	t.Setenv("NVCF_GATEWAY_LARGE_REQUEST_BODY_BYTES", "268435456")
	t.Setenv("NVCF_GATEWAY_LARGE_REQUEST_BODY_RESERVATION_BYTES", strconv.FormatInt(reservation, 10))

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Server.LargeRequestBodyFunctionID != testLargeBodyFunctionA {
		t.Fatalf("large request body function = %q, want %q", cfg.Server.LargeRequestBodyFunctionID, testLargeBodyFunctionA)
	}
	if cfg.Server.LargeRequestBodyBytes != 256<<20 {
		t.Fatalf("large request body bytes = %d, want %d", cfg.Server.LargeRequestBodyBytes, 256<<20)
	}
	if cfg.Server.LargeRequestBodyReservationBytes != reservation {
		t.Fatalf("large request body reservation = %d, want %d", cfg.Server.LargeRequestBodyReservationBytes, reservation)
	}
}

func TestLoadFromEnvRejectsInvalidLargeRequestBodySettings(t *testing.T) {
	const (
		idsKey         = "NVCF_GATEWAY_LARGE_REQUEST_BODY_FUNCTION_IDS"
		largeKey       = "NVCF_GATEWAY_LARGE_REQUEST_BODY_BYTES"
		reservationKey = "NVCF_GATEWAY_LARGE_REQUEST_BODY_RESERVATION_BYTES"
		maxKey         = "NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES"
		grpcAddrKey    = "NVCF_GRPC_ADDR"
		grpcTimeoutKey = "NVCF_GRPC_TIMEOUT"
		large          = "268435456"
	)
	reservation := RequestBodyReservationBytes(256<<20, 0)
	valid := map[string]string{
		idsKey:         testLargeBodyFunctionA,
		largeKey:       large,
		reservationKey: strconv.FormatInt(reservation, 10),
		grpcAddrKey:    "nvcf-api.example:9090",
	}
	tests := []struct {
		name    string
		env     map[string]string
		wantKey string
	}{
		{name: "default limit off", env: map[string]string{maxKey: "0"}, wantKey: maxKey},
		{name: "large limit unset", env: map[string]string{largeKey: ""}, wantKey: largeKey},
		{name: "large limit equal to the default", env: map[string]string{maxKey: large}, wantKey: largeKey},
		{name: "large limit below the default", env: map[string]string{largeKey: "1048576"}, wantKey: largeKey},
		{name: "reservation unset", env: map[string]string{reservationKey: ""}, wantKey: reservationKey},
		{name: "reservation below one large request", env: map[string]string{reservationKey: strconv.FormatInt(reservation-1, 10)}, wantKey: reservationKey},
		{name: "malformed id", env: map[string]string{idsKey: "not-a-uuid"}, wantKey: idsKey},
		{name: "uppercase id", env: map[string]string{idsKey: strings.ToUpper(testLargeBodyFunctionA)}, wantKey: idsKey},
		{name: "id without hyphens", env: map[string]string{idsKey: strings.ReplaceAll(testLargeBodyFunctionA, "-", "")}, wantKey: idsKey},
		{name: "braced id", env: map[string]string{idsKey: "{" + testLargeBodyFunctionA + "}"}, wantKey: idsKey},
		{name: "two functions", env: map[string]string{idsKey: testLargeBodyFunctionA + "," + testLargeBodyFunctionB}, wantKey: idsKey},
		{name: "same function twice", env: map[string]string{idsKey: testLargeBodyFunctionA + "," + testLargeBodyFunctionA}, wantKey: idsKey},
		{name: "no NVCF address to check callers with", env: map[string]string{grpcAddrKey: ""}, wantKey: grpcAddrKey},
		{name: "no deadline on the caller check", env: map[string]string{grpcTimeoutKey: "0s"}, wantKey: grpcTimeoutKey},
		{name: "negative deadline on the caller check", env: map[string]string{grpcTimeoutKey: "-1s"}, wantKey: grpcTimeoutKey},
		{name: "negative large limit without a list", env: map[string]string{idsKey: "", largeKey: "-1"}, wantKey: largeKey},
		{name: "negative reservation without a list", env: map[string]string{idsKey: "", reservationKey: "-1"}, wantKey: reservationKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for key, value := range valid {
				t.Setenv(key, value)
			}
			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			_, err := LoadFromEnv()
			if err == nil || !strings.HasPrefix(err.Error(), "invalid "+tt.wantKey+"=") || strings.Count(err.Error(), "invalid ") != 1 {
				t.Fatalf("LoadFromEnv() error = %v, want one for %s only", err, tt.wantKey)
			}
		})
	}
}

// The reservation for a 256 MiB body is the figure the sizing docs use. Each
// JSON value in the body adds 256 bytes.
func TestRequestBodyReservationBytes(t *testing.T) {
	tests := []struct {
		name   string
		body   int64
		values int64
		want   int64
	}{
		{name: "256 MiB body", body: 256 << 20, want: 2049 << 20},
		{name: "256 MiB body with 4096 values", body: 256 << 20, values: 4096, want: 2050 << 20},
		{name: "values add to a small body", body: 1 << 20, values: 1000, want: 9<<20 + 256_000},
		{name: "negative sizes count as zero", body: -1, values: -1, want: 1 << 20},
		{name: "saturates on the body size", body: math.MaxInt64 / 4, want: math.MaxInt64},
		{name: "saturates on the values", body: 1 << 20, values: math.MaxInt64 / 16, want: math.MaxInt64},
		{name: "saturates on the sum", body: (math.MaxInt64 - 1<<20) / 8, values: 1 << 40, want: math.MaxInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := RequestBodyReservationBytes(tt.body, tt.values); got != tt.want {
				t.Fatalf("RequestBodyReservationBytes(%d, %d) = %d, want %d", tt.body, tt.values, got, tt.want)
			}
		})
	}
}
