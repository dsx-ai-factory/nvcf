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
	"os"
	"path/filepath"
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

func TestLoadFromEnvReadsModelURIAllowlistEnabled(t *testing.T) {
	t.Setenv("MODEL_URI_ALLOWLIST_ENABLED", "true")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if !cfg.ModelURIAllowlistEnabled {
		t.Fatal("MODEL_URI_ALLOWLIST_ENABLED=true was not applied")
	}

	t.Setenv("MODEL_URI_ALLOWLIST_ENABLED", "false")
	cfg, err = LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.ModelURIAllowlistEnabled {
		t.Fatal("MODEL_URI_ALLOWLIST_ENABLED=false was not applied")
	}

	t.Setenv("MODEL_URI_ALLOWLIST_ENABLED", "")
	cfg, err = LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.ModelURIAllowlistEnabled {
		t.Fatal("empty MODEL_URI_ALLOWLIST_ENABLED should leave the feature disabled")
	}
}

func TestLoadFromEnvTracingAccessTokenMalformedJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secrets.json")
	if err := os.WriteFile(path, []byte(`{"tracingAccessToken":`), 0o600); err != nil {
		t.Fatalf("write secrets: %v", err)
	}
	t.Setenv("SECRETS_PATH", path)

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg.Telemetry.TracingAccessToken != "" {
		t.Fatalf("tracing access token = %q, want empty", cfg.Telemetry.TracingAccessToken)
	}
}

func TestLoadFromEnvServerAddrFromPortAndGatewayAddr(t *testing.T) {
	t.Run("port without colon", func(t *testing.T) {
		t.Setenv("PORT", "8080")
		t.Setenv("NVCF_GATEWAY_ADDR", "")

		cfg, err := LoadFromEnv()
		if err != nil {
			t.Fatalf("LoadFromEnv() error = %v", err)
		}
		if cfg.Server.Addr != ":8080" {
			t.Fatalf("server addr = %q, want :8080", cfg.Server.Addr)
		}
	})

	t.Run("port with colon", func(t *testing.T) {
		t.Setenv("PORT", ":9090")
		t.Setenv("NVCF_GATEWAY_ADDR", "")

		cfg, err := LoadFromEnv()
		if err != nil {
			t.Fatalf("LoadFromEnv() error = %v", err)
		}
		if cfg.Server.Addr != ":9090" {
			t.Fatalf("server addr = %q, want :9090", cfg.Server.Addr)
		}
	})

	t.Run("gateway addr overrides port", func(t *testing.T) {
		t.Setenv("PORT", "8080")
		t.Setenv("NVCF_GATEWAY_ADDR", "127.0.0.1:7000")

		cfg, err := LoadFromEnv()
		if err != nil {
			t.Fatalf("LoadFromEnv() error = %v", err)
		}
		if cfg.Server.Addr != "127.0.0.1:7000" {
			t.Fatalf("server addr = %q, want 127.0.0.1:7000", cfg.Server.Addr)
		}
	})
}

func TestLoadFromEnvReadsTelemetryRegionAndStargateSettings(t *testing.T) {
	for k, v := range map[string]string{
		"OTEL_SERVICE_NAME":        "gateway-test",
		"NVCF_REGION":              "us-test-1",
		"STARGATE_URL":             "http://stargate.test:8080",
		"STARGATE_CONNECT_TIMEOUT": "2s",
		"STARGATE_REQUEST_TIMEOUT": "3s",
		"NVCF_GRPC_ADDR":           "grpc.test:50051",
		"NVCF_GRPC_INSECURE":       "true",
		"NVCF_GRPC_TIMEOUT":        "4s",
	} {
		t.Setenv(k, v)
	}

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Telemetry.ServiceName != "gateway-test" {
		t.Fatalf("service name = %q, want gateway-test", cfg.Telemetry.ServiceName)
	}
	if cfg.Server.Region != "us-test-1" {
		t.Fatalf("region = %q, want us-test-1", cfg.Server.Region)
	}
	if cfg.Stargate.URL != "http://stargate.test:8080" {
		t.Fatalf("stargate url = %q, want http://stargate.test:8080", cfg.Stargate.URL)
	}
	if cfg.Stargate.ConnectTimeout != 2*time.Second {
		t.Fatalf("stargate connect timeout = %s, want 2s", cfg.Stargate.ConnectTimeout)
	}
	if cfg.Stargate.RequestTimeout != 3*time.Second {
		t.Fatalf("stargate request timeout = %s, want 3s", cfg.Stargate.RequestTimeout)
	}
	if cfg.NVCF.GRPCAddr != "grpc.test:50051" {
		t.Fatalf("grpc addr = %q, want grpc.test:50051", cfg.NVCF.GRPCAddr)
	}
	if !cfg.NVCF.GRPCInsecure {
		t.Fatal("NVCF_GRPC_INSECURE=true was not applied")
	}
	if cfg.NVCF.GRPCTimeout != 4*time.Second {
		t.Fatalf("grpc timeout = %s, want 4s", cfg.NVCF.GRPCTimeout)
	}
}

func TestLoadFromEnvReadsOlricNetworkSettings(t *testing.T) {
	for k, v := range map[string]string{
		"OLRIC_BIND_ADDR":          "127.0.0.1:3320",
		"OLRIC_BIND_PORT":          "3320",
		"OLRIC_ADVERTISE_ADDR":     "127.0.0.1:3320",
		"OLRIC_ADVERTISE_PORT":     "3320",
		"OLRIC_PEERS":              "127.0.0.1:3320,127.0.0.2:3320",
		"OLRIC_REPLICA_COUNT":      "1",
		"OLRIC_READ_QUORUM":        "1",
		"OLRIC_WRITE_QUORUM":       "1",
		"OLRIC_VIRTUAL_NODES":      "1",
		"OLRIC_VIRTUAL_NODE_COUNT": "1",
		"OLRIC_MAX_ENTRIES":        "100",
		"OLRIC_MAX_ENTRY_SIZE":     "1024",
		"OLRIC_DMAP_NAME":          "gateway-test",
		"OLRIC_LOG_LEVEL":          "error",
	} {
		t.Setenv(k, v)
	}

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if cfg == nil {
		t.Fatal("LoadFromEnv() returned nil config")
	}
	if cfg.Stargate.LastCluster.TTL != 10*time.Minute {
		t.Fatalf("last cluster ttl = %s, want unchanged default 10m", cfg.Stargate.LastCluster.TTL)
	}
}

func TestLoadFromEnvReadsOlricRuntimeSettings(t *testing.T) {
	for k, v := range map[string]string{
		"OLRIC_ENABLED":          "true",
		"OLRIC_STARTUP_TIMEOUT":  "5s",
		"OLRIC_SHUTDOWN_TIMEOUT": "6s",
		"OLRIC_IDLE_TIMEOUT":     "1m",
		"OLRIC_DMAP_NAME":        "dmap-test",
		"OLRIC_MAX_ENTRIES":      "123",
		"OLRIC_MAX_ENTRY_SIZE":   "1024",
		"OLRIC_MAX_MEMORY":       "1048576",
		"OLRIC_LOG_LEVEL":        "error",
		"OLRIC_EMBEDDED":         "true",
		"OLRIC_NODE_NAME":        "test-node",
		"OLRIC_VIRTUAL_NODES":    "1",
	} {
		t.Setenv(k, v)
	}

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}
	if !cfg.Olric.Enabled {
		t.Fatal("OLRIC_ENABLED=true was not applied")
	}
}

func TestLoadFromEnvReadsRateLimitSettings(t *testing.T) {
	for k, v := range map[string]string{
		"RATE_LIMIT_ENABLED":                     "true",
		"RATE_LIMITER_ENABLED":                   "true",
		"RATE_LIMIT_BUCKET_TTL":                  "1m",
		"RATE_LIMIT_CLEANUP_INTERVAL":            "30s",
		"RATE_LIMIT_MAX_BUCKETS":                 "100",
		"RATE_LIMIT_LOCAL_CACHE_SIZE":            "100",
		"RATE_LIMIT_LOCAL_CACHE_TTL":             "1m",
		"RATE_LIMIT_KEY_PREFIX":                  "rate-limit-test",
		"RATE_LIMIT_FAIL_OPEN":                   "true",
		"RATE_LIMIT_WINDOW":                      "0",
		"RATE_LIMIT_MAX_KEYS":                    "100",
		"RATE_LIMIT_SYNC_ENABLED":                "true",
		"RATE_LIMIT_SYNC_INTERVAL":               "5s",
		"RATE_LIMIT_SYNC_TTL":                    "5s",
		"RATE_LIMIT_SYNC_KEY_PREFIX":             "rate-limit-sync-test",
		"RATE_LIMIT_SYNC_TRANSPORT":              "nats",
		"RATE_LIMIT_SYNC_CLUSTER_NAME":           "cluster-test",
		"RATE_LIMIT_SYNC_APPLY_REMOTE":           "true",
		"RATE_LIMIT_SYNC_NATS_URL":               "nats://127.0.0.1:4222",
		"RATE_LIMIT_SYNC_NATS_SUBJECT":           "rate-limit-test",
		"RATE_LIMIT_SYNC_NATS_CONNECT_TIMEOUT":   "3s",
		"RATE_LIMIT_SYNC_NATS_MAX_RECONNECTS":    "5",
		"RATE_LIMIT_SYNC_NATS_RECONNECT_WAIT":    "1s",
		"RATE_LIMIT_SYNC_NATS_PING_INTERVAL":     "2s",
		"RATE_LIMIT_SYNC_NATS_PUBLISH_TIMEOUT":   "2s",
		"RATE_LIMIT_SYNC_NATS_SUBSCRIBE_TIMEOUT": "2s",
		"RATE_LIMIT_SYNC_NATS_DRAIN_TIMEOUT":     "2s",
		"RATE_LIMIT_SYNC_NATS_FLUSH_TIMEOUT":     "2s",
		"RATE_LIMIT_SYNC_NATS_NAME":              "gateway-test",
		"RATE_LIMIT_SYNC_NATS_CLIENT_NAME":       "gateway-test",
		"RATE_LIMIT_SYNC_NATS_QUEUE_GROUP":       "gateway-test",
		"RATE_LIMIT_SYNC_NATS_USER":              "test-user",
		"RATE_LIMIT_SYNC_NATS_USERNAME":          "test-user",
		"RATE_LIMIT_SYNC_NATS_PASSWORD":          "test-password",
		"RATE_LIMIT_SYNC_NATS_TOKEN":             "test-token",
		"RATE_LIMIT_SYNC_NATS_CREDENTIALS":       "test-credentials",
		"RATE_LIMIT_SYNC_NATS_CREDENTIALS_FILE":  "test-credentials",
		"RATE_LIMIT_SYNC_NATS_TLS_CA":            "test-ca",
		"RATE_LIMIT_SYNC_NATS_TLS_CA_FILE":       "test-ca",
		"RATE_LIMIT_SYNC_NATS_TLS_CERT":          "test-cert",
		"RATE_LIMIT_SYNC_NATS_TLS_CERT_FILE":     "test-cert",
		"RATE_LIMIT_SYNC_NATS_TLS_KEY":           "test-key",
		"RATE_LIMIT_SYNC_NATS_TLS_KEY_FILE":      "test-key",
		"RATE_LIMIT_SYNC_NATS_TLS_SKIP_VERIFY":   "true",
		"RATE_LIMIT_SYNC_NATS_TLS_ENABLED":       "true",
	} {
		t.Setenv(k, v)
	}

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.RateLimitSync.Transport != "nats" {
		t.Fatalf("transport = %q, want nats", cfg.RateLimitSync.Transport)
	}
	if cfg.RateLimitSync.ClusterName != "cluster-test" {
		t.Fatalf("cluster name = %q, want cluster-test", cfg.RateLimitSync.ClusterName)
	}
	if !cfg.RateLimitSync.ApplyRemote {
		t.Fatal("RATE_LIMIT_SYNC_APPLY_REMOTE=true was not applied")
	}
	if cfg.RateLimitSync.NATS.URL != "nats://127.0.0.1:4222" {
		t.Fatalf("nats url = %q, want nats://127.0.0.1:4222", cfg.RateLimitSync.NATS.URL)
	}
	if cfg.RateLimitSync.NATS.Subject != "rate-limit-test" {
		t.Fatalf("nats subject = %q, want rate-limit-test", cfg.RateLimitSync.NATS.Subject)
	}
	if cfg.RateLimitSync.NATS.ConnectTimeout != 3*time.Second {
		t.Fatalf("nats connect timeout = %s, want 3s", cfg.RateLimitSync.NATS.ConnectTimeout)
	}
}

func TestLoadFromEnvAggregatesMultipleEnvironmentErrors(t *testing.T) {
	for k, v := range map[string]string{
		"METRICS_PORT":                           "not-a-port",
		"OLRIC_ENABLED":                          "not-a-bool",
		"OLRIC_STARTUP_TIMEOUT":                  "30",
		"NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES":    "-1",
		"NVCF_MODEL_CAPABILITIES":                "not-json",
		"MODEL_URI_ALLOWLIST_ENABLED":            "not-a-bool",
		"NVCF_GATEWAY_EXPOSE_ROUTER_ERROR_CODES": "not-a-bool",
	} {
		t.Setenv(k, v)
	}

	_, err := LoadFromEnv()
	if err == nil {
		t.Fatal("LoadFromEnv() error = nil, want aggregated error")
	}
	msg := err.Error()
	for _, key := range []string{
		"METRICS_PORT",
		"OLRIC_ENABLED",
		"OLRIC_STARTUP_TIMEOUT",
		"NVCF_GATEWAY_MAX_REQUEST_BODY_BYTES",
		"NVCF_MODEL_CAPABILITIES",
		"MODEL_URI_ALLOWLIST_ENABLED",
		"NVCF_GATEWAY_EXPOSE_ROUTER_ERROR_CODES",
	} {
		if !strings.Contains(msg, key) {
			t.Fatalf("aggregated error %q does not mention %s", msg, key)
		}
	}
}

func TestLoadFromEnvReadsOlricEnvironmentMemberlistAndPartitionSettings(t *testing.T) {
	t.Setenv("OLRIC_ENV", "production")
	t.Setenv("OLRIC_MEMBERLIST_BIND_ADDR", "10.0.0.5")
	t.Setenv("OLRIC_MEMBERLIST_BIND_PORT", "7946")
	t.Setenv("OLRIC_K8S_LABEL_SELECTOR", "app=llm-api-gateway")
	t.Setenv("OLRIC_PARTITION_COUNT", "271")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if cfg.Olric.Environment != "production" {
		t.Fatalf("olric environment = %q, want production", cfg.Olric.Environment)
	}
	if cfg.Olric.MemberlistBindAddr != "10.0.0.5" {
		t.Fatalf("memberlist bind addr = %q, want 10.0.0.5", cfg.Olric.MemberlistBindAddr)
	}
	if cfg.Olric.MemberlistBindPort != 7946 {
		t.Fatalf("memberlist bind port = %d, want 7946", cfg.Olric.MemberlistBindPort)
	}
	if cfg.Olric.K8sLabelSelector != "app=llm-api-gateway" {
		t.Fatalf("k8s label selector = %q, want app=llm-api-gateway", cfg.Olric.K8sLabelSelector)
	}
	if cfg.Olric.PartitionCount != 271 {
		t.Fatalf("partition count = %d, want 271", cfg.Olric.PartitionCount)
	}
}

func TestLoadFromEnvReadsRateLimitSyncPubSubSettings(t *testing.T) {
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_CREATE", "true")
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_PROJECT_ID", "project-a")
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_TOPIC", "rate-limit-topic")
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_SUBSCRIPTION", "rate-limit-subscription")
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_ENDPOINT", "pubsub.example.test:443")
	t.Setenv("RATE_LIMIT_SYNC_PUBSUB_EMULATOR_HOST", "127.0.0.1:8681")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv() error = %v", err)
	}

	if !cfg.RateLimitSync.PubSub.Create {
		t.Fatal("pubsub create = false, want true")
	}
	if cfg.RateLimitSync.PubSub.ProjectID != "project-a" {
		t.Fatalf("pubsub project id = %q, want project-a", cfg.RateLimitSync.PubSub.ProjectID)
	}
	if cfg.RateLimitSync.PubSub.Topic != "rate-limit-topic" {
		t.Fatalf("pubsub topic = %q, want rate-limit-topic", cfg.RateLimitSync.PubSub.Topic)
	}
	if cfg.RateLimitSync.PubSub.Subscription != "rate-limit-subscription" {
		t.Fatalf("pubsub subscription = %q, want rate-limit-subscription", cfg.RateLimitSync.PubSub.Subscription)
	}
	if cfg.RateLimitSync.PubSub.Endpoint != "pubsub.example.test:443" {
		t.Fatalf("pubsub endpoint = %q, want pubsub.example.test:443", cfg.RateLimitSync.PubSub.Endpoint)
	}
	if cfg.RateLimitSync.PubSub.EmulatorHost != "127.0.0.1:8681" {
		t.Fatalf("pubsub emulator host = %q, want 127.0.0.1:8681", cfg.RateLimitSync.PubSub.EmulatorHost)
	}
}
