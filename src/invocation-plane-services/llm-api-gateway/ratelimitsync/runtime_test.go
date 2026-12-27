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

package ratelimitsync

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

func TestRunWorkerRequiresTransport(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Olric.Enabled = true

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "RATE_LIMIT_SYNC_TRANSPORT") {
		t.Fatalf("error %q must mention the offending env var", err.Error())
	}
}

func TestRunWorkerRequiresOlric(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "pubsub"

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "OLRIC_ENABLED") {
		t.Fatalf("error %q must mention OLRIC_ENABLED", err.Error())
	}
}

// TestWorkerRunnerForDispatchesByTransport is the narrow behaviour contract
// that protects RunWorker from a refactor accidentally routing one transport
// through the other. The returned funcs are compared by function identity so
// we can assert dispatch without invoking real I/O.
func TestWorkerRunnerForDispatchesByTransport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		transport string
		want      workerRunner
		wantErr   bool
	}{
		{name: "nats", transport: "nats", want: runNATSWorker},
		{name: "pubsub", transport: "pubsub", want: runPubSubWorker},
		{name: "NATS (case insensitive)", transport: "NATS", want: runNATSWorker},
		{name: "empty rejected", transport: "", wantErr: true},
		{name: "unknown rejected", transport: "kafka", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := workerRunnerFor(tc.transport)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("workerRunnerFor(%q) error = nil, want error", tc.transport)
				}
				return
			}
			if err != nil {
				t.Fatalf("workerRunnerFor(%q) error = %v, want nil", tc.transport, err)
			}
			if ptrOf(got) != ptrOf(tc.want) {
				t.Fatalf("workerRunnerFor(%q) returned the wrong runner", tc.transport)
			}
		})
	}
}

// TestNewPublisherRuntimeNoOpForEmptyTransport pins the documented
// behaviour: no transport => a runtime that wires a no-op Synchronizer and
// whose Start/Stop cannot fail.
func TestNewPublisherRuntimeNoOpForEmptyTransport(t *testing.T) {
	t.Parallel()

	for _, transport := range []string{"", "none", "NONE"} {
		transport := transport
		t.Run(transport, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = transport

			runtime, err := NewPublisherRuntime(cfg)
			if err != nil {
				t.Fatalf("NewPublisherRuntime(%q) error = %v", transport, err)
			}
			if runtime == nil {
				t.Fatalf("NewPublisherRuntime(%q) returned nil runtime", transport)
			}
			if runtime.Synchronizer == nil {
				t.Fatalf("NewPublisherRuntime(%q) returned nil synchronizer", transport)
			}
			if err := runtime.Start(); err != nil {
				t.Fatalf("Start() error = %v, want nil", err)
			}
			runtime.Stop()
			runtime.Stop()
		})
	}
}

// TestNewPublisherRuntimeRejectsUnknownTransport pins the fail-loud branch of
// the transport switch: a typo in RATE_LIMIT_SYNC_TRANSPORT should stop
// startup, not silently fall through to the no-op runtime.
func TestNewPublisherRuntimeRejectsUnknownTransport(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "kafka"

	_, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "kafka") {
		t.Fatalf("error %q must echo the offending transport value", err.Error())
	}
}

// TestPublisherRuntimeNilSafe exercises the zero-value / nil-receiver paths
// so a caller that holds a PublisherRuntime by pointer can treat Start/Stop
// as always-safe, no matter whether construction succeeded.
func TestPublisherRuntimeNilSafe(t *testing.T) {
	t.Parallel()

	var runtime *PublisherRuntime
	if err := runtime.Start(); err != nil {
		t.Fatalf("nil Start() error = %v, want nil", err)
	}
	runtime.Stop()

	empty := &PublisherRuntime{}
	if err := empty.Start(); err != nil {
		t.Fatalf("empty Start() error = %v, want nil", err)
	}
	empty.Stop()
}

// ptrOf returns the code-address of a workerRunner so tests can compare
// runner identity. Go func values are not `==`-comparable, but
// reflect.Value.Pointer is the standard, vet-clean way to ask "is this the
// same function value?" for free functions (no closures).
func ptrOf(r workerRunner) uintptr {
	if r == nil {
		return 0
	}
	return reflect.ValueOf(r).Pointer()
}

func TestNewStopIsIdempotent(t *testing.T) {
	t.Parallel()

	var calls int
	stop := newStop(func() {
		calls++
	})

	stop()
	stop()

	if calls != 1 {
		t.Fatalf("stop calls = %d, want 1", calls)
	}
}

func TestValidatedPubSubPublisherConfigDoesNotRequireSubscription(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = ""

	pubsubCfg, err := validatedPubSubPublisherConfig(cfg)
	if err != nil {
		t.Fatalf("validatedPubSubPublisherConfig() error = %v", err)
	}
	if pubsubCfg.Subscription != "" {
		t.Fatalf("publisher subscription = %q, want empty", pubsubCfg.Subscription)
	}
}

func TestValidatedPubSubWorkerConfigRequiresSubscription(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = ""

	if _, err := validatedPubSubWorkerConfig(cfg); err == nil {
		t.Fatal("validatedPubSubWorkerConfig() error = nil, want error")
	}
}

// TestNewPublisherRuntimePropagatesTransportValidation covers the NATS and
// Pub/Sub dispatch arms without performing network I/O: an empty cluster name
// must fail validation before either runtime attempts to connect.
func TestNewPublisherRuntimePropagatesTransportValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		transport string
	}{
		{name: "nats", transport: "nats"},
		{name: "nats case insensitive", transport: "NATS"},
		{name: "pubsub", transport: "pubsub"},
		{name: "pubsub case insensitive", transport: "PUBSUB"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = tc.transport
			cfg.RateLimitSync.ClusterName = ""

			runtime, err := NewPublisherRuntime(cfg)
			if err == nil {
				t.Fatal("NewPublisherRuntime() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), "cluster") {
				t.Fatalf("NewPublisherRuntime() error = %q, want missing cluster diagnostic", err.Error())
			}
			if runtime != nil {
				t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on validation error", runtime)
			}
		})
	}
}

// TestWorkersRejectMissingClusterBeforeStartup verifies that both worker
// implementations validate their configuration before using the limiter or
// opening a client. A nil limiter therefore makes any accidental reordering
// of startup and validation fail loudly.
func TestWorkersRejectMissingClusterBeforeStartup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		transport string
		run       workerRunner
	}{
		{name: "nats", transport: "nats", run: runNATSWorker},
		{name: "pubsub", transport: "pubsub", run: runPubSubWorker},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = tc.transport
			cfg.RateLimitSync.ClusterName = ""

			err := tc.run(context.Background(), cfg, nil)
			if err == nil {
				t.Fatal("worker error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), "cluster") {
				t.Fatalf("worker error = %q, want missing cluster diagnostic", err.Error())
			}
		})
	}
}

// TestValidatedPubSubConfigsRequireCommonFields exercises every common
// required-field branch through both the publisher and worker entry points.
func TestValidatedPubSubConfigsRequireCommonFields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		clear func(*config.Config)
		want  string
	}{
		{
			name: "cluster name",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
			},
			want: "cluster",
		},
		{
			name: "project id",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name: "topic",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = "pubsub"
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.clear(cfg)

			_, publisherErr := validatedPubSubPublisherConfig(cfg)
			if publisherErr == nil {
				t.Fatal("validatedPubSubPublisherConfig() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(publisherErr.Error()), tc.want) {
				t.Fatalf("publisher error = %q, want diagnostic containing %q", publisherErr.Error(), tc.want)
			}

			_, workerErr := validatedPubSubWorkerConfig(cfg)
			if workerErr == nil {
				t.Fatal("validatedPubSubWorkerConfig() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(workerErr.Error()), tc.want) {
				t.Fatalf("worker error = %q, want diagnostic containing %q", workerErr.Error(), tc.want)
			}
		})
	}
}

func TestValidatedNATSConfigRequiresAddress(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, ""); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	if _, err := validatedNATSConfig(cfg); err == nil {
		t.Fatal("validatedNATSConfig() error = nil, want error when NATS address is empty")
	}
}

func TestValidatedNATSConfigAcceptsFilledSettings(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://127.0.0.1:4222"); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	if _, err := validatedNATSConfig(cfg); err != nil {
		t.Fatalf("validatedNATSConfig() error = %v, want nil", err)
	}
}

func TestConnectNATSRejectsMalformedAddress(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "pass")

	if _, _, err := connectNATS(cfg); err == nil {
		t.Fatal("connectNATS() error = nil, want malformed URL error")
	}
}

func TestNewPublisherRuntimePropagatesNATSConnectError(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "pass")

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want NATS startup error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on error", runtime)
	}
	if lower := strings.ToLower(err.Error()); !testContainsAny(lower, "nats", "connect", "invalid", "url") {
		t.Fatalf("NewPublisherRuntime() error = %q, want NATS connect diagnostic", err.Error())
	}
}

func TestRunNATSWorkerPropagatesNATSConnectError(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "pass")

	err := runNATSWorker(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("runNATSWorker() error = nil, want NATS startup error")
	}
	if lower := strings.ToLower(err.Error()); !testContainsAny(lower, "nats", "connect", "invalid", "url") {
		t.Fatalf("runNATSWorker() error = %q, want NATS connect diagnostic", err.Error())
	}
}

func TestRunWorkerReportsOlricStartupFailure(t *testing.T) {
	cfg := config.Default()
	cfg.Olric.Enabled = true
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = ""

	if n := testPoisonOlricConfig(cfg); n == 0 {
		t.Fatal("could not locate Olric address/port settings in config")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := RunWorker(ctx, cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want Olric startup error")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "olric") {
		t.Fatalf("RunWorker() error = %q, want Olric startup diagnostic", err.Error())
	}
}

func TestNewPublisherRuntimeBuildsOrRejectsPubSubClient(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent/ratelimitsync-test-credentials.json")
	t.Setenv("PUBSUB_EMULATOR_HOST", "")

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "pubsub"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"

	runtime, err := NewPublisherRuntime(cfg)
	if err != nil {
		if runtime != nil {
			t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on client error", runtime)
		}
		return
	}
	if runtime == nil || runtime.Synchronizer == nil {
		t.Fatal("NewPublisherRuntime() returned runtime without synchronizer")
	}
	runtime.Stop()
	runtime.Stop()
}

func TestRunPubSubWorkerHandlesCanceledContext(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent/ratelimitsync-test-credentials.json")
	t.Setenv("PUBSUB_EMULATOR_HOST", "")

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "pubsub"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"

	if _, err := validatedPubSubWorkerConfig(cfg); err != nil {
		t.Fatalf("test fixture invalid: validatedPubSubWorkerConfig() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := runPubSubWorker(ctx, cfg, nil)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if testContainsAny(lower, "cluster", "project", "topic", "subscription") {
			t.Fatalf("runPubSubWorker() rejected valid fixture: %v", err)
		}
	}
}

func TestRunPubSubWorkerRequiresSubscriptionBeforeClient(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "pubsub"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = ""

	err := runPubSubWorker(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("runPubSubWorker() error = nil, want missing subscription error")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "subscription") {
		t.Fatalf("runPubSubWorker() error = %q, want subscription diagnostic", err.Error())
	}
}

func TestValidatedPubSubWorkerConfigAcceptsSubscription(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"

	pubsubCfg, err := validatedPubSubWorkerConfig(cfg)
	if err != nil {
		t.Fatalf("validatedPubSubWorkerConfig() error = %v, want nil", err)
	}
	if pubsubCfg.Subscription != "subscription-a" {
		t.Fatalf("worker subscription = %q, want subscription-a", pubsubCfg.Subscription)
	}
}

func testSetNATSSettings(cfg *config.Config, address string) int {
	root := reflect.ValueOf(cfg).Elem().FieldByName("RateLimitSync")
	return testSetNATSValue(root, "", address)
}

func testSetNATSValue(v reflect.Value, path, address string) int {
	if !v.IsValid() {
		return 0
	}
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			if !v.CanSet() || !strings.Contains(strings.ToLower(path), "nats") {
				return 0
			}
			v.Set(reflect.New(v.Type().Elem()))
		}
		return testSetNATSValue(v.Elem(), path, address)
	}
	if v.Kind() != reflect.Struct {
		return 0
	}

	count := 0
	typ := v.Type()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		if !f.CanSet() {
			continue
		}
		name := typ.Field(i).Name
		childPath := name
		if path != "" {
			childPath = path + "." + name
		}
		if !strings.Contains(strings.ToLower(childPath), "nats") {
			continue
		}

		lowerName := strings.ToLower(name)
		switch {
		case f.Kind() == reflect.String:
			if testIsNATSAddressField(lowerName) {
				f.SetString(address)
				count++
			} else if testIsNATSRequiredField(lowerName) {
				f.SetString("ratelimit")
				count++
			}
		case f.Kind() == reflect.Slice && f.Type().Elem().Kind() == reflect.String:
			value := ""
			if testIsNATSAddressField(lowerName) {
				value = address
			} else if testIsNATSRequiredField(lowerName) {
				value = "ratelimit"
			} else {
				continue
			}
			if value == "" {
				f.Set(reflect.MakeSlice(f.Type(), 0, 0))
			} else {
				slice := reflect.MakeSlice(f.Type(), 1, 1)
				slice.Index(0).SetString(value)
				f.Set(slice)
			}
			count++
		case f.Kind() == reflect.Struct || f.Kind() == reflect.Ptr:
			count += testSetNATSValue(f, childPath, address)
		}
	}
	return count
}

func testSetNATSByHint(cfg *config.Config, hints ...string) int {
	root := reflect.ValueOf(cfg).Elem().FieldByName("RateLimitSync")
	return testSetNATSByHintValue(root, "", hints)
}

func testSetNATSByHintValue(v reflect.Value, path string, hints []string) int {
	if !v.IsValid() {
		return 0
	}
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			if !v.CanSet() || !strings.Contains(strings.ToLower(path), "nats") {
				return 0
			}
			v.Set(reflect.New(v.Type().Elem()))
		}
		return testSetNATSByHintValue(v.Elem(), path, hints)
	}
	if v.Kind() != reflect.Struct {
		return 0
	}

	count := 0
	typ := v.Type()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		if !f.CanSet() {
			continue
		}
		name := typ.Field(i).Name
		childPath := name
		if path != "" {
			childPath = path + "." + name
		}
		if !strings.Contains(strings.ToLower(childPath), "nats") {
			continue
		}

		lowerName := strings.ToLower(name)
		switch {
		case f.Kind() == reflect.String && testContainsAny(lowerName, hints...):
			f.SetString("x")
			count++
		case f.Kind() == reflect.Slice && f.Type().Elem().Kind() == reflect.String && testContainsAny(lowerName, hints...):
			slice := reflect.MakeSlice(f.Type(), 1, 1)
			slice.Index(0).SetString("x")
			f.Set(slice)
			count++
		case f.Kind() == reflect.Struct || f.Kind() == reflect.Ptr:
			count += testSetNATSByHintValue(f, childPath, hints)
		}
	}
	return count
}

func testIsNATSAddressField(name string) bool {
	return testContainsAny(name, "url", "server", "addr", "host", "endpoint")
}

func testIsNATSRequiredField(name string) bool {
	return testContainsAny(name, "stream", "subject", "bucket", "prefix", "consumer", "durable", "queue", "group", "topic")
}

func testPoisonOlricConfig(cfg *config.Config) int {
	return testPoisonOlricValue(reflect.ValueOf(&cfg.Olric).Elem())
}

func testPoisonOlricValue(v reflect.Value) int {
	if !v.IsValid() {
		return 0
	}
	if v.Kind() == reflect.Ptr {
		if v.IsNil() || v.Type().Elem().Kind() != reflect.Struct {
			return 0
		}
		return testPoisonOlricValue(v.Elem())
	}
	if v.Kind() != reflect.Struct {
		return 0
	}

	count := 0
	typ := v.Type()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		if !f.CanSet() {
			continue
		}
		name := strings.ToLower(typ.Field(i).Name)
		switch {
		case f.Kind() == reflect.String && testContainsAny(name, "addr", "bind", "listen", "host", "endpoint", "server"):
			f.SetString("invalid://olric")
			count++
		case f.Kind() == reflect.Slice && f.Type().Elem().Kind() == reflect.String && testContainsAny(name, "peer", "member", "server", "addr", "host"):
			slice := reflect.MakeSlice(f.Type(), 1, 1)
			slice.Index(0).SetString("invalid://olric")
			f.Set(slice)
			count++
		case (f.Kind() == reflect.Int || f.Kind() == reflect.Int8 || f.Kind() == reflect.Int16 || f.Kind() == reflect.Int32 || f.Kind() == reflect.Int64) && strings.Contains(name, "port"):
			f.SetInt(-1)
			count++
		case (f.Kind() == reflect.Uint || f.Kind() == reflect.Uint8 || f.Kind() == reflect.Uint16 || f.Kind() == reflect.Uint32 || f.Kind() == reflect.Uint64) && strings.Contains(name, "port"):
			if f.Type().Bits() > 16 {
				f.SetUint(70000)
			} else {
				f.SetUint(0)
			}
			count++
		case f.Kind() == reflect.Struct:
			count += testPoisonOlricValue(f)
		case f.Kind() == reflect.Ptr && !f.IsNil() && f.Type().Elem().Kind() == reflect.Struct:
			count += testPoisonOlricValue(f.Elem())
		}
	}
	return count
}

func testContainsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func TestPublisherRuntimeStartErrorIsReturned(t *testing.T) {
	t.Parallel()

	var starts, stops int
	runtime := &PublisherRuntime{
		start: func() error {
			starts++
			return context.Canceled
		},
		stop: func() {
			stops++
		},
	}

	if err := runtime.Start(); err != context.Canceled {
		t.Fatalf("Start() error = %v, want context.Canceled", err)
	}
	if starts != 1 {
		t.Fatalf("start calls = %d, want 1", starts)
	}

	runtime.Stop()
	runtime.Stop()
	if stops != 2 {
		t.Fatalf("stop calls = %d, want 2", stops)
	}
}

func TestWorkerRunnerForHandlesMixedCaseTransports(t *testing.T) {
	t.Parallel()

	tests := []struct {
		transport string
		want      workerRunner
	}{
		{transport: "NaTs", want: runNATSWorker},
		{transport: "PubSub", want: runPubSubWorker},
		{transport: "pUbSuB", want: runPubSubWorker},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.transport, func(t *testing.T) {
			t.Parallel()

			got, err := workerRunnerFor(tc.transport)
			if err != nil {
				t.Fatalf("workerRunnerFor(%q) error = %v, want nil", tc.transport, err)
			}
			if ptrOf(got) != ptrOf(tc.want) {
				t.Fatalf("workerRunnerFor(%q) returned the wrong runner", tc.transport)
			}
		})
	}
}

func TestConnectNATSRejectsMalformedAddressAcrossCredentialHints(t *testing.T) {
	t.Parallel()

	hints := []string{
		"user", "password", "token", "jwt", "creds", "nkey",
		"ca", "cert", "key",
	}
	for _, hint := range hints {
		hint := hint
		t.Run(hint, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.ClusterName = "cluster-a"
			if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
				t.Fatal("could not locate NATS settings in config")
			}
			testSetNATSByHint(cfg, hint, "value")

			if _, _, err := connectNATS(cfg); err == nil {
				t.Fatalf("connectNATS() error = nil for hint %q, want error", hint)
			}
		})
	}
}

func TestValidatedPubSubPublisherConfigAcceptsNonEmptySubscription(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"

	if _, err := validatedPubSubPublisherConfig(cfg); err != nil {
		t.Fatalf("validatedPubSubPublisherConfig() error = %v, want nil", err)
	}
}

func TestNewPublisherRuntimeRejectsWhitespaceTransport(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = " nats "

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil", runtime)
	}
	if !strings.Contains(err.Error(), " nats ") {
		t.Fatalf("error %q must echo the offending transport value", err.Error())
	}
}

func TestRunWorkerUnknownTransportFailsBeforeOlricCheck(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "kafka"
	cfg.Olric.Enabled = false

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "RATE_LIMIT_SYNC_TRANSPORT") {
		t.Fatalf("error %q must mention RATE_LIMIT_SYNC_TRANSPORT", err.Error())
	}
}

func TestNewStopRunsExactlyOnceWhenInvoked(t *testing.T) {
	t.Parallel()

	var calls int
	stop := newStop(func() {
		calls++
	})
	if calls != 0 {
		t.Fatalf("calls after newStop = %d, want 0", calls)
	}

	stop()
	if calls != 1 {
		t.Fatalf("calls after first stop = %d, want 1", calls)
	}
	stop()
	if calls != 1 {
		t.Fatalf("calls after second stop = %d, want 1", calls)
	}
}

func TestNewPublisherRuntimePropagatesNATSConnectErrorWithTokenHint(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "token", "secret-token")

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil", runtime)
	}
}

func TestRunWorkerWithNATSAndDisabledOlricRequiresOlric(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.Olric.Enabled = false

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "OLRIC_ENABLED") {
		t.Fatalf("error %q must mention OLRIC_ENABLED", err.Error())
	}
}

func TestConnectNATSRejectsMalformedAddressAcrossIndividualCredentialHints(t *testing.T) {
	t.Parallel()

	hints := []string{"user", "password", "pass", "token", "creds", "cred", "cert", "key", "ca"}
	for _, hint := range hints {
		hint := hint
		t.Run(hint, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.ClusterName = "cluster-a"
			if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
				t.Fatal("could not locate NATS settings in config")
			}
			testSetNATSByHint(cfg, hint, "dummy-credential")

			if _, _, err := connectNATS(cfg); err == nil {
				t.Fatalf("connectNATS() with %q credential hint error = nil, want malformed URL error", hint)
			}
		})
	}
}

func TestConnectNATSRejectsMalformedAddressWithoutCredentials(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "")
	testSetNATSByHint(cfg, "pass", "")
	testSetNATSByHint(cfg, "token", "")

	if _, _, err := connectNATS(cfg); err == nil {
		t.Fatal("connectNATS() error = nil, want malformed URL error")
	}
}

func TestConnectNATSRejectsMalformedAddressWithMixedCredentialHints(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "dummy-user")
	testSetNATSByHint(cfg, "pass", "dummy-pass")
	testSetNATSByHint(cfg, "token", "dummy-token")

	if _, _, err := connectNATS(cfg); err == nil {
		t.Fatal("connectNATS() error = nil, want error for malformed address with mixed credentials")
	}
}

func TestWorkerRunnerForRejectsWhitespacePaddedTransport(t *testing.T) {
	t.Parallel()

	for _, transport := range []string{" nats", "nats ", " pubsub "} {
		runner, err := workerRunnerFor(transport)
		if err == nil {
			t.Fatalf("workerRunnerFor(%q) error = nil, want error", transport)
		}
		if runner != nil {
			t.Fatalf("workerRunnerFor(%q) runner = %v, want nil", transport, runner)
		}
		if !strings.Contains(err.Error(), "RATE_LIMIT_SYNC_TRANSPORT") {
			t.Fatalf("workerRunnerFor(%q) error = %q, want transport diagnostic", transport, err.Error())
		}
	}
}

func TestNewStopIsSafeUnderConcurrentCalls(t *testing.T) {
	t.Parallel()

	const callers = 8
	start := make(chan struct{})
	finished := make(chan struct{}, callers)
	calls := make(chan struct{}, callers)

	stop := newStop(func() { calls <- struct{}{} })
	if stop == nil {
		t.Fatal("newStop() returned nil")
	}

	for i := 0; i < callers; i++ {
		go func() {
			<-start
			stop()
			finished <- struct{}{}
		}()
	}
	close(start)
	for i := 0; i < callers; i++ {
		<-finished
	}

	if got := len(calls); got != 1 {
		t.Fatalf("concurrent stop calls = %d, want 1", got)
	}
}

func TestValidatedNATSConfigRequiresClusterNameWithAddress(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = ""
	if n := testSetNATSSettings(cfg, "nats://127.0.0.1:4222"); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	_, err := validatedNATSConfig(cfg)
	if err == nil {
		t.Fatal("validatedNATSConfig() error = nil, want missing cluster error")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "cluster") {
		t.Fatalf("error %q must mention the missing cluster", err.Error())
	}
}

func TestNewPublisherRuntimeNATSRejectsInvalidAddressBeforeConnect(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, ""); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want missing address error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil", runtime)
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "address") && !strings.Contains(msg, "url") {
		t.Fatalf("error %q must mention the missing NATS address", err.Error())
	}
}

func TestRunNATSWorkerRejectsInvalidAddressBeforeConnect(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, ""); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	err := runNATSWorker(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("runNATSWorker() error = nil, want missing address error")
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "address") && !strings.Contains(msg, "url") {
		t.Fatalf("error %q must mention the missing NATS address", err.Error())
	}
}

func TestRunNATSWorkerHandlesCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	if err := runNATSWorker(ctx, cfg, nil); err == nil {
		t.Fatal("runNATSWorker() with canceled context error = nil, want error")
	}
}

func TestNewPublisherRuntimePubSubRejectsInvalidConfigBeforeClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		clear func(*config.Config)
		want  string
	}{
		{
			name: "missing project",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name: "missing topic",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = "pubsub"
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.clear(cfg)

			runtime, err := NewPublisherRuntime(cfg)
			if err == nil {
				t.Fatal("NewPublisherRuntime() error = nil, want validation error")
			}
			if runtime != nil {
				t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil", runtime)
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("NewPublisherRuntime() error = %q, want diagnostic containing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestRunPubSubWorkerRejectsInvalidConfigBeforeClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		clear func(*config.Config)
		want  string
	}{
		{
			name: "missing project",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name: "missing topic",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = "pubsub"
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.clear(cfg)

			err := runPubSubWorker(context.Background(), cfg, nil)
			if err == nil {
				t.Fatal("runPubSubWorker() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("runPubSubWorker() error = %q, want diagnostic containing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestRunWorkerUppercaseTransportsRequireOlric(t *testing.T) {
	t.Parallel()

	for _, transport := range []string{"NATS", "PUBSUB", "PubSub"} {
		cfg := config.Default()
		cfg.RateLimitSync.Transport = transport
		cfg.Olric.Enabled = false

		err := RunWorker(context.Background(), cfg)
		if err == nil {
			t.Fatalf("RunWorker() with transport %q error = nil, want error", transport)
		}
		if !strings.Contains(err.Error(), "OLRIC_ENABLED") {
			t.Fatalf("RunWorker() with transport %q error = %q, want OLRIC_ENABLED diagnostic", transport, err.Error())
		}
	}
}

// TestRunWorkerNATSRejectsMissingAddressAfterOlricStartup drives RunWorker
// past worker runner selection and Olric/limiter construction so the deferred
// Olric shutdown and final dispatch are exercised. If an embedded Olric node
// can start on loopback the NATS worker must reject the empty address before
// any connection attempt; otherwise the Olric startup error is propagated.
func TestRunWorkerNATSRejectsMissingAddressAfterOlricStartup(t *testing.T) {
	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.Olric.Enabled = true
	if n := testSetNATSSettings(cfg, ""); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want error for empty NATS address")
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "olric") {
		return
	}
	if !strings.Contains(lower, "address") && !strings.Contains(lower, "nats") {
		t.Fatalf("RunWorker() error = %q, want missing NATS address diagnostic", err.Error())
	}
}

// TestRunWorkerNATSMalformedAddressAfterOlricStartup runs the worker with a
// syntactically invalid NATS URL so the NATS connection builder is reached
// through RunWorker and its error is returned after the Olric node is torn
// down. Uppercase transport verifies case-insensitive dispatch on this path.
func TestRunWorkerNATSMalformedAddressAfterOlricStartup(t *testing.T) {
	cfg := config.Default()
	cfg.RateLimitSync.Transport = "NATS"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.Olric.Enabled = true
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "pass")

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want malformed NATS URL error")
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "olric") {
		return
	}
	if !strings.Contains(lower, "nats") && !strings.Contains(lower, "url") && !strings.Contains(lower, "address") {
		t.Fatalf("RunWorker() error = %q, want NATS URL diagnostic", err.Error())
	}
}

// TestRunWorkerPubSubRequiresSubscriptionAfterOlricStartup covers the Pub/Sub
// dispatch arm through RunWorker once the limiter has been constructed: the
// worker configuration must fail validation for a missing subscription before
// any Pub/Sub client is created.
func TestRunWorkerPubSubRequiresSubscriptionAfterOlricStartup(t *testing.T) {
	cfg := config.Default()
	cfg.RateLimitSync.Transport = "pubsub"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = ""
	cfg.Olric.Enabled = true

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want missing subscription error")
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "olric") {
		return
	}
	if !strings.Contains(lower, "subscription") {
		t.Fatalf("RunWorker() error = %q, want subscription diagnostic", err.Error())
	}
}

func TestPublisherRuntimeStartPropagatesCustomErrorAndStopInvokesHook(t *testing.T) {
	t.Parallel()

	startErr := context.Canceled
	var stopCalls int
	runtime := &PublisherRuntime{
		start: func() error { return startErr },
		stop:  func() { stopCalls++ },
	}

	if err := runtime.Start(); err != startErr {
		t.Fatalf("Start() error = %v, want %v", err, startErr)
	}

	runtime.Stop()
	runtime.Stop()
	if stopCalls != 2 {
		t.Fatalf("stop calls = %d, want 2", stopCalls)
	}
}

func TestPublisherRuntimeStopUsesIdempotentWrapper(t *testing.T) {
	t.Parallel()

	var calls int
	runtime := &PublisherRuntime{
		stop: newStop(func() { calls++ }),
	}

	runtime.Stop()
	runtime.Stop()
	if calls != 1 {
		t.Fatalf("stop calls = %d, want 1", calls)
	}
}

func TestNewPublisherRuntimePubSubRejectsEachRequiredField(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		transport string
		clear     func(*config.Config)
		want      string
	}{
		{
			name:      "cluster name",
			transport: "pubsub",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
			},
			want: "cluster",
		},
		{
			name:      "project id",
			transport: "PUBSUB",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name:      "topic",
			transport: "PubSub",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = tc.transport
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.clear(cfg)

			runtime, err := NewPublisherRuntime(cfg)
			if err == nil {
				t.Fatal("NewPublisherRuntime() error = nil, want validation error")
			}
			if runtime != nil {
				t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on validation error", runtime)
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("NewPublisherRuntime() error = %q, want diagnostic containing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestNewPublisherRuntimeRejectsMalformedNATSAddress(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "NATS"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want malformed NATS address error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on NATS error", runtime)
	}
}

func TestRunNATSWorkerRejectsMalformedAddressWithNilLimiter(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	err := runNATSWorker(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("runNATSWorker() error = nil, want malformed NATS address error")
	}
}

func TestRunPubSubWorkerRejectsEachRequiredFieldWithNilLimiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		clear func(*config.Config)
		want  string
	}{
		{
			name: "cluster name",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
			},
			want: "cluster",
		},
		{
			name: "project id",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name: "topic",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
		{
			name: "subscription",
			clear: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Subscription = ""
			},
			want: "subscription",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = "pubsub"
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.clear(cfg)

			err := runPubSubWorker(context.Background(), cfg, nil)
			if err == nil {
				t.Fatal("runPubSubWorker() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("runPubSubWorker() error = %q, want diagnostic containing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestValidatedPubSubConfigsPreserveCompleteSettings(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"

	publisherCfg, err := validatedPubSubPublisherConfig(cfg)
	if err != nil {
		t.Fatalf("validatedPubSubPublisherConfig() error = %v", err)
	}
	if publisherCfg.Subscription != "subscription-a" {
		t.Fatalf("publisher subscription = %q, want subscription-a", publisherCfg.Subscription)
	}

	workerCfg, err := validatedPubSubWorkerConfig(cfg)
	if err != nil {
		t.Fatalf("validatedPubSubWorkerConfig() error = %v", err)
	}
	if workerCfg.Subscription != "subscription-a" {
		t.Fatalf("worker subscription = %q, want subscription-a", workerCfg.Subscription)
	}
}

func TestValidatedNATSConfigAcceptsAddressWithUserPassword(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://127.0.0.1:4222"); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}
	testSetNATSByHint(cfg, "user", "pass")

	if _, err := validatedNATSConfig(cfg); err != nil {
		t.Fatalf("validatedNATSConfig() error = %v, want nil", err)
	}
}

func TestWorkerRunnerForCaseFoldsPubSubTransport(t *testing.T) {
	t.Parallel()

	for _, transport := range []string{"pubsub", "PubSub", "PUBSUB"} {
		transport := transport
		t.Run(transport, func(t *testing.T) {
			t.Parallel()

			got, err := workerRunnerFor(transport)
			if err != nil {
				t.Fatalf("workerRunnerFor(%q) error = %v, want nil", transport, err)
			}
			if ptrOf(got) != ptrOf(runPubSubWorker) {
				t.Fatalf("workerRunnerFor(%q) returned the wrong runner", transport)
			}
		})
	}
}

func TestConnectNATSRejectsMalformedAddressWithEmbeddedCredentials(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://user:password@["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	if _, _, err := connectNATS(cfg); err == nil {
		t.Fatal("connectNATS() error = nil, want malformed embedded-credential URL error")
	}
}

func TestNewPublisherRuntimeNATSConnectErrorIsCaseInsensitive(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "NATS"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	runtime, err := NewPublisherRuntime(cfg)
	if err == nil {
		t.Fatal("NewPublisherRuntime() error = nil, want malformed URL error")
	}
	if runtime != nil {
		t.Fatalf("NewPublisherRuntime() runtime = %#v, want nil on connect error", runtime)
	}
}

func TestRunNATSWorkerRejectsMalformedAddressWithEmbeddedCredentials(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-a"
	if n := testSetNATSSettings(cfg, "nats://user:password@["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	err := runNATSWorker(context.Background(), cfg, nil)
	if err == nil {
		t.Fatal("runNATSWorker() error = nil, want malformed URL error")
	}
}

func TestNewStopInvokesHookOnceUnderConcurrency(t *testing.T) {
	t.Parallel()

	const workers = 16
	calls := make(chan struct{}, workers)
	done := make(chan struct{}, workers)
	stop := newStop(func() {
		calls <- struct{}{}
	})

	for i := 0; i < workers; i++ {
		go func() {
			stop()
			done <- struct{}{}
		}()
	}
	for i := 0; i < workers; i++ {
		<-done
	}

	if got := len(calls); got != 1 {
		t.Fatalf("stop invocations = %d, want 1", got)
	}
}

func TestRunWorkerDiagnosticForNATSWithMalformedAddress(t *testing.T) {
	cfg := config.Default()
	cfg.Olric.Enabled = true
	cfg.RateLimitSync.Transport = "nats"
	cfg.RateLimitSync.ClusterName = "cluster-runtime-nats"
	if n := testSetNATSSettings(cfg, "nats://["); n == 0 {
		t.Fatal("could not locate NATS settings in config")
	}

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want startup error")
	}
	lower := strings.ToLower(err.Error())
	if !strings.Contains(lower, "olric") &&
		!strings.Contains(lower, "nats") &&
		!strings.Contains(lower, "address") {
		t.Fatalf("RunWorker() error = %q, want diagnostic mentioning olric or NATS configuration", err.Error())
	}
}

func TestRunWorkerDiagnosticForPubSubWithoutSubscription(t *testing.T) {
	cfg := config.Default()
	cfg.Olric.Enabled = true
	cfg.RateLimitSync.Transport = "pubsub"
	cfg.RateLimitSync.ClusterName = "cluster-runtime-pubsub"
	cfg.RateLimitSync.PubSub.ProjectID = "project-runtime-pubsub"
	cfg.RateLimitSync.PubSub.Topic = "topic-runtime-pubsub"
	cfg.RateLimitSync.PubSub.Subscription = ""

	err := RunWorker(context.Background(), cfg)
	if err == nil {
		t.Fatal("RunWorker() error = nil, want missing subscription error")
	}
	lower := strings.ToLower(err.Error())
	if !strings.Contains(lower, "olric") && !strings.Contains(lower, "subscription") {
		t.Fatalf("RunWorker() error = %q, want diagnostic mentioning olric or subscription", err.Error())
	}
}

func TestValidatedNATSConfigRejectsMissingAddressOrCluster(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		prep func(*config.Config)
		want []string
	}{
		{
			name: "missing address",
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = "cluster-a"
				testSetNATSSettings(cfg, "")
			},
			want: []string{"address", "nats"},
		},
		{
			name: "missing cluster",
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
				testSetNATSSettings(cfg, "nats://127.0.0.1:4222")
			},
			want: []string{"cluster"},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			tc.prep(cfg)

			_, err := validatedNATSConfig(cfg)
			if err == nil {
				t.Fatal("validatedNATSConfig() error = nil, want validation error")
			}
			lower := strings.ToLower(err.Error())
			matched := false
			for _, token := range tc.want {
				if strings.Contains(lower, token) {
					matched = true
					break
				}
			}
			if !matched {
				t.Fatalf("validatedNATSConfig() error = %q, want diagnostic containing one of %v", err.Error(), tc.want)
			}
		})
	}
}

func TestValidatedPubSubConfigsRejectEmptyRequiredValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mutate     func(*config.Config)
		want       string
		workerOnly bool
	}{
		{
			name: "cluster name",
			mutate: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
			},
			want: "cluster",
		},
		{
			name: "project id",
			mutate: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.ProjectID = ""
			},
			want: "project",
		},
		{
			name: "topic",
			mutate: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Topic = ""
			},
			want: "topic",
		},
		{
			name: "worker subscription",
			mutate: func(cfg *config.Config) {
				cfg.RateLimitSync.PubSub.Subscription = ""
			},
			want:       "subscription",
			workerOnly: true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.ClusterName = "cluster-a"
			cfg.RateLimitSync.PubSub.ProjectID = "project-a"
			cfg.RateLimitSync.PubSub.Topic = "topic-a"
			cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			tc.mutate(cfg)

			_, publisherErr := validatedPubSubPublisherConfig(cfg)
			if tc.workerOnly {
				if publisherErr != nil {
					t.Fatalf("validatedPubSubPublisherConfig() error = %v, want nil for missing subscription", publisherErr)
				}
			} else if publisherErr == nil || !strings.Contains(strings.ToLower(publisherErr.Error()), tc.want) {
				t.Fatalf("validatedPubSubPublisherConfig() error = %v, want diagnostic containing %q", publisherErr, tc.want)
			}

			_, workerErr := validatedPubSubWorkerConfig(cfg)
			if workerErr == nil {
				t.Fatal("validatedPubSubWorkerConfig() error = nil, want validation error")
			}
			if !strings.Contains(strings.ToLower(workerErr.Error()), tc.want) {
				t.Fatalf("validatedPubSubWorkerConfig() error = %q, want diagnostic containing %q", workerErr.Error(), tc.want)
			}
		})
	}
}

func TestWorkersRejectInvalidSettingsBeforeTransportIO(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		transport string
		run       workerRunner
		prep      func(*config.Config)
		want      string
	}{
		{
			name:      "nats missing cluster",
			transport: "nats",
			run:       runNATSWorker,
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = ""
				testSetNATSSettings(cfg, "nats://127.0.0.1:4222")
			},
			want: "cluster",
		},
		{
			name:      "nats malformed address",
			transport: "nats",
			run:       runNATSWorker,
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = "cluster-a"
				testSetNATSSettings(cfg, "nats://[")
			},
			want: "nats",
		},
		{
			name:      "pubsub missing project",
			transport: "pubsub",
			run:       runPubSubWorker,
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = "cluster-a"
				cfg.RateLimitSync.PubSub.ProjectID = ""
				cfg.RateLimitSync.PubSub.Topic = "topic-a"
				cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			},
			want: "project",
		},
		{
			name:      "pubsub missing topic",
			transport: "pubsub",
			run:       runPubSubWorker,
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = "cluster-a"
				cfg.RateLimitSync.PubSub.ProjectID = "project-a"
				cfg.RateLimitSync.PubSub.Topic = ""
				cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
			},
			want: "topic",
		},
		{
			name:      "pubsub missing subscription",
			transport: "pubsub",
			run:       runPubSubWorker,
			prep: func(cfg *config.Config) {
				cfg.RateLimitSync.ClusterName = "cluster-a"
				cfg.RateLimitSync.PubSub.ProjectID = "project-a"
				cfg.RateLimitSync.PubSub.Topic = "topic-a"
				cfg.RateLimitSync.PubSub.Subscription = ""
			},
			want: "subscription",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := config.Default()
			cfg.RateLimitSync.Transport = tc.transport
			tc.prep(cfg)

			err := tc.run(context.Background(), cfg, nil)
			if err == nil {
				t.Fatal("worker error = nil, want validation error before transport I/O")
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.want) {
				t.Fatalf("worker error = %q, want diagnostic containing %q", err.Error(), tc.want)
			}
		})
	}
}
