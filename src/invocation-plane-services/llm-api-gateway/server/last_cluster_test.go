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

package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/internal/olrictest"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
)

// hintingStargate answers chat completions with x-stargate-cluster-id:
// cluster-b and reports the x-stargate-last-cluster-id of the latest request.
func hintingStargate(t *testing.T) (url string, lastHint func() string) {
	t.Helper()
	var (
		mu   sync.Mutex
		hint string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		hint = r.Header.Get("X-Stargate-Last-Cluster-Id")
		mu.Unlock()
		w.Header().Set("X-Stargate-Cluster-Id", "cluster-b")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"company-name/model-name","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(server.Close)
	return server.URL, func() string {
		mu.Lock()
		defer mu.Unlock()
		return hint
	}
}

func TestLastClusterStoreWiring(t *testing.T) {
	for _, tc := range []struct {
		name  string
		olric bool
	}{
		{name: "local store"},
		{name: "olric without rate limiter", olric: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.olric && testing.Short() {
				t.Skip("skipping embedded Olric test in -short mode")
			}
			t.Setenv("POD_NAMESPACE", "")
			url, lastHint := hintingStargate(t)
			cfg := testConfig(url)
			if tc.olric {
				cfg.Olric = olrictest.NodeConfig(t, nil)
			}
			cfg.Stargate.LastCluster.Enabled = true
			gateway := startGatewayWithConfig(t, cfg, protocols[0])

			// The write is asynchronous, so repeat the session's request until
			// a follow-up carries the hint.
			deadline := time.Now().Add(5 * time.Second)
			for lastHint() != "cluster-b" {
				if time.Now().After(deadline) {
					t.Fatalf("hint = %q, want cluster-b", lastHint())
				}
				status, body, err := gateway.post("/v1/chat/completions",
					`{"model":"fn-alpha/company-name/model-name","prompt_cache_key":"session-1","messages":[{"role":"user","content":"hello"}]}`)
				if err != nil || status != http.StatusOK {
					t.Fatalf("status=%d err=%v body=%s", status, err, body)
				}
			}
		})
	}
}

func TestLastClusterDisabledHasNoTracker(t *testing.T) {
	tracker, err := newLastClusterTracker(context.Background(), config.Default(), nil)
	if tracker != nil || err != nil {
		t.Fatalf("newLastClusterTracker() = %v, %v; want nil, nil", tracker, err)
	}
}

func TestGatewayShutdownReleasesStateOnceInOrder(t *testing.T) {
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Stargate.LastCluster.Enabled = true
	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	stopLimiter, drain, stopOlric := g.state.stopLimiter, g.state.drain, g.state.stopOlric
	g.state.stopLimiter = func() { order = append(order, "limiter"); stopLimiter() }
	g.state.drain = func(ctx context.Context) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("drain context has no deadline")
		}
		order = append(order, "drain")
		drain(ctx)
	}
	g.state.stopOlric = func(ctx context.Context) { order = append(order, "olric"); stopOlric(ctx) }

	for range 2 {
		if err := g.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() error = %v", err)
		}
	}
	if got := strings.Join(order, ","); got != "limiter,drain,olric" {
		t.Fatalf("shutdown steps = %s, want limiter,drain,olric once", got)
	}
}

func TestStateShutdownDefaultTimeoutWhenUnset(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		var (
			order    []string
			deadline time.Time
			hasDL    bool
		)
		s := stateShutdown{
			stopLimiter: func() { order = append(order, "limiter") },
			drain: func(ctx context.Context) {
				deadline, hasDL = ctx.Deadline()
				if !hasDL {
					t.Error("drain context has no deadline")
				}
				order = append(order, "drain")
			},
			stopOlric: func(context.Context) { order = append(order, "olric") },
			timeout:   timeout,
		}

		s.run()

		if got := strings.Join(order, ","); got != "limiter,drain,olric" {
			t.Fatalf("timeout %v: shutdown steps = %q, want limiter,drain,olric", timeout, got)
		}
		if !hasDL || !deadline.After(time.Now()) {
			t.Fatalf("timeout %v: drain deadline = %v (present=%v), want future deadline", timeout, deadline, hasDL)
		}
	}
}

func TestStartSetsAddrAndReturnsListenError(t *testing.T) {
	cfg := testConfig("http://127.0.0.1:1")
	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}
	g, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Shutdown(context.Background()) }()

	const addr = "127.0.0.1:-1"
	if err := Start(g.Echo, addr); err == nil {
		t.Fatal("Start() error = nil, want listen error")
	}
	if got := g.Server.Addr; got != addr {
		t.Fatalf("Server.Addr = %q, want %q", got, addr)
	}
}

func TestNewRateLimiterWithoutOlricUsesConfiguredFailMode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failOpen bool
	}{
		{name: "fail open", failOpen: true},
		{name: "fail closed", failOpen: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.RateLimiter.Enabled = true
			cfg.RateLimiter.FailOpen = tc.failOpen

			limiter, stop, err := newRateLimiter(cfg, nil)
			if err != nil {
				t.Fatalf("newRateLimiter() error = %v", err)
			}
			if limiter == nil {
				t.Fatal("newRateLimiter() limiter = nil")
			}
			if stop == nil {
				t.Fatal("newRateLimiter() stop = nil")
			}
			result, err := limiter.CheckLimit(t.Context(), "key", ratelimit.RateLimit{Limit: 10, Period: time.Minute}, 1, true, "request-id", false)
			if err != nil || result == nil || result.Allowed() != tc.failOpen {
				t.Fatalf("limiter result = %+v, error = %v, want allowed=%v", result, err, tc.failOpen)
			}
			stop()
		})
	}
}

func TestNewRateLimiterDisabledReturnsAllowAllAndNoop(t *testing.T) {
	cfg := config.Default()
	cfg.RateLimiter.Enabled = false

	limiter, stop, err := newRateLimiter(cfg, nil)
	if err != nil {
		t.Fatalf("newRateLimiter() error = %v", err)
	}
	if limiter == nil {
		t.Fatal("newRateLimiter() limiter = nil")
	}
	if stop == nil {
		t.Fatal("newRateLimiter() stop = nil")
	}
	result, err := limiter.CheckLimit(t.Context(), "key", ratelimit.RateLimit{Limit: 10, Period: time.Minute}, 1, true, "request-id", false)
	if err != nil || result == nil || !result.Allowed() {
		t.Fatalf("disabled limiter result = %+v, error = %v, want allow", result, err)
	}
	// The noop stop function must be safe to call more than once.
	stop()
	stop()
}

func TestOlricRuntimeStopWithoutNodeIsNoop(t *testing.T) {
	rt := &olricRuntime{timeout: time.Second}
	rt.stop(context.Background())
}

func TestStartOlricDisabledReturnsRuntimeWithTimeout(t *testing.T) {
	cfg := config.Default()
	cfg.Olric.Enabled = false
	cfg.Olric.ShutdownTimeout = 3 * time.Second

	rt, err := startOlric(context.Background(), cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	if rt == nil {
		t.Fatal("startOlric() runtime = nil")
	}
	if rt.node != nil {
		t.Fatalf("startOlric() node = %v, want nil when disabled", rt.node)
	}
	if rt.timeout != 3*time.Second {
		t.Fatalf("startOlric() timeout = %v, want 3s", rt.timeout)
	}
	rt.stop(context.Background())
}

func TestTimeAfterOrForeverPositiveAndNonPositive(t *testing.T) {
	positive := timeAfterOrForever(10 * time.Millisecond)
	select {
	case <-positive:
	case <-time.After(2 * time.Second):
		t.Fatal("positive timeout channel did not fire")
	}

	for _, d := range []time.Duration{0, -time.Second} {
		ch := timeAfterOrForever(d)
		select {
		case <-ch:
			t.Fatalf("timeAfterOrForever(%v) fired for a non-positive duration", d)
		default:
		}
	}
}

func TestStartOlricZeroConfigOutcomeIsConsistent(t *testing.T) {
	ctx := context.Background()
	zero := &config.Config{}
	cfg := config.Default()
	cfg.Olric = zero.Olric
	cfg.Olric.Enabled = true
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		if rt != nil {
			t.Fatalf("startOlric() runtime = %v, want nil with error", rt)
		}
		return
	}
	if rt == nil {
		t.Fatal("startOlric() runtime = nil with nil error")
	}
	if rt.node == nil {
		t.Fatal("startOlric() node = nil with nil error")
	}
	rt.stop(ctx)
}

func TestNewWithZeroOlricConfigOutcomeIsConsistent(t *testing.T) {
	zero := &config.Config{}
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Olric = zero.Olric
	cfg.Olric.Enabled = true
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter.Enabled = false
	cfg.Stargate.LastCluster.Enabled = false

	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}

	gateway, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		if gateway != nil {
			t.Fatalf("New() gateway = %v, want nil on error", gateway)
		}
		return
	}
	if gateway == nil {
		t.Fatal("New() gateway = nil with nil error")
	}
	if err := gateway.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestNewRateLimiterWithOlricNodeConfigOutcomes(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	t.Cleanup(func() { rt.stop(context.Background()) })

	limiter, stop, err := newRateLimiter(cfg, rt.node)
	if err != nil {
		if limiter != nil || stop != nil {
			t.Fatalf("newRateLimiter() returned non-nil results with error %v", err)
		}
	} else {
		if limiter == nil {
			t.Fatal("newRateLimiter() limiter = nil with nil error")
		}
		if stop == nil {
			t.Fatal("newRateLimiter() stop = nil with nil error")
		}
		stop()
	}

	zero := &config.Config{}
	zeroCfg := config.Default()
	zeroCfg.Olric = cfg.Olric
	zeroCfg.RateLimiter = zero.RateLimiter
	zeroCfg.RateLimiter.Enabled = true
	zeroCfg.RateLimiter.FailOpen = true

	zeroLimiter, zeroStop, zeroErr := newRateLimiter(zeroCfg, rt.node)
	if zeroErr != nil {
		if zeroLimiter != nil || zeroStop != nil {
			t.Fatalf("newRateLimiter(zero) returned non-nil results with error %v", zeroErr)
		}
		return
	}
	if zeroLimiter == nil {
		t.Fatal("newRateLimiter(zero) limiter = nil with nil error")
	}
	if zeroStop == nil {
		t.Fatal("newRateLimiter(zero) stop = nil with nil error")
	}
	zeroStop()
}

func TestNewWithOlricAndZeroRateLimiterConfigOutcomeIsConsistent(t *testing.T) {
	zero := &config.Config{}
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter = zero.RateLimiter
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true
	cfg.Stargate.LastCluster.Enabled = false

	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}

	gateway, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		if gateway != nil {
			t.Fatalf("New() gateway = %v, want nil on error", gateway)
		}
		return
	}
	if gateway == nil {
		t.Fatal("New() gateway = nil with nil error")
	}
	if err := gateway.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestNewWithOlricAndZeroLastClusterConfigOutcomeIsConsistent(t *testing.T) {
	zero := &config.Config{}
	providerCfg := testConfig("http://127.0.0.1:1")
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter.Enabled = false
	cfg.Stargate = zero.Stargate
	cfg.Stargate.LastCluster.Enabled = true

	inferenceProvider, err := provider.NewStargateProvider(providerCfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}

	gateway, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		if gateway != nil {
			t.Fatalf("New() gateway = %v, want nil on error", gateway)
		}
		return
	}
	if gateway == nil {
		t.Fatal("New() gateway = nil with nil error")
	}
	if err := gateway.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestNewLastClusterTrackerZeroConfigOutcomeIsConsistent(t *testing.T) {
	cfg := &config.Config{}
	cfg.Stargate.LastCluster.Enabled = true

	tracker, err := newLastClusterTracker(context.Background(), cfg, nil)
	if err != nil {
		if tracker != nil {
			t.Fatalf("newLastClusterTracker() tracker = %v, want nil on error", tracker)
		}
		return
	}
	if tracker == nil {
		t.Fatal("newLastClusterTracker() tracker = nil with nil error")
	}
	tracker.Drain(context.Background())
}

func TestNewRateLimiterStopUsesShutdownTimeoutBudget(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 5 * time.Second
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	t.Cleanup(func() { rt.stop(context.Background()) })

	shortCfg := *cfg
	shortCfg.Olric.ShutdownTimeout = time.Nanosecond

	limiter, stop, err := newRateLimiter(&shortCfg, rt.node)
	if err != nil {
		if limiter != nil || stop != nil {
			t.Fatalf("newRateLimiter() returned non-nil results with error %v", err)
		}
		return
	}
	if limiter == nil || stop == nil {
		t.Fatal("newRateLimiter() returned nil limiter or stop with nil error")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		stop()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stop() did not return within 10s despite a 1ns shutdown budget")
	}
}

func TestNewLastClusterTrackerOlricDMapErrorWhenNodeStopped(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 5 * time.Second
	cfg.Stargate.LastCluster.Enabled = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	// Stop the node before opening the DMap so any client-side error from the
	// NewDMap call is surfaced through newLastClusterTracker.
	rt.stop(ctx)

	tracker, err := newLastClusterTracker(ctx, cfg, rt.node)
	if err != nil {
		if tracker != nil {
			t.Fatalf("newLastClusterTracker() tracker = %v, want nil on error", tracker)
		}
		if !strings.Contains(err.Error(), "create olric dmap") {
			t.Fatalf("newLastClusterTracker() error = %v, want olric dmap context", err)
		}
		return
	}
	if tracker == nil {
		t.Fatal("newLastClusterTracker() tracker = nil with nil error")
	}
}

func TestNewRateLimiterWithStoppedOlricNodeOutcome(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 2 * time.Second
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	rt.stop(ctx)

	limiter, stop, err := newRateLimiter(cfg, rt.node)
	if err != nil {
		if limiter != nil || stop != nil {
			t.Fatalf("newRateLimiter() returned non-nil results with error %v", err)
		}
		return
	}
	if limiter == nil || stop == nil {
		t.Fatal("newRateLimiter() returned nil limiter or stop with nil error")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		stop()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stop() did not return within 10s for a stopped node")
	}
}

func TestNewWithOlricRateLimiterShutdownIsBounded(t *testing.T) {
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true
	cfg.Stargate.LastCluster.Enabled = false

	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}

	gateway, err := New(cfg, inferenceProvider, nil)
	if err != nil {
		if gateway != nil {
			t.Fatalf("New() gateway = %v, want nil on error", gateway)
		}
		return
	}
	if gateway == nil {
		t.Fatal("New() gateway = nil with nil error")
	}
	if gateway.state.stopLimiter == nil || gateway.state.drain == nil || gateway.state.stopOlric == nil {
		t.Fatal("Gateway shutdown hooks must be wired")
	}

	done := make(chan error, 1)
	go func() { done <- gateway.Shutdown(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown() error = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Shutdown() did not return within 15s")
	}
}

func TestStartOlricSecondNodeCollectorConflictCleanup(t *testing.T) {
	ctx := context.Background()
	cfg1 := config.Default()
	cfg1.Olric = olrictest.NodeConfig(t, nil)
	cfg1.Olric.ShutdownTimeout = 300 * time.Millisecond

	first, err := startOlric(ctx, cfg1)
	if err != nil {
		t.Fatalf("startOlric(first) error = %v", err)
	}
	t.Cleanup(func() { first.stop(context.Background()) })
	if first.node == nil || first.collector == nil {
		t.Fatalf("startOlric(first) = %v, want node and collector", first)
	}

	cfg2 := config.Default()
	cfg2.Olric = olrictest.NodeConfig(t, nil)
	cfg2.Olric.ShutdownTimeout = 300 * time.Millisecond

	second, err := startOlric(ctx, cfg2)
	if err != nil {
		if second != nil {
			t.Fatalf("startOlric(second) = %v with error %v, want nil runtime", second, err)
		}
		return
	}
	if second == nil || second.node == nil || second.collector == nil {
		t.Fatalf("startOlric(second) = %v, want node and collector", second)
	}
	second.stop(context.Background())
}

func TestNewRateLimiterMismatchedConfigsOutcomeIsConsistent(t *testing.T) {
	ctx := context.Background()
	zero := &config.Config{}

	nodeCfg := config.Default()
	nodeCfg.Olric = olrictest.NodeConfig(t, nil)
	nodeCfg.Olric.ShutdownTimeout = 300 * time.Millisecond
	rt, err := startOlric(ctx, nodeCfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	t.Cleanup(func() { rt.stop(context.Background()) })

	cases := []struct {
		name string
		cfg  *config.Config
	}{
		{
			name: "zero olric disabled with live node",
			cfg: func() *config.Config {
				c := config.Default()
				c.Olric = zero.Olric
				c.Olric.ShutdownTimeout = 200 * time.Millisecond
				c.RateLimiter.Enabled = true
				c.RateLimiter.FailOpen = true
				return c
			}(),
		},
		{
			name: "zero olric enabled with live node",
			cfg: func() *config.Config {
				c := config.Default()
				c.Olric = zero.Olric
				c.Olric.Enabled = true
				c.Olric.ShutdownTimeout = 200 * time.Millisecond
				c.RateLimiter.Enabled = true
				c.RateLimiter.FailOpen = true
				return c
			}(),
		},
		{
			name: "default olric disabled with live node",
			cfg: func() *config.Config {
				c := config.Default()
				c.Olric.Enabled = false
				c.Olric.ShutdownTimeout = 200 * time.Millisecond
				c.RateLimiter.Enabled = true
				c.RateLimiter.FailOpen = false
				return c
			}(),
		},
		{
			name: "zero rate limiter with live node",
			cfg: func() *config.Config {
				c := config.Default()
				c.Olric = nodeCfg.Olric
				c.RateLimiter = zero.RateLimiter
				c.RateLimiter.Enabled = true
				c.RateLimiter.FailOpen = true
				return c
			}(),
		},
		{
			name: "zero telemetry with live node",
			cfg: func() *config.Config {
				c := config.Default()
				c.Telemetry = zero.Telemetry
				c.Olric = nodeCfg.Olric
				c.RateLimiter.Enabled = true
				c.RateLimiter.FailOpen = true
				return c
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limiter, stop, err := newRateLimiter(tc.cfg, rt.node)
			if err != nil {
				if limiter != nil {
					t.Fatalf("newRateLimiter() limiter = %v with error %v, want nil", limiter, err)
				}
				if stop != nil {
					t.Fatalf("newRateLimiter() stop non-nil with error %v, want nil", err)
				}
				return
			}
			if limiter == nil {
				t.Fatal("newRateLimiter() limiter = nil with nil error")
			}
			if stop == nil {
				t.Fatal("newRateLimiter() stop = nil with nil error")
			}
			stop()
		})
	}
}

func TestNewSecondGatewayConcurrentOlricOutcomeIsConsistent(t *testing.T) {
	cfg1 := testConfig("http://127.0.0.1:1")
	cfg1.Olric = olrictest.NodeConfig(t, nil)
	cfg1.Olric.ShutdownTimeout = 300 * time.Millisecond
	cfg1.RateLimiter.Enabled = false
	cfg1.Stargate.LastCluster.Enabled = false

	ip1, err := provider.NewStargateProvider(cfg1.Stargate)
	if err != nil {
		t.Fatal(err)
	}
	gw1, err := New(cfg1, ip1, nil)
	if err != nil {
		t.Fatalf("New(first) error = %v", err)
	}
	t.Cleanup(func() { _ = gw1.Shutdown(context.Background()) })

	cfg2 := testConfig("http://127.0.0.1:1")
	cfg2.Olric = olrictest.NodeConfig(t, nil)
	cfg2.Olric.ShutdownTimeout = 300 * time.Millisecond
	cfg2.RateLimiter.Enabled = true
	cfg2.RateLimiter.FailOpen = true
	cfg2.Stargate.LastCluster.Enabled = true

	ip2, err := provider.NewStargateProvider(cfg2.Stargate)
	if err != nil {
		t.Fatal(err)
	}
	gw2, err := New(cfg2, ip2, nil)
	if err != nil {
		if gw2 != nil {
			t.Fatalf("New(second) gateway = %v with error %v, want nil", gw2, err)
		}
		return
	}
	if gw2 == nil {
		t.Fatal("New(second) gateway = nil with nil error")
	}
	if err := gw2.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown() error = %v", err)
	}
}

func TestStartOlricTwoNodesConflictCleanupOutcomeIsConsistent(t *testing.T) {
	ctx := context.Background()

	cfg1 := config.Default()
	cfg1.Olric = olrictest.NodeConfig(t, nil)
	cfg1.Olric.ShutdownTimeout = time.Second
	rt1, err := startOlric(ctx, cfg1)
	if err != nil {
		t.Fatalf("first startOlric() error = %v", err)
	}
	if rt1 == nil || rt1.node == nil || rt1.collector == nil {
		t.Fatalf("first startOlric() runtime = %+v, want node and collector", rt1)
	}
	t.Cleanup(func() { rt1.stop(context.Background()) })

	cfg2 := config.Default()
	cfg2.Olric = olrictest.NodeConfig(t, nil)
	cfg2.Olric.ShutdownTimeout = time.Second
	rt2, err := startOlric(ctx, cfg2)
	if err != nil {
		if rt2 != nil {
			t.Fatalf("second startOlric() runtime = %+v, want nil with error", rt2)
		}
		return
	}
	if rt2 == nil {
		t.Fatal("second startOlric() runtime = nil with nil error")
	}
	rt2.stop(context.Background())
}

func TestNewLastClusterTrackerAfterOlricShutdownOutcomeIsConsistent(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.Stargate.LastCluster.Enabled = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	if rt == nil || rt.node == nil {
		t.Fatalf("startOlric() runtime = %+v, want non-nil node", rt)
	}
	stopped := false
	defer func() {
		if !stopped {
			rt.stop(context.Background())
		}
	}()

	rt.stop(ctx)
	stopped = true

	tracker, err := newLastClusterTracker(ctx, cfg, rt.node)
	if err != nil {
		if tracker != nil {
			t.Fatalf("newLastClusterTracker() tracker = %+v, want nil with error %v", tracker, err)
		}
		return
	}
	if tracker == nil {
		t.Fatal("newLastClusterTracker() tracker = nil with nil error")
	}
}

func TestNewRateLimiterWithDisabledOlricConfigAndLiveNodeConsistent(t *testing.T) {
	ctx := context.Background()
	cfg := config.Default()
	cfg.Olric = olrictest.NodeConfig(t, nil)
	cfg.Olric.ShutdownTimeout = 200 * time.Millisecond
	cfg.RateLimiter.Enabled = true
	cfg.RateLimiter.FailOpen = true

	rt, err := startOlric(ctx, cfg)
	if err != nil {
		t.Fatalf("startOlric() error = %v", err)
	}
	if rt == nil || rt.node == nil {
		t.Fatalf("startOlric() runtime = %+v, want non-nil node", rt)
	}
	t.Cleanup(func() { rt.stop(context.Background()) })

	// Supply a live node while telling the rate-limit config Olric is disabled.
	// The constructor must either reject the mismatch cleanly or return a usable
	// limiter together with a non-nil stop function.
	cfg.Olric.Enabled = false
	limiter, stop, err := newRateLimiter(cfg, rt.node)
	if err != nil {
		if limiter != nil || stop != nil {
			t.Fatalf("newRateLimiter() returned non-nil results with error %v", err)
		}
		return
	}
	if limiter == nil {
		t.Fatal("newRateLimiter() limiter = nil with nil error")
	}
	if stop == nil {
		t.Fatal("newRateLimiter() stop = nil with nil error")
	}
	stop()
}
