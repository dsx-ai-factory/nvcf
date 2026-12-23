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
