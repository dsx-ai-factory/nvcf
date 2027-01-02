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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/api"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
)

type closableAuthClientStub struct {
	api.InvocationAuthClient
	once       sync.Once
	closed     chan struct{}
	closeCalls atomic.Int32
}

func newClosableAuthClientStub() *closableAuthClientStub {
	return &closableAuthClientStub{closed: make(chan struct{})}
}

func (c *closableAuthClientStub) Close() error {
	c.closeCalls.Add(1)
	c.once.Do(func() { close(c.closed) })
	return nil
}

func TestNewRegistersShutdownForClosableAuthClient(t *testing.T) {
	cfg := testConfig("http://127.0.0.1:1")
	cfg.Olric.Enabled = false
	cfg.RateLimiter.Enabled = false
	cfg.Stargate.LastCluster.Enabled = false

	inferenceProvider, err := provider.NewStargateProvider(cfg.Stargate)
	if err != nil {
		t.Fatal(err)
	}

	authClient := newClosableAuthClientStub()
	gateway, err := New(cfg, inferenceProvider, authClient)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if err := gateway.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}

	select {
	case <-authClient.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("closable auth client was not closed during gateway shutdown")
	}

	if got := authClient.closeCalls.Load(); got != 1 {
		t.Fatalf("auth client Close calls = %d, want 1", got)
	}
}
