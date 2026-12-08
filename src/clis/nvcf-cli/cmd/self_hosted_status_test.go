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

package cmd

import (
	"bytes"
	"context"
	"errors"
	"nvcf-cli/internal/client"
	"nvcf-cli/internal/selfhosted/status"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"nvcf-cli/internal/selfhosted/progress"
)

type failingStatusCollector struct {
	cause error
	calls int
}

func (c *failingStatusCollector) Collect(context.Context, progress.EventSink) error {
	c.calls++
	return c.cause
}

type lifecycleStatusSink struct {
	recordingSink
	starts, closes int
}

func (s *lifecycleStatusSink) Start()       { s.starts++ }
func (s *lifecycleStatusSink) Close() error { s.closes++; return nil }

func TestStatusLoopStartsAndClosesRendererWhenCollectionFails(t *testing.T) {
	for _, watch := range []bool{false, true} {
		name := "once"
		if watch {
			name = "watch"
		}
		t.Run(name, func(t *testing.T) {
			cause := errors.New("fixture status collection failed")
			collector := &failingStatusCollector{cause: cause}
			sink := &lifecycleStatusSink{}
			require.ErrorIs(t, runStatusLoop(context.Background(), collector, sink, watch, time.Second), cause)
			assert.Equal(t, 1, collector.calls)
			assert.Equal(t, 1, sink.starts)
			assert.Equal(t, 1, sink.closes)
		})
	}
}

// resetStatusFlags restores status command flag vars between tests.
func resetStatusFlags(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		statusWatch = false
		statusWatchInterval = 5 * time.Second
		statusComponent = ""
		statusNoEvents = false
		statusClusterName = ""
		statusNCAID = ""
		selfHostedJSON = false
		selfHostedPlain = false
		selfHostedAccessible = false
	})
}

// fakeCollector is a test double for StatusCollector.
type fakeCollector struct {
	calls int64
}

func (f *fakeCollector) Collect(_ context.Context, sink progress.EventSink) error {
	atomic.AddInt64(&f.calls, 1)
	// Emit a minimal snapshot so the sink has something to process.
	_ = sink.Emit(context.Background(), progress.Snapshot{
		Cluster: "test-cluster",
		Verdict: "healthy",
	})
	return nil
}

func (f *fakeCollector) collectCount() int {
	return int(atomic.LoadInt64(&f.calls))
}

// injectFakeCollector replaces newStatusCollector for the duration of the test.
func injectFakeCollector(t *testing.T, fc *fakeCollector) {
	t.Helper()
	prev := newStatusCollector
	t.Cleanup(func() { newStatusCollector = prev })
	newStatusCollector = func(_, _, _ string) (StatusCollector, error) {
		return fc, nil
	}
}

// captureSink records emitted events and satisfies progress.EventSink.
type statusCaptureSink struct {
	events []progress.Event
}

func (s *statusCaptureSink) Emit(_ context.Context, e progress.Event) error {
	s.events = append(s.events, e)
	return nil
}

func (s *statusCaptureSink) Close() error { return nil }

func TestStatusCmd_OneShot(t *testing.T) {
	resetStatusFlags(t)
	fc := &fakeCollector{}
	sink := &statusCaptureSink{}

	err := runStatusLoop(context.Background(), fc, sink, false /*watch*/, 5*time.Second)
	require.NoError(t, err)

	// Collect must have been called exactly once.
	assert.Equal(t, 1, fc.collectCount(), "Collect should be called once in one-shot mode")

	// Final{Success:true} must be the last event.
	require.NotEmpty(t, sink.events)
	final, ok := sink.events[len(sink.events)-1].(progress.Final)
	require.True(t, ok, "last event must be Final")
	assert.True(t, final.Success)
}

func TestStatusCmd_Watch(t *testing.T) {
	resetStatusFlags(t)
	fc := &fakeCollector{}
	sink := &statusCaptureSink{}

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- runStatusLoop(ctx, fc, sink, true /*watch*/, 10*time.Millisecond)
	}()

	// Wait until at least 2 Collect calls have happened, then cancel.
	require.Eventually(t, func() bool {
		return fc.collectCount() >= 2
	}, 2*time.Second, 5*time.Millisecond, "expected ≥2 Collect calls before cancel")

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("watch loop did not exit within 2s after context cancel")
	}

	assert.GreaterOrEqual(t, fc.collectCount(), 2,
		"expected ≥2 Collect calls")

	// Final{Cancelled:true} must be in the events.
	var gotFinal bool
	for _, e := range sink.events {
		if f, ok := e.(progress.Final); ok && f.Cancelled {
			gotFinal = true
			break
		}
	}
	assert.True(t, gotFinal, "Final{Cancelled:true} event should be emitted on context cancellation")
}

func TestStatusCmd_JSONRendererIsComposed(t *testing.T) {
	resetStatusFlags(t)
	fc := &fakeCollector{}
	injectFakeCollector(t, fc)

	// Capture the output written by the JSONL renderer.
	var buf bytes.Buffer
	sink := progress.NewJSONLRendererForStatus(&buf)

	err := runStatusLoop(context.Background(), fc, sink, false /*watch*/, 5*time.Second)
	require.NoError(t, err)

	output := buf.String()
	// Output must contain the JSONL schema version header.
	assert.Contains(t, output, `"schemaVersion"`, "JSONL header should be present")
	// The composed snapshot event should appear.
	assert.Contains(t, output, `"snapshot"`, "snapshot event should be in JSONL output")
	// Final event must also be present.
	assert.Contains(t, output, `"final"`, "final event should terminate the stream")
}

func TestStatusCmd_RendererSelection(t *testing.T) {
	// Verify selectStatusRenderer returns JSONLRendererForStatus when --json is set.
	selfHostedJSON = true
	defer func() { selfHostedJSON = false }()

	var buf bytes.Buffer
	// watch=false matches the historical default this test was written
	// against — bypasses the new TTY one-shot branch via the !TTY check
	// against bytes.Buffer (it has no Fd()).
	sink := selectStatusRenderer(&buf, false)
	// Emit a Snapshot followed by a ComponentHealth and a Final.
	// In compose mode the ComponentHealth is buffered until Final triggers flush.
	ctx := context.Background()
	_ = sink.Emit(ctx, progress.Snapshot{Cluster: "x", Verdict: "healthy"})
	_ = sink.Emit(ctx, progress.ComponentHealth{Name: "SIS", Ready: 1, Total: 1, Healthy: true})
	_ = sink.Emit(ctx, progress.Final{Success: true})

	output := buf.String()
	// Fat composed snapshot: components array should appear inside the snapshot object.
	assert.Contains(t, output, `"components"`, "composed snapshot should include components array")
}

func TestSelfHostedStatusCommandLocalCollector(t *testing.T) {
	for _, mode := range []string{"json", "plain", "accessible", "default", "factory error"} {
		t.Run(mode, func(t *testing.T) {
			resetStatusFlags(t)
			selfHostedJSON, selfHostedPlain, selfHostedAccessible = mode == "json", mode == "plain", mode == "accessible"
			t.Setenv("CLUSTER_NAME", "fixture-cluster")
			t.Setenv("NCA_ID", "")
			statusClusterName, statusNCAID = "", ""
			previous := newStatusCollector
			t.Cleanup(func() { newStatusCollector = previous })
			fc := &fakeCollector{}
			newStatusCollector = func(clusterName, ncaID, _ string) (StatusCollector, error) {
				assert.Equal(t, "fixture-cluster", clusterName)
				assert.Equal(t, "nvcf-default", ncaID)
				if mode == "factory error" {
					return nil, errors.New("fixture collector unavailable")
				}
				return fc, nil
			}
			command := &cobra.Command{}
			command.SetContext(context.Background())
			var out bytes.Buffer
			command.SetErr(&out)
			err := runSelfHostedStatus(command, nil)
			if mode == "factory error" {
				assert.ErrorContains(t, err, "fixture collector unavailable")
			} else {
				require.NoError(t, err)
				assert.Equal(t, 1, fc.collectCount())
				assert.NotEmpty(t, out.String())
			}
		})
	}
}

func TestVersionCommandBuildAndRuntimeMetadata(t *testing.T) {
	previous := GoVersion
	t.Cleanup(func() { GoVersion = previous })
	for _, version := range []string{"", "unknown", "go-fixture-version"} {
		GoVersion = version
		output := captureStdout(t, func() { runVersion(&cobra.Command{}, nil) })
		assert.Contains(t, output, "Version:     "+Version)
		assert.Contains(t, output, "Git Commit:  "+GitCommit)
		assert.Contains(t, output, "Platform:    "+Platform)
		expected := version
		if expected == "" || expected == "unknown" {
			expected = runtime.Version()
		}
		assert.Contains(t, output, "Go Version:  "+expected)
	}
}

func TestDefaultStatusCollectorFactoryLocalConfiguration(t *testing.T) {
	previousControl, previousCompute := selfHostedControlPlaneContext, selfHostedComputePlaneContext
	t.Cleanup(func() {
		selfHostedControlPlaneContext, selfHostedComputePlaneContext = previousControl, previousCompute
	})
	config := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(config, []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: https://127.0.0.1:1\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user: {}\n"), 0o600))
	t.Setenv("KUBECONFIG", config)
	configureAdminTest(t, "http://127.0.0.1:1")
	selfHostedControlPlaneContext, selfHostedComputePlaneContext = "fixture", "fixture"
	got, err := newStatusCollector("cluster", "account", "http://127.0.0.1:1")
	require.NoError(t, err)
	concrete := got.(*status.Collector)
	require.NotNil(t, concrete.ControlPlaneKube)
	require.NotNil(t, concrete.ComputePlaneKube)
	require.NoError(t, concrete.SIS.(*client.Client).Close())
	selfHostedComputePlaneContext = "missing"
	_, err = newStatusCollector("cluster", "account", "")
	require.ErrorContains(t, err, "compute-plane")
	selfHostedControlPlaneContext = "missing"
	_, err = newStatusCollector("cluster", "account", "")
	require.ErrorContains(t, err, "control-plane")
}

func TestDefaultStatusCollectorRejectsSISConfigurationBeforeRequests(t *testing.T) {
	for _, mode := range []string{"missing authentication", "malformed gRPC target"} {
		t.Run(mode, func(t *testing.T) {
			isolateViperConfig(t)
			configureAdminTest(t, "http://127.0.0.1:1")
			previousControl, previousCompute := selfHostedControlPlaneContext, selfHostedComputePlaneContext
			t.Cleanup(func() {
				selfHostedControlPlaneContext, selfHostedComputePlaneContext = previousControl, previousCompute
			})
			config := filepath.Join(t.TempDir(), "kubeconfig")
			require.NoError(t, os.WriteFile(config, []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: http://127.0.0.1:1\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user: {}\n"), 0o600))
			t.Setenv("KUBECONFIG", config)
			selfHostedControlPlaneContext, selfHostedComputePlaneContext = "fixture", ""
			want := "load client config:"
			if mode == "missing authentication" {
				for _, key := range []string{"token", "api_key", "oauth2_client_id", "oauth2_client_secret", "oauth2_token_endpoint"} {
					viper.Set(key, "")
					t.Setenv("NVCF_"+strings.ToUpper(key), "")
				}
			} else {
				viper.Set("grpc_url", "%")
				t.Setenv("NVCF_GRPC_URL", "%")
				want = "build SIS client:"
			}
			collector, err := newStatusCollector("cluster", "account", "")
			require.ErrorContains(t, err, want)
			assert.Nil(t, collector)
		})
	}
}
