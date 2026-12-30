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

package metering

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// meteringEvents returns the infrastructure metering events among the captured logs (state changes are logged too).
func meteringEvents(logs *observer.ObservedLogs) []string {
	var out []string
	for _, e := range logs.All() {
		if strings.Contains(e.Message, `"msg":"infrastructure metering event"`) {
			out = append(out, e.Message)
		}
	}
	return out
}

// eventsOf returns the metering events of one instance, so events that goroutines of earlier tests log late do not
// count.
func eventsOf(logs *observer.ObservedLogs, instanceID string) []string {
	var out []string
	for _, e := range meteringEvents(logs) {
		if strings.Contains(e, `"instance_id":"`+instanceID+`"`) {
			out = append(out, e)
		}
	}
	return out
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func grantValue(from, to time.Time) string {
	return "from=" + from.UTC().Format(time.RFC3339Nano) + ";to=" + to.UTC().Format(time.RFC3339Nano)
}

// fixedGrant is a GrantReader that returns a value the test can change.
type fixedGrant struct {
	value atomic.Value // string
	fail  atomic.Bool
}

func (f *fixedGrant) read() (string, error) {
	if f.fail.Load() {
		return "", errors.New("file unreadable")
	}
	v, _ := f.value.Load().(string)
	return v, nil
}

func TestNewInfraMeteringForReplicaWithoutTheHAFlagIsUnchanged(t *testing.T) {
	t.Setenv(HAReplicaEnv, "")
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	im := NewInfraMeteringForReplica(context.Background(), Function, baseInfraConfig(), InfraInitializing)
	t.Cleanup(func() { _ = im.Close() })
	require.Len(t, meteringEvents(logs), 1, "like NewInfraMetering: one event at once")
	require.NoError(t, im.Close())
	waitFor(t, func() bool { return len(meteringEvents(logs)) == 2 })
}

// TestNewInfraMeteringForReplicaInAnHAReplica: worker-init and utils of an HA replica share this constructor. Before
// they read a grant they send nothing and leave the marker to the first process of the pod that has one.
func TestNewInfraMeteringForReplicaInAnHAReplica(t *testing.T) {
	t.Setenv(HAReplicaEnv, "true")
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "ha-replica-without-grant"
	cfg.StateDir = t.TempDir()
	im := NewInfraMeteringForReplica(context.Background(), Function, cfg, InfraInitializing)
	require.NoError(t, im.Close())
	assert.Empty(t, eventsOf(logs, cfg.InstanceId), "no grant read: nothing is sent")
	assert.NoFileExists(t, filepath.Join(cfg.StateDir, meteringStartedMarker), "no grant read: no marker")
}

func TestParseGrant(t *testing.T) {
	from := time.Date(2026, 12, 13, 10, 0, 0, 123000000, time.UTC)
	to := from.Add(20 * time.Second)
	g, ok := ParseGrant(grantValue(from, to))
	require.True(t, ok)
	assert.True(t, g.From.Equal(from) && g.To.Equal(to))
	for _, bad := range []string{"", "from=x;to=y", grantValue(to, from),
		"to=2026-12-13T10:00:20Z;from=2026-12-13T10:00:00Z",
		"utils=init;since=2026-12-13T10:00:00Z", "pod=a;from=2026-12-13T10:00:00Z;to=2026-12-13T10:00:20Z"} {
		_, ok := ParseGrant(bad)
		assert.False(t, ok, bad)
	}
}

func TestReadAnnotationDecodesKubeletQuoting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "annotations")
	v0 := grantValue(time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC), time.Date(2026, 12, 3, 11, 0, 20, 0, time.UTC))
	require.NoError(t, os.WriteFile(path, []byte("a=\"x\\\"y\"\n"+MeteringGrantAnnotation+"=\""+v0+"\"\n"), 0o444))
	v, err := FileGrantReader(path)()
	require.NoError(t, err)
	assert.Equal(t, v0, v)
	v, err = ReadAnnotation(path, "a")
	require.NoError(t, err)
	assert.Equal(t, `x"y`, v)
	v, err = ReadAnnotation(path, "absent")
	require.NoError(t, err)
	assert.Empty(t, v)
	_, err = FileGrantReader(filepath.Join(t.TempDir(), "missing"))()
	assert.Error(t, err, "an unreadable file is an error, so the last grant read is kept")
}

// TestCloseWaitsForTheFinalLeaderEvent: Close returns only after the final read and the flush. The gate runs on a
// fixed clock, so the flushed interval does not depend on when the goroutines run.
func TestCloseWaitsForTheFinalLeaderEvent(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "close-wait"
	now := time.Now().UTC()
	clock := func() time.Time { return now }
	f := &fixedGrant{}
	f.value.Store(grantValue(now.Add(-5*time.Second), now.Add(time.Minute)))

	// Once holding is set, the final read blocks until released, so the test can see Close waiting for it.
	var holding atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	read := func() (string, error) {
		if holding.Load() {
			enterOnce.Do(func() { close(entered) })
			<-release
		}
		return f.read()
	}

	im := newLeaderInfraMetering(context.Background(), Function, cfg, InfraInitializing, now.Add(-2*time.Second), read,
		time.Hour, clock)
	holding.Store(true) // after the constructor's own synchronous read

	closed := make(chan error, 1)
	go func() { closed <- im.Close() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the final read did not run")
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) before the final event was logged", err)
	case <-time.After(50 * time.Millisecond):
	}
	assert.Empty(t, eventsOf(logs, cfg.InstanceId), "no event while the final read is held")

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not return after the final read")
	}
	require.Len(t, eventsOf(logs, cfg.InstanceId), 1, "the final event is logged before Close returns")
	assert.InDelta(t, 2.0, parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[0]).Data.Properties.Duration, 1e-9,
		"flushed from the cursor to now")
}

func TestLeaderLogsAFailedEvent(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.FunctionId = "fn-bogus"
	now := time.Now().UTC()
	f := &fixedGrant{}
	f.value.Store(grantValue(now.Add(-time.Second), now.Add(time.Minute)))
	im := NewLeaderInfraMetering(context.Background(), Workload("bogus"), cfg, InfraReady, now.Add(-time.Second),
		f.read, time.Hour)
	require.NoError(t, im.Close()) // the final event fails

	errs := logs.FilterMessage("Cannot send the infrastructure metering event").All()
	require.Len(t, errs, 1)
	fields := errs[0].ContextMap()
	assert.Contains(t, fields["error"], "invalid workload")
	assert.Equal(t, "fn-bogus", fields["function_id"])
	assert.Equal(t, "owner-nca", fields["nca_id"])
}
