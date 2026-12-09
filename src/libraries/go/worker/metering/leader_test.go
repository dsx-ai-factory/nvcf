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
	"runtime"
	"strconv"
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

// logged reports whether a log message containing snippet was written.
func logged(logs *observer.ObservedLogs, snippet string) bool {
	return logs.FilterMessageSnippet(snippet).Len() > 0
}

type fakeLeader struct {
	leader atomic.Bool
	fail   atomic.Bool
	since  atomic.Value // time.Time
	until  atomic.Value // time.Time
	calls  atomic.Int64
}

// waitForChecks waits until the poll loop has called check n more times, so every result but the last is handled.
func (f *fakeLeader) waitForChecks(t *testing.T, n int64) {
	t.Helper()
	target := f.calls.Load() + n
	waitFor(t, func() bool { return f.calls.Load() >= target })
}

func (f *fakeLeader) check(context.Context) (LeaderState, error) {
	f.calls.Add(1)
	if f.fail.Load() {
		return LeaderState{}, errors.New("api unavailable")
	}
	st := LeaderState{Leader: f.leader.Load()}
	if v, ok := f.since.Load().(time.Time); ok {
		st.Since = v
	}
	if v, ok := f.until.Load().(time.Time); ok {
		st.Until = v
	}
	return st, nil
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

func TestLeaderInfraMetering(t *testing.T) {
	t.Run("not leader: no events, not even on close", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		f := &fakeLeader{}
		im := NewLeaderInfraMetering(context.Background(), Function, baseInfraConfig(), InfraReady, UtilsProcess, f.check, time.Millisecond)
		t.Cleanup(func() { _ = im.Close() })
		f.waitForChecks(t, 20)
		require.NoError(t, im.Close())
		assert.Empty(t, meteringEvents(logs))
	})

	t.Run("duration starts at designation, demotion closes the interval", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		cfg := baseInfraConfig()
		cfg.StartupTime = time.Now().Add(-time.Hour) // a replica that started long ago
		cfg.FunctionId = "fn-1"
		f := &fakeLeader{}
		im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
		t.Cleanup(func() { _ = im.Close() })

		f.since.Store(time.Now().UTC().Add(-2 * time.Second)) // NVCA designated it after it started
		f.leader.Store(true)
		// Demote only after the gate took the lead, or there is no interval to close.
		waitFor(t, func() bool { return logged(logs, "This utils replica is the metering leader") })
		fields := logs.FilterMessageSnippet("This utils replica is the metering leader").All()[0].ContextMap()
		assert.Equal(t, cfg.FunctionId, fields["function_id"], "leader logs carry the function")
		assert.Equal(t, cfg.NcaId, fields["nca_id"], "leader logs carry the account")
		time.Sleep(20 * time.Millisecond)
		f.leader.Store(false)
		waitFor(t, func() bool { return len(meteringEvents(logs)) == 1 })

		ev := parseInfraEvent(t, meteringEvents(logs)[0])
		assert.InDelta(t, 2.0, ev.Data.Properties.Duration, 1.0,
			"billed from the designation, not from the replica start")

		require.NoError(t, im.Close())
		time.Sleep(20 * time.Millisecond)
		assert.Len(t, meteringEvents(logs), 1, "no event after losing the lead")
	})

	t.Run("leader at close sends a final event", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		f := &fakeLeader{}
		f.leader.Store(true)
		im := NewLeaderInfraMetering(context.Background(), Function, baseInfraConfig(), InfraReady, UtilsProcess, f.check, time.Hour)
		t.Cleanup(func() { _ = im.Close() })
		assert.Empty(t, meteringEvents(logs), "no event at start: the duration starts now")
		require.NoError(t, im.Close())
		waitFor(t, func() bool { return len(meteringEvents(logs)) == 1 })
	})

	t.Run("a failed check keeps the last known state", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		f := &fakeLeader{}
		f.leader.Store(true)
		im := NewLeaderInfraMetering(context.Background(), Function, baseInfraConfig(), InfraReady, UtilsProcess, f.check, time.Millisecond)
		t.Cleanup(func() { _ = im.Close() })
		f.fail.Store(true)
		f.waitForChecks(t, 3)
		assert.Empty(t, meteringEvents(logs), "still leader: no demotion event")
		require.NoError(t, im.Close())
		waitFor(t, func() bool { return len(meteringEvents(logs)) == 1 })
	})

	t.Run("heartbeats only while leader", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		cfg := baseInfraConfig()
		cfg.InfraHeartbeatInterval = 5 * time.Millisecond
		f := &fakeLeader{}
		im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
		t.Cleanup(func() { _ = im.Close() })
		// Polls and heartbeats share one loop; 1 ms polls span several 5 ms heartbeat intervals.
		f.waitForChecks(t, 30)
		assert.Empty(t, meteringEvents(logs))
		f.leader.Store(true)
		waitFor(t, func() bool { return len(meteringEvents(logs)) >= 2 })
		require.NoError(t, im.Close())
	})
}

func TestLeaderIntervalRules(t *testing.T) {
	run := func(t *testing.T, process ReplicaProcess, startedAgo, sinceAgo time.Duration) float64 {
		t.Helper()
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		cfg := baseInfraConfig()
		cfg.InstanceId = "rules-" + t.Name()
		cfg.StartupTime = time.Now().Add(-startedAgo)
		f := &fakeLeader{}
		f.since.Store(time.Now().UTC().Add(-sinceAgo))
		f.leader.Store(true)
		im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraInitializing, process, f.check, time.Hour)
		require.NoError(t, im.Close())
		mine := func() []string { return eventsOf(logs, cfg.InstanceId) }
		waitFor(t, func() bool { return len(mine()) == 1 })
		return parseInfraEvent(t, mine()[0]).Data.Properties.Duration
	}
	t.Run("worker-init of the first leader meters from since (pod creation)", func(t *testing.T) {
		d := run(t, InitProcess, 2*time.Second, 10*time.Second)
		assert.InDelta(t, 10.0, d, 1.0)
	})
	t.Run("utils starts at its own start when that is later than since", func(t *testing.T) {
		d := run(t, UtilsProcess, 2*time.Second, 10*time.Second)
		assert.InDelta(t, 2.0, d, 1.0, "the time before utils started was metered by worker-init")
	})
	t.Run("utils starts at since when it was designated after it started (handover)", func(t *testing.T) {
		d := run(t, UtilsProcess, time.Hour, 3*time.Second)
		assert.InDelta(t, 3.0, d, 1.0)
	})
	t.Run("a future since is not taken before it has passed", func(t *testing.T) {
		logger, logs := configureLogCapture()
		zap.ReplaceGlobals(logger)
		cfg := baseInfraConfig()
		cfg.InstanceId = "future-since"
		f := &fakeLeader{}
		f.since.Store(time.Now().UTC().Add(time.Hour))
		f.leader.Store(true)
		im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraInitializing, InitProcess, f.check, time.Hour)
		require.NoError(t, im.Close())
		assert.Empty(t, eventsOf(logs, cfg.InstanceId), "not the leader yet: no event")
	})
}

func TestMarkSeenOnlyAtExitIsStillMetered(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "exit-test"
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-8 * time.Second))
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraInitializing, InitProcess, f.check, time.Hour)
	f.leader.Store(true) // NVCA marks the pod just before worker-init exits
	require.NoError(t, im.Close())
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) == 1 })
	assert.InDelta(t, 8.0, parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[0]).Data.Properties.Duration, 1.0)
}

func TestCloseWaitsForTheFinalLeaderEvent(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "close-wait"
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-2 * time.Second))
	f.leader.Store(true)

	// Once holding is set, the final check blocks until released, so the test can see Close waiting for it.
	var holding atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	check := func(ctx context.Context) (LeaderState, error) {
		if holding.Load() {
			enterOnce.Do(func() { close(entered) })
			<-release
		}
		return f.check(ctx)
	}

	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraInitializing, InitProcess, check, time.Hour)
	holding.Store(true) // after the constructor's own synchronous check

	closed := make(chan error, 1)
	go func() { closed <- im.Close() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the final leader check did not run")
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) before the final event was logged", err)
	case <-time.After(50 * time.Millisecond):
	}
	assert.Empty(t, eventsOf(logs, cfg.InstanceId), "no event while the final check is held")

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not return after the final check")
	}
	assert.Len(t, eventsOf(logs, cfg.InstanceId), 1, "the final event is logged before Close returns")
}

func TestDemotionEndsAtUntil(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-10 * time.Second))
	f.leader.Store(true)
	cfg := baseInfraConfig()
	cfg.InstanceId = "until-test"
	cfg.StartupTime = time.Now().Add(-time.Hour)
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
	t.Cleanup(func() { _ = im.Close() })
	f.until.Store(time.Now().UTC().Add(-6 * time.Second))
	f.leader.Store(false)
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) == 1 })
	ev := parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[0])
	assert.InDelta(t, 4.0, ev.Data.Properties.Duration, 1.0, "the interval ends at until, not when the replica noticed")
}

func TestLeaderStateOf(t *testing.T) {
	since := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	procStart := time.Date(2026, 12, 3, 10, 5, 0, 300000000, time.UTC)
	leaderFor := func(started string) string { return "utils=" + started + ";since=2026-12-03T10:00:00Z" }
	own := leaderFor(procStart.Truncate(time.Second).Format(time.RFC3339)) // the mark NVCA writes for this container

	st := leaderStateOf(own, UtilsProcess, procStart)
	assert.True(t, st.Leader)
	assert.True(t, st.Since.Equal(since))
	assert.False(t, leaderStateOf(leaderFor(procStart.Add(-100*time.Second).Format(time.RFC3339)), UtilsProcess,
		procStart).Leader, "the mark names the previous container: a restarted utils process waits for NVCA")
	assert.False(t, leaderStateOf(own, UtilsProcess, time.Time{}).Leader, "an unknown process start never leads")
	assert.False(t, leaderStateOf(leaderFor("init"), UtilsProcess, procStart).Leader,
		"utils waits until NVCA names its container")
	assert.False(t, leaderStateOf("true", UtilsProcess, procStart).Leader, "the earlier value is not a leader mark")
	assert.False(t, leaderStateOf("utils=0;since=2026-12-03T10:00:00Z", UtilsProcess, procStart).Leader,
		"the earlier restart-count form is not a leader mark")
	assert.False(t, leaderStateOf("", UtilsProcess, procStart).Leader)

	assert.True(t, leaderStateOf(leaderFor("init"), InitProcess, procStart).Leader, "worker-init leads on the init mark")
	assert.False(t, leaderStateOf(own, InitProcess, procStart).Leader,
		"worker-init running again after a sandbox restart does not take over the earlier utils process's designation")
	assert.False(t, leaderStateOf("", InitProcess, procStart).Leader)

	st = leaderStateOf("until=2026-12-03T11:00:00Z", UtilsProcess, procStart)
	assert.False(t, st.Leader)
	assert.True(t, st.Until.Equal(since.Add(time.Hour)))
}

func TestProcessStartTime(t *testing.T) {
	got := processStartTime()
	if runtime.GOOS != "linux" {
		// No procfs: the start time is unknown (zero), so a utils process never matches a leader mark.
		assert.True(t, got.IsZero())
		return
	}
	require.False(t, got.IsZero(), "readable on Linux")
	assert.WithinDuration(t, time.Now(), got, time.Hour, "this test process started recently")
	assert.False(t, got.After(time.Now().Add(time.Second)))
}

func TestDemotionAfterUntilSendsNothing(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "late-until"
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-time.Second))
	f.leader.Store(true)
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
	t.Cleanup(func() { _ = im.Close() })
	f.until.Store(time.Now().UTC().Add(-time.Hour)) // NVCA ended the lead before this interval began
	f.leader.Store(false)
	// The live poll handles the expired cutoff, not the final read of Close.
	waitFor(t, func() bool { return logged(logs, "This utils replica is no longer the metering leader") })
	assert.Empty(t, eventsOf(logs, cfg.InstanceId), "the live poll sends nothing for an interval after the cutoff")
	require.NoError(t, im.Close())
	assert.Empty(t, eventsOf(logs, cfg.InstanceId), "nor does Close")
}

// writeDownwardAPIFile writes annotations the way the kubelet does: a new timestamped folder, then an atomic switch of
// the ..data link, with the file itself a link through ..data.
func writeDownwardAPIFile(t *testing.T, dir string, annotations map[string]string) {
	t.Helper()
	var b strings.Builder
	for k, v := range annotations {
		b.WriteString(k + "=" + strconv.Quote(v) + "\n")
	}
	ts, err := os.MkdirTemp(dir, "..ts_")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(ts, "annotations"), []byte(b.String()), 0o444))
	tmp := filepath.Join(dir, "..data_tmp")
	require.NoError(t, os.Symlink(filepath.Base(ts), tmp))
	require.NoError(t, os.Rename(tmp, filepath.Join(dir, "..data")))
	if _, err := os.Lstat(filepath.Join(dir, "annotations")); os.IsNotExist(err) {
		require.NoError(t, os.Symlink(filepath.Join("..data", "annotations"), filepath.Join(dir, "annotations")))
	}
}

func TestFileLeaderCheck(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "annotations")
	writeDownwardAPIFile(t, dir, map[string]string{"kubectl.kubernetes.io/default-container": "utils"})

	initCheck := FileLeaderCheck(path, InitProcess, zap.NewNop())
	utilsCheck := FileLeaderCheck(path, UtilsProcess, zap.NewNop())
	st, err := utilsCheck(context.Background())
	require.NoError(t, err)
	assert.False(t, st.Leader, "no mark")

	writeDownwardAPIFile(t, dir, map[string]string{"kubectl.kubernetes.io/default-container": "utils",
		MeteringLeaderAnnotation: "utils=init;since=2026-12-03T10:00:00Z"})
	st, err = initCheck(context.Background())
	require.NoError(t, err)
	assert.True(t, st.Leader, "worker-init leads on the init mark")
	st, err = utilsCheck(context.Background())
	require.NoError(t, err)
	assert.False(t, st.Leader)

	start := processStartTime()
	started := start.Truncate(time.Second).Format(time.RFC3339)
	writeDownwardAPIFile(t, dir, map[string]string{
		MeteringLeaderAnnotation: "utils=" + started + ";since=2026-12-03T10:00:00Z"})
	st, err = utilsCheck(context.Background())
	require.NoError(t, err)
	if start.IsZero() {
		// No procfs (for example macOS): the process start is unknown, so no utils mark can match it.
		assert.False(t, st.Leader, "an unknown process start never leads")
	} else {
		assert.True(t, st.Leader, "the mark names this process's container")
	}

	writeDownwardAPIFile(t, dir, map[string]string{MeteringLeaderAnnotation: "until=2026-12-03T11:00:00Z"})
	st, err = utilsCheck(context.Background())
	require.NoError(t, err)
	assert.False(t, st.Leader)
	assert.False(t, st.Until.IsZero())

	_, err = FileLeaderCheck(filepath.Join(dir, "missing"), UtilsProcess, zap.NewNop())(context.Background())
	assert.Error(t, err, "an unreadable file is an error, so the last known state is kept")
}

func TestReadAnnotationDecodesKubeletQuoting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "annotations")
	require.NoError(t, os.WriteFile(path, []byte("a=\"x\\\"y\"\n"+MeteringLeaderAnnotation+"=\"until=2026-12-03T11:00:00Z\"\n"), 0o444))
	v, err := ReadAnnotation(path, MeteringLeaderAnnotation)
	require.NoError(t, err)
	assert.Equal(t, "until=2026-12-03T11:00:00Z", v)
	v, err = ReadAnnotation(path, "a")
	require.NoError(t, err)
	assert.Equal(t, `x"y`, v)
	v, err = ReadAnnotation(path, "absent")
	require.NoError(t, err)
	assert.Empty(t, v)
}

func TestNewDesignationWhileLeadingSkipsTheOtherReplicasInterval(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "regrant-test"
	cfg.StartupTime = time.Now().Add(-time.Hour)
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-10 * time.Second))
	f.leader.Store(true)
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
	t.Cleanup(func() { _ = im.Close() })
	// The until= of a handoff was never seen; another replica led, then this one was designated again.
	f.since.Store(time.Now().UTC().Add(-2 * time.Second))
	// The poll loop applies the new since while running; Close alone would read the mark again and hide a miss.
	waitFor(t, func() bool {
		return logs.FilterMessage("This utils replica was designated the metering leader again").Len() > 0
	})
	require.NoError(t, im.Close())
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) == 1 })
	assert.InDelta(t, 2.0, parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[0]).Data.Properties.Duration, 1.0,
		"the interval restarts at the new since")
}

// TestReacquiredGrantDoesNotReplaySentTime is a demotion without until= followed by the same grant again: the time up to
// the demotion was sent when the lead ended, so the next interval starts there and not at the grant's since.
func TestReacquiredGrantDoesNotReplaySentTime(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "reacquire-test"
	cfg.StartupTime = time.Now().Add(-time.Hour)
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-10 * time.Second))
	f.leader.Store(true)
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, InitProcess, f.check,
		time.Millisecond)
	t.Cleanup(func() { _ = im.Close() })

	f.leader.Store(false)
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) == 1 })
	assert.InDelta(t, 10.0, parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[0]).Data.Properties.Duration, 1.0,
		"the first grant starts at its since")

	f.leader.Store(true)
	waitFor(t, func() bool {
		return logs.FilterMessage("This utils replica is the metering leader, sending "+
			"infrastructure metering events").Len() == 2
	})
	require.NoError(t, im.Close())
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) == 2 })
	assert.Less(t, parseInfraEvent(t, eventsOf(logs, cfg.InstanceId)[1]).Data.Properties.Duration, 2.0,
		"the time sent before the demotion is not sent again")
}

// TestFutureDesignationWhileLeadingStopsSending is a missed demotion followed by a mark whose since is still in the
// future: until since passes, another replica leads, so this one must not send events for that time.
func TestFutureDesignationWhileLeadingStopsSending(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.InstanceId = "future-since-test"
	cfg.StartupTime = time.Now().Add(-time.Hour)
	cfg.InfraHeartbeatInterval = 5 * time.Millisecond
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-10 * time.Second))
	f.leader.Store(true)
	im := NewLeaderInfraMetering(context.Background(), Function, cfg, InfraReady, UtilsProcess, f.check, time.Millisecond)
	t.Cleanup(func() { _ = im.Close() })
	waitFor(t, func() bool { return logged(logs, "This utils replica is the metering leader") })
	// Heartbeats fire while the replica leads, so their absence below is the future grant's doing.
	leading := len(eventsOf(logs, cfg.InstanceId))
	waitFor(t, func() bool { return len(eventsOf(logs, cfg.InstanceId)) > leading })

	f.since.Store(time.Now().UTC().Add(time.Hour))
	waitFor(t, func() bool { return logged(logs, "designated the metering leader again from a later time") })
	before := len(eventsOf(logs, cfg.InstanceId))
	time.Sleep(60 * time.Millisecond) // several heartbeat intervals
	assert.Len(t, eventsOf(logs, cfg.InstanceId), before, "no events while the next since is in the future")
	require.NoError(t, im.Close())
	time.Sleep(20 * time.Millisecond)
	assert.Len(t, eventsOf(logs, cfg.InstanceId), before, "nothing for the time before since, not even on close")
}

func TestProcessStartFromTicksDoesNotOverflow(t *testing.T) {
	const hz = 100
	boot := int64(1_700_000_000)
	assert.Equal(t, time.Unix(boot+12, 340_000_000).UTC(), processStartFromTicks(boot, 1234, hz))

	// 100,000,000 s of uptime: ticks*time.Second would overflow int64.
	ticks := int64(100_000_000*hz + 50)
	assert.Equal(t, time.Unix(boot+100_000_000, 500_000_000).UTC(), processStartFromTicks(boot, ticks, hz))
}

func TestUnknownProcessStartIsLoggedWithTheFunction(t *testing.T) {
	t.Setenv(HAReplicaEnv, "true")
	saved := readProcessStart
	readProcessStart = func() time.Time { return time.Time{} }
	t.Cleanup(func() { readProcessStart = saved })
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.FunctionId = "fn-start"
	im := NewInfraMeteringForProcess(context.Background(), Function, cfg, InfraReady, UtilsProcess)
	require.NoError(t, im.Close())

	errs := logs.FilterMessageSnippet("Cannot read this process's start time").All()
	require.Len(t, errs, 1)
	fields := errs[0].ContextMap()
	assert.Equal(t, "fn-start", fields["function_id"])
	assert.Equal(t, "owner-nca", fields["nca_id"])
}

func TestLeaderLogsAFailedEvent(t *testing.T) {
	logger, logs := configureLogCapture()
	zap.ReplaceGlobals(logger)
	cfg := baseInfraConfig()
	cfg.FunctionId = "fn-bogus"
	f := &fakeLeader{}
	f.since.Store(time.Now().UTC().Add(-time.Second))
	f.leader.Store(true)
	im := NewLeaderInfraMetering(context.Background(), Workload("bogus"), cfg, InfraReady, UtilsProcess, f.check,
		time.Millisecond)
	require.NoError(t, im.Close()) // the final event fails

	errs := logs.FilterMessage("Cannot send the infrastructure metering event").All()
	require.Len(t, errs, 1)
	fields := errs[0].ContextMap()
	assert.Contains(t, fields["error"], "invalid workload")
	assert.Equal(t, "fn-bogus", fields["function_id"])
	assert.Equal(t, "owner-nca", fields["nca_id"])
}
