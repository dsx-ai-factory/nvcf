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

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	utilsMetrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-utils/worker/metrics"
)

// holdFixture is a hold file and a state directory in a temp dir.
type holdFixture struct {
	holdFile  string
	stateFile string
	hold      *invocationHold
}

func newHoldFixture(t *testing.T, interval time.Duration) *holdFixture {
	t.Helper()
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "worker")
	require.NoError(t, os.Mkdir(stateDir, 0o755))
	f := &holdFixture{
		holdFile:  filepath.Join(dir, "hold", "hold-invocations"),
		stateFile: filepath.Join(stateDir, "state"),
	}
	require.NoError(t, os.Mkdir(filepath.Dir(f.holdFile), 0o755))
	f.hold = newInvocationHold(f.holdFile, f.stateFile)
	f.hold.interval = interval
	return f
}

func (f *holdFixture) setDeadline(t *testing.T, value string) {
	t.Helper()
	require.NoError(t, os.WriteFile(f.holdFile, []byte(value), 0o644))
}

func (f *holdFixture) state(t *testing.T) (holdState, bool) {
	t.Helper()
	b, err := os.ReadFile(f.stateFile)
	if errors.Is(err, os.ErrNotExist) {
		return holdState{}, false
	}
	require.NoError(t, err)
	var s holdState
	require.NoError(t, json.Unmarshal(b, &s), "state file %q", string(b))
	return s, true
}

// readyStatus serves one readiness probe through the hold gate. The wrapped
// handler stands in for the inference health handler and always reports OK.
func (f *holdFixture) readyStatus() int {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	rec := httptest.NewRecorder()
	f.hold.readyHandler(next).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/health/ready", nil))
	return rec.Code
}

// startWait runs wait in the background and returns a channel with its result.
// Test cleanup cancels the wait and joins the goroutine, so a failed test
// cannot leave a wait running that changes the shared hold metrics later.
func (f *holdFixture) startWait(t *testing.T, ctx context.Context) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	exited := make(chan struct{})
	// Capture the hold here: restart replaces f.hold while this wait runs.
	h := f.hold
	go func() {
		defer close(exited)
		done <- h.wait(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Error("hold wait goroutine did not exit after cancel")
		}
	})
	return done
}

// startWaitChan is startWait returning a channel pullBlocked can put the
// result back on.
func (f *holdFixture) startWaitChan(t *testing.T) chan error {
	t.Helper()
	out := make(chan error, 1)
	in := f.startWait(t, context.Background())
	go func() { out <- <-in }()
	return out
}

func waitResult(t *testing.T, done <-chan error, within time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatalf("hold wait did not return within %s", within)
		return nil
	}
}

func requireStillHeld(t *testing.T, done <-chan error, d time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("hold wait returned early: %v", err)
	case <-time.After(d):
	}
}

// metricValue reads a gauge or counter from the default registry, where the
// worker's metrics are registered and served.
func metricValue(t *testing.T, name string) float64 {
	t.Helper()
	// Gather can report duplicate OTEL host collectors once a test process
	// has run metrics.Initialize more than once (TestMain plus each worker);
	// production calls it once. The returned families are still complete.
	families, _ := prometheus.DefaultGatherer.Gather()
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		require.Len(t, mf.GetMetric(), 1)
		m := mf.GetMetric()[0]
		if g := m.GetGauge(); g != nil {
			return g.GetValue()
		}
		return m.GetCounter().GetValue()
	}
	t.Fatalf("metric %s is not registered", name)
	return 0
}

func rfc3339(t time.Time) string { return t.Format(time.RFC3339Nano) }

func TestInvocationHold_NoFileNoWait(t *testing.T) {
	f := newHoldFixture(t, 10*time.Millisecond)

	assert.Equal(t, http.StatusOK, f.readyStatus(), "no hold file: readiness passes through")
	start := time.Now()
	require.NoError(t, waitResult(t, f.startWait(t, context.Background()), time.Second))
	assert.Less(t, time.Since(start), 100*time.Millisecond)

	_, written := f.state(t)
	assert.False(t, written, "no hold file must leave no state file")
	assert.Equal(t, http.StatusOK, f.readyStatus())
}

func TestInvocationHold_FutureDeadlineHoldsThenProceeds(t *testing.T) {
	f := newHoldFixture(t, 20*time.Millisecond)
	secondsBefore := metricValue(t, utilsMetrics.HoldSecondsName)
	deadline := time.Now().Add(1500 * time.Millisecond)
	f.setDeadline(t, rfc3339(deadline))

	// Readiness follows the state file only. Before the worker reaches the
	// hold point nothing is recorded, so readiness is the inference health
	// check's (which, in the worker, has not passed yet at that point).
	assert.Equal(t, http.StatusOK, f.readyStatus(), "nothing recorded before the hold point")

	done := f.startWait(t, context.Background())
	requireStillHeld(t, done, 300*time.Millisecond)

	assert.Equal(t, http.StatusServiceUnavailable, f.readyStatus(), "readiness must be false while held")
	s, ok := f.state(t)
	require.True(t, ok, "state file must exist while held")
	assert.True(t, s.Held)
	since, err := time.Parse(time.RFC3339, s.Since)
	require.NoError(t, err, "since must be RFC3339")
	assert.WithinDuration(t, time.Now(), since, 2*time.Second)
	assert.Equal(t, 1.0, metricValue(t, utilsMetrics.HoldActiveName))

	// The deadline passes: the worker proceeds.
	require.NoError(t, waitResult(t, done, 3*time.Second))
	assert.False(t, time.Now().Before(deadline), "wait returned before the deadline")

	s, ok = f.state(t)
	require.True(t, ok)
	assert.False(t, s.Held)
	assert.Empty(t, s.Since)
	assert.Equal(t, 0.0, metricValue(t, utilsMetrics.HoldActiveName))
	assert.GreaterOrEqual(t, metricValue(t, utilsMetrics.HoldSecondsName)-secondsBefore, 1.0)
	assert.Equal(t, http.StatusOK, f.readyStatus(), "readiness passes through after release")
}

func TestInvocationHold_FileRemovedMidWait(t *testing.T) {
	// Real 1 s re-check interval: removal is seen within about one interval.
	f := newHoldFixture(t, holdCheckInterval)
	f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))

	done := f.startWait(t, context.Background())
	requireStillHeld(t, done, 300*time.Millisecond)

	require.NoError(t, os.Remove(f.holdFile))
	removed := time.Now()
	require.NoError(t, waitResult(t, done, 2*time.Second))
	assert.Less(t, time.Since(removed), holdCheckInterval+500*time.Millisecond)

	s, ok := f.state(t)
	require.True(t, ok)
	assert.False(t, s.Held)
}

// requireReadinessMatchesState fails unless readiness and the on-disk hold
// state agree: readiness is withheld exactly when the state file says held.
// A missing state file means not held.
func (f *holdFixture) requireReadinessMatchesState(t *testing.T, wantHeld bool, step string) {
	t.Helper()
	s, ok := f.state(t)
	diskHeld := ok && s.Held
	readyHeld := f.readyStatus() == http.StatusServiceUnavailable
	require.Equal(t, diskHeld, readyHeld, "%s: readiness held=%v but state file held=%v", step, readyHeld, diskHeld)
	require.Equal(t, wantHeld, diskHeld, "%s: held", step)
}

// restart replaces the hold with a fresh one over the same hold file and
// state volume, the way a restarted worker container sees them. The old
// hold's wait is left blocked (its interval is an hour, so it never re-reads
// the hold file or writes again until test cleanup): it stands in for a
// killed worker that never wrote its release.
func (f *holdFixture) restart(interval time.Duration) {
	f.hold = newInvocationHold(f.holdFile, f.stateFile)
	f.hold.interval = interval
}

// TestInvocationHold_RestartAfterKillReadinessMatchesState kills a held
// worker, changes its deadline, and restarts it on the same state volume.
// Readiness and the on-disk hold state must agree at every step: before the
// restarted worker reaches the hold point, and after it passes it.
func TestInvocationHold_RestartAfterKillReadinessMatchesState(t *testing.T) {
	for name, change := range map[string]func(f *holdFixture){
		"deadline removed": func(f *holdFixture) { require.NoError(t, os.Remove(f.holdFile)) },
		"deadline cleared": func(f *holdFixture) { f.setDeadline(t, "") },
		"deadline passed":  func(f *holdFixture) { f.setDeadline(t, rfc3339(time.Now().Add(-time.Minute))) },
		"deadline kept":    func(*holdFixture) {},
	} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t, time.Hour)
			f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
			killed := f.startWait(t, context.Background())
			require.Eventually(t, func() bool { s, ok := f.state(t); return ok && s.Held },
				2*time.Second, 5*time.Millisecond, "first worker never reported held")
			f.requireReadinessMatchesState(t, true, "first worker held")

			// Kill: the first worker never writes its release.
			change(f)
			f.restart(10 * time.Millisecond)
			// The restarted worker has not held yet: it removes the earlier
			// run's held:true at start, and readiness says the same.
			f.requireReadinessMatchesState(t, false, "restarted, before the hold point")

			done := f.startWait(t, context.Background())
			if name == "deadline kept" {
				requireStillHeld(t, done, 100*time.Millisecond)
				f.requireReadinessMatchesState(t, true, "restarted, still held")
				require.NoError(t, os.Remove(f.holdFile))
			}
			require.NoError(t, waitResult(t, done, 2*time.Second))
			f.requireReadinessMatchesState(t, false, "restarted, past the hold point")

			// A later hold does not hold a worker that has passed the hold point.
			f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
			f.requireReadinessMatchesState(t, false, "later hold")
			requireStillHeld(t, killed, 0)
		})
	}
}

// TestInvocationHold_FailedReleaseWriteRemovesState makes the release write
// fail (the state path is an empty directory, so the rename onto it fails).
// The worker must then remove the state, so readiness is not withheld after
// it starts pulling.
func TestInvocationHold_FailedReleaseWriteRemovesState(t *testing.T) {
	f := newHoldFixture(t, 10*time.Millisecond)
	f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
	done := f.startWait(t, context.Background())
	require.Eventually(t, func() bool { s, ok := f.state(t); return ok && s.Held },
		2*time.Second, 5*time.Millisecond, "worker never reported held")

	require.NoError(t, os.Remove(f.stateFile))
	require.NoError(t, os.Mkdir(f.stateFile, 0o755))
	require.NoError(t, os.Remove(f.holdFile))
	require.NoError(t, waitResult(t, done, 2*time.Second))

	_, err := os.Lstat(f.stateFile)
	assert.ErrorIs(t, err, os.ErrNotExist, "a failed release write must remove the state")
	assert.Equal(t, http.StatusOK, f.readyStatus())
}

func TestInvocationHold_UnreadableStateMeansNotHeld(t *testing.T) {
	for name, value := range map[string]string{
		"garbage":   "held",
		"truncated": `{"held":tr`,
		"oversized": `{"held":true}` + strings.Repeat(" ", maxHoldFileBytes),
	} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t, 10*time.Millisecond)
			require.NoError(t, os.WriteFile(f.stateFile, []byte(value), 0o644))
			assert.Equal(t, http.StatusOK, f.readyStatus())
		})
	}
	t.Run("held at the size limit", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		v := `{"held":true}`
		require.NoError(t, os.WriteFile(f.stateFile, []byte(v+strings.Repeat(" ", maxHoldFileBytes-len(v))), 0o644))
		assert.Equal(t, http.StatusServiceUnavailable, f.readyStatus())
	})
}

// pullBlocked reports whether the wait still blocks the first pull after d.
// If the wait has returned, its result is put back for a later receive.
func pullBlocked(t *testing.T, done chan error, d time.Duration) bool {
	t.Helper()
	select {
	case err := <-done:
		done <- err
		return false
	case <-time.After(d):
		return true
	}
}

// requireReadinessMatchesPull fails unless readiness is withheld exactly
// when the first pull is blocked.
func (f *holdFixture) requireReadinessMatchesPull(t *testing.T, done chan error, wantBlocked bool, step string) {
	t.Helper()
	blocked := pullBlocked(t, done, 100*time.Millisecond)
	readyHeld := f.readyStatus() == http.StatusServiceUnavailable
	require.Equal(t, blocked, readyHeld, "%s: pull blocked=%v but readiness held=%v", step, blocked, readyHeld)
	require.Equal(t, wantBlocked, blocked, "%s: pull blocked", step)
}

// failStateChanges makes every write and removal of the state file fail
// with a permission error, as on a read-only volume, until the returned
// function or test cleanup restores them.
func failStateChanges(t *testing.T) (restore func()) {
	t.Helper()
	real := stateOps.Load()
	stateOps.Store(&stateFileOps{
		write:  func(string, any) error { return fs.ErrPermission },
		remove: func(string) error { return fs.ErrPermission },
		stat:   real.stat,
	})
	restore = func() { stateOps.Store(real) }
	t.Cleanup(restore)
	return restore
}

// TestInvocationHold_ReadinessMatchesPullWhenStateCannotBeWritten covers
// every way the state file can fail to follow the hold: no state directory,
// a held:true that cannot be written, a release that can neither overwrite
// nor remove held:true, and a restart over a stale held:true that cannot be
// removed. In each, readiness and the pull gate must agree, and a failure
// falls back to normal behavior (no hold).
func TestInvocationHold_ReadinessMatchesPullWhenStateCannotBeWritten(t *testing.T) {
	t.Run("no state directory", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		require.NoError(t, os.Remove(filepath.Dir(f.stateFile)))
		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		f.requireReadinessMatchesPull(t, f.startWaitChan(t), false, "hold without a state directory")
	})

	t.Run("held:true cannot be written", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		failStateChanges(t)
		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		f.requireReadinessMatchesPull(t, f.startWaitChan(t), false, "hold with an unwritable state")
	})

	t.Run("release cannot overwrite or remove held:true", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		done := f.startWaitChan(t)
		f.requireReadinessMatchesPull(t, done, true, "held")
		failStateChanges(t)
		require.NoError(t, os.Remove(f.holdFile))
		require.Eventually(t, func() bool { return !pullBlocked(t, done, 0) }, 2*time.Second, 10*time.Millisecond)
		f.requireReadinessMatchesPull(t, done, false, "released, state directory read-only")
	})

	t.Run("restart over a stale held:true that cannot be removed", func(t *testing.T) {
		f := newHoldFixture(t, time.Hour)
		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		killed := f.startWait(t, context.Background())
		require.Eventually(t, func() bool { s, ok := f.state(t); return ok && s.Held },
			2*time.Second, 5*time.Millisecond, "first worker never reported held")
		require.NoError(t, os.Remove(f.holdFile))
		failStateChanges(t)

		f.restart(10 * time.Millisecond)
		assert.Equal(t, http.StatusOK, f.readyStatus(), "a stale held:true from an earlier run must not withhold readiness")
		f.requireReadinessMatchesPull(t, f.startWaitChan(t), false, "restarted, deadline gone")
		requireStillHeld(t, killed, 0)
	})

	t.Run("release can neither change nor stat held:true, then access recovers", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		done := f.startWaitChan(t)
		f.requireReadinessMatchesPull(t, done, true, "held")

		// The state directory loses search permission: every write,
		// removal and stat of the state file fails.
		real := stateOps.Load()
		stateOps.Store(&stateFileOps{
			write:  func(string, any) error { return fs.ErrPermission },
			remove: func(string) error { return fs.ErrPermission },
			stat:   func(string) (os.FileInfo, error) { return nil, fs.ErrPermission },
		})
		t.Cleanup(func() { stateOps.Store(real) })
		require.NoError(t, os.Remove(f.holdFile))
		require.Eventually(t, func() bool { return !pullBlocked(t, done, 0) }, 2*time.Second, 10*time.Millisecond)

		// Access recovers; the held:true file is still there.
		stateOps.Store(real)
		s, ok := f.state(t)
		require.True(t, ok && s.Held, "the held:true file must still be on disk for this case")
		f.requireReadinessMatchesPull(t, done, false, "released, access recovered")
	})

	t.Run("an ignored stale file does not hide a new hold", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		require.NoError(t, os.WriteFile(f.stateFile, []byte(`{"held":true}`), 0o644))
		restore := failStateChanges(t)
		f.restart(10 * time.Millisecond)
		restore()
		assert.Equal(t, http.StatusOK, f.readyStatus(), "stale held:true ignored")

		f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
		done := f.startWaitChan(t)
		f.requireReadinessMatchesPull(t, done, true, "new hold after an ignored stale file")
		require.NoError(t, os.Remove(f.holdFile))
		require.NoError(t, waitResult(t, done, 2*time.Second))
		assert.Equal(t, http.StatusOK, f.readyStatus())
	})
}

func TestInvocationHold_MalformedOrPastMeansNoHold(t *testing.T) {
	for name, value := range map[string]string{
		"empty":         "",
		"garbage":       "not-a-time",
		"unix seconds":  "1765000000",
		"past deadline": rfc3339(time.Now().Add(-time.Minute)),
		"whitespace":    "  \n",
	} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t, 10*time.Millisecond)
			f.setDeadline(t, value)

			assert.Equal(t, http.StatusOK, f.readyStatus())
			start := time.Now()
			require.NoError(t, waitResult(t, f.startWait(t, context.Background()), time.Second))
			assert.Less(t, time.Since(start), 100*time.Millisecond)

			s, ok := f.state(t)
			require.True(t, ok, "a present hold file reports the decision")
			assert.False(t, s.Held)
		})
	}
}

func TestInvocationHold_TrailingNewlineAccepted(t *testing.T) {
	f := newHoldFixture(t, 10*time.Millisecond)
	f.setDeadline(t, rfc3339(time.Now().Add(time.Hour))+"\n")
	_, ok := f.hold.deadline()
	assert.True(t, ok)
}

func TestInvocationHold_OversizedFileMeansNoHold(t *testing.T) {
	future := rfc3339(time.Now().Add(time.Hour))

	t.Run("valid deadline padded past the limit then garbage", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		f.setDeadline(t, future+strings.Repeat(" ", maxHoldFileBytes)+"garbage")
		_, ok := f.hold.deadline()
		assert.False(t, ok)
		require.NoError(t, waitResult(t, f.startWait(t, context.Background()), time.Second))
	})

	t.Run("exactly at the limit is still read", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		f.setDeadline(t, future+strings.Repeat(" ", maxHoldFileBytes-len(future)))
		_, ok := f.hold.deadline()
		assert.True(t, ok)
	})

	t.Run("one byte over the limit is rejected", func(t *testing.T) {
		f := newHoldFixture(t, 10*time.Millisecond)
		f.setDeadline(t, future+strings.Repeat(" ", maxHoldFileBytes-len(future)+1))
		_, ok := f.hold.deadline()
		assert.False(t, ok)
	})
}

func TestInvocationHold_LogsCarryFunctionIdentity(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	t.Cleanup(zap.ReplaceGlobals(zap.New(core)))

	dir := t.TempDir()
	holdFile := filepath.Join(dir, "hold-invocations")
	h := newInvocationHold(holdFile, filepath.Join(dir, "state"),
		zap.String("function_id", validFunctionId),
		zap.String("function_version_id", validFunctionVersionId))
	h.interval = 10 * time.Millisecond
	deadline := time.Now().Add(200 * time.Millisecond)
	require.NoError(t, os.WriteFile(holdFile, []byte(rfc3339(deadline)), 0o644))
	require.NoError(t, h.wait(context.Background()))

	entries := logs.FilterMessageSnippet("invocation hold").All()
	require.Len(t, entries, 2, "one line at hold start and one at release")
	for _, e := range entries {
		fields := e.ContextMap()
		assert.Equal(t, validFunctionId, fields["function_id"], e.Message)
		assert.Equal(t, validFunctionVersionId, fields["function_version_id"], e.Message)
		assert.Contains(t, fields, "deadline", e.Message)
	}
	assert.Equal(t, "expired", entries[1].ContextMap()["reason"])
}

// kubeletDir lays out a downward API volume the way kubelet's atomic writer
// does: <dir>/<file> -> ..data/<file>, ..data -> ..<timestamp>/.
type kubeletDir struct {
	dir string
	gen int
}

func (k *kubeletDir) publish(t *testing.T, file, value string) {
	t.Helper()
	k.gen++
	tsDir := filepath.Join(k.dir, "..2026_12_06_00_00_0"+string(rune('0'+k.gen)))
	require.NoError(t, os.Mkdir(tsDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(tsDir, file), []byte(value), 0o644))
	tmp := filepath.Join(k.dir, "..data_tmp")
	require.NoError(t, os.Symlink(filepath.Base(tsDir), tmp))
	require.NoError(t, os.Rename(tmp, filepath.Join(k.dir, "..data")))
	link := filepath.Join(k.dir, file)
	if _, err := os.Lstat(link); errors.Is(err, os.ErrNotExist) {
		require.NoError(t, os.Symlink(filepath.Join("..data", file), link))
	}
}

func TestInvocationHold_KubeletSymlinkSwap(t *testing.T) {
	t.Run("renewal extends the hold", func(t *testing.T) {
		f := newHoldFixture(t, 20*time.Millisecond)
		k := &kubeletDir{dir: filepath.Dir(f.holdFile)}
		k.publish(t, filepath.Base(f.holdFile), rfc3339(time.Now().Add(400*time.Millisecond)))

		done := f.startWait(t, context.Background())
		requireStillHeld(t, done, 100*time.Millisecond)
		k.publish(t, filepath.Base(f.holdFile), rfc3339(time.Now().Add(time.Hour)))
		// Well past the first deadline, the renewed one keeps it held.
		requireStillHeld(t, done, 700*time.Millisecond)
		assert.Equal(t, http.StatusServiceUnavailable, f.readyStatus())

		// The agent clears the annotation: kubelet publishes an empty value.
		k.publish(t, filepath.Base(f.holdFile), "")
		require.NoError(t, waitResult(t, done, time.Second))
		s, ok := f.state(t)
		require.True(t, ok)
		assert.False(t, s.Held)
	})
}

func TestInvocationHold_ShutdownDuringHold(t *testing.T) {
	f := newHoldFixture(t, holdCheckInterval)
	f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))

	ctx, cancel := context.WithCancel(context.Background())
	done := f.startWait(t, ctx)
	requireStillHeld(t, done, 200*time.Millisecond)

	cancel()
	cancelled := time.Now()
	err := waitResult(t, done, time.Second)
	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(cancelled), 200*time.Millisecond, "shutdown must not wait for the next re-check")

	s, ok := f.state(t)
	require.True(t, ok)
	assert.False(t, s.Held)
	assert.Equal(t, 0.0, metricValue(t, utilsMetrics.HoldActiveName))
}

func TestInvocationHold_LaterHoldHasNoEffect(t *testing.T) {
	f := newHoldFixture(t, 10*time.Millisecond)
	require.NoError(t, waitResult(t, f.startWait(t, context.Background()), time.Second))

	// A hold that appears after the worker passed the hold point is ignored:
	// there is no drain mode.
	f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
	assert.Equal(t, http.StatusOK, f.readyStatus())
}

func TestInvocationHold_MissingStateDirIsSkipped(t *testing.T) {
	dir := t.TempDir()
	holdFile := filepath.Join(dir, "hold-invocations")
	stateFile := filepath.Join(dir, "absent", "state")
	h := newInvocationHold(holdFile, stateFile)
	h.interval = 10 * time.Millisecond
	require.NoError(t, os.WriteFile(holdFile, []byte(rfc3339(time.Now().Add(200*time.Millisecond))), 0o644))

	require.NoError(t, h.wait(context.Background()))
	_, err := os.Stat(filepath.Dir(stateFile))
	assert.ErrorIs(t, err, os.ErrNotExist, "the state directory must not be created")
}

func TestNewInvocationHoldDefaults(t *testing.T) {
	h := newInvocationHold("", "")
	assert.Equal(t, defaultHoldFile, h.holdFile)
	assert.Equal(t, defaultHoldStateFile, h.stateFile)
	assert.Equal(t, holdCheckInterval, h.interval)
}

// TestIntegrationInvocationHold runs a full worker with a hold file. The hold
// is longer than INFERENCE_READY_TIMEOUT: the worker must not fail on the
// timeout, and must not pull (so inference sees no request) until the
// deadline passes.
func TestIntegrationInvocationHold(t *testing.T) {
	holdDir := t.TempDir()
	stateDir := t.TempDir()
	holdFile := filepath.Join(holdDir, "hold-invocations")
	stateFile := filepath.Join(stateDir, "state")
	env := newIntegrationEnv(t, func(c *Config) {
		c.InferenceReadyTimeout = time.Second
		c.NvsnapHoldFile = holdFile
		c.NvsnapWorkerStateFile = stateFile
	})

	var firstEcho atomic.Int64
	inference := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/echo" {
			firstEcho.CompareAndSwap(0, time.Now().UnixNano())
			w.WriteHeader(http.StatusOK)
			_, _ = io.Copy(w, r.Body)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer inference.Close()
	env.cfg.InferencePort = inference.Listener.Addr().(*net.TCPAddr).Port

	deadline := time.Now().Add(3 * time.Second)
	require.NoError(t, os.WriteFile(holdFile, []byte(rfc3339(deadline)), 0o644))

	req := defaultITRequest()
	env.runWorker(t, itSerial(env.cfg.FunctionVersionId, itScenario{Region: "region-1", WorkerInvokeFunctionRequest: req}))

	echoAt := firstEcho.Load()
	require.NotZero(t, echoAt, "worker never reached inference")
	assert.False(t, time.Unix(0, echoAt).Before(deadline),
		"worker pulled work %s before the hold deadline", deadline.Sub(time.Unix(0, echoAt)))

	b, err := os.ReadFile(stateFile)
	require.NoError(t, err)
	assert.JSONEq(t, `{"held":false}`, string(b))
}

// TestIntegrationShutdownDuringInvocationHold shuts a held worker down: Run
// must return promptly and cleanly, without waiting for the deadline.
func TestIntegrationShutdownDuringInvocationHold(t *testing.T) {
	holdFile := filepath.Join(t.TempDir(), "hold-invocations")
	stateFile := filepath.Join(t.TempDir(), "state")
	env := newIntegrationEnv(t, func(c *Config) {
		c.NvsnapHoldFile = holdFile
		c.NvsnapWorkerStateFile = stateFile
	})
	require.NoError(t, os.WriteFile(holdFile, []byte(rfc3339(time.Now().Add(time.Hour))), 0o644))

	// The metrics listener must start before the hold, so a scrape during
	// the hold sees hold_active=1.
	var metricsStarted atomic.Bool
	var stateAtMetricsStart atomic.Value
	realInitializeMetrics := initializeMetrics
	initializeMetrics = func(root string, nc *nats.Conn) error {
		b, _ := os.ReadFile(stateFile)
		stateAtMetricsStart.Store(string(b))
		metricsStarted.Store(true)
		return realInitializeMetrics(root, nc)
	}
	t.Cleanup(func() { initializeMetrics = realInitializeMetrics })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := NewNVCFWorker(ctx, env.zapLogger, env.cfg)
	require.NoError(t, err)
	require.NoError(t, w.SetupWorkDirs())

	runErr := make(chan error, 1)
	go func() { runErr <- w.Run(false) }()

	require.Eventually(t, func() bool {
		b, err := os.ReadFile(stateFile)
		return err == nil && string(b) != "" && json.Valid(b) && strings.Contains(string(b), `"held":true`)
	}, 10*time.Second, 20*time.Millisecond, "worker never reported held")
	require.True(t, metricsStarted.Load(), "metrics listener not started before the hold")
	assert.Empty(t, stateAtMetricsStart.Load(), "metrics listener started after the hold began")
	assert.Equal(t, 1.0, metricValue(t, utilsMetrics.HoldActiveName))

	w.Shutdown()
	stopped := time.Now()
	select {
	case err := <-runErr:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after shutdown during the hold")
	}
	assert.Less(t, time.Since(stopped), time.Second)
	b, err := os.ReadFile(stateFile)
	require.NoError(t, err)
	assert.JSONEq(t, `{"held":false}`, string(b))
}

// TestInvocationHold_StaleHeldOnReadOnlyMountReadinessMatchesPull restarts a
// worker over an earlier run's held:true on a state volume that is now
// read-only, where the cleanup can neither change the file nor stat it
// (stat fails while readiness can still open and read it). Whatever the
// hold file then says, the worker passes the hold point without holding,
// and readiness must agree with the pull: a pulling worker is never
// reported held.
func TestInvocationHold_StaleHeldOnReadOnlyMountReadinessMatchesPull(t *testing.T) {
	for name, deadline := range map[string]func(f *holdFixture){
		"hold requested": func(f *holdFixture) { f.setDeadline(t, rfc3339(time.Now().Add(time.Hour))) },
		"hold passed":    func(f *holdFixture) { f.setDeadline(t, rfc3339(time.Now().Add(-time.Minute))) },
		"no hold file":   func(f *holdFixture) { require.NoError(t, os.Remove(f.holdFile)) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t, 10*time.Millisecond)
			f.setDeadline(t, rfc3339(time.Now().Add(time.Hour)))
			require.NoError(t, os.WriteFile(f.stateFile, []byte(`{"held":true}`), 0o644)) // the earlier run's
			real := stateOps.Load()
			stateOps.Store(&stateFileOps{
				write:  func(string, any) error { return fs.ErrPermission },
				remove: func(string) error { return fs.ErrPermission },
				stat:   func(string) (os.FileInfo, error) { return nil, fs.ErrPermission },
			})
			t.Cleanup(func() { stateOps.Store(real) })
			f.restart(10 * time.Millisecond)
			deadline(f)
			done := f.startWaitChan(t)
			require.Eventually(t, func() bool { return !pullBlocked(t, done, 0) }, 2*time.Second, 10*time.Millisecond,
				"the worker never passed the hold point")
			s, ok := f.state(t)
			require.True(t, ok && s.Held, "the stale held:true must still be on disk for this case")
			f.requireReadinessMatchesPull(t, done, false, "pulling over a stale held:true")
		})
	}
}
