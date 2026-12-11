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
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	utilsMetrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-utils/worker/metrics"
)

const (
	// defaultHoldFile is where a platform agent (nvsnap) publishes an
	// invocation hold deadline through a downward API volume. The file does
	// not exist unless the agent's admission webhook mounted it.
	defaultHoldFile = "/var/run/nvsnap/hold/hold-invocations"
	// defaultHoldStateFile is where the worker reports whether it is held.
	// Its directory does not exist unless the agent mounted it.
	defaultHoldStateFile = "/var/run/nvsnap/worker/state"
	// holdCheckInterval is how often the hold file is re-read while held.
	holdCheckInterval = time.Second
	// maxHoldFileBytes bounds the hold file and the state file. An RFC3339
	// timestamp, and the state JSON, are well under this; a larger file is
	// malformed and means no hold.
	maxHoldFileBytes = 256
)

// invocationHold keeps the worker from pulling its first request while a
// platform agent captures the instance.
//
// The agent publishes an RFC3339 deadline in holdFile. Before its first pull,
// the worker waits while that deadline is in the future and reports NotReady,
// so the instance does not serve. The hold fails open: a missing, empty,
// malformed or past deadline means no hold. Once the worker has passed the
// hold point the file is never read again, so a later hold has no effect.
//
// The state file is the one record of whether the worker is held, and both
// readiness and the pull gate follow it:
//   - wait blocks the pull only after held:true is written. If it cannot be
//     written (no state directory, write error), wait does not hold: the hold
//     is an optimization, and a failure falls back to normal behavior.
//   - On release wait writes held:false before the pull starts; if that
//     fails it removes the file.
//   - Readiness reads the file on every probe until the worker passes the
//     hold point. A missing or unreadable file means not held.
//   - Once wait returns the worker pulls, so readiness never reports it held
//     again, whatever the file still says: a held:true this process could
//     not clean up (a read-only volume that also fails the stat) cannot
//     withhold readiness from a pulling worker.
//   - Before the hold point, a stale held:true from an earlier run that the
//     constructor cannot remove is recorded in ignored, and readiness treats
//     exactly that file as not held.
//
// When holdFile does not exist the hold is a no-op: no wait, no state file
// (a stale one from an earlier run is removed), and readiness is unchanged.
type invocationHold struct {
	holdFile  string
	stateFile string
	interval  time.Duration
	now       func() time.Time
	// logFields identify the function in every hold log line.
	logFields []zap.Field
	// ignored is a state file that could not be cleaned up. It only ever
	// makes readiness more open: readiness ignores that exact file (same
	// inode, size and mtime); a newly written state file is a new inode.
	ignored atomic.Pointer[os.FileInfo]
	// passed is set when wait returns: the worker pulls from then on, and
	// readiness no longer reads the state file.
	passed atomic.Bool
}

// stateFileOps change the state file. Tests swap them to fail the way a
// read-only volume does, which a chmod cannot do for root.
type stateFileOps struct {
	write  func(path string, v any) error
	remove func(path string) error
	stat   func(path string) (os.FileInfo, error)
}

var stateOps = func() *atomic.Pointer[stateFileOps] {
	p := new(atomic.Pointer[stateFileOps])
	p.Store(&stateFileOps{write: writeFileAtomic, remove: os.Remove, stat: os.Stat})
	return p
}()

// errNoStateDir means the state directory does not exist: the agent is not
// present, nothing is written, and the worker does not hold.
var errNoStateDir = errors.New("invocation hold: state directory does not exist")

// holdState is the JSON the worker writes to the state file.
type holdState struct {
	Held  bool   `json:"held"`
	Since string `json:"since,omitempty"`
}

func newInvocationHold(holdFile, stateFile string, logFields ...zap.Field) *invocationHold {
	if holdFile == "" {
		holdFile = defaultHoldFile
	}
	if stateFile == "" {
		stateFile = defaultHoldStateFile
	}
	h := &invocationHold{
		holdFile:  holdFile,
		stateFile: stateFile,
		interval:  holdCheckInterval,
		now:       time.Now,
		logFields: logFields,
	}
	// A state file present at process start is from an earlier run of this
	// worker: this one has not held yet.
	h.discardState()
	return h
}

// log returns the global logger with the function identity attached. The
// global logger is read at call time so a logger installed later is used.
func (h *invocationHold) log() *zap.Logger {
	return zap.L().With(h.logFields...)
}

// deadline returns the hold deadline if the hold file holds one in the
// future. The file is opened by path on every call: kubelet updates a
// downward API file by swapping a symlink, so a held descriptor goes stale.
func (h *invocationHold) deadline() (time.Time, bool) {
	f, err := os.Open(h.holdFile)
	if err != nil {
		return time.Time{}, false
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxHoldFileBytes+1))
	if err != nil || len(b) > maxHoldFileBytes {
		return time.Time{}, false
	}
	d, err := time.Parse(time.RFC3339, strings.TrimSpace(string(b)))
	if err != nil || !d.After(h.now()) {
		return time.Time{}, false
	}
	return d, true
}

// held reports whether the worker is held: before the hold point, as the
// state file records it.
func (h *invocationHold) held() bool {
	if h.passed.Load() {
		return false
	}
	f, err := os.Open(h.stateFile)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	if fi, err := f.Stat(); err != nil || h.isIgnored(fi) {
		return false
	}
	b, err := io.ReadAll(io.LimitReader(f, maxHoldFileBytes+1))
	if err != nil || len(b) > maxHoldFileBytes {
		return false
	}
	var s holdState
	if err := json.Unmarshal(b, &s); err != nil {
		return false
	}
	return s.Held
}

// readyHandler wraps the worker's readiness handler. While the state file
// records the worker as held it answers 503, without consulting the
// inference health checks; otherwise it defers to next.
func (h *invocationHold) readyHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.held() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"Unavailable","reason":"invocation hold"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// wait blocks while a hold is in force, re-reading the hold file every
// interval. It returns nil when the hold ends or there is none, and
// ctx.Err() if ctx ends first. However it returns, the worker has passed
// the hold point: readiness no longer reports it held.
func (h *invocationHold) wait(ctx context.Context) error {
	defer h.passed.Store(true)
	if _, err := os.Stat(h.holdFile); err != nil {
		// No hold file: the platform agent is not present, or it removed
		// the deadline. Remove any state an earlier, killed run left.
		h.discardState()
		return nil
	}
	deadline, ok := h.deadline()
	if !ok {
		h.release()
		return nil
	}

	start := h.now()
	if err := h.writeState(holdState{Held: true, Since: start.UTC().Format(time.RFC3339)}); err != nil {
		// Readiness cannot report the hold, so do not hold: fall back to
		// normal behavior.
		h.log().Warn("invocation hold: not holding, the held state could not be recorded",
			zap.Time("deadline", deadline), zap.String("state_file", h.stateFile), zap.Error(err))
		return nil
	}
	utilsMetrics.HoldActiveGauge.Set(1)
	h.log().Info("invocation hold: waiting before pulling work",
		zap.Time("deadline", deadline),
		zap.String("hold_file", h.holdFile))

	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	var err error
	reason := ""
	for reason == "" {
		select {
		case <-ctx.Done():
			err = ctx.Err()
			reason = "shutdown"
		case <-ticker.C:
			if d, ok := h.deadline(); ok {
				deadline = d
			} else if h.now().Before(deadline) {
				reason = "cleared"
			} else {
				reason = "expired"
			}
		}
	}

	heldFor := h.now().Sub(start)
	utilsMetrics.HoldActiveGauge.Set(0)
	utilsMetrics.HoldSecondsCounter.Add(heldFor.Seconds())
	h.release()
	h.log().Info("invocation hold: released",
		zap.String("reason", reason),
		zap.Time("deadline", deadline),
		zap.Duration("held", heldFor))
	return err
}

// release records that the worker is not held. If {"held":false} cannot be
// written it discards the state file, so a failed write cannot leave
// readiness withheld after the worker starts pulling.
func (h *invocationHold) release() {
	if err := h.writeState(holdState{Held: false}); err != nil && !errors.Is(err, errNoStateDir) {
		h.discardState()
	}
}

// discardState removes the state file. A missing file is not an error. If
// the file cannot be removed, readiness ignores it from now on.
func (h *invocationHold) discardState() {
	err := stateOps.Load().remove(h.stateFile)
	if err == nil || errors.Is(err, os.ErrNotExist) {
		return
	}
	h.log().Error("invocation hold: failed to remove state; readiness ignores it",
		zap.String("file", h.stateFile), zap.Error(err))
	if fi, err := stateOps.Load().stat(h.stateFile); err == nil {
		h.ignored.Store(&fi)
	}
}

// isIgnored reports whether fi is the state file discardState could not
// remove, unchanged since.
func (h *invocationHold) isIgnored(fi os.FileInfo) bool {
	p := h.ignored.Load()
	if p == nil {
		return false
	}
	ign := *p
	return os.SameFile(ign, fi) && fi.Size() == ign.Size() && fi.ModTime().Equal(ign.ModTime())
}

// writeState replaces the state file atomically (temp file + rename). If the
// state directory does not exist the agent is not present, nothing is
// written, and it returns errNoStateDir. It returns the error of a failed
// write, after logging it.
func (h *invocationHold) writeState(s holdState) error {
	dir := filepath.Dir(h.stateFile)
	if _, err := os.Stat(dir); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			h.log().Warn("invocation hold: state directory unavailable", zap.String("dir", dir), zap.Error(err))
			return err
		}
		return errNoStateDir
	}
	if err := stateOps.Load().write(h.stateFile, s); err != nil {
		h.log().Warn("invocation hold: failed to write state", zap.String("file", h.stateFile), zap.Error(err))
		return err
	}
	return nil
}

func writeFileAtomic(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op after a successful rename
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
