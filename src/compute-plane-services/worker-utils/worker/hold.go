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
// The state file is the one record of whether the worker is held: wait is
// its only writer, and readiness reads it on every probe. Readiness keeps no
// state of its own, so after a worker restart on the same state volume the
// two cannot disagree. A missing or unreadable state file means not held.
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
}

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
	return &invocationHold{
		holdFile:  holdFile,
		stateFile: stateFile,
		interval:  holdCheckInterval,
		now:       time.Now,
		logFields: logFields,
	}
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

// held reports whether the state file records the worker as held.
func (h *invocationHold) held() bool {
	f, err := os.Open(h.stateFile)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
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
// ctx.Err() if ctx ends first.
func (h *invocationHold) wait(ctx context.Context) error {
	if _, err := os.Stat(h.holdFile); err != nil {
		// No hold file: the platform agent is not present, or it removed
		// the deadline. Remove any state an earlier, killed run left.
		h.removeState()
		return nil
	}
	deadline, ok := h.deadline()
	if !ok {
		h.release()
		return nil
	}

	start := h.now()
	_ = h.writeState(holdState{Held: true, Since: start.UTC().Format(time.RFC3339)})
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
// written it removes the state file, which also means not held, so a failed
// write cannot leave readiness withheld after the worker starts pulling.
func (h *invocationHold) release() {
	if err := h.writeState(holdState{Held: false}); err != nil {
		h.removeState()
	}
}

// removeState removes the state file. A missing file is not an error.
func (h *invocationHold) removeState() {
	if err := os.Remove(h.stateFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		h.log().Error("invocation hold: failed to remove state", zap.String("file", h.stateFile), zap.Error(err))
	}
}

// writeState replaces the state file atomically (temp file + rename). If the
// state directory does not exist the agent is not present and nothing is
// written. It returns the error of a failed write, after logging it.
func (h *invocationHold) writeState(s holdState) error {
	dir := filepath.Dir(h.stateFile)
	if _, err := os.Stat(dir); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			h.log().Warn("invocation hold: state directory unavailable", zap.String("dir", dir), zap.Error(err))
		}
		return nil
	}
	if err := writeFileAtomic(h.stateFile, s); err != nil {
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
