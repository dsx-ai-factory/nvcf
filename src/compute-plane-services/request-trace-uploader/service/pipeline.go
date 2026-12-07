// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/segment"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/telemetry"
)

const (
	// defaultLane names the journal destination of a backend that declares
	// none. The journal needs a non-empty name; the backend sees "".
	defaultLane = "default"
	// strandedPollInterval paces polls of a job past its max age.
	strandedPollInterval = 30 * time.Minute
	// Bounded reason codes recorded in the journal and on counters.
	reasonTooLarge      = "too_large"
	reasonRejected      = "rejected"
	reasonRetained      = "retained"
	reasonSourceMissing = "source_missing"
)

func laneOf(destination backend.Destination) string {
	if destination == "" {
		return defaultLane
	}
	return string(destination)
}

func (u *Uploader) destinationOf(lane string) backend.Destination {
	if lane == defaultLane && len(u.caps.Destinations) == 0 {
		return ""
	}
	return backend.Destination(lane)
}

// Pass runs one full round: it reads and prepares every new closed segment,
// batches and submits what is prepared, sends again what is due, polls every
// open job, and cleans up what is confirmed. The first call also runs the
// startup steps Run runs, so a test can drive the pipeline one pass at a
// time.
func (u *Uploader) Pass(ctx context.Context) error {
	return u.pass(ctx, true)
}

// scan is the pass Run repeats on the scan interval. It does not poll: Run
// polls on the status interval, so a short scan interval never shortens it.
func (u *Uploader) scan(ctx context.Context) error {
	return u.pass(ctx, false)
}

func (u *Uploader) pass(ctx context.Context, poll bool) error {
	if err := u.start(ctx); err != nil {
		return err
	}
	var errs []error
	errs = append(errs, u.locked(&u.intakeMu, func() error {
		return u.locked(&u.submitMu, func() error { u.enforceDiskBounds(); return u.reprepareStale() })
	}))
	if !u.draining.Load() {
		errs = append(errs, u.locked(&u.intakeMu, func() error { return u.intakeSubmitting(ctx) }))
	}
	errs = append(errs, u.locked(&u.submitMu, func() error { return errors.Join(u.submitPrepared(ctx), u.resend(ctx)) }))
	if poll {
		errs = append(errs, u.locked(&u.pollMu, func() error { return u.pollRound(ctx) }))
	}
	errs = append(errs, u.locked(&u.cleanupMu, func() error { return u.cleanupRound(ctx) }))
	u.housekeeping()
	return errors.Join(errs...)
}

func (u *Uploader) locked(mu *sync.Mutex, run func() error) error {
	mu.Lock()
	defer mu.Unlock()
	return run()
}

// Poll polls every open job once and cleans up what is confirmed. Run calls
// it on the status interval, apart from passes; it takes no lock a submit
// holds, so a slow submit or a hold never delays a confirmation.
func (u *Uploader) Poll(ctx context.Context) error {
	if err := u.start(ctx); err != nil {
		return err
	}
	return errors.Join(
		u.locked(&u.pollMu, func() error { return u.pollRound(ctx) }),
		u.locked(&u.cleanupMu, func() error { return u.cleanupRound(ctx) }),
	)
}

// drain scans the spool one last time, so a segment that closed after the
// last scan is not left behind, submits what is prepared and what is due
// again, polls once more and cleans up. ctx carries the drain timeout; what it cuts short stays in
// the journal and on the spool for the next start.
func (u *Uploader) drain(ctx context.Context) error {
	return errors.Join(
		u.takeClosed(ctx),
		u.locked(&u.pollMu, func() error { return u.pollRound(ctx) }),
		u.locked(&u.cleanupMu, func() error { return u.cleanupRound(ctx) }),
	)
}

// takeClosed reads every closed segment, draining or not, submits what is
// prepared, and sends again what is due. The scan loop that resends has
// stopped by the drain, so a create that failed transiently during the
// drain is retried here once its delay has passed.
func (u *Uploader) takeClosed(ctx context.Context) error {
	return errors.Join(
		u.locked(&u.intakeMu, func() error { return u.intake(ctx, true) }),
		u.locked(&u.submitMu, func() error { return errors.Join(u.submitPrepared(ctx), u.resend(ctx)) }),
	)
}

// drainTick paces the drain's rounds while it waits for the spool to go
// quiet.
const drainTick = time.Second

// awaitQuiet runs before the final drain pass. The frontend keeps serving,
// and writing segments, for a while after the uploader gets SIGTERM, so
// awaitQuiet keeps taking and submitting the segments that close until the
// minimum wait has passed since SIGTERM and the active segments have not
// changed for the quiet window. It stops waiting a
// quiet window before the drain timeout, keeping that time for the final
// pass, or when ctx ends. A take or submit still running at that deadline
// is cut off there, and no round starts at or after it, so neither can use
// the final pass's time. Run keeps
// polling on the status interval meanwhile.
func (u *Uploader) awaitQuiet(ctx context.Context, began time.Time) {
	quiet := u.cfg.DrainQuiet
	if quiet <= 0 {
		return
	}
	deadline := began.Add(u.cfg.DrainTimeout - quiet)
	// A cancel, not a context deadline: a call cut off here is reported as
	// interrupted, as at the drain timeout, not as a destination timeout.
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := time.AfterFunc(time.Until(deadline), cancel)
	defer stop.Stop()
	// A pause in traffic while the frontend still serves is not quiet.
	earliest := began.Add(u.cfg.DrainMinWait)
	tick := min(drainTick, quiet/2)
	until := "deadline"
	// over is checked before each spool read: a read started at or past
	// the deadline would spend the final pass's time. The clock is checked
	// as well as wait, whose cancel may not have run yet.
	over := func() bool {
		if ctx.Err() != nil {
			until = "cut_short"
			return true
		}
		return wait.Err() != nil || !time.Now().Before(deadline)
	}
	var still stillness
	if !over() {
		still.observe(u.activeState())
	}
	for !over() {
		if err := u.takeClosed(wait); err != nil && wait.Err() == nil {
			slog.Warn("take segments closed during the drain", "error", safeError(err))
		}
		if over() {
			break
		}
		still.observe(u.activeState())
		now := time.Now()
		if still.stillFor(now) >= quiet && !now.Before(earliest) {
			until = "quiet"
			break
		}
		untilQuiet := max(quiet-still.stillFor(now), earliest.Sub(now))
		timer := time.NewTimer(min(tick, deadline.Sub(now), untilQuiet))
		select {
		case <-wait.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	slog.Info("drain stopped waiting for the spool to go quiet", "until", until, "waited_seconds", time.Since(began).Seconds())
}

// stillness tracks how long the active segments have stayed unchanged
// across the drain's scans.
type stillness struct {
	state string
	// valid says the last scan succeeded. An empty state is also what a
	// spool with no active segment gives, so it cannot mark a failure.
	valid bool
	since time.Time
	// now is the clock; nil uses time.Now. Tests set it.
	now func() time.Time
}

// observe records one scan of the active segments. A scan that failed says
// nothing about the writer, so it stops the window; the next successful
// scan starts a new one, as a change does.
func (s *stillness) observe(state string, err error) {
	if err != nil {
		s.valid = false
		return
	}
	if !s.valid || state != s.state {
		s.state, s.valid, s.since = state, true, s.clock()
	}
}

// stillFor is how long successful scans have shown the active segments
// unchanged at now, or zero when the last scan failed.
func (s *stillness) stillFor(now time.Time) time.Duration {
	if !s.valid {
		return 0
	}
	return now.Sub(s.since)
}

func (s *stillness) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// activeState names the active segments with their sizes and modification
// times. It changes when the frontend writes to its active segment or rolls
// to a new one, which also closes a segment. It reads only the active
// segments, so a large closed backlog costs the drain no extra stats. As in
// a full scan, a segment that vanished or is no longer a regular file is
// left out, and any other read failure fails the observation.
func (u *Uploader) activeState() (string, error) {
	paths, err := segment.ActivePaths(u.cfg.SourceDir, u.cfg.Prefixes())
	if err != nil {
		return "", err
	}
	var state strings.Builder
	for _, path := range paths {
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("stat active request trace segment: %w", err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		fmt.Fprintf(&state, "%s|%d|%d\n", path, info.Size(), info.ModTime().UnixNano())
	}
	return state.String(), nil
}

// housekeeping drops old tombstones and refreshes the spool gauges.
func (u *Uploader) housekeeping() {
	if _, err := u.store.Sweep(); err != nil {
		slog.Warn("sweep the journal", "error", safeError(err))
	}
	segments := u.store.Segments()
	quarantined := 0
	for _, seg := range segments {
		if seg.State == journal.StateQuarantined {
			quarantined++
		}
	}
	u.updateSpoolGauges(pendingCandidates(segments))
	u.metrics.Set(telemetry.QuarantinedSegments, float64(quarantined), nil)
}

func (u *Uploader) countAuth(fault backend.Fault) {
	if fault.Reason == backend.ReasonAuth {
		u.metrics.Add(telemetry.AuthFailures, 1, telemetry.Labels{"stage": "api"})
	}
}

// errorClass is the bounded code the journal records for a fault.
func errorClass(fault backend.Fault) string {
	if fault.Reason != "" {
		return string(fault.Reason)
	}
	return reasonRejected
}

// faultText describes a fault without its cause, which can carry remote
// text, ids or paths.
func faultText(fault backend.Fault) string {
	return fmt.Sprintf("class=%s scope=%s reason=%s", fault.Class, fault.Scope, fault.Reason)
}

// withTimeout bounds one backend call, so a call that stalls does not hold
// the pass. Zero leaves the call bounded only by ctx.
func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// removeFile deletes path and syncs its directory, so the delete survives a
// power loss before the caller records it. A file already gone is not an
// error; its directory is still synced, since an earlier delete may not be
// durable yet.
func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("open directory for sync: %w", err)
	}
	syncErr := dir.Sync()
	if err := errors.Join(syncErr, dir.Close()); err != nil {
		return fmt.Errorf("sync directory: %w", err)
	}
	return nil
}

// safeError describes err for a log line without the paths that file
// system errors carry.
func safeError(err error) string {
	if err == nil {
		return ""
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var parts []string
		for _, e := range joined.Unwrap() {
			if e != nil {
				parts = append(parts, safeError(e))
			}
		}
		return strings.Join(parts, "; ")
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Op + ": " + pathErr.Err.Error()
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return linkErr.Op + ": " + linkErr.Err.Error()
	}
	return err.Error()
}
