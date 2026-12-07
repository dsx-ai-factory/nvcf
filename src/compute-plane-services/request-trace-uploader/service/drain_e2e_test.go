// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/backendtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/service"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

// startDraining runs an uploader with one closed segment until its first
// submit, then cancels its context as SIGTERM would. It returns the spool,
// the fake backend, the path that was active at SIGTERM, when SIGTERM came,
// and a channel that gets Run's result.
func startDraining(t *testing.T, drain, quiet string) (*uploadertest.Spool, *backendtest.Fake, string, time.Time, <-chan error) {
	t.Helper()
	return startDrainingWith(t, map[string]string{config.EnvDrainTimeout: drain, config.EnvDrainQuiet: quiet})
}

// startDrainingEvery is startDraining with the status interval set.
func startDrainingEvery(t *testing.T, drain, quiet, status string) (*uploadertest.Spool, *backendtest.Fake, string, time.Time, <-chan error) {
	t.Helper()
	return startDrainingWith(t, map[string]string{config.EnvDrainTimeout: drain, config.EnvDrainQuiet: quiet, config.EnvStatusInterval: status})
}

// startDrainingWith is startDraining with any settings; scans and polls
// wait an hour unless env sets them.
func startDrainingWith(t *testing.T, env map[string]string) (*uploadertest.Spool, *backendtest.Fake, string, time.Time, <-chan error) {
	t.Helper()
	return startDrainingAfter(t, env, nil)
}

// startDrainingAfter is startDrainingWith that calls beforeStop, when set,
// after the first submit and just before SIGTERM.
func startDrainingAfter(t *testing.T, env map[string]string, beforeStop func(*uploadertest.Spool)) (*uploadertest.Spool, *backendtest.Fake, string, time.Time, <-chan error) {
	t.Helper()
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	active := filepath.Join(spool.Dir, config.DefaultSegmentPrefix+".000001.jsonl.gz")
	fake := backendtest.NewFake()
	listener, _ := listen(t)
	settings := map[string]string{config.EnvScanInterval: "1h", config.EnvStatusInterval: "1h"}
	for name, value := range env {
		settings[name] = value
	}
	uploader := newUploader(t, spool, fake, service.Options{Listener: listener}, settings)
	cancel, done := startRun(t, uploader)
	waitFor(t, "the first submit", func() bool { return len(fake.Jobs()) == 1 })
	if beforeStop != nil {
		beforeStop(spool)
	}
	cancel()
	return spool, fake, active, time.Now(), done
}

// startRun starts Run and returns the cancel that stands for SIGTERM
// and the channel Run's result arrives on. Cleanups run last in, first
// out, so a failed test waits for Run to return before newUploader's
// cleanup closes the uploader.
func startRun(t *testing.T, uploader *service.Uploader) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- uploader.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	return cancel, done
}

func waitRun(t *testing.T, done <-chan error, within time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(within):
		t.Fatalf("Run() did not return within %v", within)
	}
}

func TestDrainExportsASegmentThatClosesAfterSIGTERM(t *testing.T) {
	spool, fake, active, _, done := startDraining(t, "10s", "3s")

	// The frontend keeps serving through its own stop delay and rolls a
	// second after SIGTERM: the segment active at SIGTERM is closed now.
	time.Sleep(time.Second)
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("after-sigterm", 2)).Bytes())
	waitRun(t, done, 15*time.Second)

	if got := len(fake.Jobs()); got != 2 {
		t.Fatalf("jobs = %d, want 2: the segment that closed during the drain was not sent", got)
	}
	if !gone(active) {
		t.Fatal("the segment that closed during the drain was left on the spool")
	}
}

func TestDrainEndsAboutTheQuietWindowAfterSIGTERMOnAnIdleSpool(t *testing.T) {
	logs := captureLogs(t)
	_, _, _, stopped, done := startDraining(t, "10s", "1s")
	waitRun(t, done, 15*time.Second)

	elapsed := time.Since(stopped)
	if elapsed < 900*time.Millisecond || elapsed > 4*time.Second {
		t.Fatalf("drain took %v, want about the 1 s quiet window", elapsed)
	}
	if !strings.Contains(logs.String(), `"until":"quiet"`) {
		t.Fatalf("logs = %s, want the drain to say it ended on a quiet spool", logs)
	}
}

func TestDrainEndsWithinTheDrainTimeoutWhileTheFrontendKeepsWriting(t *testing.T) {
	logs := captureLogs(t)
	_, _, active, stopped, done := startDraining(t, "3s", "1s")

	// The frontend keeps appending to its active segment and never rolls.
	stopWriting := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopWriting:
				return
			case <-ticker.C:
			}
			file, err := os.OpenFile(active, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				return
			}
			_, _ = file.Write(uploadertest.NewSegment().Member(uploadertest.RequestEnd("more", 9)).Bytes())
			_ = file.Close()
		}
	}()
	t.Cleanup(func() { close(stopWriting); <-writerDone })
	waitRun(t, done, 10*time.Second)

	// The wait for quiet stops a quiet window before the drain timeout, so
	// the final pass keeps that time.
	elapsed := time.Since(stopped)
	if elapsed < 1800*time.Millisecond || elapsed > 4*time.Second {
		t.Fatalf("drain took %v, want it to keep going for about 2 s and end within the 3 s drain timeout", elapsed)
	}
	if !strings.Contains(logs.String(), `"until":"deadline"`) {
		t.Fatalf("logs = %s, want the drain to say it stopped waiting at its deadline", logs)
	}
	if gone(active) {
		t.Fatal("the active segment was deleted")
	}
}

// Polling and cleanup keep their interval during the wait, so an export
// that finishes frees its spool space at once, not at the final pass.
func TestDrainConfirmsAndCleansUpWhileItWaitsForQuiet(t *testing.T) {
	spool, _, active, stopped, done := startDrainingEvery(t, "15s", "6s", "1s")

	time.Sleep(500 * time.Millisecond)
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("after-sigterm", 2)).Bytes())
	for !gone(active) && time.Since(stopped) <= 5*time.Second {
		time.Sleep(50 * time.Millisecond)
	}
	// Checked after the segment is gone too, so a slow test goroutine that
	// first looks after the final pass cannot pass.
	if elapsed := time.Since(stopped); !gone(active) || elapsed > 5*time.Second {
		t.Fatalf("segment deleted %v, %v after SIGTERM; want it confirmed and deleted at the status interval, within 5 s", gone(active), elapsed)
	}
	select {
	case <-done:
		t.Fatal("Run() returned already, want the segment deleted while the drain still waits for quiet")
	default:
	}
	waitRun(t, done, 20*time.Second)
}

// Traffic can pause for longer than the quiet window while the frontend
// is still in its stop delay. The minimum wait keeps the drain going, so a
// segment that closes after the pause is sent.
func TestDrainMinWaitOutlastsAPauseLongerThanTheQuietWindow(t *testing.T) {
	spool, fake, active, stopped, done := startDrainingWith(t, map[string]string{
		config.EnvDrainTimeout: "10s",
		config.EnvDrainQuiet:   "1s",
		config.EnvDrainMinWait: "6s",
	})

	// The pause is longer than the quiet window and well inside the
	// minimum wait, so a slow test goroutine still rolls in time.
	time.Sleep(2500 * time.Millisecond)
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("after-pause", 2)).Bytes())
	waitRun(t, done, 15*time.Second)

	if got := len(fake.Jobs()); got != 2 {
		t.Fatalf("jobs = %d, want 2: the segment that closed after the pause was not sent", got)
	}
	if !gone(active) {
		t.Fatal("the segment that closed after the pause was left on the spool")
	}
	if elapsed := time.Since(stopped); elapsed < 5900*time.Millisecond {
		t.Fatalf("drain took %v, want it to last at least the 6 s minimum wait", elapsed)
	}
}

func TestDrainMinWaitHoldsAnIdleDrainUntilItEnds(t *testing.T) {
	_, _, _, stopped, done := startDrainingWith(t, map[string]string{
		config.EnvDrainTimeout: "10s",
		config.EnvDrainQuiet:   "1s",
		config.EnvDrainMinWait: "3s",
	})
	waitRun(t, done, 15*time.Second)

	if elapsed := time.Since(stopped); elapsed < 2900*time.Millisecond || elapsed > 6*time.Second {
		t.Fatalf("drain took %v, want it to end soon after the 3 s minimum wait", elapsed)
	}
}

// A spool that cannot be listed says nothing about whether the frontend
// still writes, so failed scans never count as quiet: the wait runs to its
// deadline.
func TestDrainDoesNotEndOnQuietWhileTheSpoolCannotBeScanned(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root lists a directory without read permission")
	}
	logs := captureLogs(t)
	// From just before SIGTERM, files stay reachable by path, so the
	// journal keeps working, but the spool can no longer be listed.
	_, _, _, stopped, done := startDrainingAfter(t, map[string]string{
		config.EnvDrainTimeout: "4s",
		config.EnvDrainQuiet:   "1s",
	}, func(spool *uploadertest.Spool) {
		if err := os.Chmod(spool.Dir, 0o300); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(spool.Dir, 0o700) })
	})
	waitRun(t, done, 10*time.Second)

	if elapsed := time.Since(stopped); elapsed < 2800*time.Millisecond {
		t.Fatalf("drain took %v, want it to wait until about 3 s, one quiet window before the 4 s drain timeout", elapsed)
	}
	if !strings.Contains(logs.String(), `"until":"deadline"`) {
		t.Fatalf("logs = %s, want the wait to end at its deadline, not on quiet", logs)
	}
}

// A submit that stalls near the end of the wait for quiet is cut off at the
// wait's deadline, so the final pass keeps its time and sends a segment
// that closed while the submit stalled.
func TestDrainKeepsTheFinalPassTimeWhenASubmitStallsAtTheEndOfTheWait(t *testing.T) {
	logs := captureLogs(t)
	spool, fake, _, _, done := startDrainingWith(t, map[string]string{
		config.EnvDrainTimeout: "9s",
		config.EnvDrainQuiet:   "3s",
		config.EnvDrainMinWait: "5500ms",
	})
	// The next create stalls until its context ends.
	fake.Script(backendtest.SubmitStep{Delay: time.Hour})

	// The wait for quiet ends 6 s after SIGTERM. A roll between 3 s and
	// the 5.5 s minimum wait restarts the quiet window too late for it to
	// end the wait on quiet, so the wait runs to its deadline; the roll at
	// 4.25 s leaves 1.25 s either side.
	time.Sleep(4250 * time.Millisecond)
	stalled := spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("stalled", 2)).Bytes())
	// The wait's next round starts the stalled create; this segment closes
	// while it stalls.
	waitFor(t, "the stalled create", func() bool { return fake.SubmitCalls() == 2 })
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("during-the-stall", 3)).Bytes())
	waitRun(t, done, 15*time.Second)

	if !gone(stalled) {
		t.Fatal("the segment that closed while a create stalled was left on the spool: the final pass had no time left")
	}
	// The uploader stopped the create, so it is not a destination timeout,
	// which would count toward holding the destination.
	if !strings.Contains(logs.String(), "reason=interrupted") || strings.Contains(logs.String(), "reason=timeout") {
		t.Fatalf("logs = %s, want the stopped create reported as interrupted, not as a timeout", logs)
	}
}

// A poll still running when the wait for quiet ends is stopped then, so
// the final pass polls again with its own time and confirms the job.
func TestDrainStopsAPollStillRunningWhenTheWaitEnds(t *testing.T) {
	spool, closed := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	fake := backendtest.NewFake()
	// The first status call hangs until its context ends; the next succeeds.
	fake.Script(backendtest.SubmitStep{Statuses: []backendtest.StatusStep{{Delay: time.Hour}, {Status: backend.StatusSucceeded}}})
	listener, _ := listen(t)
	uploader := newUploader(t, spool, fake, service.Options{Listener: listener}, map[string]string{
		config.EnvScanInterval:   "1h",
		config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout:   "4s",
		config.EnvDrainQuiet:     "1s",
	})
	cancel, done := startRun(t, uploader)
	// The poll that runs after the first scan hangs.
	waitFor(t, "the first status call", func() bool { return len(fake.Jobs()) == 1 && fake.Jobs()[0].StatusCalls == 1 })
	cancel()
	waitRun(t, done, 10*time.Second)

	if !gone(closed[0]) {
		t.Fatal("the segment was left on the spool: the hung poll held the final pass until the drain timeout")
	}
}

// A create that fails transiently during the drain is sent again once its
// retry delay has passed, within the drain.
func TestDrainSendsAgainASegmentWhoseCreateFailedTransiently(t *testing.T) {
	spool, fake, active, _, done := startDraining(t, "10s", "3s")
	fake.Script(backendtest.SubmitStep{Outcome: backendtest.Refuse, Err: &backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeSegment, Reason: backend.ReasonRejected}})

	time.Sleep(500 * time.Millisecond)
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("after-sigterm", 2)).Bytes())
	waitRun(t, done, 15*time.Second)

	if got := fake.SubmitCalls(); got != 3 {
		t.Fatalf("submit calls = %d, want 3: the first create, the one that failed, and its retry", got)
	}
	if !gone(active) {
		t.Fatal("the segment whose create failed transiently during the drain was left on the spool")
	}
}

// A create that a scan started before SIGTERM and that stalls is cut off
// at the end of the wait for quiet too, so the final pass keeps its time
// and sends a segment that closed while the create stalled.
func TestDrainKeepsTheFinalPassTimeWhenACreateFromBeforeSIGTERMStalls(t *testing.T) {
	spool, _ := spoolWith(t, []string{uploadertest.RequestEnd("a", 1)})
	fake := backendtest.NewFake()
	// The first create stalls until its context ends.
	fake.Script(backendtest.SubmitStep{Delay: time.Hour})
	listener, _ := listen(t)
	uploader := newUploader(t, spool, fake, service.Options{Listener: listener}, map[string]string{
		config.EnvScanInterval:   "1h",
		config.EnvStatusInterval: "1h",
		config.EnvDrainTimeout:   "4s",
		config.EnvDrainQuiet:     "1s",
	})
	cancel, done := startRun(t, uploader)
	waitFor(t, "the first create to start", func() bool { return fake.SubmitCalls() == 1 })

	cancel()
	// The writer rolls while the create stalls.
	closedDuringStall := filepath.Join(spool.Dir, config.DefaultSegmentPrefix+".000001.jsonl.gz")
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("during-the-stall", 2)).Bytes())
	waitRun(t, done, 10*time.Second)

	if !gone(closedDuringStall) {
		t.Fatal("the segment that closed while a create from before SIGTERM stalled was left on the spool: the final pass had no time left")
	}
}
