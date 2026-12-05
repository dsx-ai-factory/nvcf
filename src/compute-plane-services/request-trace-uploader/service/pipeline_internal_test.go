// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend/backendtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/retry"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/journal"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/uploadertest"
)

// newInternalUploader builds an uploader on spool, with fast fault waits,
// that the test closes when it ends.
func newInternalUploader(t *testing.T, spool *uploadertest.Spool, client backend.Client) *Uploader {
	t.Helper()
	secrets := filepath.Join(t.TempDir(), "secrets.json")
	if err := os.WriteFile(secrets, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{config.EnvSourceDir: spool.Dir, config.EnvBackend: string(config.BackendDebug), config.EnvSecretsFile: secrets}
	cfg, err := config.LoadStrict(func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	faults := retry.DefaultConfig()
	faults.Transient = retry.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}
	faults.ResumeJitter = 0
	u, err := NewUploader(cfg, client, Options{Faults: &faults})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })
	return u
}

// A batch that was recorded but never sent, and whose release the journal
// refused, is released on a later submit round once the journal takes
// writes again. Its segment is then sent without waiting for a restart,
// which would read the batch as a submit that may have landed.
func TestAnUnsentBatchWhoseReleaseFailedIsReleasedOnALaterRound(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	closed := spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("a", 1)).Bytes())
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("active", 2)).Bytes())
	fake := backendtest.NewFake()
	u := newInternalUploader(t, spool, fake)
	ctx := context.Background()
	if err := u.start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := u.intake(ctx, false); err != nil {
		t.Fatal(err)
	}
	segments := u.store.Segments()
	if len(segments) != 1 || segments[0].State != journal.StatePrepared {
		t.Fatalf("segments = %+v, want one prepared", segments)
	}
	seg := segments[0]
	var lane string
	var member journal.Member
	for name, dest := range seg.Destinations {
		lane, member = name, journal.Member{SegmentID: seg.ID, Path: dest.Transport.Path}
	}
	if err := u.store.CreateBatch(journal.Batch{ID: "unsent", Backend: u.name, Destination: lane, Members: []journal.Member{member}}); err != nil {
		t.Fatal(err)
	}

	batches := filepath.Join(u.store.StateDir(), "batches")
	if err := os.Chmod(batches, 0o500); err != nil {
		t.Fatal(err)
	}
	releaseErr := u.releaseUnsent("unsent")
	if err := os.Chmod(batches, 0o700); err != nil {
		t.Fatal(err)
	}
	if releaseErr == nil {
		t.Fatal("releaseUnsent() error = nil with the batch directory read-only, want the failed release reported")
	}

	for range 2 {
		_ = u.Pass(ctx)
	}
	if b, _ := u.store.Batch("unsent"); b.State != journal.StateReleased {
		t.Fatalf("unsent batch state = %s, want released", b.State)
	}
	if got := fake.SubmitCalls(); got != 1 {
		t.Fatalf("submits = %d, want the segment sent once in a new batch", got)
	}
	if _, err := os.Stat(closed); !os.IsNotExist(err) {
		t.Fatalf("source after its upload: %v, want removed", err)
	}
}

// Only a stranded batch's last poll is read, so an entry is dropped once its
// batch is no longer polled. A failed job leaves none behind.
func TestLastPollTimesAreDroppedOnceTheBatchIsNoLongerPolled(t *testing.T) {
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	closed := spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("a", 1)).Bytes())
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("active", 2)).Bytes())
	fake := backendtest.NewFake()
	fake.Script(backendtest.SubmitStep{Statuses: []backendtest.StatusStep{{
		Status: backend.StatusFailed,
		Err:    &backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeSegment, Reason: backend.ReasonRejected},
	}}})
	u := newInternalUploader(t, spool, fake)
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		_ = u.Pass(ctx)
		if _, err := os.Stat(closed); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the segment was never exported")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = u.Pass(ctx)

	if got := fake.SubmitCalls(); got != 2 {
		t.Fatalf("submits = %d, want the failed job and its resend", got)
	}
	u.stateMu.Lock()
	defer u.stateMu.Unlock()
	if len(u.lastPolled) != 0 {
		t.Fatalf("last poll times kept for %d batches no longer polled, want none", len(u.lastPolled))
	}
}

// The drain ends on quiet only after successful scans show the active
// segments unchanged for the whole window. A failed scan, and an empty
// spool right after one, never count toward it.
func TestStillnessCountsOnlyUnchangedSuccessfulScans(t *testing.T) {
	scanFailed := errors.New("spool cannot be listed")
	type scan struct {
		at    time.Duration
		state string
		err   error
	}
	tests := []struct {
		name  string
		scans []scan
		at    time.Duration
		want  time.Duration
	}{
		{name: "unchanged since the first scan", scans: []scan{{0, "a", nil}, {time.Second, "a", nil}}, at: 2 * time.Second, want: 2 * time.Second},
		{name: "a change starts a new window", scans: []scan{{0, "a", nil}, {time.Second, "b", nil}}, at: 2 * time.Second, want: time.Second},
		{name: "scans that keep failing", scans: []scan{{0, "", scanFailed}, {time.Second, "", scanFailed}}, at: 2 * time.Second, want: 0},
		{name: "recovery to the state before the failure", scans: []scan{{0, "a", nil}, {time.Second, "", scanFailed}, {2 * time.Second, "a", nil}}, at: 3 * time.Second, want: time.Second},
		{name: "recovery to an empty spool", scans: []scan{{0, "", scanFailed}, {time.Second, "", nil}, {1500 * time.Millisecond, "", nil}}, at: 1500 * time.Millisecond, want: 500 * time.Millisecond},
		{name: "first scan failed, then an empty spool", scans: []scan{{0, "", scanFailed}, {time.Second, "", nil}}, at: 2 * time.Second, want: time.Second},
		{name: "empty spool from the start", scans: []scan{{0, "", nil}, {time.Second, "", nil}}, at: 2 * time.Second, want: 2 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1000, 0)
			var clock time.Time
			still := stillness{now: func() time.Time { return clock }}
			for _, s := range tc.scans {
				clock = start.Add(s.at)
				still.observe(s.state, s.err)
			}
			if got := still.stillFor(start.Add(tc.at)); got != tc.want {
				t.Fatalf("stillFor = %v, want %v", got, tc.want)
			}
		})
	}
}

// The drain's view of the writer follows the active segment only: a write
// to it or a roll changes it, a change to a closed segment does not.
func TestActiveStateFollowsOnlyTheActiveSegment(t *testing.T) {
	spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
	closed := spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("a", 1)).Bytes())
	active := spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("b", 2)).Bytes())
	u := newInternalUploader(t, spool, backendtest.NewFake())
	state := func() string {
		t.Helper()
		got, err := u.activeState()
		if err != nil {
			t.Fatalf("activeState() error = %v", err)
		}
		return got
	}

	first := state()
	later := time.Now().Add(time.Minute)
	if err := os.WriteFile(closed, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(closed, later, later); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != first {
		t.Fatalf("state changed with a closed segment: %q, then %q", first, got)
	}
	file, err := os.OpenFile(active, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte("more"))
	_ = file.Close()
	written := state()
	if written == first {
		t.Fatal("state did not change when the active segment grew")
	}
	spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("c", 3)).Bytes())
	if state() == written {
		t.Fatal("state did not change when the writer rolled")
	}
}

// A create the uploader itself stopped, as the drain does, says nothing
// about the segment, so it does not count toward the segment's quarantine.
// A create that failed at the destination still counts. The segment has
// one failure left before quarantine, and another item succeeded, so a
// counted failure quarantines it.
func TestOnlyADestinationFailureCountsTowardQuarantineNotAStoppedCreate(t *testing.T) {
	tests := []struct {
		name string
		// stopped cancels the create; otherwise the destination times out.
		stopped        bool
		wantFaults     int
		wantQuarantine bool
	}{
		{name: "create stopped by the uploader", stopped: true, wantFaults: 4},
		{name: "create timed out at the destination", wantFaults: 5, wantQuarantine: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
			spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("a", 1)).Bytes())
			spool.Roll(uploadertest.NewSegment().Member(uploadertest.RequestEnd("active", 2)).Bytes())
			fake := backendtest.NewFake()
			caps := fake.Capabilities()
			caps.ResubmitSafe = true
			fake.SetCapabilities(caps)
			u := newInternalUploader(t, spool, fake)
			ctx := context.Background()
			if err := u.start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := u.intake(ctx, true); err != nil {
				t.Fatal(err)
			}
			segments := u.store.Segments()
			if len(segments) != 1 {
				t.Fatalf("journal has %d segments, want 1", len(segments))
			}
			id := segments[0].ID
			for range 4 {
				if err := u.store.CountFaults([]string{id}); err != nil {
					t.Fatal(err)
				}
			}
			u.policy.Succeeded(time.Now(), defaultLane, "another-item")

			submitCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			// stopper cancels the create once it reaches the backend, and
			// ends when submitPrepared returns without one.
			stopper := make(chan struct{})
			if tc.stopped {
				fake.Script(backendtest.SubmitStep{Delay: time.Hour})
				go func() {
					defer close(stopper)
					for fake.SubmitCalls() == 0 {
						select {
						case <-submitCtx.Done():
							return
						case <-time.After(5 * time.Millisecond):
						}
					}
					cancel()
				}()
			} else {
				close(stopper)
				fake.Script(backendtest.SubmitStep{Outcome: backendtest.Refuse, Err: &backend.Fault{Class: backend.ClassUncertain, Scope: backend.ScopeUnknown, Reason: backend.ReasonTimeout}})
			}
			_ = u.submitPrepared(submitCtx)
			cancel()
			<-stopper
			if fake.SubmitCalls() == 0 {
				t.Fatal("no create reached the backend, so the test shows nothing about how one counts")
			}

			seg, _ := u.store.Segment(id)
			if seg.Faults != tc.wantFaults || (seg.State == journal.StateQuarantined) != tc.wantQuarantine {
				t.Fatalf("segment faults = %d, state %s; want %d faults, quarantined %v", seg.Faults, seg.State, tc.wantFaults, tc.wantQuarantine)
			}
		})
	}
}

// Once the wait for quiet reaches its cutoff, no round scans the spool
// again: a scan there spends the final pass's reserved time. A scan drops
// the fingerprint of a file that is not on the spool, so a fingerprint
// planted after the last scan before the cutoff shows whether one ran.
func TestTheWaitForQuietDoesNotScanTheSpoolAfterItsCutoff(t *testing.T) {
	gone := fileIdentity{name: "not-on-the-spool"}
	plant := func(u *Uploader) {
		u.intakeMu.Lock()
		defer u.intakeMu.Unlock()
		u.fingerprints[gone] = "planted"
	}
	cases := []struct {
		name string
		// began is how long before awaitQuiet starts SIGTERM arrived.
		began time.Duration
		// plantAfter is when, after awaitQuiet starts, to plant the
		// fingerprint; negative plants it before.
		plantAfter time.Duration
	}{
		// The cutoff is 1 s after SIGTERM; the rounds run at 0 s and at
		// the cutoff, so 500 ms falls between them.
		{name: "the cutoff passes while the wait sleeps", began: 0, plantAfter: 500 * time.Millisecond},
		// A scan in flight at the cutoff returns after it, then the wait
		// starts.
		{name: "the cutoff passed before the wait started", began: 2 * time.Second, plantAfter: -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spool := uploadertest.NewSpool(t, config.DefaultSegmentPrefix)
			u := newInternalUploader(t, spool, backendtest.NewFake())
			if err := u.start(context.Background()); err != nil {
				t.Fatal(err)
			}
			u.cfg.DrainQuiet = 4 * time.Second
			u.cfg.DrainTimeout = 5 * time.Second
			// The wait does not end on quiet.
			u.cfg.DrainMinWait = time.Hour
			if tc.plantAfter < 0 {
				plant(u)
			} else {
				timer := time.AfterFunc(tc.plantAfter, func() { plant(u) })
				t.Cleanup(func() { timer.Stop() })
			}

			u.awaitQuiet(context.Background(), time.Now().Add(-tc.began))

			u.intakeMu.Lock()
			defer u.intakeMu.Unlock()
			if _, ok := u.fingerprints[gone]; !ok {
				t.Fatal("the wait scanned the spool after its cutoff, spending the final pass's time")
			}
		})
	}
}
