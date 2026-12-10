// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package retry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/backend"
)

func newTestPolicy(t *testing.T, mutate func(*Config)) *Policy {
	t.Helper()
	cfg := noJitterConfig()
	if mutate != nil {
		mutate(&cfg)
	}
	policy, err := NewPolicy(cfg, fixed(0))
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	return policy
}

func TestNewPolicyRejectsInvalidConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.QuarantineTrip = 0
	if _, err := NewPolicy(cfg, nil); err == nil {
		t.Fatalf("NewPolicy() with an invalid config = nil error, want an error")
	}
}

func TestPolicyDecide(t *testing.T) {
	asyncJobs := backend.Capabilities{MaxBatchFiles: 16}
	resubmitSafe := backend.Capabilities{ResubmitSafe: true}
	fault := func(class backend.Class, scope backend.Scope, reason backend.Reason) backend.Fault {
		return backend.Fault{Class: class, Scope: scope, Reason: reason}
	}
	ambiguousTimeout := fault(backend.ClassUncertain, backend.ScopeBackend, backend.ReasonTimeout)
	unconfirmed := fault(backend.ClassUncertain, backend.ScopeUnknown, backend.ReasonUploadUnconfirmed)

	tests := []struct {
		name      string
		mutate    func(*Config)
		caps      backend.Capabilities
		failure   Failure
		want      Action
		wantScope backend.Scope
		wantHold  bool
	}{
		{
			name:      "auth holds even when a classifier claims segment terminal",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: fault(backend.ClassPermanent, backend.ScopeSegment, backend.ReasonAuth), Attempts: 1},
			want:      ActionHold,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "auth on a failed batch job never splits or quarantines",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageJob, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeBackend, backend.ReasonAuth), Attempts: 100},
			want:      ActionHold,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "auth on a status read keeps polling and holds submits",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageStatus, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeBackend, backend.ReasonAuth)},
			want:      ActionPoll,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "auth on a submit that returned a job id keeps polling and holds submits",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeBackend, backend.ReasonAuth), Attempts: 1},
			want:      ActionPoll,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "failed job with no reason is an unknown retryable fault",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageJob, JobID: true, Fault: backend.Fault{}, Attempts: 1},
			want:      ActionRetry,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "backend outage holds every submit and counts nothing against the item",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: fault(backend.ClassRetryable, backend.ScopeBackend, backend.ReasonUnavailable), Attempts: 9},
			want:      ActionHold,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "submit error with a job id polls that job",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeUnknown, backend.ReasonUnknown), Attempts: 1},
			want:      ActionPoll,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "ambiguous submit with no id is resubmitted and counted by default",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: ambiguousTimeout, Attempts: 1},
			want:      ActionResubmit,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "ambiguous submit with no id is retained under the retain policy",
			mutate:    func(c *Config) { c.AmbiguousWithoutID = AmbiguousRetain },
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: ambiguousTimeout, Attempts: 1},
			want:      ActionRetain,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "unconfirmed upload is sent again within the resend limit",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: unconfirmed, Attempts: 2},
			want:      ActionResubmit,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "no resends allowed quarantines the first unconfirmed upload",
			mutate:    func(c *Config) { c.UnconfirmedResends = 0 },
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: unconfirmed, Attempts: 1},
			want:      ActionQuarantine,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "unconfirmed upload is retained under the retain policy",
			mutate:    func(c *Config) { c.AmbiguousWithoutID = AmbiguousRetain },
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: unconfirmed, Attempts: 1},
			want:      ActionRetain,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "unconfirmed upload on a resubmit-safe backend is retried",
			caps:      resubmitSafe,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: unconfirmed, Attempts: 5},
			want:      ActionRetry,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "a timeout is sent again however many attempts failed",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageSubmit, Fault: ambiguousTimeout, Attempts: 10},
			want:      ActionResubmit,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "ambiguous submit on a resubmit-safe backend is a plain hold",
			caps:      resubmitSafe,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: ambiguousTimeout, Attempts: 1},
			want:      ActionHold,
			wantScope: backend.ScopeBackend,
			wantHold:  true,
		},
		{
			name:      "uncertain job failure is sent again once",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageJob, JobID: true, Fault: fault(backend.ClassUncertain, backend.ScopeSegment, backend.ReasonUploadUnconfirmed), Attempts: 1},
			want:      ActionResendOnce,
			wantScope: backend.ScopeSegment,
		},
		{
			name:      "segment terminal job failure is quarantined",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageJob, JobID: true, Fault: fault(backend.ClassPermanent, backend.ScopeSegment, backend.ReasonJobCanceled), Attempts: 1},
			want:      ActionQuarantine,
			wantScope: backend.ScopeSegment,
		},
		{
			name:      "file over the backend limit is quarantined",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: fault(backend.ClassPermanent, backend.ScopeSegment, backend.ReasonTooLarge), Attempts: 1},
			want:      ActionQuarantine,
			wantScope: backend.ScopeSegment,
		},
		{
			name:      "segment retryable is retried",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageJob, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeSegment, "rejected_file"), Attempts: 2},
			want:      ActionRetry,
			wantScope: backend.ScopeSegment,
		},
		{
			name:      "segment retryable stops retrying at the failure limit",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageJob, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeSegment, "rejected_file"), Attempts: 5},
			want:      ActionQuarantine,
			wantScope: backend.ScopeSegment,
		},
		{
			name:      "unknown submit failure is retried while its scope is unclear",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: fault(backend.ClassRetryable, backend.ScopeUnknown, backend.ReasonUnknown), Attempts: 1},
			want:      ActionRetry,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "permanent failure of unknown scope is retried below the failure limit",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: fault(backend.ClassPermanent, backend.ScopeUnknown, backend.ReasonRejected), Attempts: 4},
			want:      ActionRetry,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "permanent failure of unknown scope is quarantined at the failure limit",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: fault(backend.ClassPermanent, backend.ScopeUnknown, backend.ReasonRejected), Attempts: 5},
			want:      ActionQuarantine,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "retryable failure of unknown scope keeps retrying at the failure limit",
			caps:      asyncJobs,
			failure:   Failure{Key: "s1", Stage: StageSubmit, Fault: fault(backend.ClassRetryable, backend.ScopeUnknown, backend.ReasonUnknown), Attempts: 5},
			want:      ActionRetry,
			wantScope: backend.ScopeUnknown,
		},
		{
			name:      "unknown status read failure keeps polling",
			caps:      asyncJobs,
			failure:   Failure{Key: "b1", Stage: StageStatus, JobID: true, Fault: fault(backend.ClassRetryable, backend.ScopeUnknown, backend.ReasonUnknown)},
			want:      ActionPoll,
			wantScope: backend.ScopeUnknown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := newTestPolicy(t, tt.mutate)
			got := policy.Failed(t0, tt.caps, tt.failure)
			if got.Action != tt.want || got.Scope != tt.wantScope {
				t.Fatalf("Failed() = %s with scope %s, want %s with scope %s", got.Action, got.Scope, tt.want, tt.wantScope)
			}
			if got.Hold.Active(t0) != tt.wantHold || policy.Gate().Hold(t0).Active(t0) != tt.wantHold {
				t.Fatalf("hold active = %v, gate active = %v, want %v", got.Hold.Active(t0), policy.Gate().Hold(t0).Active(t0), tt.wantHold)
			}
		})
	}
}

// TestPolicyCountsOnlyUnconfirmedUploads checks that the resend limit counts
// only uploads the destination could not confirm, per item, so an outage
// of timeouts before them does not use it up.
func TestPolicyCountsOnlyUnconfirmedUploads(t *testing.T) {
	caps := backend.Capabilities{MaxBatchFiles: 16}
	unconfirmed := backend.Fault{Class: backend.ClassUncertain, Scope: backend.ScopeUnknown, Reason: backend.ReasonUploadUnconfirmed}
	timeout := backend.Fault{Class: backend.ClassUncertain, Scope: backend.ScopeBackend, Reason: backend.ReasonTimeout}
	type step struct {
		key     string
		fault   backend.Fault
		success bool
		want    Action
	}
	tests := []struct {
		name  string
		steps []step
	}{
		{name: "timeouts before an unconfirmed upload do not count", steps: []step{
			{key: "a", fault: timeout, want: ActionResubmit},
			{key: "a", fault: timeout, want: ActionResubmit},
			{key: "a", fault: timeout, want: ActionResubmit},
			{key: "a", fault: timeout, want: ActionResubmit},
			{key: "a", fault: timeout, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
		}},
		{name: "the upload is quarantined when unconfirmed past the limit", steps: []step{
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionQuarantine},
		}},
		{name: "a success clears the count", steps: []step{
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", success: true},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
		}},
		{name: "a quarantine clears the count", steps: []step{
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionQuarantine},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
		}},
		{name: "items are counted apart", steps: []step{
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "a", fault: unconfirmed, want: ActionResubmit},
			{key: "b", fault: unconfirmed, want: ActionResubmit},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := newTestPolicy(t, nil)
			attempts := map[string]int{}
			for i, s := range tt.steps {
				if s.success {
					policy.Succeeded(t0, "", s.key)
					continue
				}
				// The journal counts every failed attempt of the item.
				attempts[s.key]++
				got := policy.Failed(t0, caps, Failure{Key: s.key, Stage: StageSubmit, Fault: s.fault, Attempts: attempts[s.key]})
				if got.Action != s.want {
					t.Fatalf("step %d (%s) = %s, want %s", i+1, s.fault.Reason, got.Action, s.want)
				}
			}
		})
	}
}

// An item whose count has seen no unconfirmed upload for a day is
// forgotten, so work released into other batches does not stay in memory.
func TestPolicyForgetsAnIdleUnconfirmedCount(t *testing.T) {
	policy := newTestPolicy(t, nil)
	caps := backend.Capabilities{MaxBatchFiles: 16}
	unconfirmed := backend.Fault{Class: backend.ClassUncertain, Scope: backend.ScopeUnknown, Reason: backend.ReasonUploadUnconfirmed}
	for attempt := 1; attempt <= 2; attempt++ {
		if got := policy.Failed(t0, caps, Failure{Key: "a", Stage: StageSubmit, Fault: unconfirmed, Attempts: attempt}); got.Action != ActionResubmit {
			t.Fatalf("unconfirmed upload %d = %s, want resubmit", attempt, got.Action)
		}
	}
	later := t0.Add(25 * time.Hour)
	if got := policy.Failed(later, caps, Failure{Key: "b", Stage: StageSubmit, Fault: unconfirmed, Attempts: 1}); got.Action != ActionResubmit {
		t.Fatalf("another item a day later = %s, want resubmit", got.Action)
	}
	if got := policy.Failed(later, caps, Failure{Key: "a", Stage: StageSubmit, Fault: unconfirmed, Attempts: 3}); got.Action != ActionResubmit {
		t.Fatalf("item a after a day without an unconfirmed upload = %s, want resubmit: its count was forgotten", got.Action)
	}
}

func TestPolicyCorrelatesUnknownFaults(t *testing.T) {
	unknown := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeUnknown, Reason: "http_418"}

	t.Run("three items failing alike hold every submit", func(t *testing.T) {
		policy := newTestPolicy(t, nil)
		caps := backend.Capabilities{}
		for i, key := range []string{"a", "b"} {
			if got := policy.Failed(t0.Add(time.Duration(i)*time.Minute), caps, Failure{Key: key, Stage: StageSubmit, Fault: unknown, Attempts: 1}); got.Action != ActionRetry {
				t.Fatalf("failure of %s = %s, want retry", key, got.Action)
			}
		}
		got := policy.Failed(t0.Add(2*time.Minute), caps, Failure{Key: "c", Stage: StageSubmit, Fault: unknown, Attempts: 1})
		if got.Action != ActionHold || got.Scope != backend.ScopeBackend || !policy.Gate().Hold(t0.Add(2*time.Minute)).Active(t0.Add(2*time.Minute)) {
			t.Fatalf("third failure = %s with scope %s, want hold with backend scope and the gate held", got.Action, got.Scope)
		}
	})

	t.Run("failed jobs with no reason are correlated too", func(t *testing.T) {
		policy := newTestPolicy(t, nil)
		var got Decision
		for _, key := range []string{"a", "b", "c"} {
			got = policy.Failed(t0, backend.Capabilities{}, Failure{Key: key, Stage: StageJob, JobID: true, Fault: backend.Fault{}, Attempts: 1})
		}
		if got.Action != ActionHold || got.Scope != backend.ScopeBackend {
			t.Fatalf("third failed job with no reason = %s with scope %s, want hold with backend scope", got.Action, got.Scope)
		}
	})

	t.Run("quarantined items are not evidence of a backend fault", func(t *testing.T) {
		policy := newTestPolicy(t, nil)
		caps := backend.Capabilities{}
		policy.Succeeded(t0, "", "other")
		for _, key := range []string{"a", "b"} {
			if got := policy.Failed(t0.Add(time.Minute), caps, Failure{Key: key, Stage: StageSubmit, Fault: unknown, Attempts: 5}); got.Action != ActionQuarantine {
				t.Fatalf("fifth failure of %s = %s, want quarantine", key, got.Action)
			}
		}
		got := policy.Failed(t0.Add(2*time.Minute), caps, Failure{Key: "c", Stage: StageSubmit, Fault: unknown, Attempts: 1})
		if got.Action != ActionRetry || got.Scope != backend.ScopeUnknown {
			t.Fatalf("first failure of c = %s with scope %s, want retry with unknown scope: a and b were quarantined as item faults", got.Action, got.Scope)
		}
	})

	t.Run("one item failing while others succeed is quarantined", func(t *testing.T) {
		policy := newTestPolicy(t, nil)
		caps := backend.Capabilities{}
		policy.Succeeded(t0, "", "other")
		got := policy.Failed(t0.Add(time.Minute), caps, Failure{Key: "a", Stage: StageSubmit, Fault: unknown, Attempts: 5})
		if got.Action != ActionQuarantine || got.Scope != backend.ScopeSegment {
			t.Fatalf("fifth failure = %s with scope %s, want quarantine with segment scope", got.Action, got.Scope)
		}
		if policy.Gate().Hold(t0.Add(time.Minute)).Active(t0.Add(time.Minute)) {
			t.Fatalf("a segment fault held the gate")
		}
	})
}

func TestPolicySuccessClearsAuth(t *testing.T) {
	policy := newTestPolicy(t, nil)
	auth := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeBackend, Reason: backend.ReasonAuth}
	policy.Failed(t0, backend.Capabilities{}, Failure{Key: "a", Stage: StageSubmit, Fault: auth, Attempts: 1})
	if !policy.Gate().AuthFailing() {
		t.Fatalf("AuthFailing() after an auth fault = false, want true")
	}
	policy.Breaker().Quarantined()
	policy.Succeeded(t0.Add(time.Hour), "", "a")
	if policy.Gate().AuthFailing() {
		t.Fatalf("AuthFailing() after a success = true, want false")
	}
	for i := 1; i < DefaultConfig().QuarantineTrip; i++ {
		if policy.Breaker().Quarantined() {
			t.Fatalf("breaker tripped at quarantine %d after a success, want the run restarted", i)
		}
	}
}

// TestPolicyWaitSubmitSpacesCreatesAfterHold runs several submitters against
// a hold that starts while they wait for the create budget. No create may
// start during the hold, and creates after it must keep the budget spacing
// instead of starting together.
func TestPolicyWaitSubmitSpacesCreatesAfterHold(t *testing.T) {
	const interval = 100 * time.Millisecond
	cfg := noJitterConfig()
	cfg.CreatesPerMinute = int(time.Minute / interval)
	cfg.Transient = Backoff{Base: 300 * time.Millisecond, Max: 300 * time.Millisecond}
	policy, err := NewPolicy(cfg, fixed(0))
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}

	if err := policy.WaitSubmit(context.Background(), ""); err != nil {
		t.Fatalf("first WaitSubmit() = %v", err)
	}

	// The workers pass the open gate and queue on the budget; the hold
	// starts while they wait, as when the first probe fails.
	const workers = 4
	starts := make(chan time.Time, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := policy.WaitSubmit(context.Background(), ""); err != nil {
				t.Errorf("WaitSubmit() = %v", err)
				return
			}
			starts <- time.Now()
		}()
	}
	// Every worker has taken its budget slot before the hold starts.
	waitForReservations(t, policy.limiter, workers+1)
	reported := time.Now()
	holdUntil := policy.Gate().Report(reported, outage).Until
	wg.Wait()
	close(starts)

	var got []time.Time
	for start := range starts {
		if !start.Before(reported) && start.Before(holdUntil) {
			t.Fatalf("a create started at %v, during the hold from %v to %v", start, reported, holdUntil)
		}
		got = append(got, start)
	}
	slices.SortFunc(got, func(a, b time.Time) int { return a.Compare(b) })
	if len(got) == 0 || got[len(got)-1].Before(holdUntil) {
		t.Fatalf("no create started after the hold that ends at %v, want the queued ones to resume after it", holdUntil)
	}
	for i := 1; i < len(got); i++ {
		if gap := got[i].Sub(got[i-1]); gap < interval/2 {
			t.Fatalf("creates %d and %d started %v apart after the hold, want about %v", i, i+1, gap, interval)
		}
	}
}

// A create that waits for the budget while its lane becomes held gives up
// instead of sending into the hold, and the other lane still sends.
func TestPolicyWaitSubmitGivesUpOnALaneHeldDuringTheBudgetWait(t *testing.T) {
	const interval = 200 * time.Millisecond
	cfg := noJitterConfig()
	cfg.CreatesPerMinute = int(time.Minute / interval)
	cfg.Transient = Backoff{Base: time.Hour, Max: time.Hour}
	policy, err := NewPolicy(cfg, fixed(0))
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	policy.IsolateLanes([]string{"primary", "secondary"})
	if err := policy.WaitSubmit(context.Background(), "secondary"); err != nil {
		t.Fatalf("first WaitSubmit() = %v", err)
	}

	result := make(chan error, 1)
	go func() { result <- policy.WaitSubmit(context.Background(), "primary") }()
	waitForReservations(t, policy.limiter, 2)
	failed := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeUnknown, Reason: backend.ReasonProcessingFailed}
	now := time.Now()
	for _, key := range []string{"a", "b", "c"} {
		policy.Failed(now, backend.Capabilities{}, Failure{Key: key, Lane: "primary", Stage: StageJob, JobID: true, Fault: failed, Attempts: 1})
	}
	if err := <-result; !errors.Is(err, ErrLaneHeld) {
		t.Fatalf("WaitSubmit(primary) after primary was held = %v, want ErrLaneHeld", err)
	}
	quick, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := policy.WaitSubmit(quick, "secondary"); err != nil {
		t.Fatalf("WaitSubmit(secondary) while only primary is held = %v, want nil", err)
	}
}

// A caller whose context is already done gets its error at once and spends
// no create: a request that is never sent cannot have landed.
func TestPolicyWaitSubmitReturnsAtOnceForADoneContext(t *testing.T) {
	policy, err := NewPolicy(DefaultConfig(), nil)
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := policy.WaitSubmit(done, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitSubmit(done) = %v, want context.Canceled", err)
	}
	quick, cancelQuick := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancelQuick()
	if err := policy.WaitSubmit(quick, ""); err != nil {
		t.Fatalf("next WaitSubmit() = %v, want the first create of the budget unspent", err)
	}
}

// TestPolicyDefaultCreateBudget pins the default create budget: 30 a minute
// with a burst of 1, so creates are 2 seconds apart even after a long idle.
func TestPolicyDefaultCreateBudget(t *testing.T) {
	policy, err := NewPolicy(DefaultConfig(), nil)
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	limiter := policy.Limiter()
	for i, want := range []time.Duration{0, 2 * time.Second, 4 * time.Second} {
		if got := limiter.Reserve(t0); got != want {
			t.Fatalf("create %d: wait %v, want %v", i+1, got, want)
		}
	}
	idle := t0.Add(time.Hour)
	for i, want := range []time.Duration{0, 2 * time.Second} {
		if got := limiter.Reserve(idle); got != want {
			t.Fatalf("create %d after an hour idle: wait %v, want %v", i+1, got, want)
		}
	}
}

// TestPolicyBreakerResumesAfterAnHour pins the default breaker: five
// quarantines in a row trip it, a later success does not close it, it closes
// on its own an hour after the trip, and a new policy, as at restart, starts
// closed.
func TestPolicyBreakerResumesAfterAnHour(t *testing.T) {
	policy, err := NewPolicy(DefaultConfig(), nil)
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	for i := 1; i <= 4; i++ {
		if policy.Breaker().QuarantinedAt(t0) {
			t.Fatalf("quarantine %d tripped the breaker, want it to trip at 5", i)
		}
	}
	if !policy.Breaker().QuarantinedAt(t0) {
		t.Fatalf("fifth quarantine in a row did not trip the breaker")
	}
	policy.Succeeded(t0, "", "a")
	if !policy.Breaker().TrippedAt(t0.Add(59 * time.Minute)) {
		t.Fatalf("breaker closed before an hour, want it tripped until the resume time")
	}
	if policy.Breaker().TrippedAt(t0.Add(time.Hour)) {
		t.Fatalf("breaker still tripped an hour after the trip, want it resumed")
	}

	restarted, err := NewPolicy(DefaultConfig(), nil)
	if err != nil {
		t.Fatalf("NewPolicy() = %v", err)
	}
	if restarted.Breaker().TrippedAt(t0) {
		t.Fatalf("a new policy starts with the breaker tripped, want it closed")
	}
}

// httpStatus is an HTTP client error that exposes its response status.
type httpStatus int

func (s httpStatus) Error() string       { return "http " + strconv.Itoa(int(s)) }
func (s httpStatus) HTTPStatusCode() int { return int(s) }

// TestPolicyServerErrorOnCreate pins what a 5xx on job create does through
// the default classifier: any 5xx may have created the job, so with no job id
// the work is resubmitted and counted; a job id that came back is polled.
func TestPolicyServerErrorOnCreate(t *testing.T) {
	asyncJobs := backend.Capabilities{MaxBatchFiles: 16}
	resubmitSafe := backend.Capabilities{ResubmitSafe: true}
	tests := []struct {
		name  string
		code  int
		jobID bool
		caps  backend.Capabilities
		want  Action
	}{
		{name: "500 with no job id", code: 500, caps: asyncJobs, want: ActionResubmit},
		{name: "502 with no job id", code: 502, caps: asyncJobs, want: ActionResubmit},
		{name: "504 with no job id", code: 504, caps: asyncJobs, want: ActionResubmit},
		{name: "503 with no job id", code: 503, caps: asyncJobs, want: ActionResubmit},
		{name: "502 with a job id", code: 502, jobID: true, caps: asyncJobs, want: ActionPoll},
		{name: "502 on a resubmit-safe backend", code: 502, caps: resubmitSafe, want: ActionHold},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy, err := NewPolicy(DefaultConfig(), fixed(0))
			if err != nil {
				t.Fatalf("NewPolicy() = %v", err)
			}
			fault := backend.ClassifyDefault(fmt.Errorf("create job: %w", httpStatus(tt.code)))
			got := policy.Failed(t0, tt.caps, Failure{Key: "b1", Stage: StageSubmit, JobID: tt.jobID, Fault: fault, Attempts: 1})
			if got.Action != tt.want {
				t.Fatalf("Failed() = %s, want %s", got.Action, tt.want)
			}
			if !got.Hold.Active(t0) {
				t.Fatalf("a %d on create did not hold submits, want the backend held", tt.code)
			}
		})
	}
}

func TestPolicyIsolatesLanes(t *testing.T) {
	unknown := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeUnknown, Reason: backend.ReasonProcessingFailed}
	caps := backend.Capabilities{MaxBatchFiles: 16}
	isolated := func(t *testing.T) *Policy {
		t.Helper()
		policy := newTestPolicy(t, nil)
		policy.IsolateLanes([]string{"primary", "secondary"})
		return policy
	}
	failLane := func(policy *Policy, at time.Time, lane string, keys ...string) Decision {
		var got Decision
		for _, key := range keys {
			got = policy.Failed(at, caps, Failure{Key: key, Lane: lane, Stage: StageJob, JobID: true, Fault: unknown, Attempts: 1})
		}
		return got
	}

	t.Run("three items failing alike in one lane hold only that lane", func(t *testing.T) {
		policy := isolated(t)
		got := failLane(policy, t0, "primary", "a", "b", "c")
		if got.Action != ActionHold || got.Scope != backend.ScopeBackend || !got.Hold.Active(t0) {
			t.Fatalf("third failure in primary = %s with scope %s and hold %v, want hold with backend scope", got.Action, got.Scope, got.Hold.Active(t0))
		}
		if !policy.Held(t0, "primary").Active(t0) {
			t.Fatalf("primary is not held after three items failed alike in it")
		}
		if policy.Held(t0, "secondary").Active(t0) || policy.Gate().Hold(t0).Active(t0) {
			t.Fatalf("a fault in primary held secondary or the whole backend")
		}
	})

	t.Run("failures in one lane are not counted toward the other", func(t *testing.T) {
		policy := isolated(t)
		failLane(policy, t0, "primary", "a", "b")
		got := failLane(policy, t0, "secondary", "c")
		if got.Action != ActionRetry || got.Scope != backend.ScopeUnknown {
			t.Fatalf("first failure in secondary = %s with scope %s, want retry with unknown scope", got.Action, got.Scope)
		}
	})

	t.Run("every lane failing holds the whole backend", func(t *testing.T) {
		policy := isolated(t)
		failLane(policy, t0, "primary", "a", "b", "c")
		failLane(policy, t0, "secondary", "a", "b", "c")
		if !policy.Gate().Hold(t0).Active(t0) {
			t.Fatalf("both lanes are held but the backend gate is open")
		}
	})

	t.Run("a success in another lane does not make a lane fault a segment fault", func(t *testing.T) {
		policy := isolated(t)
		policy.Succeeded(t0, "secondary", "other")
		got := policy.Failed(t0.Add(time.Minute), caps, Failure{Key: "a", Lane: "primary", Stage: StageJob, JobID: true, Fault: unknown, Attempts: 5})
		if got.Action != ActionRetry || got.Scope != backend.ScopeUnknown {
			t.Fatalf("fifth failure in primary = %s with scope %s, want retry with unknown scope: only secondary succeeded", got.Action, got.Scope)
		}
	})

	t.Run("one item failing while its lane succeeds is quarantined", func(t *testing.T) {
		policy := isolated(t)
		policy.Succeeded(t0, "primary", "other")
		got := policy.Failed(t0.Add(time.Minute), caps, Failure{Key: "a", Lane: "primary", Stage: StageJob, JobID: true, Fault: unknown, Attempts: 5})
		if got.Action != ActionQuarantine || got.Scope != backend.ScopeSegment {
			t.Fatalf("fifth failure in primary = %s with scope %s, want quarantine with segment scope", got.Action, got.Scope)
		}
	})

	t.Run("auth and backend faults still hold every lane", func(t *testing.T) {
		for _, fault := range []backend.Fault{authFault, outage} {
			policy := isolated(t)
			policy.Failed(t0, caps, Failure{Key: "a", Lane: "primary", Stage: StageSubmit, Fault: fault, Attempts: 1})
			if !policy.Held(t0, "secondary").Active(t0) {
				t.Fatalf("%s in primary did not hold secondary", fault.Reason)
			}
		}
	})

	t.Run("a success in a lane resets its own backoff", func(t *testing.T) {
		policy := isolated(t)
		first := failLane(policy, t0, "primary", "a", "b", "c").Hold.Until.Sub(t0)
		after := first + time.Second
		failLane(policy, t0.Add(after), "primary", "d")
		policy.Succeeded(t0.Add(after), "primary", "e")
		later := t0.Add(2 * after)
		again := failLane(policy, later, "primary", "f", "g", "h").Hold.Until.Sub(later)
		if again != first {
			t.Fatalf("hold after a success = %v, want the first hold %v again", again, first)
		}
	})

	t.Run("without isolation a lane shares the backend hold", func(t *testing.T) {
		policy := newTestPolicy(t, nil)
		failLane(policy, t0, "primary", "a", "b", "c")
		if !policy.Gate().Hold(t0).Active(t0) || !policy.Held(t0, "secondary").Active(t0) {
			t.Fatalf("a policy with no isolated lanes did not hold the whole backend")
		}
		if policy.LaneHold(t0, "primary").Active(t0) {
			t.Fatalf("a policy with no isolated lanes reported a lane hold")
		}
	})

	t.Run("a lane hold is reported apart from the backend hold", func(t *testing.T) {
		policy := isolated(t)
		failLane(policy, t0, "primary", "a", "b", "c")
		if !policy.LaneHold(t0, "primary").Active(t0) || policy.LaneHold(t0, "secondary").Active(t0) {
			t.Fatalf("lane holds after primary failed = %v and %v, want only primary held", policy.LaneHold(t0, "primary").Active(t0), policy.LaneHold(t0, "secondary").Active(t0))
		}
		other := isolated(t)
		other.Failed(t0, caps, Failure{Key: "a", Lane: "primary", Stage: StageSubmit, Fault: outage, Attempts: 1})
		if other.LaneHold(t0, "primary").Active(t0) {
			t.Fatalf("a backend outage showed as a lane hold")
		}
	})
}

// A lane stays down after its hold ends until an item succeeds in it, so a
// caller can tell a lane that may still be failing from one seen to work.
func TestPolicyLaneStaysDownAfterItsHoldUntilItSucceeds(t *testing.T) {
	unknown := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeUnknown, Reason: backend.ReasonProcessingFailed}
	caps := backend.Capabilities{MaxBatchFiles: 16}
	policy := newTestPolicy(t, nil)
	policy.IsolateLanes([]string{"primary", "secondary"})
	if policy.LaneDown(t0, "primary") {
		t.Fatal("primary is down before anything failed")
	}
	var hold Decision
	for _, key := range []string{"a", "b", "c"} {
		hold = policy.Failed(t0, caps, Failure{Key: key, Lane: "primary", Stage: StageJob, JobID: true, Fault: unknown, Attempts: 1})
	}
	after := hold.Hold.Until.Add(time.Second)
	if policy.LaneHold(after, "primary").Active(after) {
		t.Fatal("primary is still held after its hold ended")
	}
	if !policy.LaneDown(after, "primary") {
		t.Fatal("primary is not down after its hold ended with no success since")
	}
	if policy.LaneDown(after, "secondary") {
		t.Fatal("secondary is down, but only primary failed")
	}
	policy.Succeeded(after, "secondary", "d")
	if !policy.LaneDown(after, "primary") {
		t.Fatal("a success in secondary brought primary back up")
	}
	policy.Succeeded(after, "primary", "e")
	if policy.LaneDown(after, "primary") {
		t.Fatal("primary is still down after an item succeeded in it")
	}
}

// A job that confirms during a hold, such as one submitted before it, and
// then more failures in the same hold leave the lane down after the hold
// ends: the last thing seen in it was a failure.
func TestPolicyLaneFailingAgainWithinItsHoldStaysDownAfterIt(t *testing.T) {
	unknown := backend.Fault{Class: backend.ClassRetryable, Scope: backend.ScopeUnknown, Reason: backend.ReasonProcessingFailed}
	caps := backend.Capabilities{MaxBatchFiles: 16}
	policy := newTestPolicy(t, nil)
	policy.IsolateLanes([]string{"primary", "secondary"})
	var first Decision
	for _, key := range []string{"a", "b", "c"} {
		first = policy.Failed(t0, caps, Failure{Key: key, Lane: "primary", Stage: StageJob, JobID: true, Fault: unknown, Attempts: 1})
	}
	within := t0.Add(time.Millisecond)
	policy.Succeeded(within, "primary", "d")
	var again Decision
	for _, key := range []string{"e", "f", "g"} {
		again = policy.Failed(within, caps, Failure{Key: key, Lane: "primary", Stage: StageJob, JobID: true, Fault: unknown, Attempts: 1})
	}
	if again.Scope != backend.ScopeBackend || !first.Hold.Active(within) {
		t.Fatalf("failures after the success = scope %s, first hold active %v; want them held as the lane's within the first hold", again.Scope, first.Hold.Active(within))
	}
	after := policy.LaneHold(within, "primary").Until.Add(time.Second)
	if !policy.LaneDown(after, "primary") {
		t.Fatal("primary is not down after its hold, but it failed again after its last success")
	}
}
