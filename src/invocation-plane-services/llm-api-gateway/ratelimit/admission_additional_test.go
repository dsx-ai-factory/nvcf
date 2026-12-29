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

package ratelimit

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
)

type AdmissionAdditionalCall struct {
	tokensRequested int64
	testOnly        bool
	requestID       string
	mustConsume     bool
	result          *RateLimitResult
}

type AdmissionAdditionalFakeLimiter struct {
	mu    sync.Mutex
	calls []AdmissionAdditionalCall
	err   error
}

func (f *AdmissionAdditionalFakeLimiter) CheckLimit(
	_ context.Context,
	_ string,
	_ RateLimit,
	tokensRequested int64,
	testOnly bool,
	requestID string,
	mustConsume bool,
) (*RateLimitResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	result := &RateLimitResult{}
	f.calls = append(f.calls, AdmissionAdditionalCall{
		tokensRequested: tokensRequested,
		testOnly:        testOnly,
		requestID:       requestID,
		mustConsume:     mustConsume,
		result:          result,
	})
	return result, f.err
}

func (f *AdmissionAdditionalFakeLimiter) Reset(context.Context, ...string) error {
	return nil
}

func (f *AdmissionAdditionalFakeLimiter) AdmissionAdditionalSetError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *AdmissionAdditionalFakeLimiter) AdmissionAdditionalCalls() []AdmissionAdditionalCall {
	f.mu.Lock()
	defer f.mu.Unlock()

	calls := make([]AdmissionAdditionalCall, len(f.calls))
	copy(calls, f.calls)
	return calls
}

func AdmissionAdditionalAssertCallCount(
	t *testing.T,
	calls []AdmissionAdditionalCall,
	want int,
) {
	t.Helper()
	if len(calls) != want {
		t.Fatalf("limiter calls = %d, want %d", len(calls), want)
	}
}

func AdmissionAdditionalAssertCallMetadata(
	t *testing.T,
	calls []AdmissionAdditionalCall,
	wantTestOnly bool,
	wantMustConsume bool,
	wantRequestID string,
) {
	t.Helper()
	for i, call := range calls {
		if call.testOnly != wantTestOnly {
			t.Fatalf("call %d testOnly = %v, want %v", i, call.testOnly, wantTestOnly)
		}
		if call.mustConsume != wantMustConsume {
			t.Fatalf("call %d mustConsume = %v, want %v", i, call.mustConsume, wantMustConsume)
		}
		if call.requestID != wantRequestID {
			t.Fatalf("call %d requestID = %q, want %q", i, call.requestID, wantRequestID)
		}
	}
}

func AdmissionAdditionalAssertTokenMultiset(
	t *testing.T,
	calls []AdmissionAdditionalCall,
	want ...int64,
) {
	t.Helper()

	got := make([]int64, len(calls))
	for i, call := range calls {
		got[i] = call.tokensRequested
	}
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })

	expected := append([]int64(nil), want...)
	sort.Slice(expected, func(i, j int) bool { return expected[i] < expected[j] })

	if len(got) != len(expected) {
		t.Fatalf("requested token counts = %v, want %v", got, expected)
	}
	for i := range got {
		if got[i] != expected[i] {
			t.Fatalf("requested token counts = %v, want %v", got, expected)
		}
	}
}

func AdmissionAdditionalAssertResultsPropagated(
	t *testing.T,
	results map[LimitDimension]*RateLimitResult,
	calls []AdmissionAdditionalCall,
) {
	t.Helper()

	if len(results) != len(calls) {
		t.Fatalf("result count = %d, want %d", len(results), len(calls))
	}

	returned := make(map[*RateLimitResult]struct{}, len(calls))
	for _, call := range calls {
		if call.result == nil {
			t.Fatal("fake limiter returned a nil result")
		}
		returned[call.result] = struct{}{}
	}

	seen := make(map[*RateLimitResult]struct{}, len(results))
	for _, result := range results {
		if result == nil {
			t.Fatal("delegated result is nil")
		}
		if _, ok := returned[result]; !ok {
			t.Fatal("delegated result was not returned by the limiter")
		}
		if _, duplicate := seen[result]; duplicate {
			t.Fatal("delegated result was propagated more than once")
		}
		seen[result] = struct{}{}
	}

	for _, call := range calls {
		if _, ok := seen[call.result]; !ok {
			t.Fatal("limiter result was not propagated")
		}
	}
}

func AdmissionAdditionalSeedState(plan *AdmissionPlan, consumedInput, reservedOutput int64) {
	plan.lock.Lock()
	defer plan.lock.Unlock()
	plan.consumedInputTokens = consumedInput
	plan.reservedOutputTokens = reservedOutput
}

func AdmissionAdditionalReadState(plan *AdmissionPlan) (int64, int64) {
	plan.lock.Lock()
	defer plan.lock.Unlock()
	return plan.consumedInputTokens, plan.reservedOutputTokens
}

func TestAdmissionAdditionalConstructorRejectsInvalidInputs(t *testing.T) {
	limiter := &AdmissionAdditionalFakeLimiter{}

	if got := NewAdmissionPlan(nil, ResourceLimit{RequestsPerMinute: 1}, "request-id"); got != nil {
		t.Fatal("NewAdmissionPlan accepted a nil limiter")
	}
	if got := NewAdmissionPlan(limiter, ResourceLimit{}, "request-id"); got != nil {
		t.Fatal("NewAdmissionPlan accepted an empty ResourceLimit")
	}
}

func TestAdmissionAdditionalCheckRequests(t *testing.T) {
	ctx := context.Background()
	limiter := &AdmissionAdditionalFakeLimiter{}
	plan := NewAdmissionPlan(
		limiter,
		ResourceLimit{RequestsPerMinute: 10},
		"admission-requests-request-id",
	)
	if plan == nil {
		t.Fatal("NewAdmissionPlan returned nil for valid inputs")
	}

	results, err := plan.CheckRequests(ctx, 0)
	if err != nil {
		t.Fatalf("CheckRequests(0) error = %v", err)
	}
	if results != nil {
		t.Fatalf("CheckRequests(0) results = %v, want nil", results)
	}
	AdmissionAdditionalAssertCallCount(t, limiter.AdmissionAdditionalCalls(), 0)

	results, err = plan.CheckRequests(ctx, 7)
	if err != nil {
		t.Fatalf("CheckRequests(7) error = %v", err)
	}
	calls := limiter.AdmissionAdditionalCalls()
	AdmissionAdditionalAssertCallCount(t, calls, 1)
	AdmissionAdditionalAssertCallMetadata(t, calls, true, false, "admission-requests-request-id")
	AdmissionAdditionalAssertTokenMultiset(t, calls, 7)
	AdmissionAdditionalAssertResultsPropagated(t, results, calls)
}

func TestAdmissionAdditionalCheckTokens(t *testing.T) {
	ctx := context.Background()

	t.Run("AdmissionAdditionalZeroReturnsNoCalls", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{InputTokensPerMinute: 10},
			"admission-tokens-zero-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}

		results, err := plan.CheckTokens(ctx, ResourceRequest{})
		if err != nil {
			t.Fatalf("CheckTokens(zero) error = %v", err)
		}
		if len(results) != 0 {
			t.Fatalf("CheckTokens(zero) result count = %d, want 0", len(results))
		}
		AdmissionAdditionalAssertCallCount(t, limiter.AdmissionAdditionalCalls(), 0)
	})

	t.Run("AdmissionAdditionalRequestCountIsCleared", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{RequestsPerMinute: 10},
			"admission-tokens-clear-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}

		results, err := plan.CheckTokens(ctx, ResourceRequest{Requests: 9})
		if err != nil {
			t.Fatalf("CheckTokens(request only) error = %v", err)
		}
		if len(results) != 0 {
			t.Fatalf("CheckTokens(request only) result count = %d, want 0", len(results))
		}
		AdmissionAdditionalAssertCallCount(t, limiter.AdmissionAdditionalCalls(), 0)
	})

	t.Run("AdmissionAdditionalTokenRequestDelegates", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{InputTokensPerMinute: 10},
			"admission-tokens-delegate-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}

		results, err := plan.CheckTokens(ctx, ResourceRequest{
			Requests:    9,
			InputTokens: 4,
		})
		if err != nil {
			t.Fatalf("CheckTokens(tokens) error = %v", err)
		}
		calls := limiter.AdmissionAdditionalCalls()
		AdmissionAdditionalAssertCallCount(t, calls, 1)
		AdmissionAdditionalAssertCallMetadata(
			t,
			calls,
			true,
			false,
			"admission-tokens-delegate-request-id",
		)
		AdmissionAdditionalAssertTokenMultiset(t, calls, 4)
		AdmissionAdditionalAssertResultsPropagated(t, results, calls)
	})
}

func TestAdmissionAdditionalCommit(t *testing.T) {
	ctx := context.Background()

	t.Run("AdmissionAdditionalZeroIsNoOp", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{
				InputTokensPerMinute:  100,
				OutputTokensPerMinute: 100,
			},
			"admission-commit-zero-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}

		results, err := plan.Commit(ctx, ResourceRequest{})
		if err != nil {
			t.Fatalf("Commit(zero) error = %v", err)
		}
		if results != nil {
			t.Fatalf("Commit(zero) results = %v, want nil", results)
		}
		AdmissionAdditionalAssertCallCount(t, limiter.AdmissionAdditionalCalls(), 0)

		consumed, reserved := AdmissionAdditionalReadState(plan)
		if consumed != 0 || reserved != 0 {
			t.Fatalf("state = (%d, %d), want (0, 0)", consumed, reserved)
		}
	})

	t.Run("AdmissionAdditionalSuccessAccountsRequestedTokens", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{
				InputTokensPerMinute:  100,
				OutputTokensPerMinute: 100,
			},
			"admission-commit-success-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}

		results, err := plan.Commit(ctx, ResourceRequest{
			InputTokens:  10,
			OutputTokens: 5,
		})
		if err != nil {
			t.Fatalf("Commit(success) error = %v", err)
		}

		calls := limiter.AdmissionAdditionalCalls()
		AdmissionAdditionalAssertCallCount(t, calls, 2)
		AdmissionAdditionalAssertCallMetadata(
			t,
			calls,
			false,
			true,
			"admission-commit-success-request-id",
		)
		AdmissionAdditionalAssertTokenMultiset(t, calls, 10, 5)
		AdmissionAdditionalAssertResultsPropagated(t, results, calls)

		consumed, reserved := AdmissionAdditionalReadState(plan)
		if consumed != 10 {
			t.Fatalf("consumedInputTokens = %d, want 10", consumed)
		}
		if reserved != 5 {
			t.Fatalf("reservedOutputTokens = %d, want 5", reserved)
		}
	})
}

func TestAdmissionAdditionalFinalizeTokens(t *testing.T) {
	ctx := context.Background()

	t.Run("AdmissionAdditionalZeroDeltaResetsWithoutLimiterCall", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{
				InputTokensPerMinute:  100,
				OutputTokensPerMinute: 100,
			},
			"admission-finalize-zero-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}
		AdmissionAdditionalSeedState(plan, 10, 5)

		results, err := plan.FinalizeTokens(ctx, ResourceRequest{
			InputTokens:  10,
			OutputTokens: 5,
		})
		if err != nil {
			t.Fatalf("FinalizeTokens(zero delta) error = %v", err)
		}
		if results != nil {
			t.Fatalf("FinalizeTokens(zero delta) results = %v, want nil", results)
		}
		AdmissionAdditionalAssertCallCount(t, limiter.AdmissionAdditionalCalls(), 0)

		consumed, reserved := AdmissionAdditionalReadState(plan)
		if consumed != 0 || reserved != 0 {
			t.Fatalf("state = (%d, %d), want (0, 0)", consumed, reserved)
		}
	})

	t.Run("AdmissionAdditionalSubtractsSavedCountersAndDelegatesDelta", func(t *testing.T) {
		limiter := &AdmissionAdditionalFakeLimiter{}
		plan := NewAdmissionPlan(
			limiter,
			ResourceLimit{
				InputTokensPerMinute:  100,
				OutputTokensPerMinute: 100,
			},
			"admission-finalize-delta-request-id",
		)
		if plan == nil {
			t.Fatal("NewAdmissionPlan returned nil for valid inputs")
		}
		AdmissionAdditionalSeedState(plan, 10, 5)

		results, err := plan.FinalizeTokens(ctx, ResourceRequest{
			InputTokens:  14,
			OutputTokens: 8,
		})
		if err != nil {
			t.Fatalf("FinalizeTokens(delta) error = %v", err)
		}

		calls := limiter.AdmissionAdditionalCalls()
		AdmissionAdditionalAssertCallCount(t, calls, 2)
		AdmissionAdditionalAssertCallMetadata(
			t,
			calls,
			false,
			true,
			"admission-finalize-delta-request-id",
		)
		AdmissionAdditionalAssertTokenMultiset(t, calls, 4, 3)
		AdmissionAdditionalAssertResultsPropagated(t, results, calls)

		consumed, reserved := AdmissionAdditionalReadState(plan)
		if consumed != 0 || reserved != 0 {
			t.Fatalf("state = (%d, %d), want (0, 0)", consumed, reserved)
		}
	})
}

func TestAdmissionAdditionalReleaseOutputReservation(t *testing.T) {
	ctx := context.Background()
	limiter := &AdmissionAdditionalFakeLimiter{}
	plan := NewAdmissionPlan(
		limiter,
		ResourceLimit{OutputTokensPerMinute: 100},
		"admission-release-request-id",
	)
	if plan == nil {
		t.Fatal("NewAdmissionPlan returned nil for valid inputs")
	}
	AdmissionAdditionalSeedState(plan, 10, 5)

	results, err := plan.ReleaseOutputReservation(ctx)
	if err != nil {
		t.Fatalf("ReleaseOutputReservation error = %v", err)
	}

	calls := limiter.AdmissionAdditionalCalls()
	AdmissionAdditionalAssertCallCount(t, calls, 1)
	AdmissionAdditionalAssertCallMetadata(
		t,
		calls,
		false,
		true,
		"admission-release-request-id",
	)
	AdmissionAdditionalAssertTokenMultiset(t, calls, -5)
	AdmissionAdditionalAssertResultsPropagated(t, results, calls)

	consumed, reserved := AdmissionAdditionalReadState(plan)
	if consumed != 0 || reserved != 0 {
		t.Fatalf("state = (%d, %d), want (0, 0)", consumed, reserved)
	}
}

func TestAdmissionAdditionalCommitErrorDoesNotRecordState(t *testing.T) {
	ctx := context.Background()
	commitErr := errors.New("AdmissionAdditional commit failure")

	limiter := &AdmissionAdditionalFakeLimiter{}
	limiter.AdmissionAdditionalSetError(commitErr)

	plan := NewAdmissionPlan(
		limiter,
		ResourceLimit{
			InputTokensPerMinute:  100,
			OutputTokensPerMinute: 100,
		},
		"admission-commit-error-request-id",
	)
	if plan == nil {
		t.Fatal("NewAdmissionPlan returned nil for valid inputs")
	}

	results, err := plan.Commit(ctx, ResourceRequest{
		InputTokens:  6,
		OutputTokens: 4,
	})
	if !errors.Is(err, commitErr) {
		t.Fatalf("Commit error = %v, want %v", err, commitErr)
	}
	if results != nil {
		t.Fatalf("Commit error results = %v, want nil", results)
	}

	calls := limiter.AdmissionAdditionalCalls()
	AdmissionAdditionalAssertCallCount(t, calls, 2)
	AdmissionAdditionalAssertCallMetadata(
		t,
		calls,
		false,
		true,
		"admission-commit-error-request-id",
	)
	AdmissionAdditionalAssertTokenMultiset(t, calls, 6, 4)

	consumed, reserved := AdmissionAdditionalReadState(plan)
	if consumed != 0 || reserved != 0 {
		t.Fatalf("state = (%d, %d), want (0, 0)", consumed, reserved)
	}
}
