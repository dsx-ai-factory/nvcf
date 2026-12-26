// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/internal/journalfs"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform/redact"
)

// A prepare error is a hold only when nothing else failed with it: a
// cleanup failure after a hold is still reported as a failure.
func TestHeldOnlyIgnoresAHoldJoinedWithAFailure(t *testing.T) {
	hold := &transform.HoldError{For: time.Minute}
	cleanup := errors.New("remove partial output")
	cases := []struct {
		name string
		err  error
		held bool
	}{
		{"a hold", hold, true},
		{"a wrapped hold", fmt.Errorf("prepare segment: %w", hold), true},
		{"a hold joined with nothing", errors.Join(fmt.Errorf("prepare segment: %w", errors.Join(hold, nil)), nil), true},
		{"a hold whose writer abort failed", fmt.Errorf("prepare segment: %w", errors.Join(hold, cleanup)), false},
		{"a hold whose rejects discard failed", errors.Join(fmt.Errorf("prepare segment: %w", hold), cleanup), false},
		{"a failure", cleanup, false},
		{"no error", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := heldOnly(tc.err); (got != nil) != tc.held {
				t.Fatalf("heldOnly(%v) = %v, want held %v", tc.err, got, tc.held)
			}
		})
	}
}

// A journal transition that took effect without its directory sync still
// counts as recorded, so the segment's media is reported once; any other
// failure reports nothing and is retried.
func TestRecordedReportsMediaOnceTheTransitionTookEffect(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		reported int
	}{
		{"recorded", nil, 1},
		{"in place but not synced", fmt.Errorf("mark prepared: %w", fmt.Errorf("%w: disk", journalfs.ErrNotSynced)), 1},
		{"not recorded", errors.New("write segment record"), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reported, done := 0, 0
			u := &Uploader{ext: Extension{MediaDecisions: func(map[redact.Decision]int) { reported++ }}}
			result := transform.Result{
				MediaDecisions: map[redact.Decision]int{{Outcome: redact.OutcomeKept, Modality: "image", Reason: "screened"}: 1},
				MediaDone:      []func(){func() { done++ }},
			}
			if err := u.recorded(tc.err, result); !errors.Is(err, tc.err) {
				t.Fatalf("recorded() = %v, want %v", err, tc.err)
			}
			if reported != tc.reported || done != tc.reported {
				t.Fatalf("reported %d, done %d, want %d each", reported, done, tc.reported)
			}
		})
	}
}
