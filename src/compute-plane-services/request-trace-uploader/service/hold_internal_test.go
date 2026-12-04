// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/transform"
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
