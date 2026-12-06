/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package nvsnap

import (
	"testing"
	"time"
)

func TestEvaluateCaptureInProgress(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	const maxAge = 70 * time.Minute
	ts := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339) }

	tests := []struct {
		name        string
		annotations map[string]string
		want        CaptureInProgressState
	}{
		{name: "nil annotations", annotations: nil, want: CaptureNotInProgress},
		{name: "annotation absent", annotations: map[string]string{"other": "x"}, want: CaptureNotInProgress},
		{name: "fresh marker", annotations: map[string]string{CaptureInProgressAnnotation: ts(-5 * time.Minute)},
			want: CaptureInProgress},
		{name: "fresh marker with fractional seconds", annotations: map[string]string{
			CaptureInProgressAnnotation: now.Add(-time.Minute + 123*time.Millisecond).Format(time.RFC3339Nano)},
			want: CaptureInProgress},
		{name: "marker exactly at the bound", annotations: map[string]string{CaptureInProgressAnnotation: ts(-maxAge)},
			want: CaptureInProgress},
		{name: "stale marker", annotations: map[string]string{CaptureInProgressAnnotation: ts(-maxAge - time.Second)},
			want: CaptureMarkerStale},
		{name: "small clock skew in the future", annotations: map[string]string{CaptureInProgressAnnotation: ts(time.Minute)},
			want: CaptureInProgress},
		{name: "far future marker", annotations: map[string]string{CaptureInProgressAnnotation: ts(time.Hour)},
			want: CaptureMarkerInvalid},
		{name: "empty value", annotations: map[string]string{CaptureInProgressAnnotation: ""}, want: CaptureMarkerInvalid},
		{name: "malformed value", annotations: map[string]string{CaptureInProgressAnnotation: "true"},
			want: CaptureMarkerInvalid},
		{name: "unix seconds are not RFC3339", annotations: map[string]string{CaptureInProgressAnnotation: "1796558400"},
			want: CaptureMarkerInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := EvaluateCaptureInProgress(tt.annotations, now, maxAge)
			if got != tt.want {
				t.Fatalf("EvaluateCaptureInProgress() = %q, want %q", got, tt.want)
			}
		})
	}
}
