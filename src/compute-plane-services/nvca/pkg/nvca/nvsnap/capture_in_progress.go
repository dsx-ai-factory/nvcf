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
	"strings"
	"time"
)

// CaptureInProgressAnnotation is set by NvSnap on a function instance's
// namespace while it captures that namespace on the first cold start. The
// value is the RFC3339 time the capture started. While a fresh marker is
// present NVCA keeps the instance out of Running, so it is not routed to
// before the capture finishes. NvSnap removes the annotation when the capture
// ends, whatever its outcome.
const CaptureInProgressAnnotation = "nvsnap.io/capture-in-progress"

// captureInProgressFutureSkew is how far in the future a marker may be and
// still count, to absorb clock skew between NvSnap and NVCA. A marker further
// ahead than this is treated as invalid so it cannot hold an instance past the
// configured bound.
const captureInProgressFutureSkew = 2 * time.Minute

// CaptureInProgressState is the result of reading CaptureInProgressAnnotation.
type CaptureInProgressState string

const (
	// CaptureNotInProgress means the annotation is absent.
	CaptureNotInProgress CaptureInProgressState = "NotInProgress"
	// CaptureInProgress means the annotation holds a timestamp within the bound.
	CaptureInProgress CaptureInProgressState = "InProgress"
	// CaptureMarkerStale means the timestamp is older than the bound.
	CaptureMarkerStale CaptureInProgressState = "Stale"
	// CaptureMarkerInvalid means the value is not an RFC3339 timestamp, or is
	// too far in the future.
	CaptureMarkerInvalid CaptureInProgressState = "Invalid"
)

// EvaluateCaptureInProgress reads CaptureInProgressAnnotation from
// annotations. It returns CaptureInProgress only for a parseable timestamp no
// older than maxAge (and no more than a small clock skew in the future); the
// returned time is the parsed start time when one was parsed. Callers must
// treat every other state as "no capture in progress" (fail-open).
func EvaluateCaptureInProgress(
	annotations map[string]string, now time.Time, maxAge time.Duration,
) (CaptureInProgressState, time.Time) {
	value, ok := annotations[CaptureInProgressAnnotation]
	if !ok {
		return CaptureNotInProgress, time.Time{}
	}
	startedAt, err := time.Parse(time.RFC3339, strings.TrimSpace(value))
	if err != nil {
		return CaptureMarkerInvalid, time.Time{}
	}
	age := now.Sub(startedAt)
	switch {
	case age < -captureInProgressFutureSkew:
		return CaptureMarkerInvalid, startedAt
	case age > maxAge:
		return CaptureMarkerStale, startedAt
	default:
		return CaptureInProgress, startedAt
	}
}
