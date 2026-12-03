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
package proxy

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	nverrors "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/errors"
	grpcCodes "google.golang.org/grpc/codes"

	"nvcf-grpc-proxy/proxy/consts"
	"nvcf-grpc-proxy/proxy/metrics"
)

const (
	// pollSecondsMetadata is the same name the HTTP invocation path uses for
	// its poll duration. Here it only bounds how long a new session waits for
	// a worker to attach; an attached session is not limited by it.
	pollSecondsMetadata = "nvcf-poll-seconds"
	// maxAcquisitionWait bounds how long a pending session, its worker token
	// and its queued work may be kept for one caller. It matches the maximum
	// poll duration the NVCF API accepts for HTTP invocations, and must stay
	// below issuedTokenRetention so an expired token is still recognised.
	// Larger requested values are clamped to it.
	maxAcquisitionWait = 300 * time.Second
	// grpcTimeoutHeader carries the caller's deadline on every gRPC request
	// that has one.
	grpcTimeoutHeader = "grpc-timeout"
)

// acquisitionRequest is how a request's nvcf-poll-seconds value was applied.
type acquisitionRequest struct {
	// wait is how long a new session may wait for a worker, when that is
	// longer than the default consts.Timeout. Zero means the default applies.
	wait time.Duration
	// outcome is one of the metrics.AcquisitionWait* labels.
	outcome string
}

// requestedAcquisitionWait reads how long a new session may wait for a worker.
//
// The wait never drops below the default, so clients that already send a
// short value (nvcf-cli sends its HTTP hold-open default) keep today's
// behaviour. It never exceeds the caller's own gRPC deadline, so a pending
// session, its token and its queued work are not kept for a caller that has
// already given up.
//
// A whole number of seconds above maxAcquisitionWait is clamped to it rather
// than rejected: clients that sent larger values before this was read must
// keep working. Anything that is not a whole number of seconds is rejected,
// matching the HTTP invocation path. So is a value sent more than once with
// different values, since there is no telling which one the caller meant.
func requestedAcquisitionWait(headers http.Header, wsProtocolHeaders http.Header) (acquisitionRequest, error) {
	raw, err := pollSecondsValue(headers, wsProtocolHeaders)
	if err != nil {
		return acquisitionRequest{outcome: metrics.AcquisitionWaitInvalid}, err
	}
	if raw == "" {
		return acquisitionRequest{outcome: metrics.AcquisitionWaitDefault}, nil
	}
	if !isDecimalDigits(raw) {
		return acquisitionRequest{outcome: metrics.AcquisitionWaitInvalid},
			nverrors.NewNVError(fmt.Errorf("%s must be a whole number of seconds", pollSecondsMetadata)).
				WithCode(grpcCodes.InvalidArgument)
	}
	outcome := metrics.AcquisitionWaitExtended
	wait := maxAcquisitionWait
	// Only a value too large for uint64 fails here; it is clamped like any
	// other value above the maximum.
	if seconds, err := strconv.ParseUint(raw, 10, 64); err == nil && seconds <= uint64(maxAcquisitionWait/time.Second) {
		wait = time.Duration(seconds) * time.Second
	} else {
		outcome = metrics.AcquisitionWaitClamped
	}
	if deadline, ok := parseGrpcTimeout(headers.Get(grpcTimeoutHeader)); ok && deadline < wait {
		wait = deadline
	}
	if wait <= consts.Timeout {
		wait = 0
		if outcome == metrics.AcquisitionWaitExtended {
			outcome = metrics.AcquisitionWaitDefault
		}
	}
	return acquisitionRequest{wait: wait, outcome: outcome}, nil
}

// pollSecondsValue is the nvcf-poll-seconds value the caller sent, or "" if
// none. Empty values are ignored, and the websocket protocol header is read
// only when the headers carry none. Repeats are accepted only when they agree.
func pollSecondsValue(headers http.Header, wsProtocolHeaders http.Header) (string, error) {
	raw, err := agreedValue(headers.Values(pollSecondsMetadata))
	if raw == "" && err == nil {
		raw, err = agreedValue(wsProtocolHeaders.Values(pollSecondsMetadata))
	}
	return raw, err
}

func agreedValue(values []string) (string, error) {
	raw := ""
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if raw != "" && v != raw {
			return "", nverrors.NewNVError(fmt.Errorf("%s was sent more than once with different values", pollSecondsMetadata)).
				WithCode(grpcCodes.InvalidArgument)
		}
		raw = v
	}
	return raw, nil
}

func isDecimalDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// acquisitionWindow is how long a session may wait for a worker, and from
// when. The zero value is the default: consts.Timeout from token mint, which
// is how long sessions waited before the wait could be extended.
type acquisitionWindow struct {
	// wait is longer than consts.Timeout, or zero for the default.
	wait time.Duration
	// startedAt is when the request arrived, so the wait runs on the same
	// clock as the caller's deadline. Zero means fallback.
	startedAt time.Time
}

// deadline is when the session stops waiting, or the zero time for the
// default.
func (w acquisitionWindow) deadline(fallback time.Time) time.Time {
	if w.wait <= 0 {
		return time.Time{}
	}
	if w.startedAt.IsZero() {
		return fallback.Add(w.wait)
	}
	return w.startedAt.Add(w.wait)
}

// ttlUntil is a cache TTL that ends at deadline. It is always positive:
// ttlcache treats zero as the cache default and negative values as never
// expiring, and neither is right for a deadline that has already passed.
func ttlUntil(deadline time.Time) time.Duration {
	if remaining := time.Until(deadline); remaining > time.Millisecond {
		return remaining
	}
	return time.Millisecond
}

// acquisitionWaitOrDefault is the wait a pending session actually has.
func acquisitionWaitOrDefault(wait time.Duration) time.Duration {
	if wait > 0 {
		return wait
	}
	return consts.Timeout
}

// parseGrpcTimeout reads a grpc-timeout header value: at most 8 ASCII digits
// followed by a unit. ok is false for a missing or malformed value, which is
// treated as no deadline; rejecting it is the gRPC server's job, not ours.
func parseGrpcTimeout(value string) (time.Duration, bool) {
	if len(value) < 2 || len(value) > 9 {
		return 0, false
	}
	var unit time.Duration
	switch value[len(value)-1] {
	case 'H':
		unit = time.Hour
	case 'M':
		unit = time.Minute
	case 'S':
		unit = time.Second
	case 'm':
		unit = time.Millisecond
	case 'u':
		unit = time.Microsecond
	case 'n':
		unit = time.Nanosecond
	default:
		return 0, false
	}
	n, err := strconv.ParseUint(value[:len(value)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	if n > uint64(math.MaxInt64/int64(unit)) {
		// Longer than any wait we would apply, so it cannot shorten one.
		return time.Duration(math.MaxInt64), true
	}
	return time.Duration(n) * unit, true
}
