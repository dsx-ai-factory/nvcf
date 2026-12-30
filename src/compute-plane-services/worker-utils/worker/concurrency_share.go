/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package worker

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/metering"
)

// concurrencyShareAnnotation carries an HA utils replica's own request concurrency. NVCA gives one replica
// ceil(C / 2) and the other floor(C / 2), so the two add up to the function's concurrency C. The pod template's
// MAX_REQUEST_CONCURRENCY holds floor(C / 2) and is used until the annotation is set.
const concurrencyShareAnnotation = "nvca.nvcf.nvidia.io/max-request-concurrency"

// concurrencyShare is the request limit of an HA utils replica, read from the downward API annotations file.
type concurrencyShare struct {
	path       string
	limit      atomic.Int64
	configured int // the template value, the limit while no share is set
	ceil       int // the larger share is at most one above the template value
	functionID string
	ncaID      string
	// failing is set while reads fail, so a lasting failure is logged once. Only refresh uses it, from one goroutine.
	failing bool
}

// concurrencyShareFromEnv returns the share of an HA utils replica, nil for a bare utils pod.
func concurrencyShareFromEnv(configured int, functionID, ncaID string) *concurrencyShare {
	if !metering.HAReplicaFromEnv() {
		return nil
	}
	return newConcurrencyShare(metering.PodInfoAnnotationsFile, configured, functionID, ncaID)
}

func newConcurrencyShare(path string, configured int, functionID, ncaID string) *concurrencyShare {
	s := &concurrencyShare{path: path, configured: configured, ceil: configured + 1, functionID: functionID,
		ncaID: ncaID}
	s.limit.Store(int64(configured))
	s.refresh()
	return s
}

// Limit returns the current request limit.
func (s *concurrencyShare) Limit() int {
	return int(s.limit.Load())
}

// Capacity returns the largest limit this replica can get, for sizing the worker pool once.
func (s *concurrencyShare) Capacity() int {
	return s.ceil
}

// refresh reads the annotation and stores a valid value, or the template value when no share is set. A read error or an
// invalid value keeps the current limit. It reports the old and new limit when the limit changed.
func (s *concurrencyShare) refresh() (old, cur int, changed bool) {
	v, err := metering.ReadAnnotation(s.path, concurrencyShareAnnotation)
	if err != nil {
		s.fail("Cannot read the concurrency share, keeping the current limit", zap.Error(err))
		return 0, 0, false
	}
	n := s.configured // no share set (not yet, or removed): the template value applies
	if v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 1 {
			s.fail("Ignoring an invalid concurrency share, keeping the current limit", zap.String("value", v))
			return 0, 0, false
		}
		n = min(parsed, s.ceil)
	}
	s.failing = false
	prev := s.limit.Swap(int64(n))
	return int(prev), n, prev != int64(n)
}

// fail logs a warning on the first failed read of a streak.
func (s *concurrencyShare) fail(msg string, fields ...zap.Field) {
	if !s.failing {
		zap.L().Warn(msg, append(fields, zap.Int64("limit", s.limit.Load()),
			zap.String("function_id", s.functionID), zap.String("nca_id", s.ncaID))...)
	}
	s.failing = true
}

// watch rereads the annotation every interval until ctx ends and calls apply on each change.
func (s *concurrencyShare) watch(ctx context.Context, every time.Duration, apply func(old, cur int)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if old, cur, changed := s.refresh(); changed {
				apply(old, cur)
			}
		}
	}
}
