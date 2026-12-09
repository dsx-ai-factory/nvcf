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

package consumer

import (
	"errors"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/semaphore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
	"time"
)

func TestAdjustMaxBatchIfNeeded(t *testing.T) {
	tests := []struct {
		name           string
		err            error
		expectAdjusted bool
		expectError    bool
		expectedMax    int64
	}{
		{
			name:           "No adjustment needed",
			err:            errors.New("some other error"),
			expectAdjusted: false,
			expectError:    false,
			expectedMax:    10, // Should stay the same
		},
		{
			name:           "Adjustment needed",
			err:            errors.New("nats: Exceeded MaxRequestBatch of 5"),
			expectAdjusted: true,
			expectError:    false,
			expectedMax:    5, // Should be adjusted to 5
		},
		{
			name:           "Invalid adjustment format",
			err:            errors.New("nats: Exceeded MaxRequestBatch of invalid"),
			expectAdjusted: false,
			expectError:    true,
			expectedMax:    10, // Should stay the same
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			consumer := &GlobalNatsConsumer{
				workLimiter:         semaphore.NewWeighted(10),
				notifyWorkCompleted: sync.NewCond(&sync.Mutex{}),
			}

			adjusted, err := consumer.adjustMaxBatchIfNeeded(tt.err)

			assert.Equal(t, tt.expectAdjusted, adjusted)
			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if tt.expectAdjusted {
				assert.Equal(t, tt.expectedMax, consumer.pullBatchLimit())
			}
		})
	}
}

func TestReleaseWork(t *testing.T) {
	consumer := &GlobalNatsConsumer{
		workLimiter:         semaphore.NewWeighted(5),
		notifyWorkCompleted: sync.NewCond(&sync.Mutex{}),
	}

	// Acquire all slots
	acquired := consumer.workLimiter.TryAcquire(5)
	assert.True(t, acquired)
	assert.Equal(t, int64(0), consumer.workLimiter.MaxAvailable())

	// Now release one
	consumer.releaseWork()
	assert.Equal(t, int64(1), consumer.workLimiter.MaxAvailable())
}

func TestSetMaxRequestConcurrency(t *testing.T) {
	c := &GlobalNatsConsumer{
		workLimiter:         semaphore.NewWeighted(2),
		notifyWorkCompleted: sync.NewCond(&sync.Mutex{}),
	}
	assert.True(t, c.workLimiter.TryAcquire(2))

	c.SetMaxRequestConcurrency(3)
	assert.Equal(t, 3, c.MaxRequestConcurrency())
	assert.Equal(t, int64(1), c.workLimiter.MaxAvailable())
	assert.Equal(t, int64(3), c.pullBatchLimit(), "the batch size follows the limit")

	c.SetMaxRequestConcurrency(1)
	assert.Equal(t, int64(-1), c.workLimiter.MaxAvailable(), "in-flight work is not cut")
	assert.Equal(t, int64(1), c.pullBatchLimit())

	c.SetMaxRequestConcurrency(0)
	assert.Equal(t, 1, c.MaxRequestConcurrency(), "never below 1")
}

func TestSetMaxRequestConcurrencyRaisesTheBatchSizeAfterADip(t *testing.T) {
	c := &GlobalNatsConsumer{
		workLimiter:         semaphore.NewWeighted(3),
		notifyWorkCompleted: sync.NewCond(&sync.Mutex{}),
	}

	c.SetMaxRequestConcurrency(1)
	assert.Equal(t, int64(1), c.pullBatchLimit())
	c.SetMaxRequestConcurrency(3)
	assert.Equal(t, int64(3), c.pullBatchLimit(), "raising the limit restores the batch size")

	adjusted, err := c.adjustMaxBatchIfNeeded(errors.New("nats: Exceeded MaxRequestBatch of 2"))
	require.NoError(t, err)
	require.True(t, adjusted)
	assert.Equal(t, int64(2), c.pullBatchLimit())
	c.SetMaxRequestConcurrency(1)
	assert.Equal(t, int64(1), c.pullBatchLimit())
	c.SetMaxRequestConcurrency(3)
	assert.Equal(t, int64(2), c.pullBatchLimit(), "the server's MaxRequestBatch still bounds the batch")
}

func TestSetMaxRequestConcurrencyWakesAWaitingFetch(t *testing.T) {
	c := &GlobalNatsConsumer{
		workLimiter:         semaphore.NewWeighted(1),
		notifyWorkCompleted: sync.NewCond(&sync.Mutex{}),
	}
	assert.True(t, c.workLimiter.TryAcquire(1))
	waiting := make(chan struct{})
	got := make(chan int64, 1)
	go func() {
		c.notifyWorkCompleted.L.Lock()
		n := c.workLimiter.MaxAvailable()
		close(waiting) // sent while holding the lock: the resize below can only broadcast once Wait released it
		for n <= 0 {
			c.notifyWorkCompleted.Wait()
			n = c.workLimiter.MaxAvailable()
		}
		c.notifyWorkCompleted.L.Unlock()
		got <- n
	}()
	<-waiting
	c.SetMaxRequestConcurrency(2)
	t.Cleanup(func() {
		// On failure, release the waiter so the goroutine does not outlive the test.
		c.workLimiter.Release(1)
		c.notifyWorkCompleted.L.Lock()
		c.notifyWorkCompleted.Broadcast()
		c.notifyWorkCompleted.L.Unlock()
	})
	select {
	case n := <-got:
		assert.Equal(t, int64(1), n)
	case <-time.After(5 * time.Second):
		t.Fatal("SetMaxRequestConcurrency did not wake the waiting fetch")
	}
}

// TestShareWorkLimitWithKeepsInFlightWork is a consumer replacement (region change) while one request of the old
// consumer still runs: with share 2 the new consumer may admit only one more request, and the old request's release
// frees a slot for the new one.
func TestShareWorkLimitWithKeepsInFlightWork(t *testing.T) {
	prev := &GlobalNatsConsumer{workLimiter: semaphore.NewWeighted(2), notifyWorkCompleted: sync.NewCond(&sync.Mutex{})}
	require.True(t, prev.workLimiter.TryAcquire(1), "a request of the old consumer runs")

	next := &GlobalNatsConsumer{workLimiter: semaphore.NewWeighted(2), notifyWorkCompleted: sync.NewCond(&sync.Mutex{})}
	next.ShareWorkLimitWith(prev)
	next.SetMaxRequestConcurrency(2)

	assert.True(t, next.workLimiter.TryAcquire(1))
	assert.False(t, next.workLimiter.TryAcquire(1), "three requests on share 2")

	prev.releaseWork()
	assert.True(t, next.workLimiter.TryAcquire(1), "the old request's slot is free again")
	assert.Equal(t, 2, next.MaxRequestConcurrency())

	next.ShareWorkLimitWith(nil)
	next.ShareWorkLimitWith(next)
	assert.Same(t, prev.workLimiter, next.workLimiter)
}
