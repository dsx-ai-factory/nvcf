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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/metering"
)

func writeShare(t *testing.T, path, value string) {
	t.Helper()
	content := "other=\"x\"\n"
	if value != "" {
		content += concurrencyShareAnnotation + "=\"" + value + "\"\n"
	}
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func TestConcurrencyShare(t *testing.T) {
	path := filepath.Join(t.TempDir(), "annotations")

	t.Run("no file yet: the template value", func(t *testing.T) {
		s := newConcurrencyShare(filepath.Join(t.TempDir(), "missing"), 2)
		assert.Equal(t, 2, s.Limit())
		assert.Equal(t, 3, s.Capacity())
	})
	t.Run("the larger share from the start", func(t *testing.T) {
		writeShare(t, path, "3")
		assert.Equal(t, 3, newConcurrencyShare(path, 2).Limit())
	})
	t.Run("invalid or missing values keep the current limit", func(t *testing.T) {
		writeShare(t, path, "3")
		s := newConcurrencyShare(path, 2)
		for _, v := range []string{"", "0", "-1", "abc"} {
			writeShare(t, path, v)
			_, _, changed := s.refresh()
			assert.False(t, changed, v)
			assert.Equal(t, 3, s.Limit(), v)
		}
	})
	t.Run("a value above the capacity is capped", func(t *testing.T) {
		writeShare(t, path, "9")
		assert.Equal(t, 3, newConcurrencyShare(path, 2).Limit())
	})
	t.Run("a change is reported once", func(t *testing.T) {
		writeShare(t, path, "2")
		s := newConcurrencyShare(path, 2)
		writeShare(t, path, "3")
		old, cur, changed := s.refresh()
		assert.True(t, changed)
		assert.Equal(t, [2]int{2, 3}, [2]int{old, cur})
		_, _, changed = s.refresh()
		assert.False(t, changed)
	})
}

func TestConcurrencyShareWatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "annotations")
	writeShare(t, path, "2")
	s := newConcurrencyShare(path, 2)

	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var changes [][2]int
	done := make(chan struct{})
	stop := func() { cancel(); <-done }
	t.Cleanup(stop) // also runs when a require below ends the test early; a second stop is a no-op
	go func() {
		defer close(done)
		s.watch(ctx, 5*time.Millisecond, func(old, cur int) {
			mu.Lock()
			changes = append(changes, [2]int{old, cur})
			mu.Unlock()
		})
	}()
	writeShare(t, path, "3")
	assert.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(changes) == 1 }, 2*time.Second, 5*time.Millisecond)
	stop()
	assert.Equal(t, [][2]int{{2, 3}}, changes)
}

func TestConcurrencyShareFromEnv(t *testing.T) {
	t.Setenv(metering.HAReplicaEnv, "")
	assert.Nil(t, concurrencyShareFromEnv(2), "a bare utils pod has no share")
	t.Setenv(metering.HAReplicaEnv, "true")
	assert.NotNil(t, concurrencyShareFromEnv(2))
}
