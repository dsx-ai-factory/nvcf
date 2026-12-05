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

package ratelimiter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/olric-data/olric"
)

// fakeDMap implements only the DMap methods the stats scan uses.
type fakeDMap struct {
	olric.DMap
	keys    int
	gets    atomic.Int64
	scans   atomic.Int64
	scanned chan struct{}
	release chan struct{}
}

func (f *fakeDMap) Scan(context.Context, ...olric.ScanOption) (olric.Iterator, error) {
	// Only the first scan blocks, so a second concurrent scan is observable.
	if f.scans.Add(1) == 1 && f.scanned != nil {
		close(f.scanned)
		<-f.release
	}
	return &fakeIterator{remaining: f.keys}, nil
}

func (f *fakeDMap) Get(context.Context, string) (*olric.GetResponse, error) {
	f.gets.Add(1)
	return nil, errors.New("not found")
}

type fakeIterator struct {
	remaining int
	next      int
}

func (i *fakeIterator) Next() bool {
	if i.remaining == 0 {
		return false
	}
	i.remaining--
	i.next++
	return true
}

func (i *fakeIterator) Key() string { return fmt.Sprintf("key-%d", i.next) }

func (i *fakeIterator) Close() {}

func TestCountOlricKeysStopsAtMaxKeys(t *testing.T) {
	dmap := &fakeDMap{keys: 50}
	stats, err := CountOlricKeys(context.Background(), dmap, "limiter", 10)
	if err != nil {
		t.Fatalf("CountOlricKeys: %v", err)
	}
	if stats.TotalKeys != 10 || !stats.Truncated {
		t.Fatalf("got TotalKeys=%d Truncated=%v, want 10 and true", stats.TotalKeys, stats.Truncated)
	}
	if got := dmap.gets.Load(); got != 10 {
		t.Fatalf("got %d Get calls, want 10", got)
	}
}

func TestCountOlricKeysScansEverythingUnderLimit(t *testing.T) {
	dmap := &fakeDMap{keys: 5}
	stats, err := CountOlricKeys(context.Background(), dmap, "limiter", 10)
	if err != nil {
		t.Fatalf("CountOlricKeys: %v", err)
	}
	if stats.TotalKeys != 5 || stats.Truncated {
		t.Fatalf("got TotalKeys=%d Truncated=%v, want 5 and false", stats.TotalKeys, stats.Truncated)
	}
}

func TestCountOlricKeysStopsWhenContextEnds(t *testing.T) {
	dmap := &fakeDMap{keys: 50}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats, err := CountOlricKeys(ctx, dmap, "limiter", 100)
	if err != nil {
		t.Fatalf("CountOlricKeys: %v", err)
	}
	if stats.TotalKeys != 0 || !stats.Truncated {
		t.Fatalf("got TotalKeys=%d Truncated=%v, want 0 and true", stats.TotalKeys, stats.Truncated)
	}
}

func TestOlricStatsHandlerRejectsConcurrentScans(t *testing.T) {
	dmap := &fakeDMap{keys: 1, scanned: make(chan struct{}), release: make(chan struct{})}
	handler := OlricStatsHandler(dmap, "limiter")

	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler(first, httptest.NewRequest(http.MethodGet, "/debug/olric/keys", nil))
	}()
	<-dmap.scanned

	second := httptest.NewRecorder()
	handler(second, httptest.NewRequest(http.MethodGet, "/debug/olric/keys", nil))
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("concurrent scan got status %d, want %d", second.Code, http.StatusTooManyRequests)
	}

	close(dmap.release)
	<-done
	if first.Code != http.StatusOK {
		t.Fatalf("first scan got status %d, want %d", first.Code, http.StatusOK)
	}
}
