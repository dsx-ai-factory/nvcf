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

package lastcluster

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestKey(t *testing.T) {
	key := Key("routing-key", "model", "mt:v1:session:abc")
	if !strings.HasPrefix(key, "lc:v1:") || len(key) != len("lc:v1:")+64 {
		t.Fatalf("Key() = %q, want lc:v1: plus 64 hex characters", key)
	}
	if Key("ab", "c", "d") == Key("a", "bc", "d") {
		t.Fatal("Key() collides for different splits of the same bytes")
	}
}

func TestValidClusterID(t *testing.T) {
	cases := map[string]bool{
		"":                                   false,
		"cluster b":                          true,
		strings.Repeat("a", MaxValueBytes):   true,
		strings.Repeat("a", MaxValueBytes+1): false,
		"bad\nvalue":                         false,
		"caf\xc3\xa9":                        false,
	}
	for value, want := range cases {
		if got := validClusterID(value); got != want {
			t.Errorf("validClusterID(%q) = %v, want %v", value, got, want)
		}
	}
}

func TestLocalStoreTTL(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	store := NewLocalStore(10)
	store.now = func() time.Time { return now }
	ttl := time.Minute

	_ = store.Set(ctx, "k", "A", ttl)
	now = now.Add(ttl / 2)
	_ = store.Set(ctx, "k", "B", ttl)
	now = now.Add(ttl/2 + ttl/4)
	if value, ok, _ := store.Get(ctx, "k"); !ok || value != "B" {
		t.Fatalf("Get() past the first TTL = %q, %v; want B, true since the rewrite reset it", value, ok)
	}
	// The read above does not extend the TTL.
	now = now.Add(ttl / 4)
	if _, ok, _ := store.Get(ctx, "k"); ok || store.Len() != 0 {
		t.Fatalf("Get() at TTL = hit=%v, Len()=%d; want a miss that drops the entry", ok, store.Len())
	}
}

func TestLocalStoreEvictsLeastRecentlyUsed(t *testing.T) {
	ctx := context.Background()
	store := NewLocalStore(2)
	_ = store.Set(ctx, "a", "A", time.Minute)
	_ = store.Set(ctx, "b", "B", time.Minute)
	if _, ok, _ := store.Get(ctx, "a"); !ok {
		t.Fatal("Get(a) = miss, want hit")
	}
	_ = store.Set(ctx, "c", "C", time.Minute)

	if store.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", store.Len())
	}
	for key, want := range map[string]bool{"a": true, "b": false, "c": true} {
		if _, ok, _ := store.Get(ctx, key); ok != want {
			t.Fatalf("Get(%s) hit = %v, want %v", key, ok, want)
		}
	}
}

func TestOlricStoreNilDMap(t *testing.T) {
	ctx := context.Background()
	store := NewOlricStore(nil)
	if store == nil {
		t.Fatal("NewOlricStore(nil) returned nil")
	}

	for name, fn := range map[string]func(){
		"Get": func() { _, _, _ = store.Get(ctx, "k") },
		"Set": func() { _ = store.Set(ctx, "k", "v", time.Minute) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s on nil dmap did not panic", name)
				}
			}()
			fn()
		}()
	}
}

type lookupResultStore struct {
	value string
}

func (s *lookupResultStore) Get(ctx context.Context, key string) (string, bool, error) {
	return s.value, true, nil
}

func (s *lookupResultStore) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return nil
}

type lookupDeadlineContext struct {
	done chan struct{}
}

func (c *lookupDeadlineContext) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (c *lookupDeadlineContext) Done() <-chan struct{} {
	// Let the lookup goroutine deliver its buffered result before making both
	// select branches ready. This does not depend on wall-clock scheduling.
	synctest.Wait()
	return c.done
}

func (c *lookupDeadlineContext) Err() error {
	return context.Canceled
}

func (c *lookupDeadlineContext) Value(key any) any {
	return nil
}

func TestTrackerRunLookupPrefersResultAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for i := 0; i < 30; i++ {
			store := &lookupResultStore{value: "cluster-a"}
			tracker := NewTracker(store, Options{TTL: time.Minute, LookupTimeout: time.Second})
			ctx := &lookupDeadlineContext{done: make(chan struct{})}
			close(ctx.done)

			tracker.lookupSlots <- struct{}{}
			res := tracker.runLookup(ctx, "key")
			if res.err != nil || !res.ok || res.value != "cluster-a" {
				t.Fatalf("call %d: runLookup() = %+v, want cluster-a result even at deadline", i, res)
			}
		}
	})
}

func TestTrackerDrainReturnsWhenContextDone(t *testing.T) {
	tracker := NewTracker(nil, Options{})
	tracker.writes = 1
	tracker.idle = make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	tracker.Drain(ctx)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Drain() took %v after context cancellation, want prompt return", elapsed)
	}
}

func TestNewLocalStoreClampsMaxEntries(t *testing.T) {
	ctx := context.Background()

	for _, maxEntries := range []int{0, -5} {
		store := NewLocalStore(maxEntries)
		if store.maxEntries != 1 {
			t.Fatalf("NewLocalStore(%d).maxEntries = %d, want 1", maxEntries, store.maxEntries)
		}

		_ = store.Set(ctx, "a", "A", time.Minute)
		_ = store.Set(ctx, "b", "B", time.Minute)

		if store.Len() != 1 {
			t.Fatalf("NewLocalStore(%d): Len() = %d, want 1", maxEntries, store.Len())
		}
		if _, ok, _ := store.Get(ctx, "a"); ok {
			t.Fatalf("NewLocalStore(%d): Get(a) = hit, want evicted entry to miss", maxEntries)
		}
		if value, ok, _ := store.Get(ctx, "b"); !ok || value != "B" {
			t.Fatalf("NewLocalStore(%d): Get(b) = %q, %v; want B, true", maxEntries, value, ok)
		}
	}
}

func TestOlricStoreNilDMapGetPanicsWithKey(t *testing.T) {
	store := NewOlricStore(nil)
	if store == nil {
		t.Fatal("NewOlricStore(nil) returned nil")
	}
	if store.dmap != nil {
		t.Fatal("NewOlricStore(nil) stored a non-nil DMap")
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Get on a nil DMap did not panic")
		}
	}()

	value, ok, err := store.Get(context.Background(), "lastcluster-key")
	if value != "" || ok || err != nil {
		t.Fatalf("Get() = (%q, %v, %v), want zero values before panic", value, ok, err)
	}
}

func TestOlricStoreNilDMapSetPanicsWithTTL(t *testing.T) {
	store := NewOlricStore(nil)

	defer func() {
		if recover() == nil {
			t.Fatal("Set on a nil DMap did not panic")
		}
	}()

	if err := store.Set(context.Background(), "lastcluster-key", "cluster-a", time.Minute); err != nil {
		t.Fatalf("Set() error = %v before panic, want nil", err)
	}
}

func TestOlricStoreZeroValueDMapPanics(t *testing.T) {
	var store OlricStore
	if store.dmap != nil {
		t.Fatal("zero-value OlricStore has a non-nil DMap")
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Get on zero-value OlricStore did not panic")
		}
	}()

	_, _, _ = store.Get(context.Background(), "zero-value-key")
}

func TestNewOlricStoreReturnsDistinctInstances(t *testing.T) {
	first := NewOlricStore(nil)
	second := NewOlricStore(nil)
	if first == nil || second == nil {
		t.Fatal("NewOlricStore(nil) returned a nil store")
	}
	if first == second {
		t.Fatal("NewOlricStore(nil) returned the same instance twice")
	}
	if first.dmap != nil || second.dmap != nil {
		t.Fatal("NewOlricStore(nil) stored a non-nil DMap")
	}
}

func TestOlricStoreZeroValueDMapSetPanicsAppended(t *testing.T) {
	var store OlricStore

	defer func() {
		if recover() == nil {
			t.Fatal("Set on zero-value OlricStore did not panic")
		}
	}()

	if err := store.Set(context.Background(), "zero-value-key", "cluster-a", time.Minute); err != nil {
		t.Fatalf("Set() error = %v before panic, want nil", err)
	}
}

func TestOlricStoreNilDMapGetPanicValueNonNilAppended(t *testing.T) {
	store := NewOlricStore(nil)
	ctx := context.Background()

	defer func() {
		if got := recover(); got == nil {
			t.Fatal("Get on a nil DMap did not panic")
		}
	}()

	_, _, _ = store.Get(ctx, "nil-panic-key")
}

func TestOlricStoreNilDMapSetPanicValueNonNilAppended(t *testing.T) {
	store := NewOlricStore(nil)
	ctx := context.Background()

	defer func() {
		if got := recover(); got == nil {
			t.Fatal("Set on a nil DMap did not panic")
		}
	}()

	_ = store.Set(ctx, "nil-panic-key", "cluster-a", time.Second)
}

type scriptedLookupStore struct {
	value string
	ok    bool
	err   error
}

func (s *scriptedLookupStore) Get(ctx context.Context, key string) (string, bool, error) {
	return s.value, s.ok, s.err
}

func (s *scriptedLookupStore) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return nil
}

type lookupStoreError struct {
	message string
}

func (e lookupStoreError) Error() string {
	return e.message
}

func TestTrackerRunLookupStoreErrorDoesNotCache(t *testing.T) {
	storeErr := lookupStoreError{message: "lookup backend unavailable"}
	store := &scriptedLookupStore{err: storeErr}
	tracker := NewTracker(store, Options{TTL: time.Minute, LookupTimeout: time.Second})

	tracker.lookupSlots <- struct{}{}
	res := tracker.runLookup(context.Background(), "key")
	if res.ok {
		t.Fatalf("runLookup() ok = true on store error; result = %+v", res)
	}
	if res.value != "" {
		t.Fatalf("runLookup() value = %q on store error, want empty", res.value)
	}
	if res.err != nil && !strings.Contains(res.err.Error(), storeErr.message) {
		t.Fatalf("runLookup() error = %v, want it to mention %q", res.err, storeErr.message)
	}

	select {
	case tracker.lookupSlots <- struct{}{}:
	case <-time.After(time.Second):
		t.Fatal("runLookup() did not release its lookup slot after a store error")
	}

	store.err = nil
	store.ok = true
	store.value = "cluster-b"
	res = tracker.runLookup(context.Background(), "key")
	if res.err != nil || !res.ok || res.value != "cluster-b" {
		t.Fatalf("runLookup() after store recovery = %+v, want cluster-b", res)
	}
}

func TestLocalStoreOverwriteKeepsSingleEntry(t *testing.T) {
	ctx := context.Background()
	store := NewLocalStore(2)

	value, ok, err := store.Get(ctx, "missing")
	if err != nil || ok || value != "" {
		t.Fatalf("Get(missing) = (%q, %v, %v), want (\"\", false, nil)", value, ok, err)
	}

	_ = store.Set(ctx, "k", "first", time.Minute)
	_ = store.Set(ctx, "k", "second", time.Minute)

	if store.Len() != 1 {
		t.Fatalf("Len() = %d after overwriting one key, want 1", store.Len())
	}
	value, ok, err = store.Get(ctx, "k")
	if err != nil || !ok || value != "second" {
		t.Fatalf("Get(k) = (%q, %v, %v), want (\"second\", true, nil)", value, ok, err)
	}
}

func TestKeyIsDeterministic(t *testing.T) {
	first := Key("routing-key", "model", "mt:v1:session:abc")
	second := Key("routing-key", "model", "mt:v1:session:abc")
	if first != second {
		t.Fatalf("Key() returned %q then %q for identical input, want deterministic output", first, second)
	}
	if first == Key("other-routing-key", "model", "mt:v1:session:abc") {
		t.Fatal("Key() does not depend on the routing key")
	}
}

func TestOlricStoreNilDMapPanicIsNilPointerDereference(t *testing.T) {
	cases := map[string]func(*OlricStore){
		"Get": func(s *OlricStore) {
			_, _, _ = s.Get(context.Background(), "panic-message-key")
		},
		"Set": func(s *OlricStore) {
			_ = s.Set(context.Background(), "panic-message-key", "cluster-a", time.Minute)
		},
	}
	for name, call := range cases {
		store := NewOlricStore(nil)
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("%s on nil DMap did not panic", name)
				}
				err, ok := r.(error)
				if !ok {
					t.Fatalf("%s panic value = %T (%v), want an error", name, r, r)
				}
				if !strings.Contains(err.Error(), "nil pointer dereference") {
					t.Fatalf("%s panic = %q, want it to mention nil pointer dereference", name, err.Error())
				}
			}()
			call(store)
		}()
	}
}

func TestOlricStoreSetWithCanceledContextStillPanics(t *testing.T) {
	store := NewOlricStore(nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	defer func() {
		if recover() == nil {
			t.Fatal("Set on nil DMap with a canceled context returned without panicking")
		}
	}()

	_ = store.Set(ctx, "canceled-key", "cluster-a", time.Second)
	t.Fatal("Set returned normally before any panic was observed")
}

func TestOlricStoreGetWithCanceledContextStillPanics(t *testing.T) {
	store := NewOlricStore(nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	defer func() {
		if recover() == nil {
			t.Fatal("Get on nil DMap with a canceled context returned without panicking")
		}
	}()

	value, ok, err := store.Get(ctx, "canceled-key")
	if value != "" || ok || err != nil {
		t.Fatalf("Get() = (%q, %v, %v), want zero values before panic", value, ok, err)
	}
}

func TestOlricStoreCopiedNilDMapPanics(t *testing.T) {
	origin := NewOlricStore(nil)
	copied := &OlricStore{dmap: origin.dmap}
	if copied.dmap != nil {
		t.Fatal("copied OlricStore has a non-nil DMap")
	}

	defer func() {
		if recover() == nil {
			t.Fatal("Get on copied nil DMap did not panic")
		}
	}()

	_, _, _ = copied.Get(context.Background(), "copied-key")
}

func TestOlricStoreSetZeroTTLOnNilDMapPanics(t *testing.T) {
	store := NewOlricStore(nil)

	defer func() {
		if recover() == nil {
			t.Fatal("Set with zero TTL on nil DMap did not panic")
		}
	}()

	_ = store.Set(context.Background(), "zero-ttl-key", "cluster-a", 0)
}

func TestTrackerDrainIdleReturnsImmediately(t *testing.T) {
	tracker := NewTracker(nil, Options{})

	start := time.Now()
	tracker.Drain(context.Background())
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Drain() on an idle tracker took %v, want prompt return", elapsed)
	}
}
