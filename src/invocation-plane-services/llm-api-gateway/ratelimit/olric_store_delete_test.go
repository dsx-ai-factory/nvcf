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

package ratelimit

import (
	"context"
	"errors"
	"testing"

	"github.com/olric-data/olric"
)

type deleteRecordingOlricDMapForStoreTest struct {
	olric.DMap

	called  bool
	gotCtx  context.Context
	gotKeys []string
	deleted int
	err     error
}

func (f *deleteRecordingOlricDMapForStoreTest) Delete(ctx context.Context, keys ...string) (int, error) {
	f.called = true
	f.gotCtx = ctx
	f.gotKeys = append([]string(nil), keys...)
	return f.deleted, f.err
}

func TestOlricDMapStoreDeleteEmptyKeys(t *testing.T) {
	fake := &deleteRecordingOlricDMapForStoreTest{}
	store := &olricDMapStore{dmap: fake}

	if err := store.Delete(context.Background()); err != nil {
		t.Fatalf("Delete() with no keys returned error: %v", err)
	}
	if fake.called {
		t.Fatal("Delete() called underlying DMap.Delete for an empty key list")
	}
}

func TestOlricDMapStoreDeleteForwardsKeys(t *testing.T) {
	fake := &deleteRecordingOlricDMapForStoreTest{deleted: 2}
	store := &olricDMapStore{dmap: fake}
	ctx := context.Background()

	if err := store.Delete(ctx, "alpha", "beta"); err != nil {
		t.Fatalf("Delete() returned error: %v", err)
	}
	if !fake.called {
		t.Fatal("Delete() did not call underlying DMap.Delete")
	}
	if fake.gotCtx != ctx {
		t.Fatal("Delete() did not forward the context to DMap.Delete")
	}
	if len(fake.gotKeys) != 2 || fake.gotKeys[0] != "alpha" || fake.gotKeys[1] != "beta" {
		t.Fatalf("Delete() forwarded keys %q, want %q", fake.gotKeys, []string{"alpha", "beta"})
	}
}

func TestOlricDMapStoreDeleteWrapsUnderlyingError(t *testing.T) {
	sentinel := errors.New("underlying dmap delete error")
	fake := &deleteRecordingOlricDMapForStoreTest{err: sentinel}
	store := &olricDMapStore{dmap: fake}

	err := store.Delete(context.Background(), "alpha")
	if err == nil {
		t.Fatal("Delete() returned nil error, want wrapped underlying error")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("Delete() error = %v, want errors.Is(err, sentinel)", err)
	}
	if !fake.called {
		t.Fatal("Delete() did not call underlying DMap.Delete")
	}
}
