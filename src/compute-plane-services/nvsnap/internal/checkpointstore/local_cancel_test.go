// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A capture canceled after the walk queued every file, while a worker is
// still copying the first, is not committed: the workers skip the queued
// files, so the tree would hold one of three. Before, Put returned nil and
// the incomplete tree was published (review F13).
func TestPutCanceledAfterWalkCommitsNothing(t *testing.T) {
	t.Setenv("NVSNAP_TREECOPY_WORKERS", "1")
	src, store := t.TempDir(), t.TempDir()
	f, err := os.Create(filepath.Join(src, "a-shard"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(48 << 20); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"b-shard", "c-shard"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte("synthetic data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l, err := NewLocal(store)
	if err != nil {
		t.Fatal(err)
	}
	h := ComputeHash(HashInput{ModelID: "example"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := l.Put(ctx, h, []CaptureSource{{SrcPath: src}}, Manifest{CaptureMethod: "cachedir", CacheDir: "/work",
			Volumes: []VolumeMeta{{Name: "cachedir", Subpath: SubpathAt(""), FileCount: 3}}})
		done <- err
	}()
	// Cancel once the single worker has started on the first, large file:
	// the walk has queued the other two by then (the queue holds two jobs
	// per worker).
	deadline := time.Now().Add(5 * time.Second)
	for {
		if m, _ := filepath.Glob(filepath.Join(store, h+".tmp.*", "tree", "a-shard")); len(m) != 0 {
			cancel()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the first file's copy never started")
		}
		time.Sleep(100 * time.Microsecond)
	}
	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Put = %v, want context.Canceled", err)
	}
	if _, err := l.PathFor(h); !errors.Is(err, ErrNotFound) {
		t.Errorf("PathFor after a canceled Put = %v, want ErrNotFound: the incomplete tree was committed", err)
	}
	if left, _ := filepath.Glob(filepath.Join(store, h+".tmp.*")); len(left) != 0 {
		t.Errorf("staging left behind: %v", left)
	}
}
