// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A checkpoint fetched to this node lands in <CheckpointDir>/<id> in
// place. A restore placeholder may already have that directory (and its
// gpushare store) bind-mounted, created empty by the kubelet, so a fetch
// never replaces the directory or its subdirectories: it fills them.
//
// A fetch marks itself in <CheckpointDir>/.fetching/<id>, outside the
// checkpoint (peers serve the checkpoint's whole tree). The checkpoint is
// complete when its images are there and no fetch is marked: a fetch that
// stopped part way, with the agent, keeps its mark and is redone.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

const fetchingDirName = ".fetching"

// localFetchLocks serializes the fetches of one checkpoint on this node.
var localFetchLocks sync.Map // checkpoint id -> *localFetchState

type localFetchState struct {
	sync.Mutex
	epoch atomic.Uint64
}

func fetchState(id string) *localFetchState {
	m, _ := localFetchLocks.LoadOrStore(id, &localFetchState{})
	return m.(*localFetchState)
}

func lockLocalFetch(id string) func() {
	mu := fetchState(id)
	mu.Lock()
	return mu.Unlock
}

// peerReadGuard checks the marker on either side of a listing or file
// open. The epoch catches a fetch that came and went between checks.
// Readers never wait for a fetch (two nodes can be fetching from one
// another), and a read alone does not add a key to localFetchLocks.
func peerReadGuard(root, id string) func() bool {
	epoch := func() uint64 {
		if s, ok := localFetchLocks.Load(id); ok {
			return s.(*localFetchState).epoch.Load()
		}
		return 0
	}
	before := epoch()
	unmarked := func() bool {
		_, err := os.Lstat(fetchMarker(root, id))
		return os.IsNotExist(err)
	}
	clearAtStart := unmarked()
	return func() bool { return clearAtStart && unmarked() && epoch() == before }
}

func fetchMarker(checkpointDir, id string) string {
	return filepath.Join(checkpointDir, fetchingDirName, id)
}

// localCheckpointComplete reports whether checkpoint id is whole on this
// node: a CRIU dump's inventory.img and, for new dumps, its validated
// nonce, or a cachedir capture's manifest (criu_fallback.go).
func localCheckpointComplete(checkpointDir, id string) bool {
	if _, err := os.Stat(fetchMarker(checkpointDir, id)); err == nil {
		return false
	}
	dir := filepath.Join(checkpointDir, id)
	if fi, err := os.Stat(filepath.Join(dir, "inventory.img")); err == nil && fi.Size() > 0 {
		_, nonceErr := readCaptureNonce(dir)
		return nonceErr == nil
	}
	return cachedirCaptureComplete(dir)
}

// beginLocalFetch marks a fetch of id and empties what an earlier fetch
// left, keeping the directories.
func beginLocalFetch(checkpointDir, id string) error {
	if err := os.MkdirAll(filepath.Join(checkpointDir, fetchingDirName), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(fetchMarker(checkpointDir, id), nil, 0o644); err != nil {
		return err
	}
	fetchState(id).epoch.Add(1)
	dir := filepath.Join(checkpointDir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return clearFiles(dir)
}

// errSourceSpanKept: a done fetch could not drop the source node's restore
// span. The checkpoint is still marked done: fetching it again would cost
// far more than budgeting this restore with that node's span.
var errSourceSpanKept = report.Sentinel(report.NewCode("SOURCE_SPAN_KEPT"), report.Msg("the fetched checkpoint keeps the source node's restore span"))

// endLocalFetch records the fetch's outcome: done, or emptied for the
// next try. A done fetch first drops what the source node kept of its
// own (nodeLocalCheckpointFile), whichever tier copied it: the rails and
// the shared filesystem copy a whole directory, and an older peer still
// lists its restore span. It is marked done either way; errSourceSpanKept
// says the span stayed.
func endLocalFetch(checkpointDir, id string, ok bool) error {
	dir := filepath.Join(checkpointDir, id)
	if !ok {
		_ = clearFiles(dir)
		return nil
	}
	spanErr := os.Remove(filepath.Join(dir, restoreSpanFile)) //nolint:gosec // id is one EnsureLocal validated
	if os.IsNotExist(spanErr) {
		spanErr = nil
	}
	if err := os.Remove(fetchMarker(checkpointDir, id)); err != nil {
		return errors.Join(err, spanErr)
	}
	if spanErr != nil {
		return fmt.Errorf("%w: %w", errSourceSpanKept, spanErr)
	}
	return nil
}

// clearFiles removes every non-directory under dir and keeps the
// directories, which a placeholder may hold bind-mounted.
func clearFiles(dir string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		return os.Remove(p)
	})
}
