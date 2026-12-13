// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// Review P2: a compile cache whose root is a link to another compiler's
// cache. The helper's seed refuses such a manifest whole, so the agent
// must not record or mark ready a capture of it: nothing is left in the
// capture's directory, no ready marker is written, and no peer is served
// it.
func TestS2bCaptureRefusesASymlinkedCompileCacheRoot(t *testing.T) {
	a := newTestAgent(t, t.TempDir())
	src := cacheTree(t)
	ti := filepath.Join(src, "cache", "torchinductor")
	if err := os.RemoveAll(ti); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".triton/cache", ti); err != nil {
		t.Fatal(err)
	}
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.captureCachedir(src, src, id, nil); err == nil {
		t.Error("a capture the seed refuses was taken")
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyFile)); err == nil {
		t.Error("a capture the seed refuses was marked ready")
	}
	dir := filepath.Join(a.config.CheckpointDir, id)
	if _, err := os.Stat(filepath.Join(dir, cachedirManifestFile)); err == nil {
		t.Error("a capture the seed refuses kept its manifest")
	}
	if serves, _ := a.cachedirServed(id, true); serves != nil {
		t.Error("a capture the seed refuses is served to peers")
	}
}
