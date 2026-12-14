// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// Re-sweep of 6ad102c28 (P1-1): the L2 writer copies a cachedir captured
// whole as the local store does, credential files left out.
func TestAgentCopierLeavesOutCredentialFilesOfACachedir(t *testing.T) {
	hostRoot, destRoot := t.TempDir(), t.TempDir()
	seedFile(t, hostRoot, "vol/model/token", "SECRET", 0o600)
	seedFile(t, hostRoot, "vol/cache/.netrc", "SECRET", 0o600)
	seedFile(t, hostRoot, "vol/cache/torchinductor/k.py", "code", 0o644)
	src := []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: "/vol", DstSubpath: "out", SkipCredentials: true}}
	if _, _, err := newTestCopier(t, hostRoot).Copy(context.Background(), destRoot, src); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"model/token", "cache/.netrc"} {
		if _, err := os.Stat(filepath.Join(destRoot, "out", p)); !os.IsNotExist(err) {
			t.Errorf("%s copied, or cannot be checked: %v", p, err)
		}
	}
	if _, err := os.Stat(filepath.Join(destRoot, "out", "cache", "torchinductor", "k.py")); err != nil {
		t.Errorf("the compile cache was not copied: %v", err)
	}
}
