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

// A login writes through model/token. The symlink itself can be
// excluded, yet the credential would still be copied as a cached file.
func TestCachedirCredentialAlias(t *testing.T) {
	for _, link := range []string{"relative", "absolute", "hard"} {
		t.Run(link, func(t *testing.T) {
			src := cacheTree(t)
			dir := filepath.Join(src, "model")
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatal(err)
			}
			rel := "cache/torchinductor/hf_login"
			file := filepath.Join(src, rel)
			token := filepath.Join(dir, "token")
			plant(t, file, hostileToken)
			var err error
			switch link {
			case "relative":
				err = os.Symlink("../"+rel, token)
			case "absolute":
				err = os.Symlink("/opt/nvsnap/"+rel, token)
			case "hard":
				err = os.Link(file, token)
			}
			if err != nil {
				t.Fatal(err)
			}
			s := []checkpointstore.CaptureSource{{SrcPath: src, SkipCredentials: true}}
			local, err := checkpointstore.NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if _, err = local.Put(ctx, "login", s, checkpointstore.Manifest{}); err == nil {
				t.Error("local store published a cache with a credential alias")
			}
			if _, _, err = newTestCopier(t, "/").Copy(ctx, t.TempDir(), s); err == nil {
				t.Error("L2 writer accepted a cache with a credential alias")
			}
			// A fallback already excludes multiply linked regular files.
			a := bundleAgent(t)
			id := "login"
			if _, err = a.writeCachedirCapture(src, "/opt/nvsnap", id, nil); err == nil {
				if b, err := os.ReadFile(filepath.Join(a.config.CheckpointDir, id, "tree", rel)); err == nil && string(b) == hostileToken {
					t.Error("fallback copied a credential alias")
				}
			}
		})
	}
}

// The mount-holder may reattach a writer after a failed capture.
// Leftovers from the failed copy must never be promoted on a retry.
func TestCachedirRetriedWriter(t *testing.T) {
	host, dst := t.TempDir(), t.TempDir()
	seedFile(t, host, "vol/cache/torchinductor/k.py", "code", 0644)
	seedFile(t, dst, "cache/torchinductor/hf_login", hostileToken, 0600)
	src := []checkpointstore.CaptureSource{{SrcPath: "/vol", SkipCredentials: true}}
	if _, _, err := newTestCopier(t, host).Copy(context.Background(), dst, src); err == nil {
		t.Error("accepted the previous writer's files for publication")
	}
}
