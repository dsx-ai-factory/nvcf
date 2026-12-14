// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// Re-sweep of 6ad102c28 (P1-1): the capture-write Job copies a cachedir
// captured whole as the local store does, credential files left out.
func TestRunCaptureWriteLeavesOutCredentialFilesOfACachedir(t *testing.T) {
	host, dest := t.TempDir(), t.TempDir()
	for p, body := range map[string]string{"vol/model/token": "SECRET", "vol/cache/.netrc": "SECRET", "vol/cache/torchinductor/k.py": "code"} {
		full := filepath.Join(host, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	raw, _ := json.Marshal(capturePlan{Hash: "h", HostRoot: host, DestRoot: dest,
		Sources: []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: "/vol", DstSubpath: "out", SkipCredentials: true}}})
	t.Setenv("NVSNAP_CAPTURE_PLAN", base64.StdEncoding.EncodeToString(raw))
	if err := runCaptureWrite(context.Background(), silentLogger()); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"model/token", "cache/.netrc"} {
		if _, err := os.Stat(filepath.Join(dest, "out", p)); !os.IsNotExist(err) {
			t.Errorf("%s copied, or cannot be checked: %v", p, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dest, "out", "cache", "torchinductor", "k.py")); err != nil {
		t.Errorf("the compile cache was not copied: %v", err)
	}
}
