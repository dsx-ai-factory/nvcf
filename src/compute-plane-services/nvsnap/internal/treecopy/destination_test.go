// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package treecopy

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// A destination may hold entries the copy did not make. A symlink among
// them, to a file or a directory outside, must not receive the copy's
// writes.
func TestCopyDoesNotWriteThroughDestinationSymlinks(t *testing.T) {
	for _, faithful := range []bool{false, true} {
		src, dst, outside := t.TempDir(), t.TempDir(), t.TempDir()
		mustWrite(t, filepath.Join(src, "f"), "captured")
		if err := os.MkdirAll(filepath.Join(src, "d"), 0o755); err != nil {
			t.Fatal(err)
		}
		mustWrite(t, filepath.Join(src, "d", "x"), "captured")

		target := filepath.Join(outside, "target")
		mustWrite(t, target, "keep")
		if err := os.Symlink(target, filepath.Join(dst, "f")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dst, "d")); err != nil {
			t.Fatal(err)
		}

		c := NewCopier(nil, nil)
		c.SetFaithful(faithful)
		_, _, _ = c.Copy(context.Background(), src, dst)

		if got, _ := os.ReadFile(target); string(got) != "keep" {
			t.Fatalf("faithful=%v: the copy wrote through a destination symlink: %q", faithful, got)
		}
		if _, err := os.Lstat(filepath.Join(outside, "x")); err == nil {
			t.Fatalf("faithful=%v: the copy created a file through a destination directory symlink", faithful)
		}
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
