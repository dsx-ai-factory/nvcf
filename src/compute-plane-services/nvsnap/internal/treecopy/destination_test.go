// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package treecopy

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// A destination may hold entries the copy did not make. A symlink among
// them, to a file or a directory outside, must not receive the copy's
// writes.
func TestCopyDoesNotWriteThroughDestinationSymlinks(t *testing.T) {
	for _, faithful := range []bool{false, true} {
		// The copy replaces a file symlink with the captured file.
		t.Run(fmt.Sprintf("file symlink faithful=%v", faithful), func(t *testing.T) {
			src, dst, outside := t.TempDir(), t.TempDir(), t.TempDir()
			mustWrite(t, filepath.Join(src, "f"), "captured")
			target := filepath.Join(outside, "target")
			mustWrite(t, target, "keep")
			if err := os.Symlink(target, filepath.Join(dst, "f")); err != nil {
				t.Fatal(err)
			}

			c := NewCopier(nil, nil)
			c.SetFaithful(faithful)
			if _, _, err := c.Copy(context.Background(), src, dst); err != nil {
				t.Fatalf("Copy: %v", err)
			}
			if got, _ := os.ReadFile(target); string(got) != "keep" {
				t.Fatalf("the copy wrote through a destination symlink: %q", got)
			}
			if got, _ := os.ReadFile(filepath.Join(dst, "f")); string(got) != "captured" {
				t.Fatalf("dst/f = %q, want the captured content", got)
			}
		})
		// A directory symlink to outside the destination fails the copy.
		t.Run(fmt.Sprintf("directory symlink faithful=%v", faithful), func(t *testing.T) {
			src, dst, outside := t.TempDir(), t.TempDir(), t.TempDir()
			if err := os.MkdirAll(filepath.Join(src, "d"), 0o755); err != nil {
				t.Fatal(err)
			}
			mustWrite(t, filepath.Join(src, "d", "x"), "captured")
			if err := os.Symlink(outside, filepath.Join(dst, "d")); err != nil {
				t.Fatal(err)
			}

			c := NewCopier(nil, nil)
			c.SetFaithful(faithful)
			if _, _, err := c.Copy(context.Background(), src, dst); err == nil {
				t.Fatal("Copy through a directory symlink to outside the destination must fail")
			}
			if _, err := os.Lstat(filepath.Join(outside, "x")); err == nil {
				t.Fatal("the copy created a file through a destination directory symlink")
			}
		})
	}
}

// A file already at the destination may be a hard link to a file outside
// it. The copy replaces the name; it does not write into that inode.
func TestCopyDoesNotWriteThroughDestinationHardlinks(t *testing.T) {
	base := t.TempDir()
	src, dst, outside := filepath.Join(base, "src"), filepath.Join(base, "dst"), filepath.Join(base, "outside")
	for _, d := range []string{src, dst, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(t, filepath.Join(src, "f"), "captured")
	target := filepath.Join(outside, "target")
	mustWrite(t, target, "keep")
	if err := os.Link(target, filepath.Join(dst, "f")); err != nil {
		t.Fatal(err)
	}

	if _, _, err := NewCopier(nil, nil).Copy(context.Background(), src, dst); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(target); string(got) != "keep" {
		t.Fatalf("the copy wrote through a destination hard link: %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(dst, "f")); string(got) != "captured" {
		t.Fatalf("dst/f = %q, want the captured content", got)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
