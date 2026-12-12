// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package mountinfo

import (
	"os"
	"path/filepath"
	"testing"
)

// A process whose leader thread exited while another thread runs: its
// mounts are read through the live thread, never the leader's (EINVAL).
func TestMountinfoPathForRoot_LeaderExited(t *testing.T) {
	base := t.TempDir()
	put := func(rel, s string) {
		p := filepath.Join(base, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put("7/stat", "7 (py) Z 1 1 1\n")
	put("7/task/9/status", "Name:\tw\nState:\tS (sleeping)\nTgid:\t7\n")
	put("7/task/9/mountinfo",
		"1 0 0:1 / / rw - overlay overlay rw,lowerdir=/l,upperdir=/up,workdir=/w\n"+
			"2 1 0:2 / /dev/shm rw - tmpfs shm rw\n")
	up, err := ResolveOverlayUpperdirAtRoot(base, 7)
	if err != nil || up != "/up" {
		t.Errorf("upperdir %q, %v; want /up", up, err)
	}
	mps, err := NonRootMountPointsAtRoot(base, 7)
	if err != nil || len(mps) != 1 || mps[0] != "/dev/shm" {
		t.Errorf("mount points %v, %v; want [/dev/shm]", mps, err)
	}
}
