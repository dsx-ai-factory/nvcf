// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/agent"
)

// The blocked startup path thaws a pod the agent's earlier run held frozen
// before it serves: a capture cut short by the restart must not leave the
// workload frozen while the agent is blocked.
func TestBlockedStartupThawsHoldsBeforeServing(t *testing.T) {
	ckpt := t.TempDir()
	cg := filepath.Join(t.TempDir(), "kubepods", "pod1", "cri-main")
	if err := os.MkdirAll(cg, 0o755); err != nil {
		t.Fatal(err)
	}
	freeze := filepath.Join(cg, "cgroup.freeze")
	if err := os.WriteFile(freeze, []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec := filepath.Join(ckpt, ".pod-holds", "s1_ns_p.json")
	if err := os.MkdirAll(filepath.Dir(rec), 0o755); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal([]string{cg})
	if err := os.WriteFile(rec, b, 0o644); err != nil {
		t.Fatal(err)
	}
	served := false
	serve := func(_ context.Context, _ string, v agent.DataFSVerdict) error {
		served = true
		if got, _ := os.ReadFile(freeze); string(got) != "0" {
			t.Errorf("serving while the held pod is still frozen (cgroup.freeze=%q)", got)
		}
		if _, err := os.Stat(rec); !os.IsNotExist(err) {
			t.Errorf("serving while the hold record remains: %v", err)
		}
		return nil
	}
	cfg := agent.Config{CheckpointDir: ckpt, ListenAddr: "127.0.0.1:0"}
	v := agent.DataFSVerdict{Result: agent.DataFSOnImage}
	if err := runDataFSBlocked(context.Background(), cfg, v, nil, logrus.NewEntry(logrus.New()), serve); err != nil {
		t.Fatal(err)
	}
	if !served {
		t.Error("the blocked agent did not serve its probes")
	}
}
