// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The calls canary_test.go makes whose shape the evidence rework changes,
// as the tree before it has them. Where the tree before it composes a
// failure inline in a long function (a dump's, a CRIU restore's), the
// composition is copied here as it is there.

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func canaryToolLog(*testing.T, *Agent) {}

func canaryRunTool(ctx context.Context, script string, args []string) (string, error) {
	return runTool(exec.CommandContext(ctx, "sh", "-c", script), args)
}

func canaryServerHandler(h http.Handler) http.Handler { return redactErrors(h) }

func canaryMembersFailed(what, session string, total int, name string, err error) error {
	return membersFailed(what, session, total, []string{memberFailure(name, err.Error())})
}

// pidns_capture.go's dump failure.
func canaryDumpFailure(ctx context.Context, dir, script string) error {
	out, err := runDump(ctx, time.Minute, nil, "sh", "-c", script)
	if err != nil {
		return fmt.Errorf("criu-v2 pid-namespace dump: %w (output: %s; dump.log tail: %s)", err,
			quoteOutput(out), tailOfFile(filepath.Join(dir, "dump.log"), 6))
	}
	return nil
}

// restore_v2.go's CRIU restore failure.
func canaryRestoreFailure(ctx context.Context, dir, script string) error {
	cmd := exec.CommandContext(ctx, "sh", "-c", script)
	out := toolOutput()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		tail := tailOfFile(filepath.Join(dir, "restore.log"), 8)
		return fmt.Errorf("criu-v2 restore: %w (output: %s; restore.log tail: %s)", err, out.quote(), tail)
	}
	return nil
}

func canaryDataFSEvent(ctx context.Context, a *Agent, v DataFSVerdict) error {
	return RecordDataFSBlockedEvent(ctx, a.kubeClient, "n0", v)
}

func canaryDataFSHandler(_ *Agent, v DataFSVerdict) http.Handler {
	return redactErrors(dataFSBlockedHandler(v))
}

func canaryWriteFailure(w http.ResponseWriter, err error) {
	redactErrors(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	})).ServeHTTP(w, &http.Request{})
}
