// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package toollog

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

// WorkDir holds the work directories of tools that write their own files
// (NewWork), under the tool log directory: never in a directory the node
// serves or copies off.
const WorkDir = ".work"

// Work is a private directory (0700) in the tool log for one run of a
// tool that writes files of its own there: CRIU's work directory (-W),
// where it writes its log (-o), its stats and its lists. Every log or
// work directory the agent names to a tool comes from here. The tool
// writes what it likes while it runs, so its files are outside the
// directory's bounds (MaxTotalBytes, MaxFiles) until the caller keeps
// one (a failure's log, through Write), within MaxBytes; Remove takes
// the rest away, and Sweep removes a work directory a crash left behind.
type Work struct{ dir string }

// NewWork makes the work directory of step (a tool's verb) of ctx's
// record. ErrNotConfigured when no tool log is configured.
func NewWork(ctx context.Context, step string) (*Work, error) {
	cfg := cur.Load()
	if cfg == nil {
		return nil, ErrNotConfigured
	}
	name := RecordOf(ctx) + "." + step + "." + strconv.FormatInt(time.Now().UnixNano(), 36) + "." + strconv.FormatUint(seq.Add(1), 36)
	if _, ok := report.NewLogRef("n", name, "s"); !ok {
		name = "tool." + strconv.FormatInt(time.Now().UnixNano(), 36) + "." + strconv.FormatUint(seq.Add(1), 36)
	}
	capMu.Lock()
	defer capMu.Unlock()
	dir, err := privateDir(cfg.dir, WorkDir, name)
	if err != nil {
		return nil, err
	}
	return &Work{dir: dir}, nil
}

// Dir is the work directory's path.
func (w *Work) Dir() string { return w.dir }

// File is the path of name in the work directory: a log the caller names
// to the tool by its full path.
func (w *Work) File(name string) string { return filepath.Join(w.dir, name) }

// Remove removes the work directory and what the tool left there.
// Nil-safe.
func (w *Work) Remove() {
	if w != nil {
		_ = os.RemoveAll(w.dir)
	}
}
