// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A failed capture's directory is removed at once: nothing in it can be
// restored. Its logs (criu's dump.log above all) are tool output, so the
// tool log keeps them (toollog.KeepFailed): on the node only, 0600 files
// in 0700 directories, no symlink followed, bounded. The output of the
// tool that failed it is in the tool log too, which its error names.

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/toollog"
)

// legacyFailedLogsDir is where agents before the tool log directory kept
// failed captures' logs: under the checkpoint directory, which the node's
// rails serve exports.
const legacyFailedLogsDir = ".failed-logs"

// keepFailedCapture keeps the logs of the failed capture in dir (failed
// with err) in the tool log and returns err.
func keepFailedCapture(dir string, err error, log *logrus.Entry) error {
	if n := len(toollog.KeepFailed(filepath.Base(dir), dir, isLogFile)); n > 0 {
		log.WithField("logs", n).Info("kept the failed capture's logs in the tool log")
	}
	return err
}

func isLogFile(name string) bool { return strings.HasSuffix(name, ".log") }

// migrateLegacyFailedLogs moves the failed captures' logs an earlier agent
// kept under checkpointDir into the tool log (toollog.KeepFailed), so the
// served checkpoint directory holds no tool output. It removes each file
// it moved, then the directories that emptied; nothing else. It returns
// how many files it moved.
func migrateLegacyFailedLogs(checkpointDir string, log *logrus.Entry) int {
	root := filepath.Join(checkpointDir, legacyFailedLogsDir)
	ents, err := os.ReadDir(root)
	if err != nil {
		return 0
	}
	moved := 0
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		run := filepath.Join(root, e.Name())
		for _, p := range toollog.KeepFailed(e.Name(), run, isLogFile) {
			if os.Remove(p) == nil {
				moved++
			}
		}
		removeEmptyDirs(run)
	}
	_ = os.Remove(root) // only when empty
	if moved > 0 {
		log.WithField("files", moved).Info("moved earlier failed captures' logs from the checkpoint directory into the tool log")
	}
	return moved
}

// removeEmptyDirs removes the empty directories under dir, dir included,
// deepest first.
func removeEmptyDirs(dir string) {
	var dirs []string
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			dirs = append(dirs, p)
		}
		return nil
	})
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i])
	}
}
