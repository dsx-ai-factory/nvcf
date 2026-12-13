// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A failed capture's directory is removed at once: nothing in it can be
// restored. Its logs (criu's dump.log above all) are tool output, so they
// are kept on the node only, in the tool log directory:
// <tool log dir>/.failed-logs/<capture>, the newest failureLogsKept of
// them, never under the checkpoint directory the node serves. The output
// of the tool that failed it is in the tool log too, which its error
// names.

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/sirupsen/logrus"
)

const (
	failureLogsDir  = ".failed-logs"
	failureLogsKept = 20
	// failureLogMax bounds one kept log file.
	failureLogMax = 64 << 20
)

// keepFailedCapture keeps the logs of the failed capture in dir (failed
// with err) under root, the tool log directory (toollog.Root), and
// returns err. An empty root keeps nothing. The output of the tool that
// failed it is in the tool log already (internal/toollog), named by err.
func keepFailedCapture(root, dir string, err error, log *logrus.Entry) error {
	keepFailureLogs(root, dir, log)
	return err
}

// keepFailureLogs copies the *.log files of the failed capture in dir into
// root's failed-logs directory and drops the oldest beyond
// failureLogsKept. It returns the directory they are kept in, "" when
// none was kept.
func keepFailureLogs(root, dir string, log *logrus.Entry) string {
	if root == "" {
		return ""
	}
	dst := filepath.Join(root, failureLogsDir, filepath.Base(dir))
	n := 0
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".log") {
			return nil
		}
		rel, rerr := filepath.Rel(dir, p)
		if rerr != nil {
			return nil
		}
		if cerr := copyLogFile(p, filepath.Join(dst, rel)); cerr != nil {
			log.WithError(cerr).WithField("file", p).Warn("cannot keep a failed capture's log")
			return nil
		}
		n++
		return nil
	})
	if n == 0 {
		return ""
	}
	log.WithFields(logrus.Fields{"logs": n, "dir": dst}).Info("kept the failed capture's logs")
	pruneFailureLogs(filepath.Join(root, failureLogsDir), failureLogsKept)
	return dst
}

// copyLogFile copies src to dst; a copy that fails leaves no dst.
func copyLogFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	if merr := os.MkdirAll(filepath.Dir(dst), 0o755); merr != nil {
		return merr
	}
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, io.LimitReader(in, failureLogMax)); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return err
	}
	return nil
}

// pruneFailureLogs keeps the keep most recently written entries of dir.
func pruneFailureLogs(dir string, keep int) {
	ents, err := os.ReadDir(dir)
	if err != nil || len(ents) <= keep {
		return
	}
	type entry struct {
		name string
		mod  int64
	}
	all := make([]entry, 0, len(ents))
	for _, e := range ents {
		if info, ierr := e.Info(); ierr == nil {
			all = append(all, entry{e.Name(), info.ModTime().UnixNano()})
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].mod > all[j].mod })
	for _, e := range all[min(keep, len(all)):] {
		_ = os.RemoveAll(filepath.Join(dir, e.name))
	}
}
