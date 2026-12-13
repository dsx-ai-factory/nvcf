// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/toollog"
)

// failedCaptureDir is a failed capture's directory: CRIU's dump.log, a
// nested log, an image, and a log that is a symlink to a file outside.
func failedCaptureDir(t *testing.T, name string) (dir, outside string) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), name)
	for f, body := range map[string]string{"dump.log": "Error (criu/x.c:1): boom", "pages-1.img": "image", "sub/restore.log": "r"} {
		p := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	outside = filepath.Join(t.TempDir(), "host-file")
	if err := os.WriteFile(outside, []byte("HOSTSECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "evil.log")); err != nil {
		t.Fatal(err)
	}
	return dir, outside
}

// A failed capture's logs are kept in the tool log, 0600 files in 0700
// directories under umask 002 and 022, images and symlinks left out, and
// its error is returned as it was.
func TestKeepFailedCapture_PrivateAndRegularOnly(t *testing.T) {
	for _, mask := range []int{0o002, 0o022} {
		root := t.TempDir()
		if err := os.Chmod(root, 0o755); err != nil { // as a hostPath DirectoryOrCreate makes it
			t.Fatal(err)
		}
		restore := toollog.Configure(root, "n0")
		dir, _ := failedCaptureDir(t, "abc__20261016-171936")
		old := syscall.Umask(mask)
		in := errors.New("capture failed")
		got := keepFailedCapture(dir, in, logrus.NewEntry(logrus.New()))
		syscall.Umask(old)
		restore()
		if got != in {
			t.Errorf("error became %v", got)
		}
		kept := filepath.Join(root, toollog.FailedDir, "abc__20261016-171936")
		if b, err := os.ReadFile(filepath.Join(kept, "dump.log")); err != nil || string(b) != "Error (criu/x.c:1): boom" {
			t.Errorf("umask %03o: dump.log not kept: %q %v", mask, b, err)
		}
		var files []string
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == root {
				return nil
			}
			fi, _ := os.Lstat(p)
			want := fs.FileMode(0o600)
			if d.IsDir() {
				want = fs.ModeDir | 0o700
			} else {
				rel, _ := filepath.Rel(kept, p)
				files = append(files, rel)
			}
			if fi.Mode() != want {
				t.Errorf("umask %03o: %s is %v, want %v", mask, p, fi.Mode(), want)
			}
			return nil
		})
		if fmt.Sprint(files) != "[dump.log sub_restore.log]" {
			t.Errorf("umask %03o: kept %v, want the two regular logs", mask, files)
		}
	}
}

// With no tool log configured nothing is kept anywhere, and the error is
// returned as it was.
func TestKeepFailedCapture_Unconfigured(t *testing.T) {
	t.Cleanup(toollog.Configure("", "n0"))
	dir, _ := failedCaptureDir(t, "abc")
	in := errors.New("x")
	if got := keepFailedCapture(dir, in, logrus.NewEntry(logrus.New())); got != in {
		t.Errorf("error became %v", got)
	}
}

// Failed captures' logs an earlier agent kept under the checkpoint
// directory move into the tool log: each moved file leaves the served
// directory, which keeps nothing else of them; other files stay.
func TestMigrateLegacyFailedLogs(t *testing.T) {
	root, ckpt := t.TempDir(), t.TempDir()
	t.Cleanup(toollog.Configure(root, "n0"))
	legacy := filepath.Join(ckpt, legacyFailedLogsDir)
	run, outside := failedCaptureDir(t, "abc__20261122-233816")
	if err := os.MkdirAll(legacy, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(run, filepath.Join(legacy, "abc__20261122-233816")); err != nil {
		t.Fatal(err)
	}
	if n := migrateLegacyFailedLogs(ckpt, logrus.NewEntry(logrus.New())); n != 2 {
		t.Errorf("moved %d files, want 2", n)
	}
	if b, err := os.ReadFile(filepath.Join(root, toollog.FailedDir, "abc__20261122-233816", "dump.log")); err != nil || len(b) == 0 {
		t.Errorf("dump.log not in the tool log: %v", err)
	}
	var left []string
	_ = filepath.WalkDir(legacy, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			left = append(left, filepath.Base(p))
		}
		return nil
	})
	if fmt.Sprint(left) != "[evil.log pages-1.img]" {
		t.Errorf("left under the checkpoint directory: %v, want only the image and the symlink", left)
	}
	if b, _ := os.ReadFile(outside); string(b) != "HOSTSECRET" {
		t.Error("the symlink's target was touched")
	}
	if n := migrateLegacyFailedLogs(t.TempDir(), logrus.NewEntry(logrus.New())); n != 0 {
		t.Errorf("moved %d from a directory without legacy logs", n)
	}
}
