// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package toollog

// The tool log is the only writer into its directory: a tool's output
// (Write, WriteBytes) and the files a failed run left (KeepFailed) both go
// through here, so every file is 0600 in a 0700 directory whatever the
// umask, no symlink is followed, and the directory as a whole stays within
// MaxTotalBytes and MaxFiles (oldest files pruned first).

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

const (
	// MaxTotalBytes and MaxFiles bound the tool log directory as a whole:
	// past either, its oldest files are removed, whatever record they
	// belong to (unattributed and failed runs' files included).
	MaxTotalBytes = 256 << 20
	MaxFiles      = 1024
	// FailedDir holds the files failed runs left (KeepFailed), one
	// directory per run, the newest keptRuns of them.
	FailedDir = ".failed-logs"
	keptRuns  = 20
	// keptFiles bounds the files kept of one failed run.
	keptFiles = 32
	// nameTries bounds the names tried for one file (place).
	nameTries = 64
)

// ErrNotConfigured: no tool log directory is configured.
var ErrNotConfigured = errors.New("toollog: no tool log directory configured")

// capMu serialises the writes and the prune that holds the bounds.
var capMu sync.Mutex

// KeepFailed keeps the regular files under src whose names match (a
// failed run's logs, CRIU's dump.log above all) in FailedDir/<run>, each
// within MaxBytes, at most keptFiles of them, and returns the paths under
// src it kept, and how many matching files it could not keep (past
// keptFiles, or a failed write). It follows no symlink and copies nothing
// but regular files. A file is never lost to another's name: one already
// there with the same content counts as kept, one with other content
// keeps its name and this file takes a unique one (place). Nothing is
// kept when no log is configured or run is not a plain name.
func KeepFailed(run, src string, match func(name string) bool) (kept []string, missed int) {
	cfg := cur.Load()
	if cfg == nil {
		return nil, 0
	}
	if _, ok := report.NewLogRef("n", run, "s"); !ok {
		return nil, 0
	}
	capMu.Lock()
	defer capMu.Unlock()
	dst, err := privateDir(cfg.dir, FailedDir, run)
	if err != nil {
		return nil, 0
	}
	var written []string
	_ = filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() || !match(d.Name()) {
			return nil
		}
		if len(kept) >= keptFiles {
			missed++
			return nil
		}
		rel, rerr := filepath.Rel(src, p)
		if rerr != nil {
			missed++
			return nil
		}
		out, cerr := copyRegular(p, dst, strings.ReplaceAll(rel, string(filepath.Separator), "_"))
		if cerr != nil {
			missed++
			return nil
		}
		kept = append(kept, p)
		written = append(written, out)
		return nil
	})
	if len(kept) == 0 {
		_ = os.Remove(dst)
		return nil, missed
	}
	now := time.Now()
	_ = os.Chtimes(dst, now, now)
	pruneRuns(filepath.Join(cfg.dir, FailedDir), keptRuns)
	enforceBounds(cfg.dir, written...)
	return kept, missed
}

// KeepFile keeps the regular file src (no symlink followed) as name in
// FailedDir/<run>, within MaxBytes, and returns where. Run again after an
// interruption it finds the copy it made (the same content) and returns
// it, so a caller that removes src once KeepFile returns can always end
// its move.
func KeepFile(run, name, src string) (string, error) {
	cfg := cur.Load()
	if cfg == nil {
		return "", ErrNotConfigured
	}
	if _, ok := report.NewLogRef("n", run, "s"); !ok || name == "" || strings.ContainsAny(name, "/\x00") || name == "." || name == ".." {
		return "", fmt.Errorf("toollog: run %q or name %q is not a plain name", run, name)
	}
	capMu.Lock()
	defer capMu.Unlock()
	dst, err := privateDir(cfg.dir, FailedDir, run)
	if err != nil {
		return "", err
	}
	out, err := copyRegular(src, dst, name)
	if err != nil {
		removeIfEmpty(dst)
		return "", err
	}
	now := time.Now()
	_ = os.Chtimes(dst, now, now)
	pruneRuns(filepath.Join(cfg.dir, FailedDir), keptRuns)
	enforceBounds(cfg.dir, out)
	return out, nil
}

func removeIfEmpty(dir string) {
	if ents, err := os.ReadDir(dir); err == nil && len(ents) == 0 {
		_ = os.Remove(dir)
	}
}

// SecureDir makes dir private, whatever made it: a directory (created
// 0700 when missing, the last element never a symlink) owned by the
// agent's user (root in the chart) and mode 0700, both set through a
// descriptor of the directory itself. An error means dir cannot be made
// private.
func SecureDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("toollog: open %s as a directory, no symlink: %w", dir, err)
	}
	defer func() { _ = syscall.Close(fd) }()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return err
	}
	if uid := os.Geteuid(); int(st.Uid) != uid {
		if err := syscall.Fchown(fd, uid, os.Getegid()); err != nil {
			return fmt.Errorf("toollog: %s is owned by uid %d, not %d: %w", dir, st.Uid, uid, err)
		}
	}
	if err := syscall.Fchmod(fd, 0o700); err != nil {
		return fmt.Errorf("toollog: chmod %s 0700: %w", dir, err)
	}
	return nil
}

// privateDir makes root/parts..., each directory below root 0700, and
// root too (0700) when it does not exist yet; an existing root keeps its
// mode (the operator's mount).
func privateDir(root string, parts ...string) (string, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	dir := root
	for _, p := range parts {
		dir = filepath.Join(dir, p)
		if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return "", err
		}
		fi, err := os.Lstat(dir)
		if err != nil || !fi.IsDir() {
			return "", fmt.Errorf("toollog: %s is not a directory", dir)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			return "", err
		}
	}
	return dir, nil
}

// copyRegular copies the regular file src (opened without following a
// symlink), within MaxBytes, as name in dir (place), and returns where.
func copyRegular(src, dir, name string) (string, error) {
	f, err := os.OpenFile(src, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0) //nolint:gosec // a failed run's own file, no symlink followed
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("toollog: %s is not a regular file", src)
	}
	var parts [][]byte
	if size := fi.Size(); size <= MaxBytes {
		b, rerr := io.ReadAll(io.LimitReader(f, MaxBytes))
		if rerr != nil {
			return "", rerr
		}
		parts = [][]byte{b}
	} else {
		head := make([]byte, MaxBytes/2)
		tail := make([]byte, MaxBytes/2)
		if _, rerr := f.ReadAt(head, 0); rerr != nil {
			return "", rerr
		}
		if _, rerr := f.ReadAt(tail, size-int64(len(tail))); rerr != nil && !errors.Is(rerr, io.EOF) {
			return "", rerr
		}
		parts = bounded(head, tail, size)
	}
	return place(dir, name, parts)
}

// place writes parts as name in dir, a new 0600 file, and returns its
// path. A file already there with the same content is taken as this one
// (a copy an interrupted run made); one with other content keeps its
// name, and parts go under name.1, name.2, ...: never dropped for a name.
func place(dir, name string, parts [][]byte) (string, error) {
	want := bytes.Join(parts, nil)
	for i := range nameTries {
		n := name
		if i > 0 {
			n = fmt.Sprintf("%s.%d", name, i)
		}
		p := filepath.Join(dir, n)
		err := writeFile(p, [][]byte{want})
		if err == nil {
			return p, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
		if sameContent(p, want) {
			return p, nil
		}
	}
	return "", fmt.Errorf("toollog: no free name for %s in %s", name, dir)
}

// sameContent reports whether p is a regular file (not followed) holding
// exactly want.
func sameContent(p string, want []byte) bool {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0) //nolint:gosec // a name under the tool log's own directory
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != int64(len(want)) {
		return false
	}
	got, err := io.ReadAll(io.LimitReader(f, int64(len(want))+1))
	return err == nil && bytes.Equal(got, want)
}

// writeFile writes parts to dst, a new 0600 file; a write that fails
// leaves nothing.
func writeFile(dst string, parts [][]byte) error {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, 0o600) //nolint:gosec // a name under the tool log's own directory
	if err != nil {
		return err
	}
	werr := f.Chmod(0o600)
	for _, b := range parts {
		if werr != nil {
			break
		}
		_, werr = f.Write(b)
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(dst)
	}
	return werr
}

// bounded is head and tail, the ends of total bytes, with the gap between
// them marked, in at most MaxBytes: the tail gives up the room the gap's
// line takes.
func bounded(head, tail []byte, total int64) [][]byte {
	dropped := total - int64(len(head)) - int64(len(tail))
	if dropped <= 0 && int64(len(head)+len(tail)) <= MaxBytes {
		return [][]byte{head, tail}
	}
	cut := 0
	var gap string
	for {
		gap = fmt.Sprintf("\n… %d bytes not kept …\n", dropped+int64(cut))
		over := len(head) + len(gap) + len(tail) - cut - MaxBytes
		if over <= 0 {
			break
		}
		cut += over
	}
	return [][]byte{head, []byte(gap), tail[min(cut, len(tail)):]}
}

// pruneRuns keeps the newest keep run directories under dir.
func pruneRuns(dir string, keep int) {
	ents, err := os.ReadDir(dir)
	if err != nil || len(ents) <= keep {
		return
	}
	type run struct {
		name string
		at   time.Time
	}
	var runs []run
	for _, e := range ents {
		if fi, ierr := e.Info(); ierr == nil && e.IsDir() {
			runs = append(runs, run{e.Name(), fi.ModTime()})
		}
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].at.After(runs[j].at) })
	for _, r := range runs[min(keep, len(runs)):] {
		_ = os.RemoveAll(filepath.Join(dir, r.name))
	}
}

// enforceBounds removes the oldest files under root until it holds at
// most MaxFiles files and MaxTotalBytes bytes, never one of keep (just
// written), then the directories that emptied. Work directories (NewWork)
// are their tools' while they run: neither counted nor touched.
func enforceBounds(root string, keep ...string) {
	type file struct {
		path string
		size int64
		at   time.Time
	}
	var files []file
	var dirs []string
	var total int64
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p == filepath.Join(root, WorkDir) {
				return fs.SkipDir
			}
			if p != root {
				dirs = append(dirs, p)
			}
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil {
			files = append(files, file{p, fi.Size(), fi.ModTime()})
			total += fi.Size()
		}
		return nil
	})
	if len(files) <= MaxFiles && total <= MaxTotalBytes {
		return
	}
	sort.SliceStable(files, func(i, j int) bool { return files[i].at.Before(files[j].at) })
	n := len(files)
	for _, f := range files {
		if n <= MaxFiles && total <= MaxTotalBytes {
			break
		}
		if contains(keep, f.path) {
			continue
		}
		if os.Remove(f.path) == nil {
			n--
			total -= f.size
		}
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i]) // only an empty one goes
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}
