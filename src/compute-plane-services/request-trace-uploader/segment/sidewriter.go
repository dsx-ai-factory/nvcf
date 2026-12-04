// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package segment

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"
)

// maxNameTries bounds how many taken names Write steps past.
const maxNameTries = 1000

// SideWriter publishes side files: complete gzip JSON-lines files named
// <prefix>.<index>.jsonl.gz in the spool, for an all-closed Family, so the
// uploader ships them as it ships any closed segment. The index is the
// write time in Unix milliseconds, raised past the last one written and
// past any name already taken.
//
// A file is written under a temporary name and published by a hard link
// to its final name, which never replaces an existing file; a file system
// without hard links fails the write. Each file's gzip header carries a
// random comment, so no two files have the same bytes, and a segment id,
// which hashes the file, is never reused even when the clock steps back.
//
// The spool's owner calls Sweep once, after it holds the spool and before
// the first Write, to remove temporary files a crash left. It calls Write
// only while it holds the spool, one call at a time, and not after it lets
// the spool go. A batch is published at most once; from then on it has the
// guarantees of any segment.
type SideWriter struct {
	dir, prefix string
	temporary   *regexp.Regexp

	mu   sync.Mutex
	last int

	// Replaced in tests.
	now     func() time.Time
	link    func(oldname, newname string) error
	remove  func(name string) error
	syncDir func(dir string) error
}

// NewSideWriter returns a writer for prefix in directory. It does not touch
// the directory.
func NewSideWriter(directory, prefix string) (*SideWriter, error) {
	if err := ValidatePrefixes([]string{prefix}); err != nil {
		return nil, err
	}
	return &SideWriter{
		dir:       directory,
		prefix:    prefix,
		temporary: regexp.MustCompile(`^\.` + regexp.QuoteMeta(prefix) + `\.\d{6,}\.jsonl\.gz\.[0-9a-f]{16}\.tmp$`),
		now:       time.Now,
		link:      os.Link,
		remove:    os.Remove,
		syncDir:   syncDirectory,
	}, nil
}

// Sweep removes the temporary files a writer for this prefix left behind,
// and nothing else, and returns how many it removed.
func (w *SideWriter) Sweep() (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return 0, fmt.Errorf("list the spool: %w", err)
	}
	removed := 0
	var errs []error
	for _, entry := range entries {
		if !entry.Type().IsRegular() || !w.temporary.MatchString(entry.Name()) {
			continue
		}
		err := os.Remove(filepath.Join(w.dir, entry.Name()))
		switch {
		case err == nil:
			removed++
		case !errors.Is(err, fs.ErrNotExist):
			errs = append(errs, err)
		}
	}
	if removed > 0 {
		if err := w.syncDir(w.dir); err != nil {
			errs = append(errs, err)
		}
	}
	return removed, errors.Join(errs...)
}

// Write publishes lines as one side file, each line followed by a newline,
// and returns its path. An empty path means nothing was published. A path
// with an error means the file was published and a later step failed: the
// caller must not write the lines again.
func (w *SideWriter) Write(lines [][]byte) (string, error) {
	if len(lines) == 0 {
		return "", errors.New("side file: no lines")
	}
	for _, line := range lines {
		if len(line) == 0 || bytes.IndexByte(line, '\n') >= 0 {
			return "", errors.New("side file: a line is empty or holds a line break")
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", fmt.Errorf("side file: %w", err)
	}
	comment := hex.EncodeToString(nonce[:])
	index := max(int(w.now().UnixMilli()), w.last+1)
	temp := filepath.Join(w.dir, "."+w.name(index)+"."+comment[:16]+".tmp")
	if err := writeGzipLines(temp, comment, lines); err != nil {
		return "", err
	}
	for try := 0; ; try++ {
		if try == maxNameTries {
			_ = os.Remove(temp)
			return "", fmt.Errorf("side file: %d names from index %d are taken", maxNameTries, index-maxNameTries)
		}
		err := w.link(temp, filepath.Join(w.dir, w.name(index)))
		if errors.Is(err, fs.ErrExist) {
			index++
			continue
		}
		if err != nil {
			_ = os.Remove(temp)
			return "", fmt.Errorf("side file: publish: %w", err)
		}
		break
	}
	w.last = index
	path := filepath.Join(w.dir, w.name(index))
	// Published: the spool is synced whatever else fails, so the name is
	// durable, and every error is reported with the path.
	var errs []error
	if err := w.remove(temp); err != nil {
		errs = append(errs, fmt.Errorf("side file: remove the temporary name: %w", err))
	}
	if err := w.syncDir(w.dir); err != nil {
		errs = append(errs, fmt.Errorf("side file: sync the spool: %w", err))
	}
	return path, errors.Join(errs...)
}

func (w *SideWriter) name(index int) string {
	return fmt.Sprintf("%s.%06d.jsonl.gz", w.prefix, index)
}

// writeGzipLines creates path, which must not exist, and writes lines to it
// as synced gzip JSON lines. On any failure it removes what it created.
func writeGzipLines(path, comment string, lines [][]byte) (err error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("side file: create: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(path)
		}
	}()
	zw := gzip.NewWriter(f)
	zw.Comment = comment
	for _, line := range lines {
		if _, err := zw.Write(line); err != nil {
			return fmt.Errorf("side file: write: %w", err)
		}
		if _, err := zw.Write([]byte{'\n'}); err != nil {
			return fmt.Errorf("side file: write: %w", err)
		}
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("side file: write: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("side file: sync: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("side file: close: %w", err)
	}
	return nil
}

func syncDirectory(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
