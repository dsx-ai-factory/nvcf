/*
SPDX-FileCopyrightText: Copyright (c) HashiCorp, Inc.
SPDX-License-Identifier: MPL-2.0
*/
package dependency

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
)

var (
	// Ensure implements
	_ Dependency = (*FileQuery)(nil)

	// FileQuerySleepTime is the amount of time to sleep between queries, since
	// the fsnotify library is not compatible with solaris and other OSes yet.
	FileQuerySleepTime = 2 * time.Second
)

// FileQuery represents a local file dependency.
type FileQuery struct {
	stopCh chan struct{}

	path string
	stat os.FileInfo

	// sandbox, when set, confines every stat and read of path to this
	// directory tree. Symlinks are resolved beneath the directory on each
	// access, so swapping a component for a symlink after validation cannot
	// redirect the read outside it. The directory is opened once on first
	// access and the handle is kept, so later renames of the sandbox path
	// or its parents do not change which directory is read.
	sandbox string
	relPath string

	rootMu sync.Mutex
	root   *os.Root
}

// NewFileQuery creates a file dependency from the given path.
func NewFileQuery(s string) (*FileQuery, error) {
	return NewSandboxedFileQuery(s, "")
}

// NewSandboxedFileQuery creates a file dependency whose reads are confined to
// sandbox. An empty sandbox disables confinement.
func NewSandboxedFileQuery(s, sandbox string) (*FileQuery, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("file: invalid format: %q", s)
	}

	d := &FileQuery{
		stopCh: make(chan struct{}, 1),
		path:   s,
	}

	if sandbox != "" {
		root, rel, err := SandboxRelPath(sandbox, s)
		if err != nil {
			return nil, err
		}
		d.sandbox = root
		d.relPath = rel
	}

	return d, nil
}

// SandboxRelPath returns the sandbox directory and the path of p relative to
// it, without following symlinks. It fails when p lexically leaves the
// sandbox. The sandbox is matched both as given and with its own symlinks
// resolved, so either spelling of a path inside it is accepted.
func SandboxRelPath(sandbox, p string) (string, string, error) {
	absPath, err := filepath.Abs(p)
	if err != nil {
		return "", "", err
	}
	absSandbox, err := filepath.Abs(sandbox)
	if err != nil {
		return "", "", err
	}

	roots := []string{absSandbox}
	if resolved, err := filepath.EvalSymlinks(absSandbox); err == nil && resolved != absSandbox {
		roots = append(roots, resolved)
	}

	for _, root := range roots {
		rel, err := filepath.Rel(root, absPath)
		if err != nil {
			continue
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		return root, rel, nil
	}

	return "", "", fmt.Errorf("'%s' is outside of sandbox", p)
}

// statPath stats the dependency path, confined to the sandbox when one is set.
func (d *FileQuery) statPath() (os.FileInfo, error) {
	if d.sandbox == "" {
		return os.Stat(d.path)
	}
	root, err := d.sandboxRoot()
	if err != nil {
		return nil, err
	}
	return root.Stat(d.relPath)
}

// sandboxRoot returns the sandbox directory handle, opening it on first use.
// After Stop it returns ErrStopped, so a watcher that wakes up later does not
// reopen the directory.
func (d *FileQuery) sandboxRoot() (*os.Root, error) {
	d.rootMu.Lock()
	defer d.rootMu.Unlock()
	select {
	case <-d.stopCh:
		return nil, ErrStopped
	default:
	}
	if d.root == nil {
		root, err := os.OpenRoot(d.sandbox)
		if err != nil {
			return nil, err
		}
		d.root = root
	}
	return d.root, nil
}

// readPath reads the dependency path, confined to the sandbox when one is set.
func (d *FileQuery) readPath() ([]byte, error) {
	if d.sandbox == "" {
		return os.ReadFile(d.path)
	}
	root, err := d.sandboxRoot()
	if err != nil {
		return nil, err
	}
	return root.ReadFile(d.relPath)
}

// Fetch retrieves this dependency and returns the result or any errors that
// occur in the process.
func (d *FileQuery) Fetch(clients *ClientSet, opts *QueryOptions) (interface{}, *ResponseMetadata, error) {
	log.Printf("[TRACE] %s: READ %s", d, d.path)

	select {
	case <-d.stopCh:
		log.Printf("[TRACE] %s: stopped", d)
		return "", nil, ErrStopped
	case r := <-d.watch(d.stat):
		if r.err != nil {
			return "", nil, errors.Wrap(r.err, d.String())
		}

		log.Printf("[TRACE] %s: reported change", d)

		data, err := d.readPath()
		if err != nil {
			return "", nil, errors.Wrap(err, d.String())
		}

		d.stat = r.stat
		return respWithMetadata(string(data))
	}
}

// CanShare returns a boolean if this dependency is shareable.
func (d *FileQuery) CanShare() bool {
	return false
}

// Stop halts the dependency's fetch function.
func (d *FileQuery) Stop() {
	close(d.stopCh)

	d.rootMu.Lock()
	defer d.rootMu.Unlock()
	if d.root != nil {
		d.root.Close()
		d.root = nil
	}
}

// String returns the human-friendly version of this dependency.
func (d *FileQuery) String() string {
	if d.sandbox != "" {
		return fmt.Sprintf("file(%s, sandbox=%s)", d.path, d.sandbox)
	}
	return fmt.Sprintf("file(%s)", d.path)
}

// Type returns the type of this dependency.
func (d *FileQuery) Type() Type {
	return TypeLocal
}

type watchResult struct {
	stat os.FileInfo
	err  error
}

// watch watchers the file for changes
func (d *FileQuery) watch(lastStat os.FileInfo) <-chan *watchResult {
	ch := make(chan *watchResult, 1)

	go func(lastStat os.FileInfo) {
		for {
			stat, err := d.statPath()
			if err != nil {
				select {
				case <-d.stopCh:
					return
				case ch <- &watchResult{err: err}:
					return
				}
			}

			changed := lastStat == nil ||
				lastStat.Size() != stat.Size() ||
				lastStat.ModTime() != stat.ModTime()

			if changed {
				select {
				case <-d.stopCh:
					return
				case ch <- &watchResult{stat: stat}:
					return
				}
			}

			time.Sleep(FileQuerySleepTime)
		}
	}(lastStat)

	return ch
}
