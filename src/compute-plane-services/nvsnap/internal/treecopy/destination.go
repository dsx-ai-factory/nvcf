// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package treecopy

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// The destination of a copy may hold entries the copy did not make: a
// volume reused after a failed attempt, or one another writer shares.
// The copy runs as root, so a symlink there must not send a write
// outside the destination. Each entry is reached through its parent
// directory, opened beneath the destination's os.Root, and is then named
// as /proc/self/fd/<parent>/<name>: the last component is the entry
// itself, and every operation on it here leaves a symlink unfollowed.

// inDst runs fn with a path naming entry rel of the destination whose
// parent directory is resolved beneath the destination root.
func (c *Copier) inDst(rel string, fn func(path string) error) error {
	full := filepath.Join(c.base, rel)
	parent, err := c.root.Open(filepath.Dir(full))
	if err != nil {
		return fmt.Errorf("open destination parent of %s: %w", rel, err)
	}
	defer func() { _ = parent.Close() }()
	return fn(fmt.Sprintf("/proc/self/fd/%d/%s", parent.Fd(), filepath.Base(full)))
}

// linkInDst hard-links destination entry newRel to destination entry
// oldRel.
func (c *Copier) linkInDst(oldRel, newRel string) error {
	return c.inDst(oldRel, func(oldPath string) error {
		return c.inDst(newRel, func(newPath string) error { return os.Link(oldPath, newPath) })
	})
}

// chmodNoFollow sets the mode of path, unless path is a symlink: chmod
// would change the mode of the symlink's target.
func chmodNoFollow(path string, mode uint32) error {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT == unix.S_IFLNK {
		return nil
	}
	return unix.Chmod(fmt.Sprintf("/proc/self/fd/%d", fd), mode)
}
