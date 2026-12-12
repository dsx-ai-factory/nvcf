// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package procfs finds where under /proc a process's own view is read
// while any of its threads runs.
//
// A process whose main thread exited (pthread_exit) while other threads
// serve runs on, but Linux shows its leader as a zombie: the leader's fs,
// files, mm and namespaces are gone, so /proc/<pid>/root, cwd, mountinfo,
// net/, ns/net, ns/mnt and fd fail (ENOENT, EINVAL, EACCES) and cmdline,
// maps read empty. The same entries of a live thread,
// /proc/<pid>/task/<tid>/..., are the process's: threads share them.
package procfs

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// LiveTaskDir returns the directory under procRoot through which the view
// of process pid (its root, mounts, network namespace and tables) is read:
// procRoot/<pid> while its leader thread runs, else
// procRoot/<pid>/task/<tid> of a thread of its group that runs (its status
// names pid as its thread group and it is not a zombie). With no such
// thread, or a leader whose state cannot be read, it is procRoot/<pid>:
// reads through it then fail with the kernel's own error, so a process no
// task of which can be read is refused, never read as empty.
func LiveTaskDir(procRoot string, pid int) string {
	dir := filepath.Join(procRoot, strconv.Itoa(pid))
	if !leaderExited(dir) {
		return dir
	}
	names, err := readDirNames(filepath.Join(dir, "task"))
	if err != nil {
		return dir
	}
	for _, n := range names {
		tid, err := strconv.Atoi(n)
		if err != nil || tid <= 0 || tid == pid {
			continue
		}
		task := filepath.Join(dir, "task", n)
		if taskOf(task, pid) {
			return task
		}
	}
	return dir
}

// leaderExited reports whether the leader thread whose /proc directory is
// dir has exited: its stat state is Z (zombie) or X (dead).
func leaderExited(dir string) bool {
	b, err := os.ReadFile(filepath.Join(dir, "stat")) //nolint:gosec // a /proc path the caller names
	if err != nil {
		return false
	}
	// The command name, in parentheses, may hold spaces and parentheses:
	// the state follows its last ')'.
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return false
	}
	f := strings.Fields(string(b[i+1:]))
	return len(f) > 0 && (f[0] == "Z" || f[0] == "X")
}

// taskOf reports whether the thread whose /proc directory is task belongs
// to thread group pid and runs (its state is neither Z nor X).
func taskOf(task string, pid int) bool {
	b, err := os.ReadFile(filepath.Join(task, "status")) //nolint:gosec // a /proc path the caller names
	if err != nil {
		return false
	}
	tgid, state := -1, ""
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		line := sc.Text()
		if v, ok := strings.CutPrefix(line, "Tgid:"); ok {
			if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				tgid = n
			}
		} else if v, ok := strings.CutPrefix(line, "State:"); ok {
			state = strings.TrimSpace(v)
		}
	}
	return tgid == pid && state != "" && state[0] != 'Z' && state[0] != 'X'
}

func readDirNames(dir string) ([]string, error) {
	f, err := os.Open(dir) //nolint:gosec // a /proc path the caller names
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return f.Readdirnames(-1)
}
