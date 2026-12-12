// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package procfs

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

const leaderExitsEnv = "NVSNAP_PROCFS_TEST_LEADER_EXITS"

func init() {
	if os.Getenv(leaderExitsEnv) != "1" {
		return
	}
	// init runs on the main thread: keep it there, so the exit below is
	// the leader's, while a worker thread runs until stdin closes.
	runtime.LockOSThread()
	started := make(chan struct{})
	go func() {
		close(started)
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}()
	<-started
	_, _, _ = syscall.Syscall(syscall.SYS_EXIT, 0, 0, 0)
}

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func stat(pid int, state byte) string {
	return fmt.Sprintf("%d (a) b) %c 1 1 1\n", pid, state)
}

func status(tgid int, state string) string {
	return fmt.Sprintf("Name:\tw\nState:\t%s\nTgid:\t%d\n", state, tgid)
}

func TestLiveTaskDir(t *testing.T) {
	const pid = 100
	for _, tc := range []struct {
		name        string
		leader      byte
		noStat      bool
		tgid        int
		threadState string
		want        string
	}{
		{name: "leader runs", leader: 'S', tgid: pid, threadState: "S (sleeping)", want: "100"},
		{name: "leader stat unreadable", noStat: true, tgid: pid, threadState: "S (sleeping)", want: "100"},
		{name: "leader zombie, thread runs", leader: 'Z', tgid: pid, threadState: "S (sleeping)", want: "100/task/102"},
		{name: "leader dead, thread runs", leader: 'X', tgid: pid, threadState: "R (running)", want: "100/task/102"},
		{name: "leader zombie, thread of another group", leader: 'Z', tgid: 999, threadState: "S (sleeping)", want: "100"},
		{name: "leader zombie, thread zombie too", leader: 'Z', tgid: pid, threadState: "Z (zombie)", want: "100"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			if !tc.noStat {
				write(t, filepath.Join(base, "100", "stat"), stat(pid, tc.leader))
			}
			write(t, filepath.Join(base, "100", "task", "100", "status"), status(pid, "Z (zombie)"))
			write(t, filepath.Join(base, "100", "task", "102", "status"), status(tc.tgid, tc.threadState))
			if got := LiveTaskDir(base, pid); got != filepath.Join(base, tc.want) {
				t.Errorf("LiveTaskDir = %s, want %s", got, filepath.Join(base, tc.want))
			}
		})
	}
}

// A real process whose main thread exited while a worker serves: the
// leader's net namespace, mounts and root are gone, the live thread's are
// the process's (this test's: it shares them).
func TestLiveTaskDir_RealLeaderExited(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), leaderExitsEnv+"=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	pid := cmd.Process.Pid
	leader := filepath.Join("/proc", strconv.Itoa(pid))
	deadline := time.Now().Add(10 * time.Second)
	for !leaderExited(leader) {
		if time.Now().After(deadline) {
			t.Fatal("the helper's leader did not exit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Readlink(leader + "/ns/net"); err == nil {
		t.Fatal("a zombie leader's ns/net reads: not the case under test")
	}
	dir := LiveTaskDir("/proc", pid)
	if dir == leader {
		t.Fatalf("LiveTaskDir of a process with a live thread is its zombie leader's %s", dir)
	}
	for _, e := range []string{"ns/net", "ns/mnt", "root"} {
		got, err := os.Readlink(filepath.Join(dir, e))
		if err != nil {
			t.Errorf("%s: %v", e, err)
			continue
		}
		if want, _ := os.Readlink(filepath.Join("/proc/self", e)); got != want {
			t.Errorf("%s = %s, want %s", e, got, want)
		}
	}
	for _, e := range []string{"mountinfo", "net/tcp", "net/fib_trie"} {
		if _, err := os.ReadFile(filepath.Join(dir, e)); err != nil {
			t.Errorf("%s: %v", e, err)
		}
	}
}
