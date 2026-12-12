// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"archive/tar"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/vishvananda/netns"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/criu/mountinfo"
)

// startLeaderExitedHelper runs this test binary as a process whose main
// thread has exited while a worker thread serves (leaderExitsHelperEnv):
// Linux shows its leader a zombie, and the leader's root, mountinfo, net/
// and ns/net are gone while the process runs. It returns the pid once the
// leader is a zombie with a thread left.
func startLeaderExitedHelper(t *testing.T) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), leaderExitsHelperEnv+"=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	pid := cmd.Process.Pid
	deadline := time.Now().Add(10 * time.Second)
	for {
		if st, err := readProcStat("/proc", pid); err == nil && st.state == 'Z' && st.threads >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the helper's leader did not exit with a thread left")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Open("/proc/" + strconv.Itoa(pid) + "/root"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("/proc/%d/root of a zombie leader: %v, want ENOENT (the case under test)", pid, err)
	}
	return pid
}

// The reviewer's case: a group capture of a process whose main thread
// exited while a worker serves reads the pod's names from the worker's
// /etc/hosts, the same as for a process whose leader runs (this test's own,
// sharing its root), not ENOENT from the former leader's root.
func TestCaptureHostNames_LeaderExitedWorkerLives(t *testing.T) {
	pid := startLeaderExitedHelper(t)
	log := logrus.NewEntry(logrus.New())
	group := CheckpointRequest{Namespace: "ns", PodName: "p", GroupSession: "s"}
	want, err := captureHostNames("/proc", os.Getpid(), "127.0.0.1", group, log)
	if err != nil || len(want) == 0 {
		t.Skipf("this host's /etc/hosts names no 127.0.0.1 (%v, %v)", want, err)
	}
	got, err := captureHostNames("/proc", pid, "127.0.0.1", group, log)
	if err != nil {
		t.Fatalf("group capture of a live thread group whose leader exited: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("names %v, want %v", got, want)
	}
}

// Capture and restore open the root through one helper (openProcessRoot):
// on a /proc whose leader is a zombie and whose live thread holds the
// root, the capture's read finds the names the restore's write targets.
func TestCapturedHostNames_LeaderExitedFakeProcSameRootAsRestore(t *testing.T) {
	base := t.TempDir()
	const pid, tid = 6161, 6163
	p := fakeZombieLeaderProc(t, base, pid, tid, pid, kubeletHosts, 777)
	got, err := capturedHostNames(base, pid, "10.245.21.34")
	if err != nil || len(got) == 0 {
		t.Fatalf("capture through the live thread: %v, %v", got, err)
	}
	etc, _, err := openPlaceholderEtc(base, pid, 777)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = etc.Close() }()
	b, err := etc.readFile("hosts", maxHostsBytes)
	if err != nil {
		t.Fatal(err)
	}
	if w, _ := os.ReadFile(p); string(b) != string(w) {
		t.Error("the restore's /etc is not the one the capture read")
	}
	// A thread of another group is not the process's: refused.
	base2 := t.TempDir()
	fakeZombieLeaderProc(t, base2, pid, tid, 9999, kubeletHosts, 777)
	if got, err := capturedHostNames(base2, pid, "10.245.21.34"); err == nil {
		t.Errorf("read through another group's thread: %v", got)
	}
	// No thread left: refused, never read as no names.
	base3 := t.TempDir()
	fakeZombieLeaderProc(t, base3, pid, tid, pid, kubeletHosts, 777)
	fakeStat(t, filepath.Join(base3, strconv.Itoa(pid), "stat"), pid, 'Z', 1, 777)
	if err := os.RemoveAll(filepath.Join(base3, strconv.Itoa(pid), "task", strconv.Itoa(tid))); err != nil {
		t.Fatal(err)
	}
	if got, err := capturedHostNames(base3, pid, "10.245.21.34"); err == nil {
		t.Errorf("a process with no thread left: %v, want an error", got)
	}
}

// The capture's other reads of the process's own view go through a live
// thread too: its mounts, its replay-mount archive and sizes, its tmpfs
// use and its pod address are the same as a running leader's (this
// test's, which shares the helper's mount and network namespaces).
func TestCaptureReads_LeaderExitedWorkerLives(t *testing.T) {
	pid := startLeaderExitedHelper(t)

	t.Run("mountinfo", func(t *testing.T) {
		want, err := mountinfo.NonRootMountPoints(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		got, err := mountinfo.NonRootMountPoints(pid)
		if err != nil {
			t.Fatalf("mount points of a live thread group whose leader exited: %v", err)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%d mount points, want %d", len(got), len(want))
		}
		if _, err := mountinfo.ParseMountinfo(mountinfo.ProcMountinfoPath(pid)); err != nil {
			t.Errorf("ProcMountinfoPath: %v", err)
		}
	})

	t.Run("tarMount", func(t *testing.T) {
		src := t.TempDir()
		if err := os.WriteFile(filepath.Join(src, "seg"), []byte("shared"), 0o644); err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(t.TempDir(), "m.tar")
		if err := tarMount(pid, src, out, nil, nil); err != nil {
			t.Fatalf("tarMount: %v", err)
		}
		f, err := os.Open(out)
		if err != nil {
			t.Fatalf("no archive (the mount was skipped as missing): %v", err)
		}
		defer func() { _ = f.Close() }()
		tr := tar.NewReader(f)
		found := false
		for {
			h, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			found = found || filepath.Base(h.Name) == "seg"
		}
		if !found {
			t.Error("the archive lacks the mount's file")
		}
	})

	t.Run("emptyDirOver", func(t *testing.T) {
		src := t.TempDir()
		if err := os.WriteFile(filepath.Join(src, "f"), make([]byte, 100), 0o644); err != nil {
			t.Fatal(err)
		}
		over, n, err := emptyDirOver(pid, src, 1000)
		if err != nil || over || n != 100 {
			t.Errorf("emptyDirOver: over %v, %d bytes, %v; want 100 bytes", over, n, err)
		}
	})

	t.Run("tmpfsUsed", func(t *testing.T) {
		if _, err := tmpfsUsed(pid, "/dev/shm"); err != nil {
			t.Errorf("tmpfsUsed: %v", err)
		}
	})

	t.Run("tmpfsUsedFileMount", func(t *testing.T) {
		// A mount point that is a file (a Secret key mounted with subPath).
		f := filepath.Join(t.TempDir(), "key")
		if err := os.WriteFile(f, []byte("k"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := tmpfsUsed(pid, f); err != nil {
			t.Errorf("tmpfsUsed of a file mount point: %v", err)
		}
	})

	t.Run("podIP", func(t *testing.T) {
		a := &Agent{log: logrus.New()}
		want := a.getPodIP(os.Getpid())
		if want == "" {
			t.Skip("this host's network namespace has no address getPodIP reports")
		}
		if got := a.getPodIP(pid); got != want {
			t.Errorf("pod IP %q, want %q", got, want)
		}
	})

	t.Run("netns", func(t *testing.T) {
		h, err := netnsOf(pid)
		if err != nil {
			t.Fatalf("netnsOf: %v", err)
		}
		defer func() { _ = h.Close() }()
		own, err := netns.Get()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = own.Close() }()
		if !h.Equal(own) {
			t.Error("not the process's network namespace")
		}
	})

	t.Run("root", func(t *testing.T) {
		d, err := openWorkloadDir("/proc", pid, "/etc")
		if err != nil {
			t.Fatalf("openWorkloadDir: %v", err)
		}
		defer func() { _ = d.Close() }()
		gi, err := d.root.Stat(".")
		if err != nil {
			t.Fatal(err)
		}
		wi, err := os.Stat("/etc")
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(gi, wi) {
			t.Error("not the process's /etc")
		}
	})
}

// A process none of whose threads can be read is an error at the capture,
// never an empty or missing mount: tarMount refuses, not skips.
func TestTarMount_ProcessGoneIsAnError(t *testing.T) {
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Skip(err)
	}
	pid := cmd.Process.Pid
	if _, err := os.Stat("/proc/" + strconv.Itoa(pid)); err == nil {
		t.Skip("the pid was taken again")
	}
	out := filepath.Join(t.TempDir(), "m.tar")
	if err := tarMount(pid, t.TempDir(), out, nil, nil); err == nil {
		t.Error("tarMount of a gone process: skipped as a missing mount, want an error")
	}
}

// The backend is read from the container's root as the capture and the
// restore open it: through the live thread once the leader has exited.
func TestDetectBackend_LeaderExitedFakeProc(t *testing.T) {
	base := t.TempDir()
	const pid, tid = 6262, 6264
	hosts := fakeZombieLeaderProc(t, base, pid, tid, pid, kubeletHosts, 777)
	root := filepath.Dir(filepath.Dir(hosts))
	if err := os.MkdirAll(filepath.Join(root, "opt", "riva"), 0o755); err != nil {
		t.Fatal(err)
	}
	if got := detectBackendIn(base, pid, ""); got != BackendRiva {
		t.Errorf("backend %q through the live thread, want %q", got, BackendRiva)
	}
}
