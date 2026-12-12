// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The delegated layout cgroup v2 forces (no internal processes): the
// container's init moves itself into a leaf (<ctr>/init) so the container
// cgroup can enable controllers for its children, and the workers run in
// a sibling leaf (<ctr>/workers). The walk starts at the container's
// cgroup, not the init's, so the workers are read.

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sirupsen/logrus"
)

func TestContainerPIDs_InitInALeafIncludesSiblingWorkers(t *testing.T) {
	root, proc := t.TempDir(), t.TempDir()
	saved := cgroupRoot
	t.Cleanup(func() { cgroupRoot = saved })
	cgroupRoot = func() string { return root }
	const cg = "/kubepods.slice/pod1/cri-ctr"
	fakeCgroups(t, root, map[string]string{
		cg:              "",
		cg + "/init":    "4242\n",
		cg + "/workers": "4300\n4301\n",
	})
	if err := os.MkdirAll(filepath.Join(proc, "4242"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proc, "4242", "cgroup"), []byte("0::"+cg+"/init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pids, err := containerPIDs(proc, 4242)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{4242, 4300, 4301} {
		if !slices.Contains(pids, want) {
			t.Errorf("processes %v lack %d: a worker in a sibling leaf of the init's cgroup is never checked", pids, want)
		}
	}
}

// containerCgroup on the kubelet's layouts: the child of the pod cgroup,
// whatever leaf below it the process sits in; a path with no pod cgroup
// under kubepods as it is.
func TestContainerCgroup(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b.slice/cri-containerd-abc.scope", "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b.slice/cri-containerd-abc.scope"},
		{"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b.slice/cri-containerd-abc.scope/init", "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b.slice/cri-containerd-abc.scope"},
		{"/kubepods/besteffort/pod1a2b/abc/workers/w1", "/kubepods/besteffort/pod1a2b/abc"},
		{"/kubepods/pod1a2b/abc/pod-like-leaf", "/kubepods/pod1a2b/abc"},
		{"/kubepods.slice/pod1/cri-ctr/init", "/kubepods.slice/pod1/cri-ctr"},
		{"/system.slice/containerd.service", "/system.slice/containerd.service"},
		{"/kubepods/pod1a2b", "/kubepods/pod1a2b"},
		{"/user.slice/pod1/x", "/user.slice/pod1/x"},
		{"/user.slice/pod1/x/y", "/user.slice/pod1/x/y"},
	} {
		if got := containerCgroup(c.in); got != c.want {
			t.Errorf("containerCgroup(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// A hold of a container whose init sits in a leaf freezes the pod's
// containers (the children of the pod cgroup), not the leaves of the
// container: the same root cause as the walk.
func TestHoldPod_InitInALeafHoldsThePodsContainers(t *testing.T) {
	root, proc := t.TempDir(), t.TempDir()
	saved := cgroupRoot
	t.Cleanup(func() { cgroupRoot = saved })
	cgroupRoot = func() string { return root }
	const pod = "/kubepods.slice/pod1"
	for _, d := range []string{pod + "/cri-pause", pod + "/cri-main", pod + "/cri-main/init", pod + "/cri-main/workers", pod + "/cri-sidecar"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range []string{"cgroup.freeze"} {
			if err := os.WriteFile(filepath.Join(root, d, f), []byte("0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.MkdirAll(filepath.Join(proc, "4242"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proc, "4242", "cgroup"), []byte("0::"+pod+"/cri-main/init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	a := &Agent{config: Config{CheckpointDir: t.TempDir()}}
	key := holdKey("s1", "ns", "main-0")
	log := logrus.NewEntry(logrus.New())
	if err := a.holdPodIn(proc, key, 4242, true, log); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.releaseHold(key, log) })
	for d, want := range map[string]string{pod + "/cri-pause": "1", pod + "/cri-sidecar": "1", pod + "/cri-main": "0", pod + "/cri-main/workers": "0", pod + "/cri-main/init": "0"} {
		if got := frozenState(t, filepath.Join(root, d)); got != want {
			t.Errorf("%s: freeze=%s, want %s", d, got, want)
		}
	}
}
