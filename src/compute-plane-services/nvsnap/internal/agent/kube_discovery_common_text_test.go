// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The bracketed-host and map-key refusals and the cgroup fail-closed do
// not refuse common legitimate cases (review of cccca506e, rev4187n Q6).

import (
	"context"
	"testing"
)

// Valid IPv6 (and IPv4) literals in brackets pass a cross-namespace restore.
func TestBracketedAddressesPassAcrossNamespaces(t *testing.T) {
	for _, v := range []string{
		"[fd00::5]:2379",
		"http://[fd00::5]:2379/v3",
		"[2001:db8::a]",
		"[fe80::1%eth0]:2379",
		"[::1]:8080",
		"[::ffff:10.0.0.9]:2379",
		"[10.0.0.9]:2379",
	} {
		t.Run(v, func(t *testing.T) {
			if b := bracketedNonAddress(v); b != "" {
				t.Errorf("bracketedNonAddress(%q) = %q", v, b)
			}
			// End to end, a capture refuses any foreign address in a
			// registration (pre-existing, unrelated): only the bracket
			// rule is probed here.
		})
	}
}

// Non-host bracketed text in a value or a map key: a lone word in
// brackets is not a two-to-four-label name (the doc of
// namespaceLocalAnywhere leaves one-label names alone), yet it is refused.
func TestBracketedWordsAreNotHostsAcrossNamespaces(t *testing.T) {
	for _, v := range []string{
		"[default]",
		"<s>[INST] {prompt} [/INST]",
		"level=[INFO]",
		"[a-z]+",
	} {
		t.Run(v, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["note"] = v })
			if err := restoreInto(context.Background(), rec, "b"); err != nil {
				t.Errorf("%q (no host) refused across namespaces: %v", v, err)
			}
		})
	}
}

// Common map keys (model names, endpoint paths) pass across namespaces.
func TestCommonMapKeysPassAcrossNamespaces(t *testing.T) {
	for _, k := range []string{"Qwen2.5-7B-Instruct", "dynamo.backend.generate", "meta-llama/Llama-3.1-8B", "v1/instances/dynamo/backend", "a.b.c", "svc.a.x"} {
		t.Run(k, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["models"] = map[string]any{k: "x"} })
			if err := restoreInto(context.Background(), rec, "b"); err != nil {
				t.Errorf("map key %q refused across namespaces: %v", k, err)
			}
		})
	}
}

// Common kubelet cgroup layouts resolve to the container cgroup.
func TestContainerCgroupCommonLayouts(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		// cgroupfs, burstable / besteffort / guaranteed
		{"/kubepods/burstable/pod1a2b/abc", "/kubepods/burstable/pod1a2b/abc"},
		{"/kubepods/besteffort/pod1a2b/abc", "/kubepods/besteffort/pod1a2b/abc"},
		{"/kubepods/pod1a2b/abc", "/kubepods/pod1a2b/abc"},
		// cgroupfs with a cgroup root
		{"/kubelet/kubepods/burstable/pod1a2b/abc/init", "/kubelet/kubepods/burstable/pod1a2b/abc"},
		{"/kubelet/kubepods/pod1a2b/abc", "/kubelet/kubepods/pod1a2b/abc"},
		// systemd, all QoS classes, containerd and CRI-O
		{"/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod1a2b_3c.slice/cri-containerd-abc.scope", "/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod1a2b_3c.slice/cri-containerd-abc.scope"},
		{"/kubepods.slice/kubepods-pod1a2b_3c.slice/crio-abc.scope", "/kubepods.slice/kubepods-pod1a2b_3c.slice/crio-abc.scope"},
		{"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b_3c.slice/crio-abc.scope/container", "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b_3c.slice/crio-abc.scope"},
		// systemd with a cgroup root, guaranteed
		{"/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-pod1a2b.slice/cri-containerd-abc.scope", "/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-pod1a2b.slice/cri-containerd-abc.scope"},
		{"/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-besteffort.slice/kubelet-kubepods-besteffort-pod1a2b.slice/cri-containerd-abc.scope/w", "/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-besteffort.slice/kubelet-kubepods-besteffort-pod1a2b.slice/cri-containerd-abc.scope"},
	} {
		got, err := containerCgroup(c.in)
		if got != c.want || err != nil {
			t.Errorf("containerCgroup(%q) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}
