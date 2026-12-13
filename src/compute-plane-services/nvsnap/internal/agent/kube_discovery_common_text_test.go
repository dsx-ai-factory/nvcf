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
			for _, at := range []leakPos{leakKey, leakName, leakValue, leakPeer} {
				if h := namespaceLeak(v, at, podIdentity{Namespace: "b"}, leakPlaceA); h != "" {
					t.Errorf("namespaceLeak(%q, %d) = %q", v, at, h)
				}
			}
			// End to end, a capture refuses any foreign address in a
			// registration (pre-existing, unrelated): only the bracket
			// rule is probed here.
		})
	}
}

// Non-host bracketed text in a value or a map key: a lone word in
// brackets is not in a host's place, and passes.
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

// A map key in a host's place (name:port, a URL) that names a host of the
// captured namespace in any form, its short form <service>.<namespace>
// included, is refused across namespaces, as such a value is.
func TestCrossNamespaceHostKeysOfTheCapturedNamespaceAreRefused(t *testing.T) {
	for _, k := range []string{
		"etcd.a.svc",
		"etcd.a.svc.cluster.local:2379",
		"http://etcd-0.etcd.a.svc:2379",
		"etcd.a:2379",
		"http://etcd.a:2379",
		"etcd-0.etcd:2379",
	} {
		t.Run(k, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["peers"] = map[string]any{k: "x"} })
			if err := restoreInto(context.Background(), rec, "b"); err == nil {
				t.Errorf("map key %q (resolves through namespace a) published into namespace b", k)
			}
		})
	}
}

// Bracketed text is judged as the name inside it is: a version, a file
// name or a model name in brackets is not a host.
func TestCrossNamespaceBracketedTextPasses(t *testing.T) {
	for _, v := range []string{
		"[Qwen2.5-7B-Instruct]",
		"model=[meta-llama/Llama-3.1-8B]",
		"[v0.4.1]",
		"[2026-12-12 10:00:00.123]",
		"[config.yaml]",
		"see [docs.md] for details",
		"items[0].name",
		"arr[1]:2",
	} {
		t.Run(v, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["note"] = v })
			if err := restoreInto(context.Background(), rec, "b"); err != nil {
				t.Errorf("%q refused across namespaces: %v", v, err)
			}
		})
	}
}

// Dotted map keys that are not in a host's place pass across namespaces,
// one with the namespace and "svc" inside a longer label too.
func TestCrossNamespaceDottedKeysPass(t *testing.T) {
	for _, k := range []string{"Qwen2.5-7B-Instruct", "nvidia/llama-3.1-nemotron-70b", "foo.a.b", "x.a.podman", "metrics.a.svc_count", "etcd.a", "api.example.com:443", "https://hub.example.org/v1", "a.b:8080"} {
		t.Run(k, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["models"] = map[string]any{k: "x"} })
			if err := restoreInto(context.Background(), rec, "b"); err != nil {
				t.Errorf("map key %q refused across namespaces: %v", k, err)
			}
		})
	}
}

// An address is never a short-form host, even when its last label is the
// namespace's name (a namespace may be named "1").
func TestNamespaceLeakShortForm(t *testing.T) {
	for _, tc := range []struct{ s, ns, want string }{
		{"127.0.0.1:2379", "1", ""},
		{"http://10.0.0.1:2379", "1", ""},
		{"[::1]:2379", "1", ""},
		{"etcd.1:2379", "1", "etcd.1"},
		{"etcd.a:2379", "a", "etcd.a"},
		{"http://etcd.a:2379/v3", "a", "etcd.a"},
		{"etcd.a", "a", ""},
		{"etcd.b:2379", "a", ""},
	} {
		// In a key: the short form only in a host's place.
		if got := namespaceLeak(tc.s, leakKey, podIdentity{Namespace: "b"}, podIdentity{Namespace: tc.ns, ServicesListed: true}); got != tc.want {
			t.Errorf("namespaceLeak(%q) across from %q = %q, want %q", tc.s, tc.ns, got, tc.want)
		}
	}
}

// leakPlaceA is the captured pod's namespace a, whose Services (etcd)
// are known.
var leakPlaceA = podIdentity{Namespace: "a", Services: []string{"etcd"}, ServicesListed: true}
