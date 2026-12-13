// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Short forms and bracketed spans across namespaces (rev4187q): captured
// in namespace "a", restored into "b".

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// publishedAcross captures the worker spec mut gives in namespace a and
// restores it into b. It returns nil only when both steps take it: a
// capture that refuses the name counts as a refusal too.
func publishedAcross(t *testing.T, mut func(map[string]any)) error {
	t.Helper()
	s := workerSpec("10.0.0.1")
	mut(s)
	src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, s)), log: logrus.New(),
		kubeClient: k8sfake.NewSimpleClientset([]runtime.Object{service("a", "etcd", "None")}...)}
	record, err := src.recordRegistrations(context.Background(), []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
	if err != nil {
		return err
	}
	return restoreInto(context.Background(), record, "b")
}

// Map keys that resolve through namespace a are refused, whatever their
// form: path, list, named port, case, trailing dot, scheme, userinfo.
func TestCrossNamespaceShortFormKeysAreRefused(t *testing.T) {
	for _, k := range []string{
		"etcd.a:2379",                    // control (fixed)
		"etcd.a:2379/v3",                 // host:port/path, no scheme
		"etcd.a:2379,etcd-1.etcd.a:2379", // a list as a key
		"etcd.a:client",                  // named port
		"ETCD.A:2379",                    // case
		"etcd.a.:2379",                   // trailing dot
		"grpc://etcd.a",                  // URL without a port
		"http://etcd.a/v3",               // URL with a path, no port
		"nats://user:pw@nats.a:4222",     // userinfo
	} {
		t.Run(k, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["peers"] = map[string]any{k: "x"} }); err == nil {
				t.Errorf("map key %q (resolves through namespace a) published into namespace b", k)
			}
		})
	}
}

// The same names as values (not keys) are refused too.
func TestCrossNamespaceShortFormValuesAreRefused(t *testing.T) {
	for _, v := range []string{
		"etcd.a:2379",
		"etcd.a:2379/v3",
		"http://etcd.a:2379",
		"etcd.a",
	} {
		t.Run(v, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["peer"] = v }); err == nil {
				t.Errorf("value %q (resolves through namespace a) published into namespace b", v)
			}
		})
	}
}

// Bracketed text that is not a host passes.
func TestCrossNamespaceBracketedSpansOfTextPass(t *testing.T) {
	for _, v := range []string{
		"[v0.4.1]",
		"[config.yaml]",
		"[Qwen2.5-7B-Instruct]",
		"[v0.4.1][config.yaml]",
		"see [docs.md], [notes.txt]",
		"[1.2.3]:4",
		"[INFO] loaded model.safetensors",
	} {
		t.Run(v, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["note"] = v }); err != nil {
				t.Errorf("%q refused across namespaces: %v", v, err)
			}
		})
	}
}

// Common keys that are not namespace a names pass. (Keys of the form
// <x>.a:<digits>, such as model.a:1, are refused today: a known false
// refusal, fail closed.)
func TestCrossNamespaceCommonKeysPass(t *testing.T) {
	for _, k := range []string{"10.0.0.1:80", "http://example.com:8080", "localhost:8080", "model.b:1", "v0.4.1"} {
		t.Run(k, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["models"] = map[string]any{k: "x"} }); err != nil {
				t.Errorf("map key %q refused across namespaces: %v", k, err)
			}
		})
	}
}

// Bracketed names that resolve through a Service are refused, in any
// bracketed span of a part, not only the first.
func TestCrossNamespaceBracketedServiceNamesAreRefused(t *testing.T) {
	for _, v := range []string{"[etcd-0.etcd]:2379", "[etcd.a]:2379", "x [etcd-0.etcd]", "[v0.4.1][etcd-0.etcd]"} {
		t.Run(v, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["note"] = v }); err == nil {
				t.Errorf("%q (resolves through a Service of namespace a) published into namespace b", v)
			}
		})
	}
}
