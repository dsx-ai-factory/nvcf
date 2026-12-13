// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Short forms and bracketed spans across namespaces (rev4187q): captured
// in namespace "a", restored into "b".

import (
	"context"
	"slices"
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

// rev4187r P2. A gRPC target (dns:///host:port, empty authority, host in the path)
// naming a namespace-local Service of the captured namespace is published
// into another namespace, as a value in a peer field, in free text and as
// a map key.
func TestCrossNamespaceGRPCTargetsOfANamespaceLocalNameAreRefused(t *testing.T) {
	for _, v := range []string{"dns:///etcd-0.etcd:2379", "dns:///etcd:2379", "dns:///et%63d:2379", "dns:///etcd-0.et%2563d:2379"} {
		for _, where := range []string{"peer", "note", "key"} {
			t.Run(where+"="+v, func(t *testing.T) {
				if err := restoredAcross(t, func(s map[string]any) { put(s, where, v) }); err == nil {
					t.Errorf("%s %q (resolves through namespace a) published into namespace b", where, v)
				}
			})
		}
	}
}

// rev4187r P3-1. Short-form keys of namespace a in shapes namespaceShortHost skips.
func TestCrossNamespaceShortFormKeysInOtherShapesAreRefused(t *testing.T) {
	for _, k := range []string{"dns:///etcd.a:2379", "etcd.a:2379|etcd-1.a:2379", "etcd.a:2379:rw"} {
		t.Run(k, func(t *testing.T) {
			if err := publishedAcross(t, func(s map[string]any) { s["data"].(map[string]any)["peers"] = map[string]any{k: "x"} }); err == nil {
				t.Errorf("map key %q (resolves through namespace a) published into namespace b", k)
			}
		})
	}
}

// Every target shape of passes 20 to 23, read by the one host-extraction
// rule (partTargets): the hosts each part names.
func TestPartTargets(t *testing.T) {
	for _, tc := range []struct {
		in    string
		hosts []string
	}{
		{"etcd-0.etcd:2379", []string{"etcd-0.etcd"}},
		{"etcd.a:2379/v3", []string{"etcd.a"}},
		{"etcd.a:client", []string{"etcd.a"}},
		{"etcd.a:2379:rw", []string{"etcd.a"}},
		{"ETCD.A.:2379", []string{"ETCD.A."}},
		{"http://etcd.a:2379", []string{"etcd.a"}},
		{"http://etcd.a/v3", []string{"etcd.a"}},
		{"grpc://etcd.a", []string{"etcd.a"}},
		{"nats://user:pw@nats.a:4222", []string{"nats.a"}},
		{"https://u:p@etcd-0.etcd:2379/v3?x=1", []string{"etcd-0.etcd"}},
		{"dns:///etcd-0.etcd:2379", []string{"etcd-0.etcd"}},
		{"dns:///etcd:2379", []string{"etcd"}},
		{"dns://8.8.8.8/etcd.a:2379", []string{"8.8.8.8", "etcd.a"}},
		{"dns:etcd:2379", []string{"etcd"}},
		{"xds:///svc.a", []string{"svc.a"}},
		{"passthrough:///etcd:2379", []string{"etcd"}},
		{"file:///models/x", nil},
		{"unix:///tmp/sock", nil},
		{"unix:/tmp/worker.etcd", nil},
		{"unix-abstract:worker.etcd", nil},
		{"dns:///et%63d:2379", []string{"etcd"}},
		{"dns:///et%2563d:2379", []string{"etcd"}},
		{"[etcd-0.etcd]:2379", []string{"etcd-0.etcd"}},
		{"[fd00::1]:2379", []string{"fd00::1"}},
		{"fd00::1", []string{"fd00::1"}},
		{"10.0.0.1:80", []string{"10.0.0.1"}},
		{"model.safetensors", []string{"model.safetensors"}},
	} {
		var got []string
		for _, h := range partTargets(tc.in) {
			got = append(got, h.host)
		}
		if !slices.Equal(got, tc.hosts) {
			t.Errorf("partTargets(%q) hosts = %q, want %q", tc.in, got, tc.hosts)
		}
	}
	var lists []string
	for _, h := range targetsOf("etcd.a:2379,etcd-1.a:2379;etcd-2.a:2379|etcd-3.a:2379 etcd-4.a:2379") {
		lists = append(lists, h.host)
	}
	if want := []string{"etcd.a", "etcd-1.a", "etcd-2.a", "etcd-3.a", "etcd-4.a"}; !slices.Equal(lists, want) {
		t.Errorf("targetsOf(list) = %q, want %q", lists, want)
	}
}

// Every shape of passes 20 to 23 that names a host of namespace a, as a
// map key and as a value, is refused across namespaces; text and
// addresses pass.
func TestCrossNamespaceEveryTargetShape(t *testing.T) {
	refused := []string{
		"etcd-0.etcd:2379", "etcd-0.etcd:client", "http://etcd-0.etcd:2379", "https://u:p@etcd-0.etcd:2379/v3?x=1",
		"etcd-0.etcd:2379,etcd-1.etcd:2379", "etcd-0.etcd:2379;etcd-1.etcd:2379", "etcd-0.etcd:2379|etcd-1.etcd:2379",
		"dns:///etcd-0.etcd:2379", "dns:///etcd:2379", "dns:etcd:2379", "xds:///etcd", "dns://10.0.0.1/etcd:2379",
		"dns:///et%63d:2379",
		"[etcd-0.etcd]:2379", "[v0.4.1][etcd-0.etcd]",
	}
	keysOnly := []string{
		"etcd.a:2379", "etcd.a:2379/v3", "etcd.a:client", "etcd.a:2379:rw", "etcd.a:2379,etcd-1.etcd.a:2379",
		"etcd.a:2379|etcd-1.a:2379", "dns:///etcd.a:2379", "http://etcd.a/v3", "nats://user:pw@nats.a:4222",
		"(etcd.a):2379", "<etcd.a>:2379", // not clean: scanned, fail closed
	}
	passes := []string{"[v0.4.1]", "file:///models/x", "127.0.0.1:80", "http://example.com:8080", "localhost:8080", "unix:///tmp/sock",
		"unix:/tmp/worker.etcd", "unix:///tmp/worker.etcd"}
	for _, v := range refused {
		for _, where := range []string{"key", "note", "peer"} {
			t.Run(where+"="+v, func(t *testing.T) {
				if err := restoredAcross(t, func(s map[string]any) { put(s, where, v) }); err == nil {
					t.Errorf("%s %q (resolves through namespace a) published into namespace b", where, v)
				}
			})
		}
	}
	for _, v := range keysOnly {
		t.Run("key="+v, func(t *testing.T) {
			if err := restoredAcross(t, func(s map[string]any) { put(s, "key", v) }); err == nil {
				t.Errorf("map key %q (resolves through namespace a) published into namespace b", v)
			}
		})
	}
	for _, v := range passes {
		for _, where := range []string{"key", "note"} {
			t.Run("pass/"+where+"="+v, func(t *testing.T) {
				if err := publishedAcross(t, func(s map[string]any) { put(s, where, v) }); err != nil {
					t.Errorf("%s %q refused across namespaces: %v", where, v, err)
				}
			})
		}
	}
}

// A lone word is a host where a peer connects and text elsewhere: the
// peer rows above go through the peer branch.
func TestCrossNamespacePeerFieldIsAPeer(t *testing.T) {
	if err := restoredAcross(t, func(s map[string]any) { put(s, "peer", "etcd") }); err == nil {
		t.Error("bootstrap_host \"etcd\" (a Service of namespace a) published into namespace b")
	}
	if err := restoredAcross(t, func(s map[string]any) { put(s, "note", "etcd") }); err != nil {
		t.Errorf("the word \"etcd\" in free text refused across namespaces: %v", err)
	}
}

// restoredAcross is publishedAcross for a value capture must take: a
// capture refusal fails the test, so the case reaches the restore.
func restoredAcross(t *testing.T, mut func(map[string]any)) error {
	t.Helper()
	return restoreInto(context.Background(), captureWithEtcd(t, mut), "b")
}

// put sets v in worker spec s as where says: a map key, or the value of
// a free-text or peer field.
func put(s map[string]any, where, v string) {
	data := s["data"].(map[string]any)
	switch where {
	case "key":
		data["peers"] = map[string]any{v: "x"}
	case "peer":
		// A peer field (role() rolePeer): bootstrap.bootstrap_host.
		data["bootstrap"] = map[string]any{"bootstrap_host": v}
	default:
		data["note"] = v
	}
}
