// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// cross-namespace host judging (I4).

import (
	"context"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

func captureWithEtcd(t *testing.T, mut func(map[string]any)) map[string]string {
	t.Helper()
	s := workerSpec("10.0.0.1")
	mut(s)
	src := &Agent{dynClient: fakeDyn(workerCR("a", "w-old", "w-old", "u-old", true, s)), log: logrus.New(),
		kubeClient: k8sfake.NewSimpleClientset([]runtime.Object{service("a", "etcd", "None")}...)}
	record, err := src.recordRegistrations(context.Background(), []*corev1.Pod{kubeRank("a", "w-old", "u-old", "10.0.0.1", "kubernetes")})
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	return record
}

// A namespace-local host list outside a peer field, or a peer field
// separated by ';', is published into another namespace.
func TestCrossNamespaceHostListsAreRefused(t *testing.T) {
	cases := map[string]func(map[string]any){
		"other field, comma list": func(s map[string]any) {
			s["data"].(map[string]any)["etcd_endpoints"] = "etcd-0.etcd:2379,etcd-1.etcd:2379"
		},
		"other field, URL list": func(s map[string]any) {
			s["data"].(map[string]any)["etcd_endpoints"] = "http://etcd-0.etcd:2379,http://etcd-1.etcd:2379"
		},
		"bootstrap_host, semicolon list": func(s map[string]any) {
			s["data"].(map[string]any)["bootstrap"] = map[string]any{"bootstrap_host": "etcd-0.etcd:2379;etcd-1.etcd:2379"}
		},
		"other field, single name:port (control)": func(s map[string]any) {
			s["data"].(map[string]any)["etcd_endpoint"] = "etcd-0.etcd:2379"
		},
		"other field, user and query in a URL": func(s map[string]any) {
			s["data"].(map[string]any)["etcd_url"] = "https://u:p@etcd-0.etcd:2379/v3?x=1"
		},
		"other field, no clean split": func(s map[string]any) {
			s["data"].(map[string]any)["etcd_opts"] = "--endpoints=etcd-0.etcd:2379"
		},
	}
	for name, mut := range cases {
		t.Run(name, func(t *testing.T) {
			rec := captureWithEtcd(t, mut)
			if rec["kubeServices.a"] == "" {
				t.Fatalf("no services kept: %v", rec)
			}
			if err := restoreInto(context.Background(), rec, "b"); err == nil || !strings.Contains(err.Error(), "etcd-0.etcd") {
				t.Errorf("restore into namespace b published a host that resolves through namespace a's Service etcd (%v)", err)
			}
		})
	}
}

// Lists and URLs of names that no Service of the namespace resolves move
// across namespaces: the scan refuses only a Service's names.
func TestCrossNamespaceListsOfOtherNamesPass(t *testing.T) {
	for name, v := range map[string]string{
		"public names":         "api.example.com:443,mirror.example.org:443",
		"URLs of public names": "https://api.example.com/v1;https://mirror.example.org/v1",
		"another namespace's":  "nats.other:4222 nats.other:4223",
		"flags":                "--endpoints=api.example.com:443",
		"a Dynamo path":        "dyn://dynamo.backend.generate",
		"an index":             "items[0]",
	} {
		t.Run(name, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["mirrors"] = v })
			if err := restoreInto(context.Background(), rec, "b"); err != nil {
				t.Errorf("restore into namespace b refused %q: %v", v, err)
			}
		})
	}
}

// With the Services of the namespace not known, a dotted name in a host's
// place is refused (fail closed), whatever wraps it.
func TestNamespaceLeakFailsClosedWithoutServices(t *testing.T) {
	own := podIdentity{Namespace: "b"}
	place := podIdentity{Namespace: "a"}
	if h := namespaceLeak("--endpoints=api.example.com:443", leakValue, own, place); h == "" {
		t.Errorf("a dotted name in an unclean value passed with the Services not known")
	}
	place.ServicesListed = true
	if h := namespaceLeak("--endpoints=api.example.com:443", leakValue, own, place); h != "" {
		t.Errorf("refused %q with the Services known and none of them named", h)
	}
	place.Subdomain = "grp" // a pod of the subdomain, its Service listed or not
	if h := namespaceLeak("--peer=w-1.grp:1", leakValue, own, place); h != "w-1.grp" {
		t.Errorf("a name of the subdomain in an unclean value gave %q, want w-1.grp", h)
	}
}

// Bracketed text is looked through: a name in it is a host unless it is
// an address; an index, an empty pair or a log level is not a name.
func TestBracketedNonAddress(t *testing.T) {
	for in, want := range map[string]string{
		"[etcd-0.etcd]:2379":         "etcd-0.etcd",
		"[fd00::1]:8000":             "",
		"[fe80::1%eth0]:80":          "",
		"[10.0.0.1]:80":              "",
		"items[0]":                   "",
		"[]":                         "",
		"[a":                         "",
		"[fd00::1]/[web-0]:80":       "web-0",
		"[web-0]:8000":               "web-0",
		"[default]":                  "",
		"level=[INFO]":               "",
		"[a-z]+":                     "",
		"<s>[INST] {prompt} [/INST]": "",
		"[web-0]:x":                  "",
		"[INFO]: ready":              "",
	} {
		if got := namespaceLeak(in, leakValue, podIdentity{Namespace: "b"}, leakPlaceA); got != want {
			t.Errorf("namespaceLeak(%q) = %q, want %q", in, got, want)
		}
	}
}
