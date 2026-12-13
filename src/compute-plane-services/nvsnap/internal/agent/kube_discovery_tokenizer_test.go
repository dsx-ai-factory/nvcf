// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// The cross-namespace rule (namespaceLeak) does not parse a value: it
// judges every token, whatever wraps it. publishedAcross with s set in
// one of four positions: a plain value, a peer field (bootstrap_host),
// a router hint endpoint, and a map key. Namespace a has the Service
// etcd; the restore is into namespace b.
func publishedAcrossAt(t *testing.T, where, v string) error {
	t.Helper()
	return publishedAcross(t, func(s map[string]any) {
		d := s["data"].(map[string]any)
		switch where {
		case "value":
			d["peer"] = v
		case "bootstrap_host":
			d["bootstrap"] = map[string]any{"bootstrap_host": v}
		case "hint":
			d["runtime_data"] = map[string]any{hintEndpointsKey: []any{v}}
		case "key":
			d["peers"] = map[string]any{v: "x"}
		default:
			t.Fatalf("no position %q", where)
		}
	})
}

// leakPositions are publishedAcrossAt's positions.
var leakPositions = []string{"value", "bootstrap_host", "hint", "key"}

// A namespace-local name after any ':' is judged: what follows a first
// ':' is not taken as a port (socat's TCP:host:port, an ssh -L or
// port-forward spec, an address before it).
func TestCrossNamespaceNameAfterAnyColonIsRefused(t *testing.T) {
	for _, v := range []string{
		"TCP:etcd-0.etcd:2379",            // socat-style
		"localhost:2379:etcd-0.etcd:2379", // ssh -L / port-forward spec
		"10.0.0.9:etcd-0.etcd",
		"name:etcd-0.etcd:2379",
	} {
		for _, where := range []string{"value", "bootstrap_host", "hint", "key"} {
			if err := publishedAcrossAt(t, where, v); err == nil {
				t.Errorf("%s %q (etcd-0.etcd resolves through a) published into b", where, v)
			}
		}
	}
}

// An empty authority makes no scheme's value clean: kuberesolver's
// kubernetes:///svc:port and any custom resolver's name a host too.
func TestCrossNamespaceEmptyAuthorityOfAnySchemeIsRefused(t *testing.T) {
	for _, v := range []string{
		"kubernetes:///etcd:2379",
		"kubernetes:///etcd-0.etcd:2379",
		"foo:///etcd-0.etcd:2379",
	} {
		for _, where := range []string{"value", "bootstrap_host", "hint"} {
			if err := publishedAcrossAt(t, where, v); err == nil {
				t.Errorf("%s %q (etcd resolves through a) published into b", where, v)
			}
		}
	}
}

// A peer field's list is split at ';' and '|' as at ',' and white space.
func TestCrossNamespacePeerListSeparatorsAreRefused(t *testing.T) {
	for _, v := range []string{"etcd:2379;nats:4222", "nats:4222|etcd:2379", "etcd;nats"} {
		for _, where := range []string{"bootstrap_host", "hint"} {
			if err := publishedAcrossAt(t, where, v); err == nil {
				t.Errorf("%s %q (etcd resolves through a) published into b", where, v)
			}
		}
	}
}

// A one-label Service wrapped in quotes, a JSON-encoded list, an
// assignment, a flag or angle brackets still stands in a host's place.
func TestCrossNamespaceWrappedOneLabelServiceIsRefused(t *testing.T) {
	for _, v := range []string{
		`["etcd:2379"]`,
		`"http://etcd:2379"`,
		"ETCD_ENDPOINTS=http://etcd:2379",
		"<tcp://etcd:5555>",
	} {
		for _, where := range []string{"value", "bootstrap_host", "hint", "key"} {
			if err := publishedAcrossAt(t, where, v); err == nil {
				t.Errorf("%s %q (etcd resolves through a) published into b", where, v)
			}
		}
	}
}

// knownLeaks are names that resolve through namespace a, each in a host's
// place by itself, from every review of the rule: a pod of a Service, a
// one-label Service before a port, the short and long qualified forms, an
// SRV name, case, a trailing dot, percent-encoding, brackets, a gRPC
// target, userinfo, and a name after another ':'.
var knownLeaks = []string{
	"etcd-0.etcd",
	"etcd-0.etcd:2379",
	"etcd:2379",
	"etcd:client",
	"etcd.a:2379",
	"etcd.a.svc",
	"etcd-0.etcd.a.svc.cluster.local:2379",
	"_client._tcp.etcd.a.svc",
	"ETCD-0.Etcd:2379",
	"etcd%2D0.etcd:2379",
	"etcd%252D0.etcd",
	"0.etcd:2379",
	// Earlier reviews' rows.
	"[etcd-0.etcd]:2379",
	"etcd.a.svc.cluster.local:2379",
	"etcd.a:2379/v3",
	"etcd.a:2379:rw",
	"ETCD.A.:2379",
	"dns:///etcd:2379",
	"user:pw@nats.a:4222",
	"TCP:etcd-0.etcd:2379",
	"localhost:2379:etcd-0.etcd:2379",
	"10.0.0.9:etcd-0.etcd",
}

// leakWrappers wrap a host as registrations carry one: quotes, brackets,
// angle brackets, a JSON-encoded list, a flag, an environment assignment,
// a scheme with ':', "//" and an empty authority, userinfo, and lists.
var leakWrappers = []string{
	"%s",
	`"%s"`,
	"'%s'",
	"[%s]",
	"<%s>",
	"(%s)",
	`["%s"]`,
	"--endpoints=%s",
	"ETCD_HOST=%s",
	"tcp:%s",
	"tcp://%s",
	"kubernetes:///%s",
	"user@%s",
	"nats:4222;%s",
	"nats:4222|%s",
	"nats:4222,%s",
}

// Every known leak, in every wrapper, in every position, is refused: the
// rule never depends on reading the value's shape.
func TestCrossNamespaceEveryLeakInEveryWrapperIsRefused(t *testing.T) {
	for _, leak := range knownLeaks {
		for _, w := range leakWrappers {
			v := fmt.Sprintf(w, leak)
			for _, where := range leakPositions {
				if err := publishedAcrossAt(t, where, v); err == nil {
					t.Errorf("%s %q (%s resolves through a) published into b", where, v, leak)
				}
			}
		}
	}
}

// A one-label Service after '=' or ':' is in a host's place without a
// port (an environment assignment, a flag, a resolver's target); in a
// value the short form <service>.<namespace> is refused wherever it
// stands, in text too.
func TestCrossNamespaceAssignedServiceAndShortFormValuesAreRefused(t *testing.T) {
	for _, v := range []string{"HOST=etcd PORT=2379", "--host=etcd", "dns:etcd"} {
		for _, where := range leakPositions {
			if err := publishedAcrossAt(t, where, v); err == nil {
				t.Errorf("%s %q (etcd resolves through a) published into b", where, v)
			}
		}
	}
	for _, v := range []string{"etcd.a", "connect to etcd.a first"} {
		if err := publishedAcrossAt(t, "value", v); err == nil {
			t.Errorf("value %q (etcd.a resolves through a) published into b", v)
		}
		// The capture refuses it first; the restore's rule does too.
		if h := namespaceLeak(v, leakValue, podIdentity{Namespace: "b"}, leakPlaceA); h != "etcd.a" {
			t.Errorf("namespaceLeak(%q) = %q, want etcd.a", v, h)
		}
	}
}

// Values that name nothing in namespace a pass in the positions they are
// found in; the rule refuses no more than a host's place says.
func TestCrossNamespaceNamesOfNothingPass(t *testing.T) {
	for _, c := range []struct{ v, where string }{
		{"config.json", "value"}, {"config.json", "key"}, {"config.json", "bootstrap_host"},
		{"Qwen/Qwen3-0.6B", "value"}, {"Qwen/Qwen3-0.6B", "key"},
		{"llama3:70b", "value"}, {"nvidia/llama:latest", "value"},
		{"dns:none", "value"}, {"ipv6:false", "value"},
		{"metrics.a.svc_count", "value"}, {"metrics.a.svc_count", "key"},
		{"etcd.a", "key"}, // a dotted key not in a host's place is a name
		{"unix:/tmp/worker.etcd", "value"}, {"unix:/tmp/worker.etcd", "bootstrap_host"},
		{"dynamo.backend.generate", "value"}, {"tcp://10.0.0.1:5555", "bootstrap_host"},
		{"see the etcd docs", "value"},
	} {
		if err := publishedAcrossAt(t, c.where, c.v); err != nil {
			t.Errorf("%s %q refused: %v", c.where, c.v, err)
		}
	}
}

// An absolute name searches no namespace: a Service named like its last
// label does not make it local (a name qualified by the namespace still
// is). A whole IPv6 address, its zone included, is no name, whatever
// Service shares a group's or the zone's spelling; a hex-looking name
// before a port is a name.
func TestNamespaceLeakAbsoluteNamesAndAddresses(t *testing.T) {
	own := podIdentity{Namespace: "b"}
	com := podIdentity{Namespace: "a", Services: []string{"com", "eth0", "cafe"}, ServicesListed: true}
	unknown := podIdentity{Namespace: "a"}
	for _, tc := range []struct {
		s     string
		at    leakPos
		place podIdentity
		want  string
	}{
		{"api.example.com.:443", leakKey, com, ""},
		{"api.example.com:443", leakKey, com, "api.example.com"},
		{"etcd-0.etcd.:2379", leakPeer, leakPlaceA, ""},
		{"etcd.a.svc.cluster.local.:2379", leakKey, com, "etcd.a.svc.cluster.local"},
		{"[fe80::1%eth0]:80", leakKey, com, ""},
		{"fe80::1%eth0", leakPeer, com, ""},
		{"[eth0]:80", leakKey, com, "eth0"},
		{"cafe:2379", leakPeer, unknown, "cafe"},
		{"cafe:2379", leakKey, com, "cafe"},
		{"[fd00::5]:2379", leakPeer, unknown, ""},
		{"fd00:1::5", leakPeer, unknown, ""},
		{"::ffff:10.0.0.5", leakPeer, unknown, ""},
	} {
		if got := namespaceLeak(tc.s, tc.at, own, tc.place); got != tc.want {
			t.Errorf("namespaceLeak(%q, %d) = %q, want %q", tc.s, tc.at, got, tc.want)
		}
	}
}

// The rule reads a long value in linear time: no token rescans the rest.
func TestNamespaceLeakIsLinear(t *testing.T) {
	long := strings.Repeat("part=", 200000)
	start := time.Now()
	if h := namespaceLeak(long, leakValue, podIdentity{Namespace: "b"}, leakPlaceA); h != "" {
		t.Fatalf("namespaceLeak = %q", h)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a 1 MB value took %s", took)
	}
}

// percentLevels encodes s n times over (its '%' too).
func percentLevels(s string, n int) string {
	for i := 0; i < n; i++ {
		s = strings.ReplaceAll(s, "%", "%25")
	}
	return s
}

// Percent-encoding up to maxPercentLevels levels is decoded.
func TestCrossNamespacePercentLevels(t *testing.T) {
	for n := 0; n < maxPercentLevels; n++ {
		v := percentLevels("etcd%2D0.etcd:2379", n)
		if err := publishedAcrossAt(t, "bootstrap_host", v); err == nil {
			t.Errorf("%q (%d levels) published into b", v, n+1)
		}
	}
}
