// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"strings"
	"testing"
)

// runtimeDataSpec is a registration whose vLLM KV hint names its host in
// runtime_data, outside any transport or path.
func runtimeDataSpec(host string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{"data": map[string]any{"runtime_config": map[string]any{
		"runtime_data": map[string]any{"kv_hint": "tcp://" + host + ":5600"}}}})
	return b
}

func runtimeDataHost(t *testing.T, v map[string]any) string {
	t.Helper()
	s := v["data"].(map[string]any)["runtime_config"].(map[string]any)["runtime_data"].(map[string]any)["kv_hint"].(string)
	return strings.TrimSuffix(strings.TrimPrefix(s, "tcp://"), ":5600")
}

// A pod's own names follow it where they are a host: its hostname, its name in
// its headless service, and its pod DNS name become the new pod's,
// namespace and all. Another name carrying the old namespace, or the old
// node's name, refuses the capture; other names pass.
func TestRegistrationNamesFollowThePod(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "w-0", Subdomain: "grp", Namespace: "ns1", Node: "node-a",
		TargetHeadless: []string{"grp"}, // the restore namespace has the subdomain's headless Service
		Services:       []string{"grp"}, ServicesListed: true}
	for _, tc := range []struct {
		name string
		to   podIdentity
	}{
		{"same namespace", podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Subdomain: "grp", Namespace: "ns1", Node: "node-b"}},
		{"another namespace", podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Subdomain: "grp", Namespace: "ns2", Node: "node-b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := tc.to.Namespace
			for _, m := range []struct{ in, want string }{
				{"w-0.grp.ns1.svc.cluster.local", "w-9.grp." + ns + ".svc.cluster.local"},
				{"w-0.grp.ns1.svc", "w-9.grp." + ns + ".svc"},
				{"w-0.grp", "w-9.grp"},
				{"w-0", "w-9"},
				{"10-0-0-5.ns1.pod.cluster.local", "10-0-1-5." + ns + ".pod.cluster.local"},
				{"frontend.dynamo.svc.cluster.local", "frontend.dynamo.svc.cluster.local"}, // another name passes
				{"dyn://ns1.backend.generate", "dyn://ns1.backend.generate"},               // a Dynamo path, not a Kubernetes name
			} {
				raw := runtimeDataSpec(m.in)
				if other := foreignHost(raw, old); other != "" {
					t.Errorf("capture refused %q as %q", m.in, other)
					continue
				}
				got, err := movePod(raw, old, tc.to)
				if err != nil {
					t.Errorf("restore refused %q: %v", m.in, err)
					continue
				}
				if h := runtimeDataHost(t, got); h != m.want {
					t.Errorf("%q moved to %q, want %q", m.in, h, m.want)
				}
			}
		})
	}
	for _, host := range []string{
		"other-0.grp.ns1.svc.cluster.local", // another pod of the old namespace
		"nats.ns1.svc.cluster.local",        // a service of the old namespace
		"nats.ns1",                          // its short form
		"10-0-0-9.ns1.pod.cluster.local",    // another pod of the old namespace
		"node-a",                            // the old node
		"node-a.ec2.internal",               // the old node, qualified
	} {
		if other := foreignHost(runtimeDataSpec(host), old); other == "" {
			t.Errorf("capture kept %q", host)
		}
	}
	// A pod's own name where a peer connects passes and moves too.
	b, _ := json.Marshal(map[string]any{"transport": map[string]any{"tcp": "tcp://w-0.grp.ns1.svc.cluster.local:5600"}})
	if other := foreignHost(b, old); other != "" {
		t.Errorf("capture refused the pod's own name in a transport as %q", other)
	}
	got, err := movePod(b, old, podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Subdomain: "grp", Namespace: "ns2"})
	if err != nil {
		t.Fatalf("restore refused the pod's own name in a transport: %v", err)
	}
	if s := got["transport"].(map[string]any)["tcp"]; s != "tcp://w-9.grp.ns2.svc.cluster.local:5600" {
		t.Errorf("transport moved to %q", s)
	}
	// A record from before names were kept: names stay, an old
	// namespace's name is not moved.
	if _, err := movePod(runtimeDataSpec("frontend.dynamo.svc"), podIdentity{IPs: []string{"10.0.0.5"}}, podIdentity{IPs: []string{"10.0.1.5"}}); err != nil {
		t.Errorf("a record without names: %v", err)
	}
}

// A restore into another namespace never publishes a pod DNS name of the
// source namespace: with the pod's names kept it moves the namespace too;
// from a record without them, it refuses.
func TestCrossNamespacePodDNSName(t *testing.T) {
	raw := runtimeDataSpec("10-0-0-5.a.pod.cluster.local")
	to := podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Namespace: "b"}
	got, err := movePod(raw, podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "w-0", Namespace: "a"}, to)
	if err != nil {
		t.Fatalf("with names: %v", err)
	}
	if h := runtimeDataHost(t, got); h != "10-0-1-5.b.pod.cluster.local" {
		t.Errorf("moved to %q, want the placeholder's namespace", h)
	}
	if _, err := movePod(raw, podIdentity{IPs: []string{"10.0.0.5"}}, to); err == nil {
		t.Error("a record without names published the source namespace in a pod DNS name")
	}
	b, _ := json.Marshal(map[string]any{"transport": map[string]any{"tcp": "tcp://10-0-0-5.a.pod.cluster.local:5600"}})
	if _, err := movePod(b, podIdentity{IPs: []string{"10.0.0.5"}}, to); err == nil {
		t.Error("a transport kept the source namespace in a pod DNS name")
	}
}

// A name token inside an address is part of the address: a hostname that
// reads as hex (face) leaves fd00::face whole, for the address pass.
func TestNamesLeaveAddressesWhole(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5", "fd00::face"}, Hostname: "face", Subdomain: "grp", Namespace: "a"}
	to := podIdentity{IPs: []string{"10.0.1.5", "fd00::7"}, Hostname: "worker", Subdomain: "grp", Namespace: "a"}
	b, _ := json.Marshal(map[string]any{"transport": map[string]any{"tcp": "tcp://[fd00::face]:5600"}, "bootstrap_host": "face.grp.a.svc.cluster.local"})
	if other := foreignHost(b, old); other != "" {
		t.Fatalf("capture refused %q", other)
	}
	got, err := movePod(b, old, to)
	if err != nil {
		t.Fatalf("restore refused: %v", err)
	}
	if s := got["transport"].(map[string]any)["tcp"]; s != "tcp://[fd00::7]:5600" {
		t.Errorf("transport moved to %q", s)
	}
	if s := got["bootstrap_host"]; s != "worker.grp.a.svc.cluster.local" {
		t.Errorf("host moved to %q", s)
	}
}

// A hostname with dots (a pod name used as its hostname) is matched whole,
// and replaced whole.
func TestDottedHostname(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "worker.v1", Namespace: "a"}
	to := podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "worker.v2", Namespace: "a"}
	b, _ := json.Marshal(map[string]any{"transport": map[string]any{"tcp": "tcp://worker.v1:5600"}})
	if other := foreignHost(b, old); other != "" {
		t.Fatalf("capture refused the pod's own dotted hostname as %q", other)
	}
	got, err := movePod(b, old, to)
	if err != nil {
		t.Fatalf("restore refused: %v", err)
	}
	if s := got["transport"].(map[string]any)["tcp"]; s != "tcp://worker.v2:5600" {
		t.Errorf("transport moved to %q", s)
	}
	if (podIdentity{Hostname: "worker.v1"}).ownName("worker") {
		t.Error("worker matched the hostname worker.v1")
	}
}
