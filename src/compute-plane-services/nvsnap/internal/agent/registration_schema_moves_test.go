// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// moveSpec moves workerSpec("10.0.0.1"), changed by mut, from pod w-old
// (10.0.0.1) in namespace a to pod w-new (10.0.0.9) in namespace ns.
func moveSpec(t *testing.T, mut func(m map[string]any), ns string) (map[string]any, error) {
	t.Helper()
	spec := workerSpec("10.0.0.1")
	mut(spec)
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	from := podIdentity{IPs: []string{"10.0.0.1"}, Hostname: "w-old", Namespace: "a"}
	to := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "w-new", Namespace: ns}
	return moveRegistration(raw, from, to)
}

// rev4187 review R1 (TestReview4187b_SGLangGroupIDKeepsOldAddress): every
// leaf whose Dynamo writer builds it from the pod's address or hostname
// is moved, whatever it is used for. The SGLang group ID
// (dist_init:tcp://<address>) moves its address and keeps its prefix, as
// bootstrap_host of the same record moves; the gateway engine
// (<hostname>:<pid>) moves its host and keeps the pid; the stable routing
// ID moves when it is the pod's name, and is data otherwise.
func TestRegistrationSchema_LeavesBuiltFromThePodAreMoved(t *testing.T) {
	for _, ns := range []string{"a", "b"} {
		out, err := moveSpec(t, func(m map[string]any) {
			runtimeConfig(m)["disaggregated_endpoint"] = map[string]any{"bootstrap_host": "10.0.0.1", "bootstrap_port": 8998}
			runtimeConfig(m)["stable_routing_id"] = "w-old"
			runtimeData(m)["sglang_worker_group_id"] = "dist_init:tcp://10.0.0.1:5000"
			runtimeData(m)["dynamo.sglang.gateway_engine"] = "w-old:4242"
		}, ns)
		if err != nil {
			t.Fatalf("into %s: %v", ns, err)
		}
		rc, rd := runtimeConfig(out), runtimeData(out)
		for k, want := range map[string]any{
			"bootstrap_host":    "10.0.0.9",
			"group id":          "dist_init:tcp://10.0.0.9:5000",
			"gateway engine":    "w-new:4242",
			"stable routing id": "w-new",
		} {
			got := map[string]any{
				"bootstrap_host":    rc["disaggregated_endpoint"].(map[string]any)["bootstrap_host"],
				"group id":          rd["sglang_worker_group_id"],
				"gateway engine":    rd["dynamo.sglang.gateway_engine"],
				"stable routing id": rc["stable_routing_id"],
			}[k]
			if got != want {
				t.Errorf("into %s: %s = %v, want %v", ns, k, got, want)
			}
		}
	}
	// A stable routing ID that is not the pod's name is the deployment's.
	out, err := moveSpec(t, func(m map[string]any) { runtimeConfig(m)["stable_routing_id"] = "replica-7" }, "b")
	if err != nil || runtimeConfig(out)["stable_routing_id"] != "replica-7" {
		t.Errorf("a stable routing ID of the deployment's: %v, %v", out, err)
	}
	// Shapes the kinds do not know, or a host that is not the pod's, refuse.
	for name, mut := range map[string]func(m map[string]any){
		"group id without its prefix":     func(m map[string]any) { runtimeData(m)["sglang_worker_group_id"] = "tcp://10.0.0.1:5000" },
		"group id of another address":     func(m map[string]any) { runtimeData(m)["sglang_worker_group_id"] = "dist_init:tcp://10.0.0.7:5000" },
		"group id not a string":           func(m map[string]any) { runtimeData(m)["sglang_worker_group_id"] = 5 },
		"gateway engine of another host":  func(m map[string]any) { runtimeData(m)["dynamo.sglang.gateway_engine"] = "w-other:4242" },
		"gateway engine without a pid":    func(m map[string]any) { runtimeData(m)["dynamo.sglang.gateway_engine"] = "w-old" },
		"gateway engine with a word tag":  func(m map[string]any) { runtimeData(m)["dynamo.sglang.gateway_engine"] = "w-old:pid" },
		"gateway engine with a signed id": func(m map[string]any) { runtimeData(m)["dynamo.sglang.gateway_engine"] = "w-old:+42" },
	} {
		if _, err := moveSpec(t, mut, "a"); err == nil {
			t.Errorf("%s: moved", name)
		}
	}
}

// rev4187 review R4 (TestReview4187b_DataAddrNamingSourceNamespace): a
// leaf naming a service in the captured pod's namespace. A service kind
// (the Mooncake KV events endpoint) names it in the restored pod's
// namespace; any leaf without a rewriting kind refuses with
// REGISTRATION_SOURCE_NAMESPACE_SERVICE in a cross-namespace restore, and
// is copied in the same namespace.
func TestRegistrationSchema_ASourceNamespaceServiceIsRenamedOrRefused(t *testing.T) {
	mooncake := func(ep string) func(m map[string]any) {
		return func(m map[string]any) {
			runtimeData(m)["sglang_hicache_mooncake"] = map[string]any{"backend": "mooncake", "kv_events_endpoint": ep}
		}
	}
	for ep, want := range map[string]string{
		"tcp://mooncake-master.a.svc.cluster.local:5557":   "tcp://mooncake-master.b.svc.cluster.local:5557",
		"tcp://mooncake-master.a.svc:5557":                 "tcp://mooncake-master.b.svc:5557",
		"tcp://MOONCAKE.A.SVC:5557":                        "tcp://MOONCAKE.b.SVC:5557",
		"tcp://mooncake-master:5557":                       "tcp://mooncake-master:5557",    // per namespace already
		"tcp://mooncake.other.svc:5557":                    "tcp://mooncake.other.svc:5557", // another namespace's, named so
		"tcp://10.0.0.1:5557":                              "tcp://10.0.0.9:5557",           // the pod's own
		"tcp://mooncake.ab.svc:5557":                       "tcp://mooncake.ab.svc:5557",    // not "a"
		"tcp://mooncake.a.svcx:5557":                       "tcp://mooncake.a.svcx:5557",    // not .svc
		"tcp://10.0.0.7:5557":                              "tcp://10.0.0.7:5557",           // another host's
		"tcp://mooncake-master.a.svc.cluster.local:5557/x": "tcp://mooncake-master.b.svc.cluster.local:5557/x",
	} {
		out, err := moveSpec(t, mooncake(ep), "b")
		if err != nil {
			t.Errorf("%s: %v", ep, err)
			continue
		}
		if got := runtimeData(out)["sglang_hicache_mooncake"].(map[string]any)["kv_events_endpoint"]; got != want {
			t.Errorf("%s into b = %v, want %s", ep, got, want)
		}
	}
	// Same namespace: the service is the same one.
	if out, err := moveSpec(t, mooncake("tcp://mooncake-master.a.svc:5557"), "a"); err != nil ||
		runtimeData(out)["sglang_hicache_mooncake"].(map[string]any)["kv_events_endpoint"] != "tcp://mooncake-master.a.svc:5557" {
		t.Errorf("same namespace: %v, %v", out, err)
	}
	// A data leaf (a tree's included) naming the source namespace's
	// service, no kind rewriting it.
	for name, mut := range map[string]func(m map[string]any){
		"user_data tree": func(m map[string]any) {
			firstCard(m)["user_data"] = map[string]any{"store": "http://kv.a.svc.cluster.local:80/x"}
		},
		"a data leaf":    func(m map[string]any) { runtimeData(m)["grpc_service"] = "router.a.svc:9000" },
		"bare name":      func(m map[string]any) { runtimeData(m)["grpc_service"] = "router.a.svc" },
		"a list element": func(m map[string]any) { runtimeConfig(m)["taints"] = []any{"x", "db.a.svc.cluster.local"} },
	} {
		_, err := moveSpec(t, mut, "b")
		if !errors.Is(err, errRegistrationSourceNamespace) {
			t.Errorf("%s into b: %v, want %v", name, err, errRegistrationSourceNamespace)
		}
		if _, err := moveSpec(t, mut, "a"); err != nil {
			t.Errorf("%s in its own namespace: %v", name, err)
		}
	}
	// Two services of the source namespace in one service address.
	if _, err := moveSpec(t, mooncake("tcp://m.a.svc:5557/x.a.svc"), "b"); !errors.Is(err, errRegistrationSourceNamespace) {
		t.Errorf("two source services: %v", err)
	}
	// Not a service of the source namespace.
	for name, mut := range map[string]func(m map[string]any){
		"another namespace": func(m map[string]any) { runtimeData(m)["grpc_service"] = "router.ab.svc:9000" },
		"a word":            func(m map[string]any) { runtimeData(m)["grpc_service"] = "the.a.svc-like name" },
	} {
		if _, err := moveSpec(t, mut, "b"); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// rev4187 review (round 4): a self-hosted card file on the scheme's
// default port, as the url crate writes it (no port), moves its host and
// keeps its shape.
func TestRegistrationSchema_ACardURLOnTheDefaultPortMoves(t *testing.T) {
	for in, want := range map[string]string{
		"http://10.0.0.1/v1/metadata/x/config.json":      "http://10.0.0.9/v1/metadata/x/config.json",
		"https://10.0.0.1/v1/metadata/x/config.json":     "https://10.0.0.9/v1/metadata/x/config.json",
		"http://10.0.0.1:8080/v1/metadata/x/config.json": "http://10.0.0.9:8080/v1/metadata/x/config.json",
		"http://10.0.0.1:80/v1/metadata/x/config.json":   "http://10.0.0.9:80/v1/metadata/x/config.json",
		"http://w-old/v1/metadata/x/config.json":         "http://w-new/v1/metadata/x/config.json",
		"http://10.0.0.1":                                "http://10.0.0.9",
	} {
		spec := withCardPath("10.0.0.1", in)
		raw, _ := json.Marshal(spec)
		out, err := moveRegistration(raw, podIdentity{IPs: []string{"10.0.0.1"}, Hostname: "w-old", Namespace: "a"},
			podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "w-new", Namespace: "a"})
		if err != nil {
			t.Errorf("%s: %v", in, err)
			continue
		}
		if got := cardPath(t, out); got != want {
			t.Errorf("%s = %s, want %s", in, got, want)
		}
	}
	for _, in := range []string{"http://10.0.0.7/v1/x", "http://u@10.0.0.1/v1/x", "http:///v1/x", "http://10.0.0.1:/v1/x"} {
		raw, _ := json.Marshal(withCardPath("10.0.0.1", in))
		if out, err := moveRegistration(raw, podIdentity{IPs: []string{"10.0.0.1"}, Hostname: "w-old", Namespace: "a"},
			podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "w-new", Namespace: "a"}); err == nil {
			t.Errorf("%s moved: %s", in, strings.TrimSpace(cardPath(t, out)))
		}
	}
	// IPv6, bracketed.
	v6 := podIdentity{IPs: []string{"fd00::1"}, Hostname: "w-old", Namespace: "a"}
	to := podIdentity{IPs: []string{"fd00::9"}, Hostname: "w-new", Namespace: "a"}
	if got, err := moveFile("http://[fd00::1]/v1/x", v6, to); err != nil || got != "http://[fd00::9]/v1/x" {
		t.Errorf("IPv6 on the default port = %q, %v", got, err)
	}
}
