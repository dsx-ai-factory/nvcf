// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
)

var (
	keyOld = podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "worker-0", Subdomain: "workers", Namespace: "ns1"}
	keyNew = podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns1"}
)

// Where a peer connects (a transport, an SGLang bootstrap host, a KV hint
// source endpoint), the pod's host moves in every form, its bare hostname
// too: a peer in its namespace resolves it.
func TestPeerPositionsMoveEveryForm(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"transport":{"tcp":"worker-0"}}`, `{"transport":{"tcp":"worker-7"}}`},
		{`{"transport":{"tcp":"worker-0/abc/generate"}}`, `{"transport":{"tcp":"worker-7/abc/generate"}}`},
		{`{"transport":{"tcp":"worker-0:44325/abc/generate"}}`, `{"transport":{"tcp":"worker-7:44325/abc/generate"}}`},
		{`{"transport":{"config":{"endpoint":"tcp://worker-0:1"}}}`, `{"transport":{"config":{"endpoint":"tcp://worker-7:1"}}}`},
		{`{"bootstrap_host":"worker-0"}`, `{"bootstrap_host":"worker-7"}`},
		{`{"bootstrap_host":"worker-0."}`, `{"bootstrap_host":"worker-7."}`},
		{`{"bootstrap_host":"worker-0.workers.ns1.svc.cluster.local"}`, `{"bootstrap_host":"worker-7.workers.ns1.svc.cluster.local"}`},
		{`{"bootstrap_host":"10.0.0.5"}`, `{"bootstrap_host":"10.0.0.9"}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"worker-0:23280"}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":"worker-7:23280"}}}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://10.0.0.5:23280"}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://10.0.0.9:23280"}}}`},
		// Not a host: a NATS subject, a transport kind.
		{`{"transport":{"nats_tcp":"rt.generate-1c4c","kind":"Zmq"}}`, `{"transport":{"kind":"Zmq","nats_tcp":"rt.generate-1c4c"}}`},
	} {
		if other := foreignHost(json.RawMessage(tc.in), keyOld); other != "" {
			t.Errorf("%s: capture refused %q", tc.in, other)
			continue
		}
		got, err := movePod(json.RawMessage(tc.in), keyOld, keyNew)
		if err != nil {
			t.Errorf("%s: restore refused: %v", tc.in, err)
			continue
		}
		if b, _ := json.Marshal(got); string(b) != tc.want {
			t.Errorf("%s: restored %s, want %s", tc.in, b, tc.want)
		}
	}
}

// A name (a model's display or served name, a Dynamo namespace,
// component or endpoint, a routing ID) that is not address-shaped never
// moves and is never judged: the restored process answers to it. One that
// is address-shaped and names the pod is refused, never renamed.
func TestNameKeysNeverMove(t *testing.T) {
	for _, k := range []string{"display_name", "name", "model", "model_name", "served_model_name", "slug", "source_path",
		"namespace", "component", "endpoint", "topic", "stable_routing_id"} {
		for _, v := range []string{"worker-0:8080", "10.0.0.5"} {
			in, _ := json.Marshal(map[string]any{"data": map[string]any{k: v}})
			if other := foreignHost(in, keyOld); other == "" {
				t.Errorf("%s=%q: captured", k, v)
			}
			if _, err := movePod(in, keyOld, keyNew); err == nil {
				t.Errorf("%s=%q: restored", k, v)
			}
		}
		for _, v := range []string{"worker-0", "worker-0.workers", "10.0.0.5:80/model", "worker-0.workers.ns1.svc", "worker-0:latest", "org/worker-0:8080", "worker 0:8080"} {
			in, _ := json.Marshal(map[string]any{"data": map[string]any{k: v}})
			if other := foreignHost(in, keyOld); other != "" {
				t.Errorf("%s=%q: capture refused %q", k, v, other)
				continue
			}
			got, err := movePod(in, keyOld, keyNew)
			if err != nil {
				t.Errorf("%s=%q: restore refused: %v", k, v, err)
				continue
			}
			if s := got["data"].(map[string]any)[k]; s != v {
				t.Errorf("%s=%q moved to %q", k, v, s)
			}
		}
	}
}

// Under any other key, a whole value that is the pod's address or name,
// in any form, is a guess either way: the capture and the restore refuse
// it. A URL there is a URL: its host moves.
func TestUnknownKeyNamingThePodRefuses(t *testing.T) {
	for _, v := range []string{"worker-0", "worker-0.", "worker-0.workers", "worker-0.workers.ns1.svc.cluster.local",
		"worker-0:8080", "worker-0/x", "10.0.0.5", "10.0.0.5:80", "10.0.0.5:80/a", "10-0-0-5.ns1.pod.cluster.local"} {
		in, _ := json.Marshal(map[string]any{"data": map[string]any{"x": v}})
		if other := foreignHost(in, keyOld); other == "" {
			t.Errorf("x=%q: captured", v)
		}
		if _, err := movePod(in, keyOld, keyNew); err == nil {
			t.Errorf("x=%q: restored", v)
		}
	}
	in, _ := json.Marshal(map[string]any{"data": map[string]any{"x": "tcp://worker-0.workers.ns1.svc:5600"}})
	got, err := movePod(in, keyOld, keyNew)
	if err != nil {
		t.Fatal(err)
	}
	if s := got["data"].(map[string]any)["x"]; s != "tcp://worker-7.workers.ns1.svc:5600" {
		t.Errorf("a URL under another key moved to %q", s)
	}
	// Other values under another key pass as they are.
	in, _ = json.Marshal(map[string]any{"data": map[string]any{"x": "worker-1", "y": "msgpack"}})
	if _, err := movePod(in, keyOld, keyNew); err != nil {
		t.Errorf("unrelated values refused: %v", err)
	}
}

// A URL no parser agrees on, in a peer field, is refused: its host is
// not moved.
func TestAmbiguousURLInAPeerField(t *testing.T) {
	for _, s := range []string{`{"bootstrap_host":"http://x:9/%zz"}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://x:9/%zz"}}}`} {
		if other := foreignHost(json.RawMessage(s), keyOld); other == "" {
			t.Errorf("%s: captured", s)
		}
	}
}

// An address percent-encoded in a URL's path is still the captured
// address: the restore does not move it, so the capture refuses it.
func TestPercentEncodedAddressInAPath(t *testing.T) {
	for _, s := range []string{"http://10.0.0.5:9/a%2F10.0.0.5%2Fb", "http://10.0.0.5:9/a/10%2E0%2E0%2E5/b", "http://10.0.0.5:9/x?h=10%2E0%2E0%2E5"} {
		in, _ := json.Marshal(map[string]any{"path": s})
		if other := foreignHost(in, keyOld); other == "" {
			t.Errorf("%q: captured", s)
		}
		if _, err := movePod(in, keyOld, keyNew); err == nil {
			t.Errorf("%q: restored", s)
		}
	}
}

// A transport's kind is Dynamo's discriminator, not a host: it stays when
// the pod's hostname spells it, while the transport's endpoint still moves.
func TestTransportKindIsNotAHost(t *testing.T) {
	oldID := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "zmq", Subdomain: "workers", Namespace: "ns1"}
	newID := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "zmq-1", Subdomain: "workers", Namespace: "ns1"}
	in := `{"transport":{"kind":"Zmq","config":{"endpoint":"tcp://zmq:1"}}}`
	if other := foreignHost(json.RawMessage(in), oldID); other != "" {
		t.Fatalf("capture refused %q", other)
	}
	got, err := movePod(json.RawMessage(in), oldID, newID)
	if err != nil {
		t.Fatalf("restore refused: %v", err)
	}
	b, _ := json.Marshal(got)
	if want := `{"transport":{"config":{"endpoint":"tcp://zmq-1:1"},"kind":"Zmq"}}`; string(b) != want {
		t.Errorf("got %s, want %s", b, want)
	}
}

// Nested percent encoding costs a bounded number of decodes: a value
// encoded deeper than judgeText decodes is refused (it cannot be judged),
// at a cost that does not grow with the depth.
func TestNestedPercentEncodingIsBounded(t *testing.T) {
	ownIPs := []netip.Addr{netip.MustParseAddr("10.0.0.5")}
	// Up to three levels are decoded and judged.
	if o := judgeText("a%252F10%252E0%252E0%252E5", ownIPs, keyOld, keyOld); o == "" {
		t.Errorf("two levels: address not seen")
	}
	for _, s := range []string{"a%2Fb%2Fc", "a%252Fb", "a%25252Fb"} {
		if o := judgeText(s, ownIPs, keyOld, keyOld); o != "" {
			t.Errorf("%q, no address: refused %q", s, o)
		}
	}
	// The work is counted in allocations, one or more per decoded level:
	// 2000 levels would cost thousands, the bound a handful.
	deep := "%" + strings.Repeat("25", 2000) + "41"
	var o string
	if n := testing.AllocsPerRun(1, func() { o = judgeText(deep, ownIPs, keyOld, keyOld) }); n > 100 {
		t.Errorf("deep nesting: %v allocations, want a bounded number", n)
	}
	if o == "" {
		t.Errorf("deep nesting: accepted")
	}
}

// A name key skips only values that are not address-shaped. One that holds
// a URL, an address or a host:port is judged as any other field: a URL's
// host moves, a foreign address is refused, and a value that is the pod's
// address in another form is refused, never left stale.
func TestAddressShapedNameKeysAreJudged(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"x":{"endpoint":"tcp://10.0.0.5:3000"}}`, `{"x":{"endpoint":"tcp://10.0.0.9:3000"}}`},
		{`{"kv_events":{"endpoint":"tcp://10.0.0.5:5557"}}`, `{"kv_events":{"endpoint":"tcp://10.0.0.9:5557"}}`},
		{`{"model":"http://10.0.0.5:8000/v1"}`, `{"model":"http://10.0.0.9:8000/v1"}`},
		{`{"topic":"tcp://10.0.0.5:5557"}`, `{"topic":"tcp://10.0.0.9:5557"}`},
		{`{"source_path":"http://10.0.0.5:9090/v1/metadata/x/config.json"}`, `{"source_path":"http://10.0.0.9:9090/v1/metadata/x/config.json"}`},
		{`{"transport":{"kind":"tcp://10.0.0.5:1"}}`, `{"transport":{"kind":"tcp://10.0.0.9:1"}}`},
		// Names that are not address-shaped still never move.
		{`{"display_name":"worker-0","namespace":"worker-0","model":"llama:70b"}`, `{"display_name":"worker-0","model":"llama:70b","namespace":"worker-0"}`},
	} {
		if other := foreignHost(json.RawMessage(tc.in), keyOld); other != "" {
			t.Errorf("%s: capture refused %q", tc.in, other)
			continue
		}
		got, err := movePod(json.RawMessage(tc.in), keyOld, keyNew)
		if err != nil {
			t.Errorf("%s: restore refused: %v", tc.in, err)
			continue
		}
		if b, _ := json.Marshal(got); string(b) != tc.want {
			t.Errorf("%s: restored %s, want %s", tc.in, b, tc.want)
		}
	}
	// Refused at capture: the pod's address in a form that is no URL, a
	// foreign address, and a host-looking model name naming the pod
	// (refused, cold start, rather than renamed).
	for _, in := range []string{
		`{"name":"10.0.0.5:3000"}`,
		`{"namespace":"10.0.0.5"}`,
		`{"endpoint":"tcp://10.0.0.6:3000"}`,
		`{"display_name":"worker-0:8080"}`,
	} {
		if other := foreignHost(json.RawMessage(in), keyOld); other == "" {
			t.Errorf("%s: captured", in)
		}
		if _, err := movePod(json.RawMessage(in), keyOld, keyNew); err == nil {
			t.Errorf("%s: restored", in)
		}
	}
}

// Every field below a KV hint's source control endpoints is a peer field,
// however deep, and a peer field wins over a name key: the pod's host
// moves there in every form, its bare hostname too.
func TestPeerFieldsWinOverNameKeys(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"tcp://10.0.0.5:1"}}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"tcp://10.0.0.9:1"}}}}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"worker-0"}}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"worker-7"}}}}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":["worker-0:1"]}}`, `{"runtime_data":{"router_hint_source_control_endpoints":["worker-7:1"]}}`},
		{`{"transport":{"endpoint":"worker-0"}}`, `{"transport":{"endpoint":"worker-7"}}`},
		{`{"model":{"bootstrap_host":"worker-0"}}`, `{"model":{"bootstrap_host":"worker-7"}}`},
	} {
		if other := foreignHost(json.RawMessage(tc.in), keyOld); other != "" {
			t.Errorf("%s: capture refused %q", tc.in, other)
			continue
		}
		got, err := movePod(json.RawMessage(tc.in), keyOld, keyNew)
		if err != nil {
			t.Errorf("%s: restore refused: %v", tc.in, err)
			continue
		}
		if b, _ := json.Marshal(got); string(b) != tc.want {
			t.Errorf("%s: restored %s, want %s", tc.in, b, tc.want)
		}
	}
	// A peer key is never a name key too: were bootstrap_host or a
	// transport's tcp in both sets, which wins would hang on the order of
	// role's cases.
	for _, k := range []string{"bootstrap_host", "tcp", "transport", "router_hint_source_control_endpoints"} {
		if nameKeys[k] {
			t.Errorf("%q is a peer key and a name key", k)
		}
	}
}

// A malformed escape does not stop the decoding: every valid escape around
// it is decoded and judged, so an encoded address beside %zz is refused,
// while text with a bare % and no address is not.
func TestMalformedPercentEscapeStillJudged(t *testing.T) {
	for _, in := range []string{`{"note":"%zz /10%2e0%2e0%2e5/"}`, `{"path":"http://10.0.0.5:9/a%zz%2F10%2E0%2E0%2E6"}`} {
		if other := foreignHost(json.RawMessage(in), keyOld); other == "" {
			t.Errorf("%s: captured", in)
		}
		if _, err := movePod(json.RawMessage(in), keyOld, keyNew); err == nil {
			t.Errorf("%s: restored", in)
		}
	}
	in := `{"note":"50% done, %zz, %4"}`
	if other := foreignHost(json.RawMessage(in), keyOld); other != "" {
		t.Errorf("%s: capture refused %q", in, other)
	}
}
