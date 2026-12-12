// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"testing"
)

// A restore into another namespace never publishes a host that resolves
// differently there than at capture. A namespace-local name (one label:
// a Service; two whose second is the pod's subdomain or a Service of its
// namespace at capture: a pod of that Service) in a host position moves only when it is the pod's
// own; any other refuses the restore (the function falls back), with or
// without a port. In the same namespace such a name resolves as at
// capture and passes.
func TestCrossNamespaceRestoreRefusesLocalServiceNames(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "worker-0", Subdomain: "workers", Namespace: "ns1", Services: []string{"etcd"}, ServicesListed: true,
		TargetHeadless: []string{"workers"}} // the restore namespace has the subdomain's headless Service
	sameNS := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns1"}
	otherNS := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns2"}
	local := []string{
		// The reviewer's row: a portless service endpoint.
		`{"transport":{"tcp":"gateway/abc/generate"}}`,
		`{"transport":{"tcp":"gateway"}}`,
		`{"bootstrap_host":"gateway"}`,
		`{"bootstrap_host":"gateway:8998"}`,
		`{"bootstrap_host":"gateway:"}`,
		`{"bootstrap_host":"gateway:http"}`,
		`{"bootstrap_host":"prefill-0.workers"}`,
		`{"bootstrap_host":"etcd-0.etcd:2379"}`, // another Service of the namespace
		`{"url":"http://etcd-1.ETCD:2379/v3"}`,
		`{"bootstrap_host":"0.etcd:2379"}`, // spec.hostname may be all digits
		`{"url":"http://worker-3.Workers:8000/x"}`,
		`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"gateway:1"}}}`,
		`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://gateway:1"}}}`,
		`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"gateway/x"}}}`,
		`{"url":"http://gateway:8000/x"}`,
		`{"url":"http://gateway/x"}`,
		`{"url":"http://gateway:9/%zz"}`,
		`{"note":"gateway:3000"}`,
		`{"note":" gateway:3000 "}`,
		`{"model":"http://gateway:8000/v1"}`,
	}
	for _, in := range local {
		if other := foreignHost(json.RawMessage(in), old); other != "" {
			t.Errorf("%s: capture refused %q", in, other)
			continue
		}
		if _, err := movePod(json.RawMessage(in), old, sameNS); err != nil {
			t.Errorf("%s: same-namespace restore refused: %v", in, err)
		}
		if got, err := movePod(json.RawMessage(in), old, otherNS); err == nil {
			b, _ := json.Marshal(got)
			t.Errorf("%s: restored into another namespace as %s", in, b)
		}
	}
	// Names that resolve alike in every namespace, and the pod's own names
	// (moved), pass across namespaces.
	for _, tc := range []struct{ in, want string }{
		{`{"transport":{"tcp":"worker-0/abc/generate"}}`, `{"transport":{"tcp":"worker-7/abc/generate"}}`},
		{`{"bootstrap_host":"worker-0:8998"}`, `{"bootstrap_host":"worker-7:8998"}`},
		{`{"bootstrap_host":"worker-0.workers"}`, `{"bootstrap_host":"worker-7.workers"}`},
		{`{"url":"http://gateway.shared.svc.cluster.local:8000/x"}`, `{"url":"http://gateway.shared.svc.cluster.local:8000/x"}`},
		{`{"url":"http://gateway.shared.svc/x"}`, `{"url":"http://gateway.shared.svc/x"}`},
		{`{"url":"https://api.ngc.example.com/x"}`, `{"url":"https://api.ngc.example.com/x"}`},
		{`{"url":"http://localhost:8000/x"}`, `{"url":"http://localhost:8000/x"}`},
		{`{"bootstrap_host":"gateway."}`, `{"bootstrap_host":"gateway."}`},
		{`{"display_name":"gateway","note":"gateway"}`, `{"display_name":"gateway","note":"gateway"}`},
		{`{"model":"llama:70b"}`, `{"model":"llama:70b"}`},
		// Two labels resolve alike everywhere unless the second is the
		// pod's subdomain; a name key's name:digits is a model name.
		{`{"url":"http://Gateway.Shared/x"}`, `{"url":"http://Gateway.Shared/x"}`},
		{`{"bootstrap_host":"prefill-0.prefill"}`, `{"bootstrap_host":"prefill-0.prefill"}`},
		{`{"endpoint":"gateway:3000"}`, `{"endpoint":"gateway:3000"}`},
		{`{"note":"12:30"}`, `{"note":"12:30"}`},
		{`{"model":"meta/llama:3"}`, `{"model":"meta/llama:3"}`},
		{`{"note":"llama_3:8"}`, `{"note":"llama_3:8"}`},
		// A dotted name outside a peer field is a name, not a host.
		{`{"display_name":"qwen.v1"}`, `{"display_name":"qwen.v1"}`},
		{`{"note":"qwen.v1","model":"org.model"}`, `{"model":"org.model","note":"qwen.v1"}`},
	} {
		if other := foreignHost(json.RawMessage(tc.in), old); other != "" {
			t.Errorf("%s: capture refused %q", tc.in, other)
			continue
		}
		got, err := movePod(json.RawMessage(tc.in), old, otherNS)
		if err != nil {
			t.Errorf("%s: restore into another namespace refused: %v", tc.in, err)
			continue
		}
		if b, _ := json.Marshal(got); string(b) != tc.want {
			t.Errorf("%s: restored %s, want %s", tc.in, b, tc.want)
		}
	}
}

// namespaceLocal on its own: a label may be all digits (spec.hostname
// "0"), a whole host of digits is an address form, and a trailing dot is
// absolute even when the namespace's Services are unknown.
func TestNamespaceLocalLabels(t *testing.T) {
	listed := podIdentity{Subdomain: "workers", Services: []string{"etcd"}, ServicesListed: true}
	unlisted := podIdentity{Subdomain: "workers"}
	for _, c := range []struct {
		host  string
		place podIdentity
		want  bool
	}{
		{"0.etcd", listed, true},
		{"0.workers", listed, true},
		{"etcd-0.Etcd", listed, true},
		{"gateway", listed, true},
		{"nats.dynamo-system", listed, false},
		{"nats.dynamo-system", unlisted, true},
		{"10.5", listed, false},
		{"10.5", unlisted, false},
		{"8000", unlisted, false},
		{"gateway.", unlisted, false},
		{".etcd", listed, false},
		{"", unlisted, false},
		{"a.b.c", unlisted, true}, // unknown Services: may be <port>.<protocol>.<service>
		{"a.b.c.d", unlisted, true},
		{"a.b.c.d.e", unlisted, false},
		{"http.tcp.etcd", listed, true},
		{"_http._tcp.etcd", listed, true},
		{"x.pin._zone.etcd", listed, true},
		{"y.x.pin._zone.etcd", listed, false},
		{"http.tcp.workers", listed, false}, // the subdomain is no Service here
		{"api.example.com", listed, false},
		{"_x.etcd_", listed, false},
	} {
		if got := namespaceLocal(c.host, c.place); got != c.want {
			t.Errorf("namespaceLocal(%q, listed=%v) = %v, want %v", c.host, c.place.ServicesListed, got, c.want)
		}
	}
}
