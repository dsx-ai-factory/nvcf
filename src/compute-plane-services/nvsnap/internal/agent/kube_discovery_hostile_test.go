// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"testing"
)

// The reviewer's hostile rows for a cross-namespace restore. A host that
// resolves alike from every namespace restores there; a namespace-local
// one (a Service of the capture namespace, a pod name of one of its
// Services) is refused, and the instance falls back. Rows that
// cannot pass at capture stay refused. Known bypasses (WHATWG
// percent-decoded hosts, host:port/path outside a peer field, URLs in a
// query, SRV names) and
// records without a namespace are follow-ups, not asserted here.
func TestCrossNamespaceHostileRows(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "worker-0", Subdomain: "workers", Namespace: "ns1", ServicesListed: true,
		TargetHeadless: []string{"workers"}} // the restore namespace has the subdomain's headless Service
	sameNS := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns1"}
	otherNS := podIdentity{IPs: []string{"10.0.0.9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns2"}
	capture := func(in string) bool { return foreignHost(json.RawMessage(in), old) == "" }
	restore := func(in string, to podIdentity) (string, bool) {
		got, err := movePod(json.RawMessage(in), old, to)
		if err != nil {
			return "", false
		}
		b, _ := json.Marshal(got)
		return string(b), true
	}
	// Same everywhere: restores into another namespace. want "" is the
	// input unchanged.
	for _, tc := range []struct{ in, want string }{
		{`{"url":"http://etcd.dynamo-system:2379"}`, ""},
		{`{"note":"nats.nats:4222"}`, ""},
		{`{"url":"nats://nats.dynamo-system:4222"}`, ""},
		{`{"bootstrap_host":"etcd.dynamo-system:2379"}`, ""},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"nats.nats:4222"}}}`, ""},
		{`{"url":"https://huggingface.co/org/model"}`, ""},
		{`{"source_path":"https://huggingface.co/org/model"}`, ""},
		{`{"display_name":"https://huggingface.co/org/model"}`, ""},
		{`{"url":"https://nvidia.com/x"}`, ""},
		{`{"url":"http://ip6-localhost:8000/x"}`, ""},
		{`{"url":"http://localhost.localdomain:8000/x"}`, ""},
		{`{"url":"http://LOCALHOST:8000/x"}`, ""},
		{`{"bootstrap_host":"localhost"}`, ""},
		{`{"model":"llama3:70"}`, ""},
		{`{"served_model_name":"phi3:14"}`, ""},
		{`{"image":"nginx:1.25"}`, ""},
		{`{"image":"model:latest"}`, ""},
		{`{"url":"http://[::1]:8000/x"}`, ""},
		{`{"url":"http://gateway.:8000/x"}`, ""},
		{`{"url":"http://gateway.shared.:8000/x"}`, ""},
		{`{"url":"http://gateway.shared.svc:8000/x"}`, ""},
		{`{"note":"gateway"}`, ""},
		{`{"url":"http://gateway@10.0.0.5:8000/x"}`, `{"url":"http://gateway@10.0.0.9:8000/x"}`},
		{`{"url":"http://user@10.0.0.5:8000/x"}`, `{"url":"http://user@10.0.0.9:8000/x"}`},
		{`{"bootstrap_host":"WORKER-0.Workers"}`, `{"bootstrap_host":"worker-7.workers"}`},
		{`{"url":"http://WORKER-0:8000/x"}`, `{"url":"http://worker-7:8000/x"}`},
	} {
		want := tc.want
		if want == "" {
			want = tc.in
		}
		if !capture(tc.in) {
			t.Errorf("%s: capture refused", tc.in)
			continue
		}
		if _, ok := restore(tc.in, sameNS); !ok {
			t.Errorf("%s: same-namespace restore refused", tc.in)
		}
		if got, ok := restore(tc.in, otherNS); !ok {
			t.Errorf("%s: cross-namespace restore refused", tc.in)
		} else if got != want {
			t.Errorf("%s: cross-namespace restore %s, want %s", tc.in, got, want)
		}
	}
	// Namespace-local: captured and restored in its namespace, refused
	// in another.
	for _, in := range []string{
		`{"url":"http://user:pw@gateway:8000/x"}`,
		`{"url":"http://GATEWAY:8000/x"}`,
		`{"url":"http://worker-3.workers:8000/x"}`,
		`{"bootstrap_host":"gateway"}`,
		`{"note":"\tgateway:8000\n"}`,
		`{"note":"build:20251201"}`,
	} {
		if !capture(in) {
			t.Errorf("%s: capture refused", in)
			continue
		}
		if _, ok := restore(in, sameNS); !ok {
			t.Errorf("%s: same-namespace restore refused", in)
		}
		if got, ok := restore(in, otherNS); ok {
			t.Errorf("%s: cross-namespace restore published %s", in, got)
		}
	}
	// Refused at capture, as before.
	for _, in := range []string{
		`{"transport":{"tcp":"nats.nats:4222"}}`,
		`{"url":"http://gateway.ns1:8000/x"}`,
		`{"note":"gateway.ns1:8000"}`,
		`{"url":"http://gateway.ns1.svc:8000/x"}`,
		`{"url":"http://worker-3.workers.ns1:8000/x"}`,
	} {
		if capture(in) {
			t.Errorf("%s: captured", in)
		}
		if got, ok := restore(in, otherNS); ok {
			t.Errorf("%s: cross-namespace restore published %s", in, got)
		}
	}
}
