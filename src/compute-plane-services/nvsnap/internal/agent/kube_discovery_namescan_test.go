// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"testing"
)

var (
	scanOld = podIdentity{IPs: []string{"10.0.0.5", "fd00::5"}, Hostname: "worker-0", Subdomain: "workers", Namespace: "ns1"}
	scanNew = podIdentity{IPs: []string{"10.0.0.9", "fd00::9"}, Hostname: "worker-7", Subdomain: "workers", Namespace: "ns1"}
)

// A name key's value never moves; it is scanned as text is, percent-decoded
// too. Any address (loopback aside), the pod's qualified names, or the
// whole value being its hostname with a port refuse the registration
// (the function starts cold). Its bare hostname as a word and other names
// pass. Peer fields and other keys keep their rules.
// want "" is refused at capture and at restore.
func TestNameKeysAreScannedAsText(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		// Under a name key: refused.
		{`{"x":{"endpoint":"tcp://10.0.0.5:3000"}}`, ""},
		{`{"kv_hint":{"endpoint":"10.0.0.5:3000"}}`, ""},
		{`{"model":"http://10.0.0.5:8000/v1"}`, ""},
		{`{"name":"10.0.0.5:3000"}`, ""},
		{`{"namespace":"10.0.0.5"}`, ""},
		{`{"source_path":"http://10.0.0.5:9090/v1/metadata/x/config.json"}`, ""},
		{`{"source_path":"/models/10.0.0.5/x"}`, ""},
		{`{"topic":"tcp://10.0.0.5:5557"}`, ""},
		{`{"transport":{"kind":"tcp://10.0.0.5:1"}}`, ""},
		{`{"kv_events":{"endpoint":"tcp://10.0.0.5:5557"}}`, ""},
		{`{"display_name":"worker-0.workers"}`, ""},
		{`{"display_name":"10.0.0.5"}`, ""},
		{`{"display_name":"[fd00::5]"}`, ""},
		{`{"display_name":"10.0.0.%35"}`, ""},
		{`{"endpoint":"10%2e0%2e0%2e5"}`, ""},
		{`{"endpoint":"10.0.0.5%3A3000"}`, ""},
		{`{"endpoint":"10.0.0.5."}`, ""},
		{`{"endpoint":" 10.0.0.5"}`, ""},
		{`{"endpoint":"10.0.0.5 "}`, ""},
		{`{"endpoint":"10.0.0.5:3000 "}`, ""},
		{`{"endpoint":"10.0.0.5:3000/generate"}`, ""},
		{`{"endpoint":"[fd00::5]:3000"}`, ""},
		{`{"endpoint":"[fd00::5]:3000/x"}`, ""},
		{`{"endpoint":"fd00::5"}`, ""},
		{`{"endpoint":"10.0.0.5%eth0"}`, ""},
		{`{"endpoint":"fd00::5%eth0"}`, ""},
		{`{"endpoint":"user@10.0.0.5:3000"}`, ""},
		{`{"endpoint":"HTTP://10.0.0.5:3000"}`, ""},
		{`{"endpoint":"tcp:10.0.0.5:3000"}`, ""},
		{`{"endpoint":"10.0.0.5,10.0.0.6"}`, ""},
		{`{"endpoint":"10-0-0-5.ns1.pod.cluster.local"}`, ""},
		{`{"endpoint":"10-0-0-5.ns1.pod.cluster.local:3000"}`, ""},
		{`{"endpoint":"worker-0.workers.ns1.svc.cluster.local"}`, ""},
		{`{"endpoint":"worker-0:3000"}`, ""},
		{`{"endpoint":"worker-0:3000 "}`, ""},
		{`{"endpoint":"worker-0:"}`, ""},
		{`{"model":"worker-0%3A8080"}`, ""},
		{`{"model":"worker-0%253A8080"}`, ""},
		{`{"endpoint":"::ffff:10.0.0.5"}`, ""},
		{`{"endpoint":"10.0.0.5:3000;x"}`, ""},
		{`{"endpoint":"tcp//10.0.0.5:3000"}`, ""},
		{`{"model":"10.0.0.5:abc"}`, ""},
		{`{"endpoint":"tcp://10.0.0.6:3000"}`, ""},
		{`{"display_name":"worker-0:8080"}`, ""},
		// Under a name key: passes, unchanged.
		{`{"display_name":"qwen.v1"}`, `{"display_name":"qwen.v1"}`},
		{`{"display_name":"deepseek-ai/DeepSeek-V3.2"}`, `{"display_name":"deepseek-ai/DeepSeek-V3.2"}`},
		{`{"display_name":"worker-0","namespace":"worker-0"}`, `{"display_name":"worker-0","namespace":"worker-0"}`},
		{`{"model":"worker-0:latest"}`, `{"model":"worker-0:latest"}`},
		{`{"model":"llama:70b"}`, `{"model":"llama:70b"}`},
		{`{"model":"worker-0%3Alatest"}`, `{"model":"worker-0%3Alatest"}`},
		{`{"model":"org/worker-0:8080"}`, `{"model":"org/worker-0:8080"}`},
		{`{"endpoint":"0x0a000005"}`, `{"endpoint":"0x0a000005"}`},
		{`{"endpoint":"167772165"}`, `{"endpoint":"167772165"}`},
		{`{"transport":{"kind":"Zmq","config":{"endpoint":"tcp://10.0.0.5:3000"}}}`, `{"transport":{"config":{"endpoint":"tcp://10.0.0.9:3000"},"kind":"Zmq"}}`},
		// Peer fields: the pod's host moves in every form.
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://worker-0:23280","1":"worker-0:23281"}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":"tcp://worker-7:23280","1":"worker-7:23281"}}}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"tcp://10.0.0.5:1"}}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"endpoint":"tcp://10.0.0.9:1"}}}}`},
		{`{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"a":{"name":"worker-0"}}}}}`, `{"runtime_data":{"router_hint_source_control_endpoints":{"0":{"a":{"name":"worker-7"}}}}}`},
		// Other keys: as before.
		{`{"other":"a%25252F10.0.0.5"}`, ""},
		{`{"other":"a%2525252F10.0.0.5"}`, ""},
		{`{"other":"a%zz%2F10.0.0.5"}`, ""},
		{`{"other":"a%2F10.0.0.5%"}`, ""},
		{`{"other":"a%%32%46b"}`, `{"other":"a%%32%46b"}`},
	} {
		other := foreignHost(json.RawMessage(tc.in), scanOld)
		got, err := movePod(json.RawMessage(tc.in), scanOld, scanNew)
		if tc.want == "" {
			if other == "" {
				t.Errorf("%s: captured", tc.in)
			}
			if err == nil {
				t.Errorf("%s: restored", tc.in)
			}
			continue
		}
		if other != "" {
			t.Errorf("%s: capture refused %q", tc.in, other)
		}
		if err != nil {
			t.Errorf("%s: restore refused: %v", tc.in, err)
			continue
		}
		if b, _ := json.Marshal(got); string(b) != tc.want {
			t.Errorf("%s: restored %s, want %s", tc.in, b, tc.want)
		}
	}
}

// Across namespaces the name scan judges the captured pod's names: its
// qualified name in its old namespace refuses the restore.
func TestNameKeyScanAcrossNamespaces(t *testing.T) {
	newID := scanNew
	newID.Namespace = "ns2"
	in := `{"display_name":"worker-0.workers.ns1.svc"}`
	if _, err := movePod(json.RawMessage(in), scanOld, newID); err == nil {
		t.Errorf("%s: restored into another namespace", in)
	}
	in = `{"display_name":"worker-0","namespace":"ns1"}`
	if _, err := movePod(json.RawMessage(in), scanOld, newID); err != nil {
		t.Errorf("%s: restore refused: %v", in, err)
	}
}
