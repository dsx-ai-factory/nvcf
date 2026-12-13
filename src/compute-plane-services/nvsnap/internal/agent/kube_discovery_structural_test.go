// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// A pod, its Dynamo namespace and its model all named qwen, restored as
// qwen-new: only what is the pod's host moves. The model card's tokenizer
// URL keeps its path, which the restored process serves as it was
// captured; the Dynamo namespace keeps agreeing with the endpoint key it
// is published under; the model's names stay. The pod's own name where a
// peer connects still moves.
func TestRestoreMovesOnlyThePodsHost(t *testing.T) {
	const tokenizer = "/v1/metadata/qwen/tokenizer.json"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The restored process serves the paths it was started with.
		if r.URL.Path != tokenizer {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	port := srv.Listener.Addr().(*net.TCPAddr).Port

	for _, ns := range []string{"qwen", "qwen-b"} {
		t.Run("into "+ns, func(t *testing.T) {
			ctx := context.Background()
			spec := workerSpec("10.0.0.5")
			data := spec["data"].(map[string]any)
			card := data["model_cards"].(map[string]any)["qwen/backend/generate/1c4c"].(map[string]any)["card_json"].(map[string]any)
			card["display_name"] = "qwen"
			card["name"] = "qwen"
			card["extra_files"] = []any{map[string]any{"path": fmt.Sprintf("http://10.0.0.5:%d%s", port, tokenizer)}}
			data["runtime_config"] = map[string]any{"runtime_data": map[string]any{"kv_hint": "tcp://qwen.grp.qwen.svc.cluster.local:5600"}}

			srcPod := kubeRank("qwen", "qwen", "u-q", "10.0.0.5", "kubernetes")
			srcPod.Spec.Subdomain = "grp"
			src := &Agent{kubeClient: noServices(), dynClient: fakeDyn(workerCR("qwen", "qwen", "qwen", "u-q", true, spec))}
			record, err := src.recordRegistrations(ctx, []*corev1.Pod{srcPod})
			if err != nil {
				t.Fatal(err)
			}
			dyn := fakeDyn()
			dst := &Agent{dynClient: dyn, kubeClient: k8sfake.NewSimpleClientset(service(ns, "grp", "None")), log: logrus.New()}
			ph := kubeRank(ns, "qwen-new", "u-Q", "127.0.0.1", "kubernetes")
			ph.Spec.Subdomain = "grp"
			later, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{ph})
			if err == nil {
				err = dst.writeRestoredRegistrations(ctx, later)
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := dyn.Resource(dynamoWorkerMetadata).Namespace(ns).Get(ctx, "qwen-new", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}

			// The endpoint key and the namespace published under it agree,
			// with the process's DYN_NAMESPACE.
			eps, _, _ := unstructured.NestedMap(got.Object, "spec", "data", "endpoints")
			if len(eps) != 1 {
				t.Fatalf("endpoints: %v", eps)
			}
			for k, e := range eps {
				dynNS, _, _ := strings.Cut(k, "/")
				if pub := e.(map[string]any)["namespace"]; pub != dynNS || dynNS != "qwen" {
					t.Errorf("endpoint %q publishes namespace %v: the key and the namespace disagree", k, pub)
				}
				if _, ok, _ := unstructured.NestedMap(got.Object, "spec", "data", "model_cards", k); !ok {
					t.Errorf("no model card under the endpoint key %q", k)
				}
			}
			c, _, _ := unstructured.NestedMap(got.Object, "spec", "data", "model_cards", "qwen/backend/generate/1c4c", "card_json")
			if c["display_name"] != "qwen" || c["name"] != "qwen" {
				t.Errorf("the model's names moved: display_name %v, name %v", c["display_name"], c["name"])
			}
			if hint, _, _ := unstructured.NestedString(got.Object, "spec", "data", "runtime_config", "runtime_data", "kv_hint"); hint != "tcp://qwen-new.grp."+ns+".svc.cluster.local:5600" {
				t.Errorf("kv_hint %q: the pod's own name did not move", hint)
			}

			// The tokenizer, fetched over HTTP from the published URL.
			files, _, _ := unstructured.NestedSlice(c, "extra_files")
			if len(files) != 1 {
				t.Fatalf("extra_files: %v", files)
			}
			pub := files[0].(map[string]any)["path"].(string)
			u, err := url.Parse(pub)
			if err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprintf("127.0.0.1:%d", port); u.Host != want {
				t.Fatalf("tokenizer URL %q: host %q, want %q", pub, u.Host, want)
			}
			// The host is the fixture's own (checked above): only the path is
			// the record's.
			fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(fctx, http.MethodGet, srv.URL+u.EscapedPath(), http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("fetching the published tokenizer URL %q: %s", pub, resp.Status)
			}
		})
	}
}

// hostPosition finds a host only where the string's structure puts one,
// and never in a path.
func TestHostPosition(t *testing.T) {
	for _, tc := range []struct {
		s         string
		transport bool
		host      string // "" for none
		ambiguous bool
		free      []string
	}{
		{"http://10.0.0.5:9/v1/metadata/qwen/tokenizer.json", false, "10.0.0.5", false, []string{"/v1/metadata/qwen/tokenizer.json"}},
		{"http://u@qwen.grp:9/p?h=qwen#f", false, "qwen.grp", false, []string{"u", "/p?h=qwen#f"}},
		{"tcp://[fd00::5]:1", false, "fd00::5", false, nil},
		{"http://10.0.0.5:9/v1/%zz", false, "10.0.0.5", true, []string{"http://10.0.0.5:9/v1/%zz"}},
		{"file:///models/qwen/tokenizer.json", false, "", false, []string{"/models/qwen/tokenizer.json"}},
		{"10.0.0.5:44325/1c4c/generate", true, "10.0.0.5", false, []string{"/1c4c/generate"}},
		{"qwen:44325/qwen", true, "qwen", false, []string{"/qwen"}},
		{"Zmq", true, "", false, []string{"Zmq"}},
		{"10.0.0.5", false, "10.0.0.5", false, nil},
		{"[fd00::5]:8998", false, "fd00::5", false, nil},
		{"10.0.0.5:8998/bootstrap", false, "10.0.0.5", false, []string{"/bootstrap"}},
		{"qwen:5600", false, "qwen", false, nil},
		{"qwen.grp.qwen.svc.cluster.local.", false, "qwen.grp.qwen.svc.cluster.local", false, nil},
		{"10.0.0.0/8", false, "", false, []string{"10.0.0.0/8"}}, // a prefix, not a host
		{"fd00::5/64", false, "", false, []string{"fd00::5/64"}}, // a prefix, not a host
		{"qwen", false, "", false, []string{"qwen"}},             // a word
		{"qwen/backend/generate", false, "", false, []string{"qwen/backend/generate"}},
		{"at 12:34:56", false, "", false, []string{"at 12:34:56"}},
		{"fd00::5:44325", false, "", false, []string{"fd00::5:44325"}}, // a port or a group: unclear, text
	} {
		hp := hostPosition(tc.s, tc.transport)
		host := ""
		if hp.ok {
			host = tc.s[hp.host.start:hp.host.end]
		}
		var free []string
		for _, f := range hp.free {
			free = append(free, tc.s[f[0]:f[1]])
		}
		if host != tc.host || hp.ambiguous != tc.ambiguous || strings.Join(free, "|") != strings.Join(tc.free, "|") {
			t.Errorf("hostPosition(%q, %v) = host %q ambiguous %v free %q; want %q %v %q", tc.s, tc.transport, host, hp.ambiguous, free, tc.host, tc.ambiguous, tc.free)
		}
	}
}

// The judgment follows the structure: a captured pod's bare hostname in
// text passes (no peer resolves it), its qualified names and addresses in
// text, a path included, are refused (a restore does not rewrite text).
func TestJudgeHostsByPosition(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "qwen", Subdomain: "grp", Namespace: "qwen"}
	to := podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "qwen-new", Subdomain: "grp", Namespace: "qwen"}
	spec := func(k, v string) json.RawMessage {
		b, _ := json.Marshal(map[string]any{"data": map[string]any{k: v}})
		return b
	}
	for _, tc := range []struct {
		k, v   string
		refuse bool
	}{
		{"namespace", "qwen", false},
		{"model", "qwen", false},
		{"path", "http://10.0.0.5:9/v1/metadata/qwen/tokenizer.json", false}, // the model's name in a path
		{"path", "http://10.0.0.5:9/v1/qwen.grp.qwen.svc/x", true},           // a path is judged as text
		{"kv", "10.0.0.5.nip.io", true},                                      // the pod's address, not as a first label
		{"kv", "10-0-0-5.mysvc", true},                                       // the pod, under a key that says no host
		{"note", "served by qwen.grp.qwen.svc", true},
		{"note", "served by 10.0.0.5", true},
		{"note", "served by 10-0-0-5.qwen.pod", true},
		{"note", "served by 127.0.0.1", false},
		{"kv", "tcp://10-0-0-9.svc.qwen.svc.cluster.local:1", true}, // another pod's address, spelled in a name
		{"kv", "http://x/p?peer=10.0.0.5", true},                    // a query is no path
		{"kv", "http://x:9/%zz 10.0.0.5", true},                     // ambiguous: judged as text
		{"kv", "http://x:9/%zz", false},                             // ambiguous, nothing of the pod's
		{"path", "http://x:9/%zz", true},                            // ambiguous where a peer connects
		{"path", "http://qwen:9/%zz", true},                         // even naming the pod
		{"kv", "http://qwen:9/%zz", true},                           // ambiguous, naming the pod: not moved, refused
		{"kv", "http://a~10.0.0.5:9/x", true},                       // a host it cannot tell, holding an address
		{"kv", "10.0.0.9.nip.io", true},                             // a name spelling another address
		{"kv", "tcp://10-0-0-9.other.svc:1", true},                  // the same, dashed
	} {
		if got := foreignHost(spec(tc.k, tc.v), old) != ""; got != tc.refuse {
			t.Errorf("capture of %s=%q: refused %v, want %v", tc.k, tc.v, got, tc.refuse)
		}
		_, err := movePod(spec(tc.k, tc.v), old, to)
		if got := err != nil; got != tc.refuse {
			t.Errorf("restore of %s=%q: refused %v (%v), want %v", tc.k, tc.v, got, err, tc.refuse)
		}
	}
	// What moves in a peer field: the pod's own names and addresses;
	// a trailing dot and a mapped address too.
	for _, m := range []struct{ in, want string }{
		{"qwen.grp.qwen.svc.cluster.local.", "qwen-new.grp.qwen.svc.cluster.local."},
		{"tcp://qwen:5600", "tcp://qwen-new:5600"},
		{"[::ffff:10.0.0.5]:1", "[::ffff:10.0.1.5]:1"},
		{"qwen", "qwen-new"}, // a peer field: the bare hostname moves
		{"tcp://qwen.:5600", "tcp://qwen-new.:5600"},
		{"tcp://qwen.grp.:5600", "tcp://qwen-new.grp.:5600"},
	} {
		got, err := movePod(spec("bootstrap_host", m.in), old, to)
		if err != nil {
			t.Errorf("%q: %v", m.in, err)
			continue
		}
		if s := got["data"].(map[string]any)["bootstrap_host"]; s != m.want {
			t.Errorf("%q moved to %q, want %q", m.in, s, m.want)
		}
	}
}

// A record captured before the pod's names were kept may name the pod by
// a headless service's address name, <address>.<service>.<namespace>.svc.
// Restored into another namespace, its address label would move and its
// namespace stay: the name would resolve in the source namespace. It is
// refused; into the same namespace it moves.
func TestLegacyServiceAddressNameKeepsItsNamespace(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"bootstrap_host": "10-0-0-5.grp.a.svc.cluster.local"})
	old := podIdentity{IPs: []string{"10.0.0.5"}}
	if _, err := movePod(raw, old, podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Namespace: "b"}); err == nil {
		t.Error("restored into namespace b with a service name of namespace a")
	}
	got, err := movePod(raw, old, podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "w-9", Namespace: "a"})
	if err != nil {
		t.Fatalf("same namespace: %v", err)
	}
	if s := got["bootstrap_host"]; s != "10-0-1-5.grp.a.svc.cluster.local" {
		t.Errorf("moved to %q", s)
	}
}

// A dotted hostname (a pod name used as its hostname) that a model card's
// display name equals is a name, not a host: it stays. Where a peer
// connects it moves.
func TestDottedHostnameAsAModelName(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5"}, Hostname: "qwen.v1", Namespace: "a"}
	to := podIdentity{IPs: []string{"10.0.1.5"}, Hostname: "qwen.v2", Namespace: "a"}
	raw, _ := json.Marshal(map[string]any{"display_name": "qwen.v1", "transport": map[string]any{"tcp": "tcp://qwen.v1:5600"}})
	if other := foreignHost(raw, old); other != "" {
		t.Fatalf("capture refused %q", other)
	}
	got, err := movePod(raw, old, to)
	if err != nil {
		t.Fatal(err)
	}
	if s := got["display_name"]; s != "qwen.v1" {
		t.Errorf("display_name moved to %q", s)
	}
	if s := got["transport"].(map[string]any)["tcp"]; s != "tcp://qwen.v2:5600" {
		t.Errorf("transport moved to %q", s)
	}
}

// An IPv6 address that starts with "::" is still an address in text (a
// path), and is judged: the captured one is never left in a path the
// restore does not move.
func TestCompressedIPv6InAPath(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"path": "http://10.0.0.5:9/::abcd:1234/tokenizer.json"})
	if other := foreignAddress(raw, []string{"10.0.0.5", "::abcd:1234"}); other == "" {
		t.Error("captured with an address in a path")
	}
	if other := foreignAddress([]byte(`{"k":"see ::1 and std::cout"}`), []string{"10.0.0.5"}); other != "" {
		t.Errorf("loopback or a word refused as %q", other)
	}
}
