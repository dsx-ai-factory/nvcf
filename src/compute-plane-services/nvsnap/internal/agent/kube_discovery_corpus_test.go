// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"testing"
)

// corpusRecord is one registration of the corpus: Dynamo worker metadata
// and etcd instances captured from real disaggregated and aggregated
// deployments (DeepSeek prefill/decode, Qwen, kube-discovery and etcd
// test beds), anonymized: names, namespaces and model names replaced,
// node addresses in 192.0.2.0/24, pod addresses in 10.0.0.0/8.
type corpusRecord struct {
	Src string `json:"src"`
	ID  struct {
		IPs                                  []string
		Hostname, Subdomain, Namespace, Node string
	} `json:"id"`
	Spec json.RawMessage `json:"spec"`
}

const (
	corpusFile         = "testdata/kube_discovery_corpus.json"
	corpusRestoredFile = "testdata/kube_discovery_corpus_restored.json"
)

// corpusRestores restores every corpus record as a placeholder with new
// addresses and hostname, in its namespace and in another, and returns
// each output (JSON) by "<variant> <src>".
func corpusRestores(t *testing.T) (map[string]json.RawMessage, []corpusRecord) {
	t.Helper()
	b, err := os.ReadFile(corpusFile)
	if err != nil {
		t.Fatal(err)
	}
	var cs []corpusRecord
	if err := json.Unmarshal(b, &cs); err != nil {
		t.Fatal(err)
	}
	if len(cs) != 75 {
		t.Fatalf("corpus holds %d records, want 75", len(cs))
	}
	out := map[string]json.RawMessage{}
	for _, variant := range []string{"same namespace", "other namespace"} {
		for _, c := range cs {
			old := podIdentity{IPs: c.ID.IPs, Hostname: c.ID.Hostname, Subdomain: c.ID.Subdomain, Namespace: c.ID.Namespace, Node: c.ID.Node}
			if other := foreignHost(c.Spec, old); other != "" {
				t.Errorf("%s: capture refused %q", c.Src, other)
				continue
			}
			nw := old
			nw.IPs = nil
			for i := range old.IPs {
				nw.IPs = append(nw.IPs, fmt.Sprintf("10.99.7.%d", 200+i))
			}
			if old.Hostname != "" {
				nw.Hostname = "restored-ph-9"
			}
			if variant == "other namespace" && old.Namespace != "" {
				nw.Namespace = "sr-restored-0000"
			}
			nw.Node = "192.0.2.250"
			v, err := movePod(c.Spec, old, nw)
			if err != nil {
				t.Errorf("%s %s: restore refused: %v", variant, c.Src, err)
				continue
			}
			o, _ := json.Marshal(v)
			for _, ip := range old.IPs {
				if regexp.MustCompile(`(^|[^0-9.])` + regexp.QuoteMeta(ip) + `($|[^0-9])`).Match(o) {
					t.Errorf("%s %s: the captured address %s is left", variant, c.Src, ip)
				}
			}
			out[variant+" "+c.Src] = o
		}
	}
	return out, cs
}

// Every real record captures, restores with every captured address
// moved, and restores byte for byte as it did before the rewrite became
// key-aware (the outputs of 59f23f068). Regenerate with
// UPDATE_KUBE_DISCOVERY_CORPUS=1 only when a change in output is intended.
func TestKubeDiscoveryCorpusRestores(t *testing.T) {
	got, _ := corpusRestores(t)
	if os.Getenv("UPDATE_KUBE_DISCOVERY_CORPUS") == "1" {
		b, _ := json.MarshalIndent(got, "", " ")
		if err := os.WriteFile(corpusRestoredFile, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	b, err := os.ReadFile(corpusRestoredFile)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]json.RawMessage
	if err := json.Unmarshal(b, &want); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Errorf("%d outputs, want %d", len(got), len(want))
	}
	for k, w := range want {
		var c bytes.Buffer
		if err := json.Compact(&c, w); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got[k], c.Bytes()) {
			t.Errorf("%s: restored\n%s\nwant\n%s", k, got[k], c.Bytes())
		}
	}
}
