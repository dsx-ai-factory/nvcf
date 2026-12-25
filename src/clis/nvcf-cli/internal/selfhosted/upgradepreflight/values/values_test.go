/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package values

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func parse(t *testing.T, text string) map[string]any {
	t.Helper()
	out := map[string]any{}
	if err := yaml.Unmarshal([]byte(text), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	good, bad := filepath.Join(dir, "good.yaml"), filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(good, []byte("a: {b: 1}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, []byte("a: [\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(good)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := Lookup(m, "a.b"); !ok || v != 1 {
		t.Errorf("Lookup a.b = %v %v", v, ok)
	}
	if _, err := Load(bad); err == nil {
		t.Error("broken YAML must be an error")
	}
	if _, err := Load(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("a missing file must be an error")
	}
}

func TestMerge(t *testing.T) {
	base := parse(t, "global: {domain: a.example, storage: {size: 10Gi, class: fast}}\nlist: [1, 2, 3]\nkeep: yes\n")
	over := parse(t, "global: {storage: {size: 4Gi}}\nlist: [9]\nadded: {x: 1}\n")
	got := Merge(base, over)
	want := parse(t, "global: {domain: a.example, storage: {size: 4Gi, class: fast}}\nlist: [9]\nkeep: yes\nadded: {x: 1}\n")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Merge:\n got %v\nwant %v", got, want)
	}
	// The inputs are not changed.
	if String(base, "global.storage.size") != "10Gi" {
		t.Error("Merge changed its base")
	}
}

func TestLookupAndString(t *testing.T) {
	m := parse(t, "a: {b: {c: text, n: 3}}\n")
	if String(m, "a.b.c") != "text" || String(m, "a.b.n") != "" || String(m, "a.x.c") != "" || String(m, "a.b.c.d") != "" {
		t.Error("String")
	}
	if _, ok := Lookup(m, "a.b.missing"); ok {
		t.Error("Lookup found a missing path")
	}
}

func TestFlatten(t *testing.T) {
	got := Flatten(parse(t, "a: {b: 1, c: {d: x}}\nlist: [1, 2]\nempty: {}\n"))
	for _, path := range []string{"a.b", "a.c.d", "list", "empty"} {
		if _, ok := got[path]; !ok {
			t.Errorf("Flatten lacks %s: %v", path, got)
		}
	}
	if len(got) != 4 {
		t.Errorf("Flatten: %v", got)
	}
}

func TestShowHidesCredentials(t *testing.T) {
	hidden := []string{"cassandra.serviceRolePassword", "ngc.apiKey", "nats.auth.token", "tls.key", "secrets.x", "registry.credentials"}
	for _, path := range hidden {
		if got := Show(path, "value"); got != "[hidden]" {
			t.Errorf("Show(%s) = %q", path, got)
		}
	}
	for _, tc := range []struct {
		path  string
		value any
		want  string
	}{
		{"image.tag", "1.2.3", "1.2.3"},
		{"observability.profile", "all", "all"},
		{"observability.profile", "untrusted", "[hidden]"},
		{"gateway.replicas", 2, "2"},
		{"highAvailability.mode", "preferred", "preferred"},
		{"a", nil, "(unset)"},
		{"global.imagePullSecrets", []any{"private"}, "[hidden]"},
		{"functionAutoscaler.env.OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer synthetic", "[hidden]"},
		{"custom.setting", "opaque", "[hidden]"},
		{"api.image.tag", "1.2.3+secret", "[hidden]"},
		{"env.version", "1.2.3", "[hidden]"},
		{"credentials.size", 1234, "[hidden]"},
	} {
		if got := Show(tc.path, tc.value); got != tc.want {
			t.Errorf("Show(%s) = %q, want %q", tc.path, got, tc.want)
		}
	}
}

func TestNestedAndInlineCredentials(t *testing.T) {
	for _, v := range []any{
		[]any{map[string]any{"name": "API_KEY", "value": "sample"}},
		"https://user:sample@example.org",
		"Bearer sample",
		"nvapi-sample",
	} {
		if Show("env", v) != "[hidden]" {
			t.Error("exposed a credential")
		}
	}
	annotations := parse(t, "annotations: {example.org/feature: enabled}")
	items := CarryOver(nil, annotations, nil, annotations)
	if len(items) != 1 || items[0].State != "carried" {
		t.Fatalf("dotted key: %#v", items)
	}
}

func TestCarryOver(t *testing.T) {
	oldBase := parse(t, `
global: {domain: localhost, storageSize: 10Gi}
gateway: {replicas: 2}
api: {image: {tag: 1.0.0}}
nats: {cluster: {size: 3}}
`)
	oldEnv := parse(t, `
global: {domain: nvcf.example, storageSize: 10Gi}
gateway: {replicas: 1}
api: {image: {tag: 1.0.7}}
nats: {cluster: {size: 1}}
cassandra: {serviceRolePassword: old}
`)
	newBase := parse(t, `
global: {domain: localhost, storageSize: 20Gi}
gateway: {replicas: 3}
api: {image: {tag: 2.0.0}}
nats: {cluster: {size: 3}}
`)
	newEnv := parse(t, `
global: {domain: nvcf.example}
gateway: {replicas: 2}
api: {image: {tag: 1.0.7}}
cassandra: {serviceRolePassword: new}
`)
	got := map[string]Carried{}
	var order []string
	for _, c := range CarryOver(oldBase, oldEnv, newBase, newEnv) {
		got[c.Path] = c
		order = append(order, c.State)
	}
	want := map[string]string{
		"global.domain":                 "carried",
		"gateway.replicas":              "changed",
		"api.image.tag":                 "carried",
		"nats.cluster.size":             "not-carried",
		"cassandra.serviceRolePassword": "changed",
	}
	if len(got) != len(want) {
		t.Errorf("paths: %v", got)
	}
	for path, state := range want {
		if got[path].State != state {
			t.Errorf("%s: %s, want %s", path, got[path].State, state)
		}
	}
	// A value equal to the old base is not an override.
	if _, ok := got["global.storageSize"]; ok {
		t.Error("global.storageSize was not an override")
	}
	if !got["api.image.tag"].Pin || got["gateway.replicas"].Pin {
		t.Error("only the image tag is a version pin")
	}
	if c := got["nats.cluster.size"]; c.Old != "1" || c.New != "3" {
		t.Errorf("not-carried shows the old value and the new default: %+v", c)
	}
	if c := got["cassandra.serviceRolePassword"]; c.Old != "[hidden]" || c.New != "[hidden]" {
		t.Errorf("a password is shown: %+v", c)
	}
	// Items that need attention come first.
	if !reflect.DeepEqual(order, []string{"not-carried", "changed", "changed", "carried", "carried"}) {
		t.Errorf("order: %v", order)
	}
}

func TestLoadRedactsInvalidYAML(t *testing.T) {
	file := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(file, []byte("x: one\nprivate-fixture: two\nprivate-fixture: three\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := Load(file)
	if err == nil || !strings.Contains(err.Error(), "line 3") || strings.Contains(err.Error(), "private-fixture") || errors.Unwrap(err) == nil {
		t.Fatalf("unexpected YAML diagnostic: %v", err)
	}
}

func TestCarryOverReplacedParent(t *testing.T) {
	old := parse(t, "gateway: {replicas: 1}")
	for raw, want := range map[string]string{"gateway: null": "changed", "gateway: false": "changed", "gateway: []": "changed", "gateway: {}": "not-carried", "{}": "not-carried"} {
		got := CarryOver(nil, old, nil, parse(t, raw))
		if len(got) != 1 || got[0].State != want {
			t.Errorf("%s: %+v", raw, got)
		}
	}
}
