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

package preflightrules

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const fixture = `schema_version: 1
rule_version: r1
target: "2"
guide: upgrade.md
sources:
  - {umbrella: "1", control_plane: "1", nvca_operator_chart: "1"}
default_advice: Read the guide.
checks:
  future: {guide: step}
`

func TestStrictRules(t *testing.T) {
	f, err := parse([]byte(fixture), "fixture")
	if err != nil || f.Checks["future"].Guide != "step" || !strings.HasPrefix(f.Digest, "sha256:") {
		t.Fatalf("valid rules: %v", err)
	}
	for _, tc := range []struct{ old, new string }{
		{"schema_version: 1", "schema_version: 2"},
		{"rule_version: r1", ""},
		{"target: \"2\"", ""},
		{"guide: upgrade.md", ""},
		{"guide: step", "guide: ''"},
		{"guide: step", "guide: step, remdy: typo"},
		{"nvca_operator_chart", "nvca_operator_charts"},
		{"future", "tools"},
		{"future", "ha-capacity"},
		{"future", "pods-ready"},
		{"future", "openbao-healthy"},
		{"future", "backups-present"},
		{"default_advice", "default_advice_typo"},
		{"checks:", "external_images: ['*']\nchecks:"},
	} {
		if _, err := parse([]byte(strings.Replace(fixture, tc.old, tc.new, 1)), "fixture"); err == nil {
			t.Errorf("accepted %q -> %q", tc.old, tc.new)
		}
	}
	for _, extra := range []string{"---\n{}\n", "unknown: true\n", "backup: {files: [../other]}\n", "target: v3\n", "tools: {kubectl: {min: '1.2.3'}}\n"} {
		if _, err := parse([]byte(fixture+extra), "fixture"); err == nil {
			t.Errorf("accepted %q", extra)
		}
	}
}

func TestSchemaBeforeUnknownFields(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"schema_version: 3\nfuture_field: true\n", "schema_version 3, use a CLI"},
		{"schema_version: 1\nfuture_field: true\n", "field future_field not found"},
		{"schema_version: 1\nschema_version: 2\n", "already defined"},
	} {
		if _, err := parse([]byte(tc.input), "rules"); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("want %s, got %v", tc.want, err)
		}
	}
}

func TestRulesIndex(t *testing.T) {
	const index = "schema_version: 2\ntarget: '2'\npaths: [upgrade-preflight/from-1.yaml]\n"
	const path = "upgrade-preflight/from-1.yaml"
	first := strings.Replace(fixture, "future:", "installed-version:", 1)
	second := strings.Replace(first, "umbrella: \"1\"", "umbrella: \"1.1\"", 1)
	for _, tc := range []struct{ name, root, child, want string }{
		{"future schema", "schema_version: 3\nfuture_field: 1", first, "schema_version 3, use a CLI"},
		{"unknown field", index + "unexpected: 1\n", first, "field unexpected"},
		{"multiple documents", index + "---\n{}\n", first, "one YAML document"},
		{"empty", "schema_version: 2\ntarget: '2'\npaths: []", first, "requires target and paths"},
		{"missing child", index, "", "from-1.yaml"},
		{"absolute", strings.Replace(index, path, "/"+path, 1), first, "expected upgrade-preflight"},
		{"traversal", strings.Replace(index, path, "upgrade-preflight/../from-1.yaml", 1), first, "expected upgrade-preflight"},
		{"nested index", index, index, "nested rules indexes"},
		{"wrong target", index, strings.Replace(first, "target: \"2\"", "target: \"3\"", 1), "index target"},
		{"wrong file name", index, second, "differs from the file name"},
		{"invalid child", index, first + "typo: true\n", "field typo"},
		{"missing installed check", index, fixture, "require installed-version"},
		{"unknown location", index, first + "locations: {reciept: {namespace: other}}\n", "field reciept"},
		{"conflicting receipt locations", strings.Replace(index, path, path+", upgrade-preflight/from-1.1.yaml", 1), first + "locations: {receipt: {namespace: other}}\n", "same receipt location"},
		{"duplicate file", strings.Replace(index, path, path+", "+path, 1), first, "duplicate path"},
		{"ambiguous receipt", strings.Replace(index, path, path+", upgrade-preflight/from-1.1.yaml", 1), first, "occurs in both"},
		{"several agents", index, strings.Replace(first, "sources:\n", "sources:\n  - {umbrella: '1', control_plane: '1', nvca_operator_chart: '2'}\n", 1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "upgrade-preflight"), 0700); err != nil {
				t.Fatal(err)
			}
			for name, text := range map[string]string{"upgrade-preflight.yaml": tc.root, path: tc.child, "upgrade-preflight/from-1.1.yaml": second} {
				if text != "" {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			set, err := Load(filepath.Join(dir, "upgrade-preflight.yaml"))
			if tc.want == "" {
				if err != nil || len(set.Files) != 1 || set.IndexDigest == "" || len(set.Files[0].Sources) != 2 {
					t.Fatal(set, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("wanted %q, got %v", tc.want, err)
			}
		})
	}
}

func TestIndexFileCannotEscapeBundle(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, "upgrade-preflight")); err != nil {
		t.Skip(err)
	}
	path := filepath.Join(dir, "upgrade-preflight.yaml")
	if err := os.WriteFile(path, []byte("schema_version: 2\ntarget: '2'\npaths: [upgrade-preflight/from-1.yaml]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	body := strings.Replace(fixture, "future:", "installed-version:", 1)
	if err := os.WriteFile(filepath.Join(outside, "from-1.yaml"), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("accepted rules outside the index directory")
	}
}

func TestToolRange(t *testing.T) {
	r := Range{Min: "3.12.0", Below: "4.0.0"}
	for v, want := range map[string]bool{
		"3.12.0-rc.1": false, "3.15.0-beta.2+build.1": false, "3.12.0+build.9": true,
		"3.11.9": false, "4.0.0": false, "v3.13.0": true,
	} {
		if r.Contains(v) != want {
			t.Errorf("range %s, version %s", r, v)
		}
	}
}

func TestLoadWithReader(t *testing.T) {
	const root = "upgrade-preflight.yaml"
	const name = "upgrade-preflight/from-1.yaml"
	const index = "schema_version: 2\ntarget: '2'\npaths: [" + name + "]\n"
	const incomplete = "schema_version: 1\ntarget: '2'\n"
	child := strings.Replace(fixture, "future:", "installed-version:", 1)
	for _, tc := range []struct{ test, doc, rule, want string }{
		{"standalone", fixture, "", ""},
		{"index", index, child + "locations: {receipt: {namespace: other}}\n", ""},
		{"incomplete root", incomplete, "", "rule_version"},
		{"incomplete child", index, incomplete, "rule_version"},
		{"second document", fixture + "---\n{}\n", "", "one YAML document"},
		{"invalid second document", fixture + "---\nbad: [\n", "", "yaml: line"},
		{"invalid indexed document", index, child + "---\nbad: [\n", "yaml: line"},
	} {
		t.Run(tc.test, func(t *testing.T) {
			set, err := LoadWithReader(root, []byte(tc.doc), func(path string) ([]byte, error) {
				if tc.rule == "" || path != name {
					t.Fatalf("unexpected read of %s", path)
				}
				return []byte(tc.rule), nil
			})
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("want %q, got %v", tc.want, err)
				}
				return
			}
			if err != nil || len(set.Files) != 1 || set.Target != "2" {
				t.Fatalf("load: %v, %v", set, err)
			}
			want := DefaultLocations()
			if tc.rule != "" {
				want.Receipt.Namespace = "other"
			}
			if set.Files[0].Locations != want {
				t.Fatal("incorrect location defaults or overrides")
			}
		})
	}
}
