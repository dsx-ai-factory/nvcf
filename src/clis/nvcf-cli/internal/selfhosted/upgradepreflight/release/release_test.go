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

package release

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoad(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nvcf[1]")
	write(t, filepath.Join(dir, "inventories/ignore.txt"), "not JSON")
	write(t, filepath.Join(dir, "manifest.json"), `{"version":"1.1.1","stacks":{"control-plane":{"version":"1.1.9"},"compute-plane":{"version":"1.1.1"},"observability":{"version":"1.1.0"}}}`)
	write(t, filepath.Join(dir, "inventories/a.json"), `{"artifacts":[
	  {"type":"container-image","repository":"nvcr.io/nvidia/nvcf/api","version":"1.2.0"},
	  {"type":"helm-chart","repository":"https://charts/api","version":"9.0.0"}]}`)
	write(t, filepath.Join(dir, "inventories/b.json"), `{"artifacts":[
	  {"type":"container-image","repository":"mirror.example/team/api","version":"1.2.0"},
	  {"type":"container-image","repository":"mirror.example/team/api","version":"1.3.0"}]}`)
	p, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p.Version != "1.1.1" || p.Stacks["control-plane"] != "1.1.9" || len(p.Artifacts) != 4 {
		t.Errorf("%+v", p)
	}
	// Keep versions separate when two repositories use the same name.
	if got := p.ImageVersions(); !reflect.DeepEqual(got, map[string][]string{"nvcr.io/nvidia/nvcf/api": {"1.2.0"}, "mirror.example/team/api": {"1.2.0", "1.3.0"}}) {
		t.Errorf("ImageVersions: %v", got)
	}
	// A chart is found by its name or by the last element of its repository.
	if !p.ShipsChart("api", "9.0.0") || p.ShipsChart("api", "1.2.0") || p.ShipsChart("other", "9.0.0") {
		t.Error("ShipsChart")
	}
	if got := p.StackDir("control-plane"); got != filepath.Join(dir, "deploy/stacks/self-managed") {
		t.Errorf("StackDir: %s", got)
	}
}

func TestLoadRejectsABadPackage(t *testing.T) {
	cases := map[string]struct{ manifest, inventory, want string }{
		"no manifest":      {"", "", "release package"},
		"broken manifest":  {"{", "", "manifest.json"},
		"empty manifest":   {`{"version":"1.1.1"}`, "", "no version or stacks"},
		"broken inventory": {`{"version":"1.1.1","stacks":{"control-plane":{"version":"1.1.9"},"compute-plane":{"version":"1.1.1"},"observability":{"version":"1.1.0"}}}`, "[", "a.json"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if c.manifest != "" {
				write(t, filepath.Join(dir, "manifest.json"), c.manifest)
			}
			if c.inventory != "" {
				write(t, filepath.Join(dir, "inventories/a.json"), c.inventory)
			}
			if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("got %v, want an error containing %q", err, c.want)
			}
		})
	}
}

func TestSplitImage(t *testing.T) {
	cases := []struct {
		ref, name, tag string
		ok             bool
	}{
		{"nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.4", "nvcr.io/nvidia/nvcf/nvcf-service-oss", "1.28.4", true},
		{"registry.local:5000/team/api:2.6.3-nv-1.3.9", "registry.local:5000/team/api", "2.6.3-nv-1.3.9", true},
		{"nvcr.io/nvidia/nvcf/api:1.2.0@sha256:abc", "", "", false},
		{"nvcr.io/nvidia/nvcf/api@sha256:abc", "", "", false},
		{"registry.local:5000/team/api", "registry.local:5000/team/api", "latest", true},
		{"busybox", "registry-1.docker.io/library/busybox", "latest", true},
		{"busybox:1.36", "registry-1.docker.io/library/busybox", "1.36", true},
	}
	for _, c := range cases {
		name, tag, ok := SplitImage(c.ref)
		if name != c.name || tag != c.tag || ok != c.ok {
			t.Errorf("SplitImage(%s) = %q %q %v, want %q %q %v", c.ref, name, tag, ok, c.name, c.tag, c.ok)
		}
	}
}
