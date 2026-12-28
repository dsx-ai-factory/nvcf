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

package main

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
)

const repo = "../.."

func TestPublishedPaths(t *testing.T) {
	files := os.DirFS(repo)
	cat, err := advisor.Load(files)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range []struct{ from, to, status, order string }{
		{"1.0.4", "1.1.1", advisor.Planned, "control-plane observability compute-plane"},
		{"1.1.0", "1.1.1", advisor.Planned, "control-plane compute-plane"},
		{"1.0.4", "1.1.0", advisor.NoPath, ""},
		{"1.0.3", "1.1.1", advisor.InvalidInput, ""},
	} {
		r := advisor.Plan(cat, advisor.Request{From: pair.from, To: pair.to})
		if r.Status != pair.status || len(r.RequiredStops) > 0 {
			t.Fatalf("%+v: unexpected result: %+v", pair, r)
		}
		if r.Status != advisor.Planned {
			continue
		}
		if len(r.Legs) != 1 {
			t.Fatalf("expected direct path: %+v", r)
		}
		leg := r.Legs[0]
		var order []string
		for _, step := range leg.Steps {
			order = append(order, step.Stack)
		}
		if strings.Join(order, " ") != pair.order || leg.Steps[len(order)-1].Matrix != cat.Releases[pair.to].Stacks {
			t.Errorf("wrong update order or target for %+v", pair)
		}
		if leg.Qualification != "validated" || leg.Support != "documented" || !strings.Contains(leg.Procedure, pair.from+"-to-"+pair.to) {
			t.Fatalf("unexpected procedure or evidence: %+v", leg)
		}
	}
}

func TestGeneratedReference(t *testing.T) {
	cat, err := advisor.Load(os.DirFS(repo))
	if err != nil {
		t.Fatal(err)
	}
	md, js, err := generate(cat)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{cat.Version, cat.Digest, "## Release versions", "## Required upgrade stops",
		"### 1.0.4 to 1.1.0", "`no-path`", "### 1.1.0 to 1.1.1", "not marked as qualified", "&lt;1.0.4"} {
		if !bytes.Contains(md, []byte(want)) {
			t.Errorf("chapter lacks %q", want)
		}
	}
	if bytes.Contains(md, []byte("### 1.0.4 to 1.1.1")) || bytes.Contains(md, []byte("<1.0.4")) {
		t.Fatal("unexpected plan or unescaped range")
	}
	var records []json.RawMessage
	if err := json.Unmarshal(js, &records); err != nil {
		t.Fatal(err)
	}
	versions := cat.Versions()
	if len(records) != len(versions)*len(versions) {
		t.Fatalf("got %d plans", len(records))
	}
	for i, record := range records {
		req := advisor.Request{From: versions[i/len(versions)], To: versions[i%len(versions)]}
		expected, err := json.Marshal(advisor.Plan(cat, req))
		if err != nil {
			t.Fatal(err)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, record); err != nil || !bytes.Equal(compact.Bytes(), expected) {
			t.Errorf("plan mismatch for %+v", req)
		}
	}
	if err := run(repo, true); err != nil {
		t.Fatal(err)
	}
}

func TestCheckDoesNotRewriteStaleFiles(t *testing.T) {
	root := t.TempDir()
	for _, pattern := range []string{advisor.CatalogPath, "deploy/releases/*/manifest.json", notes + "/*-upgrade.md"} {
		paths, err := fs.Glob(os.DirFS(repo), pattern)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range paths {
			data, err := os.ReadFile(filepath.Join(repo, p))
			if err != nil {
				t.Fatal(err)
			}
			dest := filepath.Join(root, p)
			if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dest, data, 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, name := range []string{plans, chapter} {
		if err := run(root, false); err != nil {
			t.Fatal(err)
		}
		if err := run(root, true); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(root, name)
		if err := os.WriteFile(file, []byte("stale"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := run(root, true); err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("expected stale file error for %s, got %v", name, err)
		}
		if got, err := os.ReadFile(file); err != nil || string(got) != "stale" {
			t.Fatal("check mode changed the output")
		}
	}
}

func TestProcedureAnchors(t *testing.T) {
	files := fstest.MapFS{notes + "/guide.md": &fstest.MapFile{Data: []byte("## 1. Check versions\n```bash\n# Fake heading\n```\n")}}
	for _, tc := range []struct {
		link  string
		valid bool
	}{
		{"./guide.md", true}, {"./guide.md#1-check-versions", true}, {"./guide.md#fake-heading", false},
		{"./guide.md#removed", false}, {"./missing.md", false},
	} {
		err := checkLinks(files, []byte("[Procedure]("+tc.link+")"))
		if (err == nil) != tc.valid {
			t.Errorf("%s: %v", tc.link, err)
		}
	}
}
