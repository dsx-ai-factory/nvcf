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
	"os"
	"path/filepath"
	"strings"
	"testing"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
	"go.yaml.in/yaml/v3"
)

func stagedFiles(t *testing.T) (string, string) {
	t.Helper()
	site, assets := t.TempDir(), t.TempDir()
	for _, name := range []string{
		"fern/docs.yml", "fern/navigation.yml",
		"docs/overview/cli.md", notes + "upgrade-paths.md", notes + "upgrade-plans.json",
	} {
		dst := filepath.Join(site, name)
		if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
			t.Fatal(err)
		}
		data := read(t, "../../..", name)
		if err := os.WriteFile(dst, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	page := `import { UpgradePlanner } from "./UpgradePlanner"

<UpgradePlanner />`
	if err := os.WriteFile(filepath.Join(site, notes+"upgrade-planner.mdx"), []byte(page), 0644); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"planner.wasm", "wasm_exec.js", "LICENSE"} {
		if err := os.WriteFile(filepath.Join(assets, name), []byte("test "+name), 0644); err != nil {
			t.Fatal(err)
		}
	}
	return site, assets
}

func read(t *testing.T, dir, file string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestStandaloneProcedureLinksMatchFern(t *testing.T) {
	const repo = "../../.."
	slugs, err := guideSlugs([]byte(read(t, repo, "fern/navigation.yml")))
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := advisor.Load(os.DirFS(repo))
	if err != nil {
		t.Fatal(err)
	}
	for _, leg := range catalog.Transitions {
		want := leg.Procedure
		if strings.HasPrefix(want, "./") {
			file, _, _ := strings.Cut(want, "#")
			if slugs[file] == "" {
				t.Fatalf("missing Fern page for %s", file)
			}
			want = "https://docs.nvidia.com/nvcf/release-notes/" + slugs[file] + strings.TrimPrefix(want, file)
		}
		plan := advisor.Result{Status: advisor.Planned, Legs: []advisor.Transition{leg}}
		if !strings.Contains(advisor.Text(plan), "Procedure: "+want+"\n") ||
			!strings.Contains(advisor.Markdown(plan), "]("+advisor.EscapeMarkdownURL(want)+")") {
			t.Errorf("expected procedure %s in text and Markdown for %s", want, leg.ID)
		}
		if plan.Legs[0].Procedure != leg.Procedure {
			t.Errorf("rendering changed the JSON procedure for %s", leg.ID)
		}
	}
}

func TestStagePlanner(t *testing.T) {
	site, assets := stagedFiles(t)
	if err := stage(site, assets); err == nil || !strings.Contains(err.Error(), "staged Fern site") {
		t.Fatalf("expected unstaged site rejection, got %v", err)
	}
	if err := os.WriteFile(filepath.Join(site, "docs-build-receipt.json"), []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := stage(site, assets); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"fern/docs.yml":               "mdx-components:\n    - ../docs/overview/release-notes/UpgradePlanner.tsx\n",
		"fern/navigation.yml":         "slug: upgrade-planner",
		notes + "upgrade-paths.md":    "./upgrade-planner.mdx",
		"docs/overview/cli.md":        "./release-notes/upgrade-planner.mdx",
		notes + "upgrade-planner.mdx": "<UpgradePlanner />",
	} {
		content := read(t, site, name)
		if !strings.Contains(content, want) {
			t.Errorf("%s missing %q", name, want)
		}
		if strings.HasSuffix(name, ".yml") {
			var config map[string]any
			if err := yaml.Unmarshal([]byte(content), &config); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	source := read(t, site, notes+"UpgradePlanner.tsx")
	for _, marker := range []string{"GO_RUNTIME", "GUIDE_SLUGS", "WASM_GZIP", "PLANNER_CSS"} {
		if strings.Contains(source, marker) {
			t.Errorf("unresolved marker %s", marker)
		}
	}
	for _, want := range []string{
		"test wasm_exec.js", "test LICENSE", "1-0-4-to-1-1-1-upgrade", "<style>{", ".nvcf-upgrade-planner button",
		`aria-label="Upgrade path"`, "Required upgrade stop", "Intermediate release",
		"Transition {index + 1}", ".nvcf-upgrade-planner .release-path", ".nvcf-upgrade-planner .transition-number",
		"Upgrade overview", "Copy CLI command", "Plan details", "Stack versions by release",
		`aria-label="Stack update order"`, "<details open={index === 0}>", "Complete these checks before Transition",
		`<aside className="required-stop">`, ".nvcf-upgrade-planner .required-stop",
	} {
		if !strings.Contains(source, want) {
			t.Errorf("missing %q in generated component", want)
		}
	}
	if err := stage(site, assets); err == nil {
		t.Fatal("staging twice must not duplicate navigation")
	}
}

func TestRejectUnresolvedImport(t *testing.T) {
	site, assets := stagedFiles(t)
	if err := os.WriteFile(filepath.Join(site, "docs-build-receipt.json"), []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	page := `import { UpgradePlanner } from "@/components/UpgradePlanner"

<UpgradePlanner />`
	if err := os.WriteFile(filepath.Join(site, notes+"upgrade-planner.mdx"), []byte(page), 0644); err != nil {
		t.Fatal(err)
	}
	if err := stage(site, assets); err == nil || !strings.Contains(err.Error(), "UpgradePlanner component") {
		t.Fatalf("expected unresolved import rejection, got %v", err)
	}
}

func TestRejectMaintainedEdition(t *testing.T) {
	site, assets := stagedFiles(t)
	if err := os.WriteFile(filepath.Join(site, "docs-build-receipt.json"), []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	config := "versions:\n- slug: stable\n  path: navigation.yml\n"
	if err := os.WriteFile(filepath.Join(site, "fern/docs.yml"), []byte(config), 0644); err != nil {
		t.Fatal(err)
	}
	if err := stage(site, assets); err == nil || !strings.Contains(err.Error(), "Development edition") {
		t.Fatalf("expected release edition rejection, got %v", err)
	}
}

func TestRejectUnmappedProcedure(t *testing.T) {
	site, assets := stagedFiles(t)
	for name, value := range map[string]string{
		"docs-build-receipt.json":    "{}",
		notes + "upgrade-plans.json": `[{"legs":[{"procedure":"./missing.md#steps"}]}]`,
	} {
		if err := os.WriteFile(filepath.Join(site, name), []byte(value), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := stage(site, assets); err == nil || !strings.Contains(err.Error(), "missing.md") {
		t.Fatalf("expected missing page error, got %v", err)
	}
}
