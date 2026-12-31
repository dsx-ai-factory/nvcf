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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
)

const repo = "../.."

func TestRequiredStopFrom101(t *testing.T) {
	cat, err := advisor.Load(os.DirFS(repo))
	if err != nil {
		t.Fatal(err)
	}
	req := advisor.Request{From: "1.0.1", To: "1.1.1"}
	assertStop := func(status string) {
		t.Helper()
		r := advisor.Plan(cat, req)
		if r.Status != status || len(r.RequiredStops) != 1 || r.RequiredStops[0].Version != "1.0.4" {
			t.Fatalf("wrong result or required stops: %+v", r)
		}
		if status == advisor.NoPath {
			if len(r.Path) != 0 || len(r.Legs) != 0 {
				t.Fatalf("unexpected bypass: %+v", r)
			}
			return
		}
		want := []advisor.Release{cat.Releases[req.From], cat.Releases["1.0.4"], cat.Releases[req.To]}
		if !slices.Equal(r.Path, want) || len(r.Legs) != 2 || r.Legs[0].To != "1.0.4" || r.Legs[1].From != "1.0.4" {
			t.Fatalf("unexpected route: %+v", r)
		}
		if !strings.Contains(advisor.Markdown(r), "Required upgrade stop: 1.0.4") {
			t.Fatal("missing stop in the planner's Markdown")
		}
	}
	assertStop(advisor.Planned)

	// Load puts the preferred edge first. Give the alternative route that
	// position and confirm that only the stop prevents its selection.
	legs := cat.Transitions
	i := slices.IndexFunc(legs, func(t advisor.Transition) bool { return t.From == req.From && t.To == "1.0.4" })
	j := slices.IndexFunc(legs, func(t advisor.Transition) bool { return t.From == req.From && t.To == "1.1.0" })
	if i < 0 || j < 0 {
		t.Fatal("missing direct procedures from 1.0.1")
	}
	if i < j {
		legs[i].Priority, legs[j].Priority = legs[j].Priority, legs[i].Priority
		legs[i], legs[j] = legs[j], legs[i]
	}
	withoutStop := *cat
	withoutStop.Stops = nil
	if alt := advisor.Plan(&withoutStop, req); len(alt.Path) != 3 || alt.Path[1].Version != "1.1.0" {
		t.Fatalf("expected competing route through 1.1.0: %+v", alt)
	}
	if _, err := (chapterData{catalog: &withoutStop}).Via(req.From, "1.0.4", req.To); err == nil {
		t.Fatal("the chapter must not advertise a stop the planner did not require")
	}
	assertStop(advisor.Planned)
	cat.Transitions = slices.DeleteFunc(cat.Transitions, func(leg advisor.Transition) bool {
		return leg.From == req.From && leg.To == "1.0.4"
	})
	assertStop(advisor.NoPath)
	if _, err := (chapterData{catalog: cat}).Via(req.From, "1.0.4", req.To); err == nil {
		t.Fatal("the chapter must not display a route with a missing procedure")
	}
}

func TestPublishedPaths(t *testing.T) {
	files := os.DirFS(repo)
	cat, err := advisor.Load(files)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range []struct{ from, to, status, order string }{
		{"1.0.1", "1.0.4", advisor.Planned, "compute-plane control-plane"},
		{"1.0.1", "1.1.0", advisor.Planned, "control-plane observability compute-plane"},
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
		guide := pair.from + "-to-" + pair.to
		if pair.to == "1.0.4" {
			guide = "1.0.2-to-1.0.4"
		}
		if leg.Qualification != "validated" || leg.Support != "documented" || !strings.Contains(leg.Procedure, guide) {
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
	remaining := string(md)
	for _, heading := range []string{
		"## Choose your path to NVCF 1.1.1", "## Required stop at 1.0.4", "## Plan the upgrade to 1.1.1",
		"### From 1.0.4", "### From 1.1.0", "## Test coverage and limitations",
		"## Release versions", "## Upgrades from the previous release", "## Upgrade catalog reference",
	} {
		var found bool
		_, remaining, found = strings.Cut(remaining, "\n"+heading+"\n")
		if !found {
			t.Fatalf("missing or out-of-order heading %q", heading)
		}
	}
	for _, want := range []string{"Catalog version " + catalogLabel(cat.Version), cat.Digest, "All checks remain pending", "1.0.3 documentation edition",
		"before the control plane", "control plane before the compute plane", "OpenBao bridge",
		"single-cluster and multi-cluster AWS", "1.0.1 -> 1.0.4 -> 1.1.1", "Stop at 1.0.4.",
		"| 1.0.4 | From 1.0.1 through 1.0.3", "| 1.1.0 | No guide covers an upgrade from 1.0.4 to 1.1.0.",
		"| 1.1.1 | From 1.1.0, follow the [direct upgrade procedure]"} {
		if !bytes.Contains(md, []byte(want)) {
			t.Errorf("chapter lacks %q", want)
		}
	}
	for _, r := range cat.Releases {
		row := fmt.Sprintf("| %s | %s | %s | %s |", r.Version, r.Stacks.Control, r.Stacks.Compute, r.Stacks.Observability)
		if !bytes.Contains(md, []byte(row)) {
			t.Errorf("missing release row %q", row)
		}
	}
	for _, leg := range cat.Transitions {
		if !bytes.Contains(md, []byte("]("+advisor.EscapeMarkdownURL(leg.Procedure)+")")) || bytes.Contains(md, []byte(advisor.EscapeMarkdownURL(leg.Evidence))) {
			t.Errorf("expected the guide link only for %s", leg.ID)
		}
	}
	for _, raw := range []string{"Status:", "The planner", "no-path", "Qualification status", "not marked as qualified",
		"validated", "Support:", "<1.0.4", "&lt;1.0.4"} {
		if bytes.Contains(md, []byte(raw)) {
			t.Errorf("unexpected planner detail %q", raw)
		}
	}
	var records []json.RawMessage
	if err := json.Unmarshal(js, &records); err != nil {
		t.Fatal(err)
	}
	versions := cat.Versions()
	if !slices.Equal(versions, []string{"1.0.1", "1.0.4", "1.1.0", "1.1.1"}) || len(records) != len(versions)*len(versions) {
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

func TestGuidanceMatchesCatalog(t *testing.T) {
	for name, change := range map[string]func(*advisor.Catalog){
		"missing procedure":     func(c *advisor.Catalog) { c.Transitions = c.Transitions[1:] },
		"changed qualification": func(c *advisor.Catalog) { c.Transitions[0].Qualification = "not-assessed" },
		"changed stop":          func(c *advisor.Catalog) { c.Stops[0].From = ">=1.0.2 <1.0.4" },
		"uncovered rule": func(c *advisor.Catalog) {
			rule := c.Stops[0]
			rule.ID, rule.Version = "new-stop", "1.1.0"
			c.Stops = append(c.Stops, rule)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := advisor.Load(os.DirFS(repo))
			if err != nil {
				t.Fatal(err)
			}
			change(c)
			if _, _, err := generate(c); err == nil || !strings.Contains(err.Error(), "chapter.md.tmpl") {
				t.Fatalf("expected a template review error, got %v", err)
			}
		})
	}
}

func TestChapterUsesCatalogInputs(t *testing.T) {
	c, err := advisor.Load(os.DirFS(repo))
	if err != nil {
		t.Fatal(err)
	}
	c.Version = "test<rev>{x}|`"
	for i, leg := range c.Transitions {
		if leg.From == "1.0.4" && leg.To == "1.1.1" {
			c.Transitions[i].Procedure = "https://example.org/guide?value=&copy;#start"
		}
	}
	target := c.Releases["1.1.1"]
	target.Previous = "1.0.4"
	c.Releases[target.Version] = target
	md, _, err := generate(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Catalog version test&lt;rev&gt;&#123;x&#125;&#124;&#96;",
		"(https://example.org/guide?value=&amp;copy;#rollback-boundary)",
		"| 1.1.1 | From 1.0.4, follow the [direct upgrade procedure](https://example.org/guide?value=&amp;copy;#start)",
	} {
		if !bytes.Contains(md, []byte(want)) {
			t.Errorf("chapter lacks %q", want)
		}
	}
}

func TestPreviousGuidance(t *testing.T) {
	release := advisor.Release{Previous: "1.0.0", Version: "1.2.0"}
	plan := advisor.Result{Status: advisor.Planned, Legs: []advisor.Transition{
		{From: "1.0.0", To: "1.1.0", Procedure: "./first.md"},
		{From: "1.1.0", To: "1.2.0", Procedure: "./second.md"},
	}}
	if got := previousGuidance(release, plan, advisor.Transition{}); !strings.Contains(got, "[1.0.0 to 1.1.0](./first.md), then [1.1.0 to 1.2.0](./second.md)") {
		t.Errorf("missing ordered procedures: %s", got)
	}
	if got := previousGuidance(release, advisor.Result{}, advisor.Transition{}); !strings.Contains(got, "1.0.0 is outside this catalog") {
		t.Errorf("missing previous release: %s", got)
	}
}

func TestCheckDoesNotRewriteStaleFiles(t *testing.T) {
	root := t.TempDir()
	for _, pattern := range []string{advisor.CatalogPath, "deploy/releases/*/manifest.json", "docs/upgrade-paths/editions/*.json", notes + "/*-upgrade.md", "docs/overview/compatibility-matrix.md"} {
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
	for _, name := range []string{
		plans, chapter, embeddedDir + "/" + advisor.CatalogPath,
		embeddedDir + "/deploy/releases/1.1.1/manifest.json",
		embeddedDir + "/docs/upgrade-paths/editions/1.0.1.json",
	} {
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
	if err := run(root, false); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{
		embeddedDir + "/deploy/releases/9.9.9/manifest.json",
		embeddedDir + "/docs/upgrade-paths/editions/9.9.9.json",
	} {
		file := filepath.Join(root, extra)
		if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("{}"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := run(root, true); err == nil || !strings.Contains(err.Error(), extra) {
			t.Fatalf("unexpected stale manifest result: %v", err)
		}
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcedureAnchors(t *testing.T) {
	body := "## 1. Check versions\n```bash\n# Fake heading\n```\n" +
		"~~~md\n## Tilde example\n```\n## Mixed fences\n~~~~\n" +
		"````md\n```\n## Short fence\n````text\n## Trailing text\n````\n## Next step\n"
	files := fstest.MapFS{notes + "/guide.md": &fstest.MapFile{Data: []byte(body)}}
	for _, tc := range []struct {
		link  string
		valid bool
	}{
		{"./guide.md", true}, {"./guide.md#1-check-versions", true}, {"./guide.md#fake-heading", false},
		{"./guide.md#tilde-example", false}, {"./guide.md#mixed-fences", false},
		{"./guide.md#short-fence", false}, {"./guide.md#trailing-text", false}, {"./guide.md#next-step", true},
		{"./guide.md#removed", false}, {"./missing.md", false}, {"../missing.md", false},
	} {
		err := checkLinks(files, []byte("[Procedure]("+tc.link+")"))
		if (err == nil) != tc.valid {
			t.Errorf("%s: %v", tc.link, err)
		}
	}
}
