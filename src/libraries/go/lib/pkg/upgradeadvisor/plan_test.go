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

package upgradeadvisor

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"go.yaml.in/yaml/v3"
)

const (
	a    = "1.0.0"
	b    = "1.1.0"
	c    = "1.2.0"
	d    = "1.10.0"
	peer = "2.0.0"
)

func edge(from, to string, priority int) Transition {
	return Transition{ID: from + "-to-" + to, From: from, To: to, Priority: priority,
		Reason: "Apply the migration.", Procedure: "./guide.md#upgrade", Support: "documented",
		Qualification: "not-assessed", Evidence: "https://example.org/results",
		Prerequisites: []string{"Take a backup."}, Configuration: []string{"Keep the credentials."},
		Steps:   []Step{{Stack: "control-plane", Check: Check{Text: "Verify health."}}},
		Allowed: []Matrix{{to, peer, peer}}, Checks: []Check{{Text: "Verify data."}}}
}

func stop(v string) StopRule {
	return StopRule{ID: "visit-" + v, Version: v, From: "=" + a, To: "=" + d, Reason: "Complete " + v, Checks: []Check{{Text: "Check " + v}}}
}

func fixture() source {
	s := source{Schema: 1, Version: "example-1", Transitions: []Transition{
		edge(a, b, 20), edge(b, d, 1), edge(a, c, 10), edge(c, d, 5), edge(b, c, 10),
	}}
	for _, v := range []string{a, b, c, d} {
		s.Manifests = append(s.Manifests, "deploy/releases/"+v+"/manifest.json")
	}
	return s
}

func filesFor(t *testing.T, s source) fstest.MapFS {
	t.Helper()
	data, err := yaml.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{CatalogPath: &fstest.MapFile{Data: data}}
	previous := ""
	for _, v := range []string{a, b, c, d} {
		raw := fmt.Sprintf(`{"schema_version":2,"version":%q,"previous_version":%q,"status":"qualified",
            "toolchain":{"extra":true},"stacks":{
              "control-plane":{"version":%q,"extra":42,"compatible_with":{"compute-plane":"2.0.0","observability":"2.0.0"}},
              "compute-plane":{"version":"2.0.0","compatible_with":{"control-plane":%q,"observability":"2.0.0"}},
              "observability":{"version":"2.0.0","compatible_with":{"control-plane":%q,"compute-plane":"2.0.0"}}
            }}`, v, previous, v, v, v)
		files["deploy/releases/"+v+"/manifest.json"] = &fstest.MapFile{Data: []byte(raw)}
		previous = v
	}
	return files
}

func loadFixture(t *testing.T, s source) *Catalog {
	t.Helper()
	cat, err := Load(filesFor(t, s))
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func assertPath(t *testing.T, cat *Catalog, r Request, status string, want ...string) Result {
	t.Helper()
	got := Plan(cat, r)
	if got.Status != status || got.Message == "" || got.Request != r || got.CatalogVersion != cat.Version || got.Digest != cat.Digest {
		t.Fatalf("%v: expected %s, got %+v", r, status, got)
	}
	var path []string
	for _, release := range got.Path {
		path = append(path, release.Version)
	}
	if !slices.Equal(path, want) || len(got.Legs) != max(0, len(want)-1) {
		t.Fatalf("expected %v, got %+v", want, got)
	}
	for i, leg := range got.Legs {
		if leg.From != path[i] || leg.To != path[i+1] || leg.Steps[0].Matrix != got.Path[i+1].Stacks {
			t.Fatalf("wrong step: %+v", leg)
		}
	}
	return got
}

func TestPlan(t *testing.T) {
	s := fixture()
	cat := loadFixture(t, s)
	if !slices.Equal(cat.Versions(), []string{a, b, c, d}) {
		t.Fatal(cat.Versions())
	}
	assertPath(t, cat, Request{a, a}, NoChange, a)
	assertPath(t, cat, Request{d, b}, InvalidInput)
	for _, r := range []Request{{a, "unknown"}, {"unknown", a}, {"unknown", "unknown"}} {
		got := assertPath(t, cat, r, InvalidInput)
		if !strings.Contains(got.Message, cat.Version) {
			t.Error(got.Message)
		}
	}
	assertPath(t, cat, Request{a, b}, Planned, a, b)
	// 10,5 wins over 20,1 despite ID order and the last priority.
	assertPath(t, cat, Request{a, d}, Planned, a, c, d)
	slices.Reverse(s.Transitions)
	s.Transitions[2].ID = "zzz"
	assertPath(t, loadFixture(t, s), Request{a, d}, Planned, a, c, d)
	s.Transitions = append(s.Transitions, edge(a, d, 99))
	assertPath(t, loadFixture(t, s), Request{a, d}, Planned, a, d)
	s.Transitions = nil
	assertPath(t, loadFixture(t, s), Request{a, b}, NoPath)
}

func TestStopsUseOriginalRequest(t *testing.T) {
	s := fixture()
	s.Transitions = append(s.Transitions, edge(a, d, 1))
	another := stop(b)
	another.ID = "second"
	another.Reason = "Second reason."
	another.Checks = []Check{{Text: "Second check."}}
	s.Stops = []StopRule{stop(c), stop(b), another, stop(a), stop(d)}
	cat := loadFixture(t, s)
	result := assertPath(t, cat, Request{a, d}, Planned, a, b, c, d)
	if len(result.RequiredStops) != 3 || result.RequiredStops[0].Version != b || result.RequiredStops[2].Version != c {
		t.Fatalf("wrong stops: %+v", result.RequiredStops)
	}
	for _, output := range []string{Text(result), Markdown(result)} {
		remaining := output
		for _, want := range []string{
			"Transitions: 3", "Required upgrade stops: 2", a + " -> [STOP] " + b + " -> [STOP] " + c + " -> " + d,
			"Transition 1 of 3", "Upgrade " + a + " to " + b, "Verify data.",
			"Required upgrade stop: " + b, "Complete " + b, "Check " + b, "Second reason.", "Second check.",
			"Transition 2 of 3", "Upgrade " + b + " to " + c, "Required upgrade stop: " + c, "Check " + c,
			"Transition 3 of 3", "Upgrade " + c + " to " + d,
		} {
			var found bool
			_, remaining, found = strings.Cut(remaining, want)
			if !found {
				t.Fatalf("missing or out of order: %q in %s", want, output)
			}
		}
		if strings.Count(output, "Required upgrade stop: "+b) != 1 {
			t.Fatalf("expected one heading for both rules at %s: %s", b, output)
		}
	}
	md := Markdown(result)
	for _, want := range []string{cat.Digest, cat.Version, "Second reason.", "Second check.", "Complete " + b, "./guide.md#upgrade", "Check (pending)", "not marked as qualified"} {
		if !strings.Contains(md, want) {
			t.Errorf("missing %q in %s", want, md)
		}
	}
	js, err := json.Marshal(result)
	if err != nil || strings.Count(string(js), `"status":"pending"`) != 9 {
		t.Fatalf("checks: %s, %v", js, err)
	}
	var decoded Result
	if err := json.Unmarshal(js, &decoded); err != nil || Markdown(decoded) != md {
		t.Fatalf("the JSON plan does not reproduce the Markdown: %v", err)
	}
	assertPath(t, cat, Request{a, c}, Planned, a, c)
	assertPath(t, cat, Request{b, d}, Planned, b, d)
	s.Transitions = []Transition{edge(a, d, 1)}
	blocked := assertPath(t, loadFixture(t, s), Request{a, d}, NoPath)
	if len(blocked.RequiredStops) != 3 || !strings.Contains(Markdown(blocked), "Second check.") {
		t.Fatal(blocked)
	}
	for _, output := range []string{Text(blocked), Markdown(blocked)} {
		if !strings.Contains(output, "Second check.") || strings.Contains(output, "Transition 1") ||
			strings.Contains(output, " -> ") || strings.Contains(output, "[STOP]") {
			t.Fatalf("expected unmet requirements without a route: %s", output)
		}
	}
}

func TestPlanOverview(t *testing.T) {
	cat := loadFixture(t, fixture())
	for _, req := range []Request{{a, a}, {d, a}, {a, "unknown"}, {a, b}, {a, d}} {
		plan := Plan(cat, req)
		for _, output := range []string{Text(plan), Markdown(plan)} {
			if strings.Contains(output, "[STOP]") || strings.Contains(output, "Required upgrade stop: ") {
				t.Fatalf("unexpected stop for %v: %s", req, output)
			}
			if plan.Status != Planned {
				if strings.Contains(output, " -> ") || strings.Contains(output, "Transition 1") {
					t.Fatalf("unexpected path for %v: %s", req, output)
				}
				continue
			}
			path := a + " -> " + b
			if req.To == d {
				path = a + " -> " + c + " -> " + d
			}
			if !strings.Contains(output, path) || !strings.Contains(output, "Required upgrade stops: 0") {
				t.Fatalf("missing path for %v: %s", req, output)
			}
		}
	}
}

func TestLongPathBreaksBeforeAnArrow(t *testing.T) {
	var path []Release
	var nodes []string
	stops := make(map[string][]StopRule)
	for i := 0; i < 15; i++ {
		v := fmt.Sprintf("1.%d.0", i)
		path = append(path, Release{Version: v})
		if i%2 == 1 {
			stops[v] = []StopRule{stop(v)}
			v = "[STOP] " + v
		}
		nodes = append(nodes, v)
	}
	got := formatPath(path, stops)
	if strings.ReplaceAll(got, "\n", "") != strings.Join(nodes, " -> ") {
		t.Fatalf("incomplete path: %s", got)
	}
	for i, line := range strings.Split(got, "\n") {
		if len(line) > 80 || (i > 0 && !strings.HasPrefix(line, " -> ")) {
			t.Fatalf("bad line break: %q", line)
		}
	}
}

func TestPriorityAfterSharedPrefix(t *testing.T) {
	s := fixture()
	// The shortest paths share the first transition. A smaller priority
	// on the second transition decides between the two procedures.
	s.Transitions = []Transition{
		edge(a, b, 5), edge(b, c, 10), edge(c, d, 30), edge(b, c, 1),
	}
	s.Transitions[3].ID = "alternate"
	result := assertPath(t, loadFixture(t, s), Request{a, d}, Planned, a, b, c, d)
	if result.Legs[1].ID != "alternate" {
		t.Fatal(result.Legs)
	}
}

func TestIdentity(t *testing.T) {
	s := fixture()
	files := filesFor(t, s)
	raw := slices.Clone(files[CatalogPath].Data)
	for _, p := range s.Manifests {
		raw = append(raw, p...)
		raw = append(raw, 0)
		raw = append(raw, files[p].Data...)
	}
	cat, err := Load(files)
	if err != nil || cat.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) {
		t.Fatalf("wrong identity: %v %v", cat, err)
	}
	for p := range files {
		copy := filesFor(t, s)
		copy[p].Data = append(copy[p].Data, '\n')
		changed, err := Load(copy)
		if err != nil || changed.Digest == cat.Digest {
			t.Errorf("%s: %v", p, err)
		}
	}
}

func TestMarkdownEscapesCatalogText(t *testing.T) {
	s := fixture()
	s.Transitions[0].Reason = "Use <2 | {x} & [a](b) `ticks`\n# heading"
	s.Transitions[0].Procedure = "https://example.org/guide?x=1&y=2"
	s.Transitions[0].Evidence = "https://example.org/results?value=&copy;"
	out := Markdown(Plan(loadFixture(t, s), Request{a, b}))
	if !strings.Contains(out, "&lt;2 &#124; &#123;x&#125; &amp; &#91;a&#93;(b) &#96;ticks&#96; # heading") {
		t.Fatal(out)
	}
	if !strings.Contains(out, "](https://example.org/guide?x=1&amp;y=2)") ||
		!strings.Contains(out, "](https://example.org/results?value=&amp;copy;)") {
		t.Fatal(out)
	}
}

func TestTextAndOverride(t *testing.T) {
	s := fixture()
	s.Stops = []StopRule{stop(b)}
	s.Stops[0].Reason = "Stay below <2 & verify."
	r := Plan(loadFixture(t, s), Request{a, d})
	r.CatalogOverride = true
	for _, output := range []string{Text(r), Markdown(r)} {
		for _, want := range []string{"Catalog override", r.Digest, "Required upgrade stop", "Check " + b, "Verify health.", "Verify data.", "pending", "./guide.md#upgrade"} {
			if !strings.Contains(output, want) {
				t.Errorf("missing %q in %s", want, output)
			}
		}
	}
	if !strings.Contains(Text(r), "<2 & verify.") || !strings.Contains(Markdown(r), "&lt;2 &amp; verify.") {
		t.Fatal("wrong escaping")
	}
}
