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

// Command upgrade-paths generates or checks the published Upgrade Paths reference.
package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"text/template"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
)

const (
	notes       = "docs/overview/release-notes"
	chapter     = notes + "/upgrade-paths.md"
	plans       = notes + "/upgrade-plans.json"
	embeddedDir = "src/libraries/go/lib/pkg/upgradeadvisor/embedded"
)

func main() {
	root := flag.String("repo", "../..", "NVCF repository root")
	check := flag.Bool("check", false, "compare the generated files without writing")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*root, *check); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Record exactly the inputs that the validated loader read, without
// maintaining a second manifest list or re-encoding the digest inputs.
type catalogInputs struct {
	fs.FS
	data map[string][]byte
}

func (in catalogInputs) ReadFile(name string) ([]byte, error) {
	b, err := fs.ReadFile(in.FS, name)
	if err == nil {
		in.data[name] = b
	}
	return b, err
}

func run(root string, check bool) error {
	files := os.DirFS(root)
	inputs := catalogInputs{files, make(map[string][]byte)}
	c, err := advisor.Load(inputs)
	if err != nil {
		return err
	}
	md, js, err := generate(c)
	if err != nil {
		return err
	}
	if err := checkLinks(files, md); err != nil {
		return err
	}
	for _, pattern := range []string{"deploy/releases/*/manifest.json", "docs/upgrade-paths/editions/*.json"} {
		manifests, err := fs.Glob(files, embeddedDir+"/"+pattern)
		if err != nil {
			return err
		}
		for _, name := range manifests {
			if _, ok := inputs.data[strings.TrimPrefix(name, embeddedDir+"/")]; !ok {
				return fmt.Errorf("remove unreferenced embedded manifest %s", name)
			}
		}
	}
	outputs := map[string][]byte{chapter: md, plans: js}
	for name, data := range inputs.data {
		outputs[embeddedDir+"/"+name] = data
	}
	for name, data := range outputs {
		if check {
			current, err := fs.ReadFile(files, name)
			if err != nil {
				return err
			}
			if !bytes.Equal(current, data) {
				return fmt.Errorf("%s is stale. Run go run -C tools/upgrade-paths . --repo ../..", name)
			}
			continue
		}
		dst := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, 0644); err != nil {
			return err
		}
	}
	return nil
}

//go:embed chapter.md.tmpl
var chapterSource string

type chapterRelease struct {
	advisor.Release
	Guidance string
}

type chapterData struct {
	Version, Digest string
	Releases        []chapterRelease
	catalog         *advisor.Catalog
	direct          map[advisor.Request]advisor.Transition
	covered         map[string]bool
}

type procedure struct {
	Link, Guide    string
	Source, Target advisor.Matrix
}

// Bind the template's release-specific advice to the selected procedures.
// A different route or qualification needs a fresh review of the test claims.
func (d chapterData) Direct(from, to, qualification string) (procedure, error) {
	leg, ok := d.direct[advisor.Request{From: from, To: to}]
	if !ok || leg.Qualification != qualification {
		return procedure{}, fmt.Errorf("review the procedure and test coverage for %s to %s", from, to)
	}
	d.covered[leg.ID] = true
	link := advisor.EscapeMarkdownURL(leg.Procedure)
	guide, _, _ := strings.Cut(link, "#")
	return procedure{link, guide, d.catalog.Releases[from].Stacks, d.catalog.Releases[to].Stacks}, nil
}

// Verify the full request. Two valid direct procedures alone do not prove
// that the planner selects this stop for the requested destination.
func (d chapterData) Via(from, stop, to string) (string, error) {
	result := advisor.Plan(d.catalog, advisor.Request{From: from, To: to})
	if result.Status != advisor.Planned || len(result.Path) != 3 || result.Path[1].Version != stop ||
		len(result.RequiredStops) != 1 || result.RequiredStops[0].Version != stop {
		return "", fmt.Errorf("review the required stop at %s for %s to %s", stop, from, to)
	}
	return fmt.Sprintf("%s -> %s -> %s", result.Path[0].Version, result.Path[1].Version, result.Path[2].Version), nil
}

func (d chapterData) Stop(version, from, to string) (advisor.StopRule, error) {
	for _, rule := range d.catalog.Stops {
		if rule.Version == version && rule.From == from && rule.To == to {
			d.covered[rule.ID] = true
			return rule, nil
		}
	}
	return advisor.StopRule{}, fmt.Errorf("review the required stop at %s for %s to %s", version, from, to)
}

// Code spans display character references literally. Use plain text for escaped labels.
func catalogLabel(version string) string {
	if escaped := advisor.EscapeMarkdown(version); escaped != version {
		return escaped
	}
	return "`" + version + "`"
}

func generate(c *advisor.Catalog) ([]byte, []byte, error) {
	versions := c.Versions()
	results := make([]advisor.Result, 0, len(versions)*len(versions))
	previous := map[string]advisor.Result{}
	latest := versions[len(versions)-1]
	direct := map[advisor.Request]advisor.Transition{}
	for _, from := range versions {
		for _, to := range versions {
			result := advisor.Plan(c, advisor.Request{From: from, To: to})
			results = append(results, result)
			if len(result.Legs) == 1 {
				direct[result.Request] = result.Legs[0]
			}
			if from == c.Releases[to].Previous {
				previous[to] = result
			}
		}
	}
	js, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return nil, nil, err
	}
	data := chapterData{
		Version: catalogLabel(c.Version), Digest: c.Digest,
		catalog: c, direct: direct, covered: make(map[string]bool),
	}
	for _, v := range versions {
		r := c.Releases[v]
		alternative := direct[advisor.Request{From: r.Previous, To: latest}]
		data.Releases = append(data.Releases, chapterRelease{r, previousGuidance(r, previous[v], alternative)})
	}
	t, err := template.New("chapter.md.tmpl").Parse(chapterSource)
	if err != nil {
		return nil, nil, err
	}
	var md bytes.Buffer
	if err := t.Execute(&md, data); err != nil {
		return nil, nil, err
	}
	if len(data.covered) != len(c.Transitions)+len(c.Stops) {
		return nil, nil, fmt.Errorf("update chapter.md.tmpl to cover all procedures and required stops in catalog %s", c.Version)
	}
	return md.Bytes(), append(js, '\n'), nil
}

func previousGuidance(r advisor.Release, plan advisor.Result, alternative advisor.Transition) string {
	switch {
	case r.Previous == "":
		return "This release has no previous NVCF release."
	case plan.Status == advisor.NoPath:
		text := fmt.Sprintf("No guide covers an upgrade from %s to %s.", r.Previous, r.Version)
		if alternative.Procedure != "" {
			text += fmt.Sprintf(" If you run %s, follow the [guide to %s](%s).", r.Previous, alternative.To, advisor.EscapeMarkdownURL(alternative.Procedure))
		}
		return text
	case plan.Status == advisor.Planned:
		if len(plan.Legs) == 1 {
			return fmt.Sprintf("From %s, follow the [direct upgrade procedure](%s).", r.Previous, advisor.EscapeMarkdownURL(plan.Legs[0].Procedure))
		}
		var steps []string
		for _, leg := range plan.Legs {
			steps = append(steps, fmt.Sprintf("[%s to %s](%s)", leg.From, leg.To, advisor.EscapeMarkdownURL(leg.Procedure)))
		}
		return "Follow these guides in order. " + strings.Join(steps, ", then ") + "."
	default:
		return fmt.Sprintf("The previous release %s is outside this catalog.", r.Previous)
	}
}

var (
	localLink          = regexp.MustCompile(`\]\((\.\.?/[^)]+)\)`)
	codeFence          = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})(.*)$")
	headingPunctuation = regexp.MustCompile(`[^a-z0-9_ -]`)
)

// Chapter links use relative paths and anchors derived from Markdown headings.
func checkLinks(files fs.FS, markdown []byte) error {
	for _, match := range localLink.FindAllSubmatch(markdown, -1) {
		file, anchor, _ := strings.Cut(string(match[1]), "#")
		body, err := fs.ReadFile(files, path.Join(notes, file))
		if err != nil {
			return fmt.Errorf("%s: %w", chapter, err)
		}
		if anchor != "" && !hasHeading(string(body), anchor) {
			return fmt.Errorf("%s: missing procedure anchor in %s", chapter, match[1])
		}
	}
	return nil
}

func hasHeading(body, anchor string) bool {
	var fence string
	for line := range strings.SplitSeq(body, "\n") {
		if match := codeFence.FindStringSubmatch(line); match != nil {
			marker, rest := match[1], match[2]
			if fence == "" {
				if marker[0] == '~' || !strings.Contains(rest, "`") {
					fence = marker
				}
			} else if strings.HasPrefix(marker, fence) && strings.TrimSpace(rest) == "" {
				fence = ""
			}
			continue
		}
		if fence != "" || !strings.HasPrefix(line, "#") {
			continue
		}
		text := strings.TrimLeft(line, "#")
		if !strings.HasPrefix(text, " ") {
			continue
		}
		slug := headingPunctuation.ReplaceAllString(strings.ToLower(text), "")
		if strings.Join(strings.Fields(slug), "-") == anchor {
			return true
		}
	}
	return false
}
