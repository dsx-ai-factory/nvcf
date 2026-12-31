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
	"fmt"
	"strings"
)

// EscapeMarkdown keeps catalog prose literal in paragraphs, tables and MDX.
func EscapeMarkdown(text string) string {
	return markdownEscapes.Replace(strings.Join(strings.Fields(text), " "))
}

// EscapeMarkdownURL keeps character references in a validated URL literal.
func EscapeMarkdownURL(link string) string {
	return strings.ReplaceAll(link, "&", "&amp;")
}

var markdownEscapes = strings.NewReplacer(
	"&", "&amp;", "<", "&lt;", ">", "&gt;", "|", "&#124;", "{", "&#123;", "}", "&#125;",
	"[", "&#91;", "]", "&#93;", "`", "&#96;", "\\", "&#92;", "*", "&#42;", "_", "&#95;",
	"~", "&#126;", "$", "&#36;",
)

func (m Matrix) String() string {
	return fmt.Sprintf("Control Plane %s, Compute Plane %s, Observability %s", m.Control, m.Compute, m.Observability)
}

func Markdown(r Result) string {
	return fmt.Sprintf("# Upgrade plan\n\n%s %s (`%s`)\n\n%s", catalogTitle(r), EscapeMarkdown(r.CatalogVersion), r.Digest, MarkdownBody(r))
}

func catalogTitle(r Result) string {
	if r.CatalogOverride {
		return "Catalog override"
	}
	return "Catalog"
}

// Text renders the same plan without Markdown markup or entity escapes.
func Text(r Result) string {
	return fmt.Sprintf("Upgrade plan\n============\n\n%s %s (%s)\n\n%s", catalogTitle(r), plainText(r.CatalogVersion), r.Digest, renderBody(r, false))
}

func plainText(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// MarkdownBody renders the planner result without the title and catalog reference.
func MarkdownBody(r Result) string {
	return renderBody(r, true)
}

// Standalone plans have no release notes directory. Only resolve guides with
// a known Fern slug, leaving external URLs and custom catalog paths intact.
var procedureSlugs = map[string]string{
	"./1.0.2-to-1.0.4-upgrade.md": "1-0-2-to-1-0-4-upgrade",
	"./1.0.1-to-1.1.0-upgrade.md": "1-0-1-to-1-1-0-upgrade",
	"./1.0.4-to-1.1.1-upgrade.md": "1-0-4-to-1-1-1-upgrade",
	"./1.1.0-to-1.1.1-upgrade.md": "1-1-0-to-1-1-1-upgrade",
}

func procedureURL(link string) string {
	file, _, _ := strings.Cut(link, "#")
	if slug, ok := procedureSlugs[file]; ok {
		return "https://docs.nvidia.com/nvcf/release-notes/" + slug + link[len(file):]
	}
	return link
}

func renderBody(r Result, markdown bool) string {
	var b strings.Builder
	prose := plainText
	code := func(s string) string { return s }
	link := func(label, url string) string { return label + " (" + url + ")" }
	if markdown {
		prose = EscapeMarkdown
		code = func(s string) string { return "`" + s + "`" }
		link = func(label, url string) string { return "[" + label + "](" + EscapeMarkdownURL(url) + ")" }
	}
	fmt.Fprintf(&b, "Status: %s. %s\n", code(r.Status), prose(r.Message))
	stops := make(map[string][]StopRule)
	var versions []string
	for _, rule := range r.RequiredStops {
		if len(stops[rule.Version]) == 0 {
			versions = append(versions, rule.Version)
		}
		stops[rule.Version] = append(stops[rule.Version], rule)
	}
	if r.Status == Planned {
		fmt.Fprintf(&b, "\nTransitions: %d | Required upgrade stops: %d\n", len(r.Legs), len(stops))
		path := formatPath(r.Path, stops)
		if markdown {
			fmt.Fprintf(&b, "\n## Upgrade path\n\n```text\n%s\n```\n", path)
		} else {
			fmt.Fprintf(&b, "\nUpgrade path\n\n%s\n", path)
		}
	}
	for i, release := range r.Path {
		label := "Intermediate release"
		switch {
		case i == 0:
			label = "Current"
		case i == len(r.Path)-1:
			label = "Target"
		case len(stops[release.Version]) > 0:
			label = "Required stop"
		}
		if i == 0 {
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "- %s: %s (%s)\n", label, release.Version, release.Stacks)
	}
	// A blocked request still has requirements, but no transition to attach them to.
	if r.Status == NoPath {
		for _, version := range versions {
			writeStop(&b, stops[version], 0, markdown, prose)
		}
	}
	for i, leg := range r.Legs {
		title := fmt.Sprintf("Transition %d of %d: Upgrade %s to %s", i+1, len(r.Legs), leg.From, leg.To)
		procedure := procedureURL(leg.Procedure)
		if markdown {
			fmt.Fprintf(&b, "\n## %s\n", link(title, procedure))
		} else {
			line := strings.Repeat("-", 56)
			fmt.Fprintf(&b, "\n%s\n%s\n%s\nProcedure: %s\n", line, title, line, procedure)
		}
		writeLeg(&b, leg, prose, code, link)
		if rules := stops[leg.To]; len(rules) > 0 {
			writeStop(&b, rules, i+2, markdown, prose)
		}
	}
	return b.String()
}

func formatPath(path []Release, stops map[string][]StopRule) string {
	var b strings.Builder
	width := 0
	for i, release := range path {
		node := release.Version
		if len(stops[node]) > 0 {
			node = "[STOP] " + node
		}
		if i > 0 {
			const arrow = " -> "
			if width+len(arrow)+len(node) > 80 {
				b.WriteByte('\n')
				width = 0
			}
			b.WriteString(arrow)
			width += len(arrow)
		}
		b.WriteString(node)
		width += len(node)
	}
	return b.String()
}

func writeStop(b *strings.Builder, rules []StopRule, next int, markdown bool, prose func(string) string) {
	title := "Required upgrade stop: " + rules[0].Version
	switch {
	case markdown:
		fmt.Fprintf(b, "\n## %s\n", title)
	case next == 0:
		fmt.Fprintf(b, "\n%s\n", title)
	default:
		line := strings.Repeat("=", 56)
		fmt.Fprintf(b, "\n%s\n[STOP] %s\n%s\n", line, title, line)
	}
	if next > 0 {
		fmt.Fprintf(b, "\nComplete these checks before Transition %d.\n", next)
	}
	for _, rule := range rules {
		fmt.Fprintf(b, "\n%s\n", prose(rule.Reason))
		writeChecks(b, rule.Checks, prose)
	}
}

func writeChecks(b *strings.Builder, checks []Check, prose func(string) string) {
	b.WriteString("\nCompletion checks (pending):\n\n")
	for _, check := range checks {
		fmt.Fprintf(b, "- [PENDING] %s\n", prose(check.Text))
	}
}

func writeLeg(b *strings.Builder, t Transition, prose, code func(string) string, link func(string, string) string) {
	fmt.Fprintf(b, "\n%s\n", prose(t.Reason))
	fmt.Fprintf(b, "\nSupport: %s. Qualification: %s. %s.\n", prose(t.Support), prose(t.Qualification), link("Evidence", t.Evidence))
	if t.Qualification != "qualified" {
		b.WriteString("This transition is not marked as qualified.\n")
	}
	b.WriteString("\nPrerequisites:\n\n")
	for _, p := range t.Prerequisites {
		fmt.Fprintf(b, "- %s\n", prose(p))
	}
	b.WriteString("\nConfiguration:\n\n")
	for _, p := range t.Configuration {
		fmt.Fprintf(b, "- %s\n", prose(p))
	}
	b.WriteString("\nStack update order:\n\n")
	for i, step := range t.Steps {
		fmt.Fprintf(b, "%d. Update %s to %s. Check (pending): %s\n", i+1, code(step.Stack), step.Version, prose(step.Check.Text))
		fmt.Fprintf(b, "   Resulting versions: %s.\n", step.Matrix)
	}
	writeChecks(b, t.Checks, prose)
}
