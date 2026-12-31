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
	"slices"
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
	return fmt.Sprintf("Upgrade plan\n\n%s %s (%s)\n\n%s", catalogTitle(r), plainText(r.CatalogVersion), r.Digest, renderBody(r, false))
}

func plainText(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// MarkdownBody renders the planner result without the title and catalog reference.
func MarkdownBody(r Result) string {
	return renderBody(r, true)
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
	for i, release := range r.Path {
		label := "Intermediate release"
		switch {
		case i == 0:
			label = "Current"
		case i == len(r.Path)-1:
			label = "Target"
		case slices.ContainsFunc(r.RequiredStops, func(s StopRule) bool { return s.Version == release.Version }):
			label = "Required upgrade stop"
		}
		if i == 0 {
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "- %s: %s (%s)\n", label, release.Version, release.Stacks)
	}
	for _, s := range r.RequiredStops {
		fmt.Fprintf(&b, "\nRequired upgrade stop at %s. %s\n", s.Version, prose(s.Reason))
		writeChecks(&b, s.Checks, prose)
	}
	for _, leg := range r.Legs {
		writeLeg(&b, leg, prose, code, link)
	}
	return b.String()
}

func writeChecks(b *strings.Builder, checks []Check, prose func(string) string) {
	b.WriteString("\nCompletion checks (pending):\n\n")
	for _, check := range checks {
		fmt.Fprintf(b, "- %s\n", prose(check.Text))
	}
}

func writeLeg(b *strings.Builder, t Transition, prose, code func(string) string, link func(string, string) string) {
	title := fmt.Sprintf("Upgrade %s to %s", t.From, t.To)
	fmt.Fprintf(b, "\n%s. %s\n", link(title, t.Procedure), prose(t.Reason))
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
