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

// Package report holds the preflight result model and renders it as text
// and JSON.
package report

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

// Status is the outcome of one check. Unknown means the evidence was missing
// or unreadable; it is never reported as satisfied.
type Status string

// Check outcomes.
const (
	Satisfied Status = "satisfied"
	Failed    Status = "failed"
	Unknown   Status = "unknown"
)

// Result is one check.
type Result struct {
	ID           string   `json:"id"`
	Group        string   `json:"group"`
	Cluster      string   `json:"cluster,omitempty"`
	Status       Status   `json:"status"`
	Summary      string   `json:"summary"`
	Observations []string `json:"observations,omitempty"`
	Guide        string   `json:"guide_section,omitempty"`
	Remedy       string   `json:"remedy,omitempty"`
	Seconds      float64  `json:"seconds"`
}

// Skipped is a check that did not run, with the reason.
type Skipped struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// Applies says whether a conditional section of the guide applies.
type Applies struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Guide  string `json:"guide_section"`
	Answer string `json:"applies"` // yes, no or later
	Reason string `json:"reason"`
}

// ReviewItem is one setting the operator overrode in the old environment
// file, and what became of it in the new one.
type ReviewItem struct {
	Path  string `json:"path"`
	State string `json:"state"` // carried, not-carried or changed
	Old   string `json:"old"`
	New   string `json:"new,omitempty"`
	Pin   bool   `json:"version_pin,omitempty"`
}

// Report is the whole preflight result.
type Report struct {
	SchemaVersion int               `json:"schema_version"`
	IndexPath     string            `json:"rules_index_path,omitempty"`
	IndexDigest   string            `json:"rules_index_digest,omitempty"`
	RulesPath     string            `json:"rules_path,omitempty"`
	RulesDigest   string            `json:"rules_digest,omitempty"`
	RulesOverride bool              `json:"rules_override"`
	Sources       map[string]string `json:"installed_sources,omitempty"`
	Tool          string            `json:"tool"`
	RuleVersion   string            `json:"rule_version,omitempty"`
	Target        string            `json:"target"`
	GuidePage     string            `json:"guide,omitempty"`
	Phase         string            `json:"phase"`
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    time.Time         `json:"finished_at"`
	Installed     map[string]string `json:"installed,omitempty"`
	Results       []Result          `json:"results"`
	Skipped       []Skipped         `json:"skipped,omitempty"`
	Applies       []Applies         `json:"applicable_sections,omitempty"`
	Review        []ReviewItem      `json:"settings_review,omitempty"`
	NotChecked    []string          `json:"not_checked,omitempty"`
}

// Counts returns the number of results per status.
func (r *Report) Counts() (satisfied, failed, unknown int) {
	for _, res := range r.Results {
		switch res.Status {
		case Satisfied:
			satisfied++
		case Failed:
			failed++
		default:
			unknown++
		}
	}
	return
}

// ExitCode is 0 when every check is satisfied, 2 when any failed, and 4 when
// none failed but some are unknown.
func (r *Report) ExitCode() int {
	_, failed, unknown := r.Counts()
	switch {
	case failed > 0:
		return 2
	case unknown > 0 || len(r.Results) == 0:
		return 4
	}
	return 0
}

// JSON renders the report.
func JSON(r *Report) ([]byte, error) {
	out, err := json.MarshalIndent(r, "", "  ")
	return append(out, '\n'), err
}

// Text renders the report for a terminal.
func Text(r *Report) string {
	var b strings.Builder
	w := func(format string, a ...any) { fmt.Fprintf(&b, format, a...) }
	w("Preflight for NVCF %s", r.Target)
	if r.RuleVersion != "" {
		w(", rules %s", r.RuleVersion)
	}
	w(", phase %s\n", r.Phase)
	if r.IndexPath != "" {
		w("Rules index: %s (%s)\n", r.IndexPath, r.IndexDigest)
	}
	if r.RulesPath != "" {
		w("Rules: %s (override: %t, %s)\n", r.RulesPath, r.RulesOverride, r.RulesDigest)
	}
	w("Run: %s to %s\n", r.StartedAt.Format(time.RFC3339), r.FinishedAt.Format(time.RFC3339))
	if r.GuidePage != "" {
		w("Guide: %s\n", r.GuidePage)
	}
	if len(r.Installed) > 0 {
		w("Installed:")
		for _, k := range slices.Sorted(maps.Keys(r.Installed)) {
			if v, ok := r.Installed[k]; ok {
				w(" %s %s", k, v)
				if src := r.Sources[k]; src != "" {
					w(" (%s)", src)
				}
			}
		}
		w("\n")
	}

	group := ""
	tw := tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
	row := func(format string, a ...any) { _, _ = fmt.Fprintf(tw, format, a...) }
	for _, res := range r.Results {
		if res.Group != group {
			_ = tw.Flush()
			group = res.Group
			w("\n%s\n", strings.ToUpper(group))
			tw = tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
		}
		id := res.ID
		if res.Cluster != "" {
			id += " [" + res.Cluster + "]"
		}
		row("  %s\t%s\t%s\n", strings.ToUpper(string(res.Status)), id, res.Summary)
		for _, o := range res.Observations {
			if o == res.Summary {
				continue
			}
			row("  \t\t  %s\n", o)
		}
		if res.Status != Satisfied {
			if res.Remedy != "" {
				row("  \t\t  what to do: %s\n", res.Remedy)
			}
			if res.Guide != "" {
				row("  \t\t  guide: #%s\n", res.Guide)
			}
		}
	}
	_ = tw.Flush()

	if len(r.Skipped) > 0 {
		w("\nNOT RUN\n")
		for _, s := range r.Skipped {
			w("  %s: %s\n", s.ID, s.Reason)
		}
	}
	if len(r.Applies) > 0 {
		w("\nCONDITIONAL SECTIONS OF THE GUIDE\n")
		tw = tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
		for _, a := range r.Applies {
			row("  %s\t%s\t%s (#%s)\n", strings.ToUpper(a.Answer), a.Title, a.Reason, a.Guide)
		}
		_ = tw.Flush()
	}
	if len(r.Review) > 0 {
		w("\nSETTINGS FROM THE OLD ENVIRONMENT FILE\n")
		tw = tabwriter.NewWriter(&b, 0, 2, 2, ' ', 0)
		carried := 0
		for _, it := range r.Review {
			note := ""
			if it.Pin {
				note = "  (version pin: carry only on purpose)"
			}
			switch {
			case it.State == "changed":
				row("  CHANGED\t%s\t%s -> %s%s\n", it.Path, it.Old, it.New, note)
			case it.State == "not-carried":
				row("  NOT CARRIED\t%s\twas %s, new default %s%s\n", it.Path, it.Old, it.New, note)
			case it.Pin:
				row("  CARRIED PIN\t%s\t%s%s\n", it.Path, it.Old, note)
			default:
				carried++
			}
		}
		_ = tw.Flush()
		w("  %d of %d overrides are carried unchanged (listed in the JSON report)\n", carried, len(r.Review))
	}
	if len(r.NotChecked) > 0 {
		w("\nNOT CHECKED BY THE PREFLIGHT (do these by hand)\n")
		for _, n := range r.NotChecked {
			w("  - %s\n", n)
		}
	}
	s, f, u := r.Counts()
	w("\nResult: %d satisfied, %d failed, %d unknown", s, f, u)
	switch r.ExitCode() {
	case 0:
		w(". Every check is satisfied.\n")
	case 2:
		w(". Do not start the upgrade.\n")
	default:
		w(". Unknown is not satisfied: provide the missing evidence and run again.\n")
	}
	return b.String()
}
