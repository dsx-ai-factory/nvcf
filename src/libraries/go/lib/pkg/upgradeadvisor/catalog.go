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

// Package upgradeadvisor plans declared NVCF upgrades without contacting an installation.
package upgradeadvisor

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/Masterminds/semver/v3"
	"go.yaml.in/yaml/v3"
)

const CatalogPath = "docs/upgrade-paths.yaml"

type source struct {
	Schema         int             `yaml:"schema_version"`
	Version        string          `yaml:"version"`
	Manifests      []string        `yaml:"manifests"`
	LegacyEditions []legacyEdition `yaml:"legacy_editions,omitempty"`
	Stops          []StopRule      `yaml:"upgrade_stops"`
	Transitions    []Transition    `yaml:"transitions"`
}

// Legacy editions predate umbrella releases. Keep a pinned copy so planning
// works offline without reading the current development edition or Git history.
type legacyEdition struct {
	Version string `yaml:"version"`
	Commit  string `yaml:"commit"`
	SHA256  string `yaml:"sha256"`
}

type Catalog struct {
	Version     string             `json:"version"`
	Digest      string             `json:"digest"`
	Releases    map[string]Release `json:"releases"`
	Stops       []StopRule         `json:"upgrade_stops"`
	Transitions []Transition       `json:"transitions"`
}

type Matrix struct {
	Control       string `yaml:"control-plane" json:"control-plane"`
	Compute       string `yaml:"compute-plane" json:"compute-plane"`
	Observability string `yaml:"observability" json:"observability"`
}

type Release struct {
	Version  string `json:"version"`
	Previous string `json:"previous_version,omitempty"`
	Stacks   Matrix `json:"stacks"`
}

type manifest struct {
	Schema        int    `json:"schema_version"`
	Version       string `json:"version"`
	Previous      string `json:"previous_version"`
	Status        string `json:"status"`
	Qualification string `json:"qualification"`
	Stacks        map[string]struct {
		Version    string            `json:"version"`
		Inventory  string            `json:"inventory_asset"`
		Compatible map[string]string `json:"compatible_with"`
	} `json:"stacks"`
}

type StopRule struct {
	ID                 string  `yaml:"id" json:"id"`
	Version            string  `yaml:"version" json:"version"`
	From               string  `yaml:"from" json:"from"`
	To                 string  `yaml:"to" json:"to"`
	Reason             string  `yaml:"reason" json:"reason"`
	Checks             []Check `yaml:"checks" json:"checks"`
	fromRange, toRange *semver.Constraints
}

type Transition struct {
	ID            string   `yaml:"id" json:"id"`
	From          string   `yaml:"from" json:"from"`
	To            string   `yaml:"to" json:"to"`
	Priority      int      `yaml:"priority" json:"priority"`
	Reason        string   `yaml:"reason" json:"reason"`
	Procedure     string   `yaml:"procedure" json:"procedure"`
	Support       string   `yaml:"support" json:"support"`
	Qualification string   `yaml:"qualification" json:"qualification"`
	Evidence      string   `yaml:"evidence" json:"evidence"`
	Prerequisites []string `yaml:"prerequisites" json:"prerequisites"`
	Configuration []string `yaml:"configuration" json:"configuration"`
	Checks        []Check  `yaml:"checks" json:"checks"`
	Steps         []Step   `yaml:"steps" json:"updates"`
	Allowed       []Matrix `yaml:"allowed_states" json:"-"`
}

type Step struct {
	Stack   string `yaml:"stack" json:"stack"`
	Check   Check  `yaml:"check" json:"check"`
	Version string `yaml:"-" json:"version"`
	Matrix  Matrix `yaml:"-" json:"matrix"`
}

// Check is an instruction. The planner never evaluates it.
type Check struct {
	Text   string `json:"text"`
	Status string `json:"status"`
}

func (c *Check) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!str" || strings.TrimSpace(node.Value) == "" {
		return fmt.Errorf("line %d: expected a nonempty check instruction", node.Line)
	}
	c.Text, c.Status = node.Value, "pending"
	return nil
}

func (c Check) MarshalYAML() (any, error) {
	return c.Text, nil
}

// Load reads repository-relative files from disk or an embedded filesystem.
func Load(files fs.FS) (*Catalog, error) {
	raw, err := fs.ReadFile(files, CatalogPath)
	if err != nil {
		return nil, err
	}
	d := yaml.NewDecoder(bytes.NewReader(raw))
	d.KnownFields(true)
	var s source
	if err := d.Decode(&s); err != nil {
		return nil, fmt.Errorf("%s: %w", CatalogPath, err)
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("%s: expected one YAML document", CatalogPath)
	}
	if s.Schema != 1 || strings.TrimSpace(s.Version) == "" || len(s.Manifests) == 0 {
		return nil, fmt.Errorf("%s: expected schema 1, a version and at least one manifest", CatalogPath)
	}
	c := &Catalog{Version: s.Version, Releases: make(map[string]Release), Stops: s.Stops, Transitions: s.Transitions}
	h := sha256.New()
	h.Write(raw)
	add := func(p string, data []byte, r Release) error {
		if _, found := c.Releases[r.Version]; found {
			return fmt.Errorf("duplicate release %s", r.Version)
		}
		c.Releases[r.Version] = r
		h.Write([]byte(p))
		h.Write([]byte{0})
		h.Write(data)
		return nil
	}
	for _, p := range s.Manifests {
		if !fs.ValidPath(p) || !strings.HasPrefix(p, "deploy/releases/") || !strings.HasSuffix(p, "/manifest.json") {
			return nil, fmt.Errorf("invalid manifest path %q", p)
		}
		data, err := fs.ReadFile(files, p)
		if err != nil {
			return nil, err
		}
		r, err := readRelease(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if p != "deploy/releases/"+r.Version+"/manifest.json" {
			return nil, fmt.Errorf("%s: release version is %s", p, r.Version)
		}
		if err := add(p, data, r); err != nil {
			return nil, err
		}
	}
	for _, edition := range s.LegacyEditions {
		if !stable(edition.Version) || !commitID.MatchString(edition.Commit) {
			return nil, fmt.Errorf("%s: invalid legacy edition version %q or commit %q", CatalogPath, edition.Version, edition.Commit)
		}
		p := "docs/upgrade-paths/editions/" + edition.Version + ".json"
		data, err := fs.ReadFile(files, p)
		if err != nil {
			return nil, err
		}
		r, err := edition.read(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if err := add(p, data, r); err != nil {
			return nil, err
		}
	}
	c.Digest = fmt.Sprintf("sha256:%x", h.Sum(nil))
	if err := c.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", CatalogPath, err)
	}
	return c, nil
}

var commitID = regexp.MustCompile(`^[0-9a-f]{40}$`)

func (e legacyEdition) read(data []byte) (Release, error) {
	if fmt.Sprintf("%x", sha256.Sum256(data)) != e.SHA256 {
		return Release{}, fmt.Errorf("SHA-256 mismatch for edition at %s", e.Commit)
	}
	var m struct {
		Schema  int `json:"schema_version"`
		Edition struct {
			Version string `json:"version"`
			Status  string `json:"status"`
		} `json:"docs_edition"`
		Stacks map[string]struct {
			Version string `json:"version"`
		} `json:"stacks"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return Release{}, err
	}
	if m.Schema != 1 || m.Edition.Version != e.Version || m.Edition.Status != "qualified" {
		return Release{}, fmt.Errorf("expected qualified schema 1 docs edition %s", e.Version)
	}
	stacks := Matrix{m.Stacks["control-plane"].Version, m.Stacks["compute-plane"].Version, m.Stacks["observability"].Version}
	if len(m.Stacks) != 3 || !stable(stacks.Control) || !stable(stacks.Compute) || !stable(stacks.Observability) {
		return Release{}, fmt.Errorf("expected three stable stack versions")
	}
	return Release{Version: e.Version, Stacks: stacks}, nil
}

func stable(v string) bool {
	ver, err := semver.StrictNewVersion(v)
	return err == nil && ver.Prerelease() == "" && ver.Metadata() == ""
}

func compare(a, b string) int {
	// Load verifies stable SemVer before any ordering or range comparison.
	return semver.MustParse(a).Compare(semver.MustParse(b))
}

func readRelease(data []byte) (Release, error) {
	var m manifest
	// The release workflow owns the rest of schema 2, including provenance and tool versions.
	if err := json.Unmarshal(data, &m); err != nil {
		return Release{}, err
	}
	if m.Schema != 2 || !stable(m.Version) || len(m.Stacks) != 3 {
		return Release{}, fmt.Errorf("expected a stable schema 2 release with three stacks")
	}
	if m.Previous != "" && (!stable(m.Previous) || compare(m.Previous, m.Version) >= 0) {
		return Release{}, fmt.Errorf("invalid previous_version %q", m.Previous)
	}
	names := []string{"control-plane", "compute-plane", "observability"}
	for _, name := range names {
		stack := m.Stacks[name]
		if !stable(stack.Version) || len(stack.Compatible) != 2 {
			return Release{}, fmt.Errorf("invalid %s version or peer list", name)
		}
		for _, peer := range names {
			if peer != name && stack.Compatible[peer] != m.Stacks[peer].Version {
				return Release{}, fmt.Errorf("%s: incompatible peer %s", name, peer)
			}
		}
	}
	return Release{m.Version, m.Previous, Matrix{
		m.Stacks["control-plane"].Version, m.Stacks["compute-plane"].Version, m.Stacks["observability"].Version,
	}}, nil
}

func (c *Catalog) validate() error {
	ids := map[string]bool{}
	for i := range c.Stops {
		rule := &c.Stops[i]
		if ids[rule.ID] || strings.TrimSpace(rule.ID) == "" {
			return fmt.Errorf("missing or duplicate ID %q", rule.ID)
		}
		ids[rule.ID] = true
		if err := rule.validate(c); err != nil {
			return fmt.Errorf("stop %s: %w", rule.ID, err)
		}
	}
	priorities := map[string]map[int]bool{}
	for i := range c.Transitions {
		t := &c.Transitions[i]
		if ids[t.ID] || strings.TrimSpace(t.ID) == "" {
			return fmt.Errorf("missing or duplicate ID %q", t.ID)
		}
		ids[t.ID] = true
		if priorities[t.From] == nil {
			priorities[t.From] = map[int]bool{}
		}
		if t.Priority <= 0 || priorities[t.From][t.Priority] {
			return fmt.Errorf("transition %s: invalid or duplicate priority %d for %s", t.ID, t.Priority, t.From)
		}
		priorities[t.From][t.Priority] = true
		if err := t.validate(c); err != nil {
			return fmt.Errorf("transition %s: %w", t.ID, err)
		}
	}
	slices.SortStableFunc(c.Stops, func(a, b StopRule) int { return compare(a.Version, b.Version) })
	slices.SortStableFunc(c.Transitions, func(a, b Transition) int {
		if a.From != b.From {
			return compare(a.From, b.From)
		}
		return a.Priority - b.Priority
	})
	return nil
}

func nonempty(items []string) bool {
	return len(items) > 0 && !slices.ContainsFunc(items, func(v string) bool { return strings.TrimSpace(v) == "" })
}

func validChecks(checks []Check) bool {
	return len(checks) > 0 && !slices.ContainsFunc(checks, func(c Check) bool { return c.Text == "" })
}

func (s *StopRule) validate(c *Catalog) error {
	if _, ok := c.Releases[s.Version]; !ok {
		return fmt.Errorf("unknown release %q", s.Version)
	}
	if !nonempty([]string{s.From, s.To, s.Reason}) || !validChecks(s.Checks) {
		return fmt.Errorf("missing range, reason or check")
	}
	var err error
	s.fromRange, err = semver.NewConstraint(s.From)
	if err != nil {
		return fmt.Errorf("source range: %w", err)
	}
	s.toRange, err = semver.NewConstraint(s.To)
	if err != nil {
		return fmt.Errorf("target range: %w", err)
	}
	return nil
}

var localGuide = regexp.MustCompile(`^\./[a-zA-Z0-9._-]+\.mdx?(#[a-zA-Z0-9_-]+)?$`)

func validLink(link string) bool {
	u, err := url.Parse(link)
	if err != nil || strings.ContainsAny(link, " \t\r\n<>(){}\\|") {
		return false
	}
	return localGuide.MatchString(link) || (u.Scheme == "https" && u.Hostname() != "" && u.User == nil)
}

func (t *Transition) validate(c *Catalog) error {
	from, src := c.Releases[t.From]
	to, dst := c.Releases[t.To]
	if !src || !dst || compare(t.From, t.To) >= 0 {
		return fmt.Errorf("expected two known releases in increasing order")
	}
	if strings.TrimSpace(t.Reason) == "" || !validChecks(t.Checks) || len(t.Steps) == 0 {
		return fmt.Errorf("missing reason, checks or steps")
	}
	if t.Support != "documented" || !slices.Contains([]string{"not-assessed", "validated", "qualified"}, t.Qualification) {
		return fmt.Errorf("invalid support %q or qualification %q", t.Support, t.Qualification)
	}
	if !validLink(t.Procedure) || !validLink(t.Evidence) {
		return fmt.Errorf("invalid procedure or evidence link")
	}
	if !nonempty(t.Prerequisites) || !nonempty(t.Configuration) {
		return fmt.Errorf("missing prerequisites or configuration")
	}
	return t.replay(from.Stacks, to.Stacks)
}

// Replay once at load time. Every caller sees the same checked snapshots.
func (t *Transition) replay(state, target Matrix) error {
	for i := range t.Steps {
		step := &t.Steps[i]
		if step.Check.Text == "" {
			return fmt.Errorf("step %d has no check", i+1)
		}
		switch step.Stack {
		case "control-plane":
			state.Control = target.Control
			step.Version = target.Control
		case "compute-plane":
			state.Compute = target.Compute
			step.Version = target.Compute
		case "observability":
			state.Observability = target.Observability
			step.Version = target.Observability
		default:
			return fmt.Errorf("unknown stack %q", step.Stack)
		}
		if !slices.Contains(t.Allowed, state) {
			return fmt.Errorf("undeclared state after step %d (%s): %v", i+1, step.Stack, state)
		}
		step.Matrix = state
	}
	if state != target {
		return fmt.Errorf("final state %v differs from target %v", state, target)
	}
	return nil
}
