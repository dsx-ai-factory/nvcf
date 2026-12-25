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

// Package preflightrules holds the preflight rules for each target release. A rules
// file carries only what the release package cannot provide.
package preflightrules

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Masterminds/semver/v3"
	"gopkg.in/yaml.v3"
)

// A standalone rule file and a bundle index have distinct, strict schemas.
const SchemaVersion = 1
const indexSchemaVersion = 2

// Set contains one standalone file or all files named by a bundle index.
type Set struct {
	Target      string
	IndexDigest string
	Files       []*File
}

type index struct {
	SchemaVersion int      `yaml:"schema_version"`
	Target        string   `yaml:"target"`
	Paths         []string `yaml:"paths"`
}

// File is one rules file.
type File struct {
	Path                  string              `yaml:"-"`
	Digest                string              `yaml:"-"`
	SchemaVersion         int                 `yaml:"schema_version"`
	RuleVersion           string              `yaml:"rule_version"`
	Target                string              `yaml:"target"`
	Guide                 string              `yaml:"guide"`
	Sources               []Source            `yaml:"sources"`
	Elsewhere             []Elsewhere         `yaml:"elsewhere"`
	DefaultAdvice         string              `yaml:"default_advice"`
	Tools                 map[string]Range    `yaml:"tools"`
	ExternalImages        []string            `yaml:"external_images"`
	ObservabilityVersions []string            `yaml:"observability_versions"`
	HA                    HA                  `yaml:"ha"`
	OpenBao               OpenBao             `yaml:"openbao"`
	Namespaces            []string            `yaml:"namespaces"`
	OptionalNamespaces    []OptionalNamespace `yaml:"optional_namespaces"`
	Backup                Backup              `yaml:"backup"`
	Checks                map[string]CheckDoc `yaml:"checks"`
	ConditionalSections   []Section           `yaml:"conditional_sections"`
	NotChecked            []string            `yaml:"not_checked"`
	Locations             Locations           `yaml:"locations"`
}

// Source is an installed version that may start the upgrade.
type Source struct {
	Umbrella          string `yaml:"umbrella"`
	ControlPlane      string `yaml:"control_plane"`
	NVCAOperatorChart string `yaml:"nvca_operator_chart"`
	// Some releases share the same operator chart but ship different agents.
	NVCAVersion string `yaml:"nvca_version,omitempty"`
}

// Elsewhere is an installed version with another path, and the guide's advice.
type Elsewhere struct {
	ControlPlane string `yaml:"control_plane"`
	Advice       string `yaml:"advice"`
}

// Range is a version constraint: at least Min and, when set, below Below.
type Range struct {
	Min   string `yaml:"min"`
	Below string `yaml:"below"`
}

// HA holds the capacity the HA modes need.
type HA struct {
	MinNodes int `yaml:"min_nodes"`
	MinZones int `yaml:"min_zones"`
}

// OpenBao holds OpenBao constraints.
type OpenBao struct {
	MinMembers int `yaml:"min_members"`
}

// OptionalNamespace is checked only when its release is installed.
type OptionalNamespace struct {
	Namespace string `yaml:"namespace"`
	Release   string `yaml:"release"`
}

// Backup names what the guide's backup step leaves behind.
type Backup struct {
	CassandraSnapshotTag string   `yaml:"cassandra_snapshot_tag"`
	Files                []string `yaml:"files"`
}

// CheckDoc ties a check to its guide section and the guide's advice.
type CheckDoc struct {
	Guide  string `yaml:"guide"`
	Remedy string `yaml:"remedy"`
}

// Section is a conditional section of the guide.
type Section struct {
	ID    string `yaml:"id"`
	Title string `yaml:"title"`
	Guide string `yaml:"guide"`
}

// Load validates the whole index before using any cluster credentials.
// Source versions live only in the individual rules files.
func Load(path string) (*Set, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var root *os.Root
	defer func() {
		if root != nil {
			_ = root.Close()
		}
	}()
	return LoadWithReader(path, raw, func(rel string) ([]byte, error) {
		if root == nil {
			root, err = os.OpenRoot(filepath.Dir(path))
			if err != nil {
				return nil, err
			}
		}
		name := filepath.FromSlash(rel)
		info, err := root.Stat(name)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("expected a regular rules file at %s", rel)
		}
		return root.ReadFile(name)
	})
}

// LoadWithReader validates a root document and all the files it names.
// readChild receives only validated, slash-separated paths relative to the root.
func LoadWithReader(path string, raw []byte, readChild func(string) ([]byte, error)) (*Set, error) {
	version, err := schemaVersion(raw, path)
	if err != nil {
		return nil, err
	}
	if version != indexSchemaVersion {
		f, err := parseFile(raw, path, version)
		if err != nil {
			return nil, err
		}
		return &Set{Target: f.Target, Files: []*File{f}}, nil
	}
	var idx index
	if err := decodeStrict(raw, path, &idx); err != nil {
		return nil, err
	}
	if idx.Target == "" || len(idx.Paths) == 0 {
		return nil, fmt.Errorf("%s: an index requires target and paths", path)
	}
	if readChild == nil {
		return nil, fmt.Errorf("%s: an index requires a rules reader", path)
	}
	set := &Set{Target: idx.Target, IndexDigest: fmt.Sprintf("sha256:%x", sha256.Sum256(raw))}
	seen := make(map[string]string)
	names := make(map[string]struct{})
	for _, rel := range idx.Paths {
		match := sourcePath.FindStringSubmatch(rel)
		if match == nil {
			return nil, fmt.Errorf("%s: expected upgrade-preflight/from-<source>.yaml, got %q", path, rel)
		}
		if _, exists := names[rel]; exists {
			return nil, fmt.Errorf("%s: duplicate path %s", path, rel)
		}
		names[rel] = struct{}{}
		data, err := readChild(rel)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		f, err := parse(data, filepath.Join(filepath.Dir(path), filepath.FromSlash(rel)))
		if err != nil {
			return nil, err
		}
		if len(set.Files) != 0 && set.Files[0].Locations.Receipt != f.Locations.Receipt {
			return nil, fmt.Errorf("%s: indexed rules must use the same receipt location", f.Path)
		}
		if f.Target != idx.Target {
			return nil, fmt.Errorf("%s: target %s differs from index target %s", rel, f.Target, idx.Target)
		}
		if _, ok := f.Checks["installed-version"]; !ok {
			return nil, fmt.Errorf("%s: indexed rules require installed-version", rel)
		}
		for _, source := range f.Sources {
			if source.Umbrella != match[1] {
				return nil, fmt.Errorf("%s: source %s differs from the file name", rel, source.Umbrella)
			}
			if previous, ok := seen[source.ControlPlane]; ok {
				return nil, fmt.Errorf("%s: control_plane %s occurs in both %s and %s", path, source.ControlPlane, previous, rel)
			}
		}
		// Multiple approved agents in the same file may share a receipt.
		for _, source := range f.Sources {
			seen[source.ControlPlane] = rel
		}
		set.Files = append(set.Files, f)
	}
	return set, nil
}

var sourcePath = regexp.MustCompile(`^upgrade-preflight/from-([a-zA-Z0-9][a-zA-Z0-9._+-]*)\.yaml$`)

// FromFile loads a single versioned rules document.
func FromFile(path string) (*File, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parse(raw, path)
}

func schemaVersion(raw []byte, name string) (int, error) {
	// Identify the version before asking the current schema to decode future fields.
	var header struct {
		SchemaVersion int `yaml:"schema_version"`
	}
	if err := yaml.Unmarshal(raw, &header); err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return header.SchemaVersion, nil
}

func decodeStrict(raw []byte, name string, into any) error {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		return fmt.Errorf("%s: expected one YAML document", name)
	}
	return nil
}

func parse(raw []byte, name string) (*File, error) {
	version, err := schemaVersion(raw, name)
	if err != nil {
		return nil, err
	}
	return parseFile(raw, name, version)
}

func parseFile(raw []byte, name string, version int) (*File, error) {
	if version == indexSchemaVersion {
		return nil, fmt.Errorf("%s: nested rules indexes are not supported", name)
	}
	if version != SchemaVersion {
		return nil, fmt.Errorf("%s: schema_version %d, use a CLI supporting that schema (rules %d, index %d)", name, version, SchemaVersion, indexSchemaVersion)
	}
	f := File{Locations: DefaultLocations()}
	if err := decodeStrict(raw, name, &f); err != nil {
		return nil, err
	}
	f.Path = name
	f.Digest = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	switch {
	case f.RuleVersion == "" || f.Target == "" || f.Guide == "":
		return nil, fmt.Errorf("%s: rule_version, target and guide are required", name)
	case len(f.Sources) == 0:
		return nil, fmt.Errorf("%s: at least one source is required", name)
	case f.DefaultAdvice == "":
		return nil, fmt.Errorf("%s: default_advice is required", name)
	}
	if len(f.Checks) == 0 {
		return nil, fmt.Errorf("%s: checks are required", name)
	}
	for _, s := range f.Sources {
		if s.Umbrella == "" || s.ControlPlane == "" || s.NVCAOperatorChart == "" {
			return nil, fmt.Errorf("%s: incomplete source", name)
		}
	}
	for _, s := range f.ConditionalSections {
		if s.ID == "" || s.Guide == "" || s.Title == "" {
			return nil, fmt.Errorf("%s: incomplete conditional section", name)
		}
	}
	for _, o := range f.OptionalNamespaces {
		if o.Namespace == "" || o.Release == "" {
			return nil, fmt.Errorf("%s: incomplete optional namespace", name)
		}
	}
	for _, s := range f.Elsewhere {
		if s.ControlPlane == "" || s.Advice == "" {
			return nil, fmt.Errorf("%s: incomplete upgrade advice", name)
		}
	}
	for _, ref := range f.ExternalImages {
		if ref == "" || strings.ContainsAny(ref, "*?[] \t\n") {
			return nil, fmt.Errorf("%s: external_images requires exact image references", name)
		}
	}
	for _, ns := range f.Namespaces {
		if strings.TrimSpace(ns) == "" {
			return nil, fmt.Errorf("%s: empty namespace", name)
		}
	}
	for id, d := range f.Checks {
		if strings.TrimSpace(id) == "" || d.Guide == "" {
			return nil, fmt.Errorf("%s: checks require an ID and guide section", name)
		}
	}
	if _, ok := f.Checks["tools"]; ok {
		for _, key := range []string{"helm", "helmfile", "helm_diff"} {
			r := f.Tools[key]
			min, err := semver.NewVersion(r.Min)
			if err != nil {
				return nil, fmt.Errorf("%s: missing or invalid tools.%s.min", name, key)
			}
			if r.Below != "" {
				if max, err := semver.NewVersion(r.Below); err != nil || !min.LessThan(max) {
					return nil, fmt.Errorf("%s: invalid tools.%s.below", name, key)
				}
			}
		}
	}
	for k := range f.Tools {
		if k != "helm" && k != "helmfile" && k != "helm_diff" {
			return nil, fmt.Errorf("%s: unknown tool %s", name, k)
		}
	}
	if _, ok := f.Checks["backups-present"]; ok && (f.Backup.CassandraSnapshotTag == "" || len(f.Backup.Files) == 0) {
		return nil, fmt.Errorf("%s: backup tag and files are required", name)
	}
	for _, v := range f.Backup.Files {
		if !filepath.IsLocal(v) || filepath.Base(v) != v || v == "." {
			return nil, fmt.Errorf("%s: invalid backup file", name)
		}
	}
	if _, ok := f.Checks["ha-capacity"]; ok && (f.HA.MinNodes < 1 || f.HA.MinZones < 1) {
		return nil, fmt.Errorf("%s: missing HA limits", name)
	}
	if _, ok := f.Checks["pods-ready"]; ok && len(f.Namespaces) == 0 {
		return nil, fmt.Errorf("%s: namespaces are required", name)
	}
	if _, ok := f.Checks["openbao-healthy"]; ok && f.OpenBao.MinMembers < 1 {
		return nil, fmt.Errorf("%s: missing OpenBao minimum", name)
	}
	return &f, nil
}

// Doc returns the guide section and remedy for a check.
func (f *File) Doc(id string) CheckDoc { return f.Checks[id] }

// Contains compares tool versions using SemVer. Stable requirements do not
// admit prereleases, including candidates for releases above the minimum.
func (r Range) Contains(v string) bool {
	version, err := semver.NewVersion(v)
	if err != nil {
		return false
	}
	min, err := semver.NewVersion(r.Min)
	if err != nil || version.LessThan(min) || (version.Prerelease() != "" && min.Prerelease() == "") {
		return false
	}
	if r.Below == "" {
		return true
	}
	max, err := semver.NewVersion(r.Below)
	return err == nil && version.LessThan(max)
}

func (r Range) String() string {
	if r.Below == "" {
		return r.Min + " or later"
	}
	return r.Min + " or later, below " + r.Below
}
