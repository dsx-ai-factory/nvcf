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

// Package release reads an extracted umbrella release package: its
// manifest, its stack directories and its inventories. The preflight takes
// version-specific facts from here instead of from hand-kept lists.
package release

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"nvcf-cli/internal/selfhosted"
)

// Package is an extracted nvcf-<version>.tar.gz.
type Package struct {
	Dir       string
	Version   string
	Stacks    map[string]string // control-plane, compute-plane, observability
	Artifacts []Artifact
}

// Artifact is one inventory entry.
type Artifact struct {
	Type       string `json:"type"` // container-image or helm-chart
	Name       string `json:"name"`
	Repository string `json:"repository"`
	Version    string `json:"version"`
	Reference  string `json:"reference"`
}

type manifest struct {
	Version string `json:"version"`
	Stacks  map[string]struct {
		Version string `json:"version"`
	} `json:"stacks"`
}

// Stack directory names inside the package.
var stackDirs = map[string]string{
	"control-plane": "self-managed",
	"compute-plane": "nvcf-compute-plane",
	"observability": "observability",
}

// Load reads manifest.json and inventories/*.json under dir.
func Load(dir string) (*Package, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("release package: %w", err)
	}
	var m manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("manifest.json: %w", err)
	}
	if m.Version == "" || len(m.Stacks) == 0 {
		return nil, fmt.Errorf("manifest.json has no version or stacks")
	}
	for plane := range stackDirs {
		if m.Stacks[plane].Version == "" {
			return nil, fmt.Errorf("manifest.json: missing %s version", plane)
		}
	}
	p := &Package{Dir: dir, Version: m.Version, Stacks: map[string]string{}}
	for plane, s := range m.Stacks {
		p.Stacks[plane] = s.Version
	}
	inventories := filepath.Join(dir, "inventories")
	entries, err := os.ReadDir(inventories)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("release inventories: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		f := filepath.Join(inventories, entry.Name())
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		var inv struct {
			Artifacts []Artifact `json:"artifacts"`
		}
		if err := json.Unmarshal(raw, &inv); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(f), err)
		}
		p.Artifacts = append(p.Artifacts, inv.Artifacts...)
	}
	return p, nil
}

// StackDir returns the directory of a plane's stack inside the package.
func (p *Package) StackDir(plane string) string {
	return filepath.Join(p.Dir, "deploy", "stacks", stackDirs[plane])
}

// ImageName returns the last path element of an image repository, the key
// that stays the same when images are mirrored to another registry.
func ImageName(repository string) string {
	if i := strings.LastIndex(repository, "/"); i >= 0 {
		return repository[i+1:]
	}
	return repository
}

// repository normalizes Docker Hub shorthand without merging namesakes in
// unrelated repositories.
func repository(name string) string {
	parsed, err := selfhosted.ParseImage(name)
	if err != nil {
		return name
	}
	return parsed.Host + "/" + parsed.Repository
}

// SplitImage splits a reference into repository and tag. It returns false
// for any digest pin: Kubernetes pulls the digest even when a tag is present.
func SplitImage(reference string) (name, tag string, ok bool) {
	if strings.Contains(reference, "@") {
		return "", "", false
	}
	i := strings.LastIndex(reference, ":")
	if i <= 0 || strings.Contains(reference[i+1:], "/") {
		if reference != "" {
			return repository(reference), "latest", true
		}
		return "", "", false
	}
	return repository(reference[:i]), reference[i+1:], true
}

// ImageVersions returns the released versions of each image repository.
func (p *Package) ImageVersions() map[string][]string {
	out := map[string][]string{}
	for _, a := range p.Artifacts {
		if a.Type != "container-image" {
			continue
		}
		name := repository(a.Repository)
		if !contains(out[name], a.Version) {
			out[name] = append(out[name], a.Version)
		}
	}
	return out
}

// ShipsChart reports whether the release inventory lists the chart at the version.
func (p *Package) ShipsChart(name, version string) bool {
	for _, a := range p.Artifacts {
		if a.Type == "helm-chart" && a.Version == version && (a.Name == name || ImageName(a.Repository) == name) {
			return true
		}
	}
	return false
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
