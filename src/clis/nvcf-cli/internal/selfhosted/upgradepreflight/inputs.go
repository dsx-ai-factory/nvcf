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

package upgradepreflight

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/values"
)

var versionText = regexp.MustCompile(`\d+\.\d+(\.\d+)?(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?`)

// toolVersion runs a command and returns the first version in its output.
func (e *Env) toolVersion(ctx context.Context, name string, args ...string) (string, error) {
	out, err := e.Run(ctx, Command{Name: name, Args: args})
	if err != nil {
		return "", err
	}
	v := versionText.FindString(string(out))
	if v == "" {
		return "", fmt.Errorf("%s printed no version", name)
	}
	return v, nil
}

func tools(ctx context.Context, e *Env) report.Result {
	type tool struct {
		key, name string
		version   func() (string, error)
	}
	list := []tool{
		{"helm", "helm", func() (string, error) { return e.toolVersion(ctx, "helm", "version", "--short") }},
		{"helmfile", "helmfile", func() (string, error) { return e.toolVersion(ctx, "helmfile", "--version") }},
		{"helm_diff", "helm-diff plugin", func() (string, error) {
			out, err := e.Run(ctx, Command{Name: "helm", Args: []string{"plugin", "list"}})
			if err != nil {
				return "", err
			}
			for _, line := range strings.Split(string(out), "\n") {
				if f := strings.Fields(line); len(f) >= 2 && f[0] == "diff" {
					if v := versionText.FindString(f[1]); v != "" {
						return v, nil
					}
					return "", errors.New("helm-diff version is unreadable")
				}
			}
			return "", fmt.Errorf("the helm-diff plugin is not installed")
		}},
	}
	st := report.Satisfied
	var obs []string
	for _, t := range list {
		want, ok := e.Rules.Tools[t.key]
		if !ok {
			continue
		}
		v, err := t.version()
		switch {
		case err != nil:
			st = worst(st, report.Unknown)
			obs = append(obs, fmt.Sprintf("%s: %v (need %s)", t.name, shortErr(err), want))
		case !want.Contains(v):
			st = report.Failed
			obs = append(obs, fmt.Sprintf("%s %s is outside %s", t.name, v, want))
		default:
			obs = append(obs, fmt.Sprintf("%s %s", t.name, v))
		}
	}
	if st != report.Satisfied {
		return with(e.res("tools", GroupInputs, st, "a required tool is missing or has an unsupported version"), obs...)
	}
	return with(e.res("tools", GroupInputs, st, "required tool versions are supported"), obs...)
}

func shortErr(err error) string {
	if errors.Is(err, exec.ErrNotFound) {
		return "not installed"
	}
	return tail(err.Error(), 200)
}

func readVersion(dir string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "VERSION"))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func packageVersions(_ context.Context, e *Env) report.Result {
	st := report.Satisfied
	var obs []string
	stamp := func(label, dir, want string) {
		got, err := readVersion(dir)
		switch {
		case err != nil && !os.IsNotExist(err):
			st = worst(st, report.Unknown)
			obs = append(obs, label+": VERSION could not be read")
		case err != nil:
			st = report.Failed
			obs = append(obs, fmt.Sprintf("%s: no VERSION stamp in %s", label, dir))
		case got != want:
			st = report.Failed
			obs = append(obs, fmt.Sprintf("%s package must report %s; found %s", label, want, got))
		default:
			obs = append(obs, fmt.Sprintf("%s %s", label, got))
		}
	}
	stamp("Self-Managed", e.ControlStack, e.Release.Stacks["control-plane"])
	stamp("Compute Plane", e.ComputeStack, e.Release.Stacks["compute-plane"])

	// The control-plane Helmfile reads the Observability package next to it
	// unless the profile is disabled.
	if c := e.configuration(); c.err != nil {
		st = worst(st, report.Unknown)
		obs = append(obs, "cannot tell whether the Observability package is required")
	} else if values.String(c.effective, "observability.profile") != "disabled" {
		dir := filepath.Join(e.ControlStack, "..", "observability")
		got, err := readVersion(dir)
		switch {
		case err != nil && !os.IsNotExist(err):
			st = worst(st, report.Unknown)
			obs = append(obs, "Observability: VERSION could not be read")
		case err != nil:
			st = report.Failed
			obs = append(obs, "Observability: the profile is enabled but no package is next to the Self-Managed stack; the render will fail")
		case len(e.Rules.ObservabilityVersions) == 0 && got != e.Release.Stacks["observability"]:
			st = report.Failed
			obs = append(obs, fmt.Sprintf("Observability package must report %s; found %s", e.Release.Stacks["observability"], got))
		case len(e.Rules.ObservabilityVersions) > 0 && !containsString(e.Rules.ObservabilityVersions, got):
			st = report.Failed
			obs = append(obs, fmt.Sprintf("Observability %s is not one of %s", got, strings.Join(e.Rules.ObservabilityVersions, ", ")))
		default:
			obs = append(obs, "Observability "+got)
		}
	}
	if st == report.Unknown {
		return with(e.res("package-versions", GroupInputs, st, "a package version could not be read"), obs...)
	}
	if st == report.Failed {
		return with(e.res("package-versions", GroupInputs, st, "a package does not match NVCF %s", e.Release.Version), obs...)
	}
	return with(e.res("package-versions", GroupInputs, st, "stack versions match NVCF %s", e.Release.Version), obs...)
}

func containsString(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func (e *Env) secretsFile() string {
	return filepath.Join(e.ControlStack, "secrets", e.EnvName+"-secrets.yaml")
}

// A missing required file is a confirmed problem. An I/O error leaves its
// contents unknown.
func fileStatus(err error) report.Status {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && !os.IsNotExist(err) {
		return report.Unknown
	}
	return report.Failed
}

func environmentFiles(_ context.Context, e *Env) report.Result {
	c := e.configuration()
	if c.err != nil {
		return e.res("environment-files", GroupConfig, fileStatus(c.err), "the target environment file could not be read: %v", c.err)
	}
	var problems, obs []string
	st := report.Satisfied
	if info, err := os.Stat(e.secretsFile()); err != nil {
		st = worst(st, fileStatus(err))
		problems = append(problems, "cannot inspect secrets file: "+shortErr(err))
	} else if !info.Mode().IsRegular() {
		st = report.Failed
		problems = append(problems, "expected a regular secrets file")
	}
	if len(e.Compute) > 0 {
		p := filepath.Join(e.ComputeStack, "environments", e.EnvName+".yaml")
		if _, err := values.Load(p); err != nil {
			st = worst(st, fileStatus(err))
			problems = append(problems, "the compute environment file could not be read: "+shortErr(err))
		}
	}
	mode, err := e.haMode()
	if err != nil {
		st = report.Failed
		problems = append(problems, err.Error())
	} else {
		from := "the default in base.yaml"
		if _, ok := values.Lookup(c.env, "highAvailability.mode"); ok {
			from = "set in the environment file"
		}
		obs = append(obs, fmt.Sprintf("highAvailability.mode: %s (%s)", mode, from))
		obs = append(obs, "observability.profile: "+values.Show("observability.profile", values.String(c.effective, "observability.profile")))
	}
	if len(problems) > 0 {
		return with(e.res("environment-files", GroupConfig, st, "the target configuration is incomplete"), append(problems, obs...)...)
	}
	return with(e.res("environment-files", GroupConfig, report.Satisfied, "environment %s and its secrets file are in the new package", e.EnvName), obs...)
}

func haSizingOverrides(_ context.Context, e *Env) ([]report.Result, string) {
	mode, err := e.haMode()
	if err != nil {
		return []report.Result{e.res("ha-sizing-overrides", GroupConfig, report.Unknown, "%v", err)}, ""
	}
	if mode == "none" {
		return nil, "highAvailability.mode is none; replica overrides do not conflict"
	}
	f, err := os.Open(e.secretsFile())
	if err != nil {
		return []report.Result{e.res("ha-sizing-overrides", GroupConfig, report.Unknown, "the secrets file could not be read: %v", shortErr(err))}, ""
	}
	defer func() { _ = f.Close() }()
	var found []string
	var visit func(*yaml.Node)
	visit = func(n *yaml.Node) {
		for i, child := range n.Content {
			if n.Kind == yaml.MappingNode && i%2 == 0 && (child.Value == "replicaCount" || child.Value == "replicas") {
				found = append(found, fmt.Sprintf("line %d: %s", child.Line, child.Value))
			}
			visit(child)
		}
	}
	dec := yaml.NewDecoder(f)
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return []report.Result{e.res("ha-sizing-overrides", GroupConfig, report.Unknown, "the secrets file could not be parsed")}, ""
		}
		visit(&doc)
	}
	if len(found) > 0 {
		r := e.res("ha-sizing-overrides", GroupConfig, report.Failed, "the secrets file sets %d replica overrides; under %s the render fails", len(found), mode)
		return []report.Result{with(r, found...)}, ""
	}
	r := e.res("ha-sizing-overrides", GroupConfig, report.Satisfied, "no replica overrides in the secrets file (mode %s)", mode)
	// Replica values in the environment file do not fail the render, but the
	// HA sizing can replace them, so the operator should know they are there.
	var inEnv []string
	for path, v := range values.Flatten(e.configuration().env) {
		if replicaPath.MatchString(path) {
			inEnv = append(inEnv, path+"="+values.Show(path, v))
		}
	}
	if len(inEnv) > 0 {
		sort.Strings(inEnv)
		r = with(r, fmt.Sprintf("the environment file sets replica values (%s); under mode %s the HA sizing can replace them, so compare with the render",
			strings.Join(inEnv, ", "), mode))
	}
	return []report.Result{r}, ""
}

var replicaPath = regexp.MustCompile(`(?i)(^|\.)replica(Count|s)$`)

// settingsReview compares the operator's overrides in the old environment
// file with the new configuration.
func settingsReview(e *Env) ([]report.ReviewItem, string) {
	if e.OldControlStack == "" {
		return nil, "--old-control-plane-stack not given"
	}
	if !e.oldStackVerified {
		return nil, "old package VERSION was not verified against the upgrade receipt"
	}
	c := e.configuration()
	if c.err != nil {
		return nil, "the target configuration could not be read"
	}
	oldBase, err := values.Load(filepath.Join(e.OldControlStack, "environments", "base.yaml"))
	if err != nil {
		return nil, "the old base.yaml could not be read: " + shortErr(err)
	}
	oldEnv, err := values.Load(filepath.Join(e.OldControlStack, "environments", e.EnvName+".yaml"))
	if err != nil {
		return nil, "the old environment file could not be read: " + shortErr(err)
	}
	var out []report.ReviewItem
	for _, it := range values.CarryOver(oldBase, oldEnv, c.base, c.env) {
		out = append(out, report.ReviewItem{Path: it.Path, State: it.State, Old: it.Old, New: it.New, Pin: it.Pin})
	}
	return out, ""
}
