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

package cmd

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor/embedded"
	"github.com/stretchr/testify/require"
)

func runPlan(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	oldOutput, oldJSON := selfHostedOutput, selfHostedJSON
	defer func() { selfHostedOutput, selfHostedJSON = oldOutput, oldJSON }()
	cmd := newUpgradePlan()
	cmd.Flags().StringVar(&selfHostedOutput, "output", "text", "")
	cmd.Flags().BoolVar(&selfHostedJSON, "json", false, "")
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return ExitCodeFromError(err), stdout.String(), stderr.String()
}

func TestUpgradePlanResults(t *testing.T) {
	command, _, err := rootCmd.Find([]string{"self-hosted", "upgrade", "plan"})
	require.NoError(t, err)
	require.Equal(t, "nvcf-cli self-hosted upgrade plan", command.CommandPath())
	catalog, err := advisor.Load(embedded.Files)
	require.NoError(t, err)
	for _, tc := range []struct {
		from, to, status string
		code             int
	}{
		{"1.0.1", "1.1.1", "planned", 0},
		{"1.0.4", "1.1.1", "planned", 0},
		{"1.1.1", "1.1.1", "no-change", 0},
		{"1.1.1", "1.0.4", "invalid-input", 6},
		{"unknown", "1.1.1", "invalid-input", 6},
		{"1.0.4", "1.1.0", "no-path", 7},
	} {
		args := []string{"--from", tc.from, "--to", tc.to}
		expected := advisor.Plan(catalog, advisor.Request{From: tc.from, To: tc.to})
		require.Equal(t, tc.status, expected.Status)
		for _, format := range []string{"text", "json", "markdown"} {
			code, out, diagnostic := runPlan(t, append(args, "--output", format)...)
			require.Equal(t, tc.code, code)
			require.Empty(t, diagnostic)
			switch format {
			case "json":
				raw, err := json.Marshal(expected)
				require.NoError(t, err)
				require.JSONEq(t, string(raw), out)
				require.NotContains(t, out, "catalog_override")
			case "text":
				require.Equal(t, advisor.Text(expected), out)
			case "markdown":
				require.Equal(t, advisor.Markdown(expected), out)
			}
		}
	}
}

func TestUpgradePlanOverride(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, embedded.Files))
	name := filepath.Join(dir, advisor.CatalogPath)
	raw, err := embedded.Files.ReadFile(advisor.CatalogPath)
	require.NoError(t, err)
	// A comment changes the digest while retaining all the rules.
	require.NoError(t, os.WriteFile(name, append(raw, []byte("\n# correction\n")...), 0600))
	catalog, err := advisor.Load(embedded.Files)
	require.NoError(t, err)
	args := []string{"--from", "1.0.4", "--to", "1.1.1", "--catalog", dir}
	code, out, diagnostic := runPlan(t, append(args, "--json")...)
	require.Equal(t, 0, code)
	require.Empty(t, diagnostic)
	var r advisor.Result
	require.NoError(t, json.Unmarshal([]byte(out), &r))
	require.True(t, r.CatalogOverride)
	require.NotEqual(t, catalog.Digest, r.Digest)
	for _, format := range []string{"text", "markdown"} {
		_, out, _ := runPlan(t, append(args, "--output", format)...)
		require.Contains(t, out, "Catalog override")
		require.Contains(t, out, r.Digest)
	}
	require.NoError(t, os.WriteFile(name, append(raw, []byte("\nunknown_key: true\n")...), 0600))
	code, out, diagnostic = runPlan(t, args...)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, diagnostic, "unknown_key")
}

func TestUpgradePlanRequiresPinnedEdition(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, embedded.Files))
	args := []string{"--from", "1.0.1", "--to", "1.1.1", "--catalog", dir, "--output", "json"}
	code, out, diagnostic := runPlan(t, args...)
	require.Equal(t, 0, code)
	require.Empty(t, diagnostic)
	var plan advisor.Result
	require.NoError(t, json.Unmarshal([]byte(out), &plan))
	require.True(t, plan.CatalogOverride)
	require.Len(t, plan.RequiredStops, 1)
	require.Equal(t, "1.0.4", plan.RequiredStops[0].Version)
	require.Len(t, plan.Legs, 2)
	require.Equal(t, "1.0.4", plan.Legs[0].To)
	require.Equal(t, "1.0.4", plan.Legs[1].From)

	const edition = "docs/upgrade-paths/editions/1.0.1.json"
	name := filepath.Join(dir, edition)
	require.NoError(t, os.WriteFile(name, []byte("{}"), 0644))
	code, out, diagnostic = runPlan(t, args...)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, diagnostic, "SHA-256 mismatch")

	require.NoError(t, os.Remove(name))
	code, out, diagnostic = runPlan(t, args...)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, diagnostic, "1.0.1.json")
}

func TestUpgradePlanRejectsEscapingLink(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, embedded.Files))
	require.NoError(t, os.Remove(filepath.Join(dir, advisor.CatalogPath)))
	outside := t.TempDir()
	require.NoError(t, os.CopyFS(outside, embedded.Files))
	if err := os.Symlink(filepath.Join(outside, advisor.CatalogPath), filepath.Join(dir, advisor.CatalogPath)); err != nil {
		t.Skipf("cannot create test symlink: %v", err)
	}
	_, err := loadPlanCatalog(dir)
	require.Error(t, err)
}

func TestUpgradePlanUsage(t *testing.T) {
	for _, args := range [][]string{
		{"--from", "1.0.4"},
		{"--to", "1.1.1"},
		{"--from", "x", "--to", "y", "--output", "csv"},
		{"--from", "x", "--to", "y", "--catalog="},
		{"--from", "x", "--to", "y", "--json", "--output", "markdown"},
		{"--from", "x", "--to", "y", "extra"},
		{"--from", "x", "--to", "y", "--catalog", t.TempDir()},
	} {
		code, out, diagnostic := runPlan(t, args...)
		require.Equal(t, 1, code)
		require.Empty(t, out)
		require.NotEmpty(t, diagnostic)
	}
}
