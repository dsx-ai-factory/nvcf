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

package bdd_tmp

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/creack/pty"
	"github.com/cucumber/godog"
	"nvcf-bdd/harness"
	"nvcf-bdd/steps"
)

// TestUpgradePreflight exercises the upgrade CLI against an existing installation.
func TestUpgradePreflight(t *testing.T) {
	if testing.Short() {
		t.Skip("live run skipped under -short")
	}
	if os.Getenv("BDD_CLEANUP_MODE") != "" {
		t.Fatal("read-only checks require BDD_CLEANUP_MODE to be unset")
	}
	t.Setenv("PREFLIGHT_INDEX_DIR", t.TempDir())
	runLiveFeature(t, "upgrade-preflight.feature")
}

// TestUpgradePreflightPrompt uses a private fixture and no cluster. The
// controlling terminal must not echo the password, including on interrupt.
func TestUpgradePreflightPrompt(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a built CLI and a pseudo-terminal")
	}
	cfg, err := harness.ResolveConfig()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cli := filepath.Join(dir, "cli")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", cli, ".")
	build.Dir = filepath.Join(cfg.RepoRoot, "src/clis/nvcf-cli")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v, %s", err, out)
	}
	for file, data := range map[string]string{
		"manifest.json": `{"version":"2","stacks":{"control-plane":{"version":"2"},"compute-plane":{"version":"2"},"observability":{"version":"2"}}}`,
		"upgrade-preflight.yaml": `schema_version: 1
rule_version: sample
target: "2"
guide: guide.md
default_advice: Check the guide
sources: [{umbrella: "1", control_plane: "1", nvca_operator_chart: "1"}]
checks:
  migration-ledger-clean: {guide: ledger}
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CONTROL_KUBECONFIG", filepath.Join(dir, "missing"))
	for _, tc := range []struct {
		name, input string
		code        int
	}{
		{"hidden", "fixture-passphrase\n", 4}, {"empty", "\n", 4}, {"interrupted", "\x03", 130},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			reportPath := filepath.Join(dir, tc.name+".json")
			cmd := exec.CommandContext(ctx, cli, "self-hosted", "upgrade", "preflight", "--env", "test", "--release-dir", dir, "--report", reportPath)
			tty, err := pty.Start(cmd)
			if err != nil {
				t.Fatal(err)
			}
			defer tty.Close()
			defer func() {
				if cmd.ProcessState == nil {
					cancel()
					_ = cmd.Wait()
				}
			}()
			r := bufio.NewReader(tty)
			prompt, err := r.ReadString(':')
			if err != nil || !strings.Contains(prompt, "Cassandra administrator password") {
				t.Fatalf("missing password prompt: %v", err)
			}
			if _, err := io.WriteString(tty, tc.input); err != nil {
				t.Fatal(err)
			}
			// Linux returns EIO when the slave closes, macOS returns EOF.
			out, _ := io.ReadAll(r)
			err = cmd.Wait()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != tc.code {
				t.Fatalf("expected exit %d, got %v", tc.code, err)
			}
			if left, err := filepath.Glob(filepath.Join(dir, ".preflight-*")); err != nil || len(left) != 0 {
				t.Fatalf("temporary reports after prompt: %v, %v", left, err)
			}
			raw, err := os.ReadFile(reportPath)
			if tc.code == 130 && !os.IsNotExist(err) || tc.code != 130 && err != nil {
				t.Fatalf("unexpected report after exit %d: %v", tc.code, err)
			}
			if bytes.Contains(raw, []byte("fixture-passphrase")) {
				t.Fatal("report contains password")
			}
			if bytes.Contains(out, []byte("fixture-passphrase")) {
				t.Fatal("terminal echoed the password")
			}
		})
	}
}

func TestUpgradePreflightFeatureFileWiresToSteps(t *testing.T) {
	t.Setenv("REPO_ROOT", "/synthetic/repo")
	t.Setenv("PREFLIGHT_INDEX_DIR", "/synthetic/index")
	for _, name := range []string{"NVCF_CLI", "PREFLIGHT_RELEASE_DIR", "PREFLIGHT_RULES", "CONTROL_KUBECONFIG", "COMPUTE_KUBECONFIG", "CLUSTER_NAME", "REGISTRATION_VALUES_DIR", "HELMFILE_ENV"} {
		t.Setenv(name, "/synthetic/"+name)
	}
	runner := newFakeRunner(nil)
	runner.respond = func(command string) (harness.Result, bool) {
		// The live runner executes argv directly, without an implicit shell.
		if strings.HasPrefix(command, "/bin/sh ") {
			return harness.Result{}, true
		}
		if strings.Contains(command, "/incomplete") {
			return harness.Result{ExitCode: 1, Stderr: "preflight rules: rule_version, target and guide are required"}, true
		}
		if strings.HasPrefix(command, "env CONTROL_KUBECONFIG=") && strings.Contains(command, "absent.conf") {
			return harness.Result{ExitCode: 4, Stderr: "installed-version unknown: missing upgrade receipt"}, true
		}
		if strings.Contains(command, "--report") {
			return harness.Result{ExitCode: 1, Stderr: "cannot write --report missing-directory/report.json: no such file or directory"}, true
		}
		if strings.Contains(command, "--phase window") {
			return harness.Result{ExitCode: 2, Stderr: "backups-present nats-drained missing in the backup directory"}, true
		}
		return harness.Result{ExitCode: 4, Stderr: `{"status":"unknown","id":"migration-ledger-clean","remedy":"Use --cassandra-password-stdin","hintURL":"https://docs.nvidia.com/nvcf/dev/release-notes/guide#ledger"}
{"status":"satisfied","id":"installed-version"}
{"status":"satisfied","id":"registration-file"}
{"unknownCount":1}`}, true
	}
	suite := newWiringSuite(t, runner)
	sc := steps.NewScenarioContext(suite)
	var out strings.Builder
	status := godog.TestSuite{
		Name:                "upgrade-preflight-wiring",
		ScenarioInitializer: func(ctx *godog.ScenarioContext) { steps.RegisterAll(ctx, sc) },
		Options:             &godog.Options{Format: "pretty", Paths: []string{mustResolveFeaturePath(t, "upgrade-preflight.feature")}, Strict: true, Output: &out},
	}.Run()
	if status != 0 {
		t.Fatalf("godog suite status = %d\n%s", status, out.String())
	}
	if !commandRanThatContains(runner.runs, "self-hosted upgrade preflight") {
		t.Fatal("upgrade preflight was not invoked")
	}
}
