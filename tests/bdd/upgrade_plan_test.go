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
	"strings"
	"testing"

	"github.com/cucumber/godog"
	"nvcf-bdd/harness"
	"nvcf-bdd/steps"
)

// TestUpgradePlan exercises the actual CLI. No cluster setup or cleanup applies.
func TestUpgradePlan(t *testing.T) {
	suite := newPlanSuite(t)
	t.Setenv("HOME", t.TempDir())
	runPlanFeature(t, suite, "upgrade-plan")
}

// TestWebUpgradePlanner compares downloads from a running Fern page with the CLI.
func TestWebUpgradePlanner(t *testing.T) {
	t.Setenv("BDD_PLAN_DIR", t.TempDir())
	runPlanFeature(t, newPlanSuite(t), "upgrade-planner")
}

func newPlanSuite(t *testing.T) *harness.Suite {
	t.Helper()
	if testing.Short() {
		t.Skip("live upgrade planning skipped under -short")
	}
	suite, err := harness.NewCLISuite(t)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := suite.Teardown(); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("KUBECONFIG", "")
	t.Setenv("NVCF_TOKEN", "")
	t.Setenv("NVCF_API_KEY", "")
	return suite
}

func TestUpgradePlanFeatureFileWiresToSteps(t *testing.T) {
	t.Setenv("NVCF_CLI", "/synthetic/nvcf-cli")
	t.Setenv("REPO_ROOT", "/synthetic")
	runner := newFakeRunner(nil)
	runner.respond = func(command string) (harness.Result, bool) {
		if !strings.Contains(command, "self-hosted upgrade plan") {
			return harness.Result{}, false
		}
		switch {
		case strings.Contains(command, "--from 1.0.1 --to 1.1.1"):
			return harness.Result{Stdout: "Required upgrade stops: 1\n1.0.1 -> [STOP] 1.0.4 -> 1.1.1\n" +
				"Transition 1 of 2: Upgrade 1.0.1 to 1.0.4\nProcedure: https://docs.nvidia.com/nvcf/release-notes/1-0-2-to-1-0-4-upgrade\n" +
				"[STOP] Required upgrade stop: 1.0.4\n" +
				"requires the 1.0.4 baseline\nComplete these checks before Transition 2\n" +
				"Completion checks (pending)\n[PENDING]\nTransition 2 of 2: Upgrade 1.0.4 to 1.1.1\n" +
				"Procedure: https://docs.nvidia.com/nvcf/release-notes/1-0-4-to-1-1-1-upgrade#choose-your-upgrade-path"}, true
		case strings.Contains(command, "--output markdown"):
			return harness.Result{Stdout: "# Upgrade plan\n[Transition 1 of 1: Upgrade 1.1.0 to 1.1.1]" +
				"(https://docs.nvidia.com/nvcf/release-notes/1-1-0-to-1-1-1-upgrade#choose-your-upgrade-path)\nCompletion checks (pending)"}, true
		case strings.Contains(command, "--catalog"):
			return harness.Result{Stdout: "Catalog override\nStack update order"}, true
		case strings.Contains(command, "--to 1.1.1 --output text"):
			return harness.Result{Stdout: "Required upgrade stops: 0\n1.0.4 -> 1.1.1"}, true
		case strings.Contains(command, "--to 1.1.0 --output text"):
			return harness.Result{ExitCode: 7, Stdout: "Status: no-path"}, true
		}
		result := harness.Result{}
		status, detail := "planned", "pending"
		switch {
		case strings.Contains(command, "--from unknown"):
			result.ExitCode, status, detail = 6, "invalid-input", "newer nvcf-cli"
		case strings.Contains(command, "--to 1.0.4"):
			result.ExitCode, status, detail = 6, "invalid-input", "precedes"
		case strings.Contains(command, "--to 1.1.0"):
			result.ExitCode, status, detail = 7, "no-path", "No declared"
		case strings.Contains(command, "--from 1.1.1"):
			status, detail = "no-change", "No upgrade"
		}
		result.Stdout = `{"status":"` + status + `","catalog_version":"test","digest":"sha256:fake","message":"` + detail + `"}`
		return result, true
	}
	runPlanFeature(t, newWiringSuite(t, runner), "upgrade-plan")
	if !commandRanThatContains(runner.runs, "self-hosted upgrade plan") {
		t.Fatal("plan command was not invoked")
	}
}

func TestWebUpgradePlannerFeatureFileWiresToSteps(t *testing.T) {
	t.Setenv("NVCF_UPGRADE_PLANNER_URL", "https://example.org/upgrade-planner")
	t.Setenv("BDD_PLAN_DIR", t.TempDir())
	t.Setenv("NVCF_CLI", "/synthetic/nvcf-cli")
	runner := newFakeRunner(nil)
	runner.respond = func(command string) (harness.Result, bool) {
		var out string
		switch {
		case strings.Contains(command, "--from 1.0.1 --to 1.1.1 --collapse-first --download"):
			out = "Path: 1.0.1 -> 1.0.4 -> 1.1.1\nSections: Transition 1 / Required upgrade stop at 1.0.4 / Transition 2\n" +
				"Initially open: true, false\nAfter Enter: false, false\nComplete these checks before Transition 2.\n" +
				"The 1.1.1 procedure for the 1.0 series requires the 1.0.4 baseline.\n" +
				"PENDING Verify the existing function response, secret access and queue progress\n" +
				"nvcf-cli self-hosted upgrade plan --from 1.0.1 --to 1.1.1"
		case strings.Contains(command, "cmp cli.md upgrade-plan.md"):
			out = "true"
		case strings.Contains(command, "--from 1.0.4 --to 1.1.1"):
			out = "Path: 1.0.4 -> 1.1.1\n0 required upgrade stops"
		case strings.Contains(command, "--from 1.0.4 --to 1.1.0"):
			out = "no-path"
		case strings.Contains(command, "--from 1.1.1 --to 1.1.1"):
			out = "no-change"
		case strings.Contains(command, "--from 1.1.1 --to 1.0.4"):
			out = "invalid-input"
		default:
			return harness.Result{}, false
		}
		return harness.Result{Stdout: out}, true
	}
	runPlanFeature(t, newWiringSuite(t, runner), "upgrade-planner")
	if !commandRanThatContains(runner.runs, "node tests/bdd/scripts/upgrade-planner.cjs") ||
		!commandRanThatContains(runner.runs, "cli.json upgrade-plan.json") {
		t.Fatal("missing browser command or CLI comparison")
	}
}

func runPlanFeature(t *testing.T, suite *harness.Suite, feature string) {
	t.Helper()
	sc := steps.NewScenarioContext(suite)
	var out strings.Builder
	status := godog.TestSuite{
		Name:                feature,
		ScenarioInitializer: func(ctx *godog.ScenarioContext) { steps.RegisterAll(ctx, sc) },
		Options:             &godog.Options{Format: "pretty", Paths: []string{mustResolveFeaturePath(t, feature+".feature")}, Strict: true, Output: &out},
	}.Run()
	if status != 0 {
		t.Fatalf("%s status = %d\n%s", feature, status, out.String())
	}
}
