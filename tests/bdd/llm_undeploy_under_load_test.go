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
	"os"
	"strings"
	"testing"

	"github.com/cucumber/godog"

	"nvcf-bdd/harness"
	"nvcf-bdd/steps"
)

const (
	llmUndeployReadyCommand = `kubectl --context k3d-ncp-local get pods --all-namespaces --selector function-id=function-1` +
		` -o jsonpath='{.items[*].status.conditions[?(@.type=="Ready")].status}'`
	llmUndeployLoadScript = "python3 /repo-root-placeholder/tests/bdd/scripts/llm-stream-load.py "
)

// llmUndeployUnderLoadResults answers the scenario's readiness poll and load
// script for function-1. The load result stands in for the script, whose own
// behavior TestLLMStreamLoadScript covers.
func llmUndeployUnderLoadResults(loadPassed bool) func(string) (harness.Result, bool) {
	return func(command string) (harness.Result, bool) {
		switch {
		case strings.Contains(command, " function invoke ") && strings.Contains(command, "bdd-llm-undeploy-under-load-ready"):
			return harness.Result{Stdout: `{"object":"chat.completion","choices":[{"message":{"content":"fixed 128-byte response"}}]}`}, true
		case command == llmUndeployReadyCommand:
			return harness.Result{Stdout: "True True"}, true
		case strings.HasPrefix(command, llmUndeployLoadScript) && loadPassed:
			return harness.Result{Stdout: "llm stream load passed: 40 responses, 0 incomplete, 0 unfinished, 12 overlapped the removal\n"}, true
		case strings.HasPrefix(command, llmUndeployLoadScript):
			return harness.Result{ExitCode: 1, Stderr: "llm stream load failed: 40 responses, 3 incomplete, 0 unfinished, 12 overlapped the removal\n"}, true
		}
		return harness.Result{}, false
	}
}

// llmUndeployScenario returns the undeploy-under-load scenario from the
// single-cluster feature, without the scenarios around it.
func llmUndeployScenario(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(mustResolveFeaturePath(t, "single-cluster-helmfile.feature"))
	if err != nil {
		t.Fatal(err)
	}
	_, scenario, found := strings.Cut(string(data), "\n    # LLM undeploy under load")
	scenario, _, ended := strings.Cut(scenario, "\n    # Proves the serve path")
	if !found || !ended || !strings.Contains(scenario, "    @llm-function-type @llm-undeploy-under-load\n") {
		t.Fatal("missing LLM undeploy-under-load scenario")
	}
	return "    # LLM undeploy under load" + scenario
}

func runLLMUndeployScenario(t *testing.T, runner *fakeRunner, tags string) (int, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("REPO_ROOT", "/repo-root-placeholder")
	t.Setenv("NVCF_CLI", "/usr/bin/nvcf-cli")
	t.Setenv("SAMPLE_NGC_ORG", "test-org")
	t.Setenv("SAMPLE_NGC_TEAM", "test-team")
	seedFunctionAPIKey(t, home)
	runner.results[`/usr/bin/nvcf-cli --config /repo-root-placeholder/tests/bdd/fixtures/nvcf-cli-local.yaml status --json`] = harness.Result{
		Stdout: `{"currentFunction":{"hasFunction":true,"functionId":"function-1","versionId":"version-1"}}`,
	}
	suite := newWiringSuite(t, runner)
	sc := steps.NewScenarioContext(suite)
	var out strings.Builder
	status := godog.TestSuite{
		Name:                "llm-undeploy-under-load",
		ScenarioInitializer: func(ctx *godog.ScenarioContext) { steps.RegisterAll(ctx, sc) },
		Options: &godog.Options{
			Format: "pretty", Output: &out, Strict: true, Tags: tags,
			FeatureContents: []godog.Feature{{Name: "undeploy", Contents: []byte("Feature: LLM undeploy under load\n" + llmUndeployScenario(t))}},
		},
	}.Run()
	return status, out.String()
}

// TestLLMUndeployUnderLoadScenarioRemovesOneOfTwoInstances checks that the
// scenario deploys two instances, removes one through a visible deploy update
// while the load runs, and fails when the load reports an incomplete response.
func TestLLMUndeployUnderLoadScenarioRemovesOneOfTwoInstances(t *testing.T) {
	runner := newFakeRunner(nil)
	runner.respond = llmUndeployUnderLoadResults(true)
	status, out := runLLMUndeployScenario(t, runner, "")
	if status != 0 {
		t.Fatalf("scenario failed:\n%s", out)
	}
	if !commandRanThatContainsAll(runner.runs, "function create --name bdd-llm-undeploy-under-load", "--function-type LLM") {
		t.Fatal("LLM function was not created")
	}
	if !commandRanThatContainsAll(runner.runs, "function deploy create", "--min-instances 2 --max-instances 2") {
		t.Fatal("function was not deployed with two instances")
	}
	if !commandRanThatContainsAll(runner.runs, llmUndeployLoadScript,
		"--body '{\"model\":\"function-1/openai-compatible-sample\"", `"stream":true`,
		`"x_load_tester_itl_ms":500`, `"x_load_tester_output_chunks":18`, "--expect-content bdd-undeploy-chunk ",
		"function deploy update --function-id function-1 --version-id version-1 --gpu H100 --instance-type NCP.GPU.H100_1x --min-instances 1 --max-instances 1",
		"--selector function-id=function-1", "--until-output True") {
		t.Fatal("load did not remove one instance of the selected function through deploy update")
	}
	if commandRanThatContains(runner.runs, `"inter_token_delay_ms"`) || commandRanThatContains(runner.runs, "--expect-content 128-byte") {
		t.Fatal("load body uses controls or content the openai-compatible sample does not implement")
	}
	if !commandRanThatContains(runner.runs, "function delete --deployment-only") {
		t.Fatal("function deployment cleanup was never invoked")
	}

	runner = newFakeRunner(nil)
	runner.respond = llmUndeployUnderLoadResults(false)
	if status, out := runLLMUndeployScenario(t, runner, ""); status == 0 {
		t.Fatalf("scenario passed with incomplete responses:\n%s", out)
	}
}

// TestLLMUndeployUnderLoadScenarioIsOptIn keeps the scenario away from stacks
// whose pinned Pylon predates the registration drain.
func TestLLMUndeployUnderLoadScenarioIsOptIn(t *testing.T) {
	t.Setenv(llmUndeployUnderLoadEnv, "")
	t.Setenv(sampleLLMDecisionsImageEnv, "nvcr.io/test-org/test-team/openai-compatible-decisions:test")
	runner := newFakeRunner(nil)
	if status, out := runLLMUndeployScenario(t, runner, singleClusterHelmfileTags()); status != 0 || len(runner.runs) != 0 {
		t.Fatalf("scenario ran without %s: status %d, commands %v\n%s", llmUndeployUnderLoadEnv, status, runner.runs, out)
	}
	t.Setenv(llmUndeployUnderLoadEnv, "1")
	if tags := singleClusterHelmfileTags(); tags != "~@capacity-recovery" {
		t.Fatalf("tags with %s set = %q, want only candidate capacity validation excluded", llmUndeployUnderLoadEnv, tags)
	}
}
