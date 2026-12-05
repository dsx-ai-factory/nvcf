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
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"nvcf-cli/internal/client"
	"nvcf-cli/internal/clusteragent"
	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/controlplaneprofile"
)

// isolateViperConfig preserves defaults and environment bindings as well as values.
// These tests mutate the package singleton and must not run in parallel.
func isolateViperConfig(t *testing.T) {
	t.Helper()
	original := viper.GetViper()
	viper.Reset()
	t.Cleanup(func() { *viper.GetViper() = *original })
}

func TestClusterUtilityDecodingAndNamespaceErrors(t *testing.T) {
	got, err := decodeBase64("Zml4dHVyZQ==")
	require.NoError(t, err)
	require.Equal(t, "fixture", got)
	_, err = decodeBase64("!")
	require.ErrorContains(t, err, "failed to decode")
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, fail := range []bool{false, true} {
		script := "#!/bin/sh\nexit 0\n"
		if fail {
			script = "#!/bin/sh\nexit 1\n"
		}
		require.NoError(t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0700))
		err = checkNamespaceExists(&client.Config{Debug: true}, "fixture")
		if fail {
			require.ErrorContains(t, err, "namespace 'fixture' does not exist")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestTelemetryRequestRejectsInvalidInputsBeforeConnecting(t *testing.T) {
	resetTelemetryFlags(t)
	for _, field := range []string{"provider", "protocol", "types", "name", "endpoint", "secret-file"} {
		t.Run(field, func(t *testing.T) {
			telemetryCreateFlags.provider = "GRAFANA_CLOUD"
			telemetryCreateFlags.protocol = "HTTP"
			telemetryCreateFlags.types = []string{"LOGS"}
			telemetryCreateFlags.name = "fixture"
			telemetryCreateFlags.endpoint = "https://otlp.fixture.invalid"
			telemetryCreateFlags.secret = `{"instanceId":"1","apiKey":"dummy"}`
			telemetryCreateFlags.secretFile = ""
			switch field {
			case "provider":
				telemetryCreateFlags.provider = "bad"
			case "protocol":
				telemetryCreateFlags.protocol = "bad"
			case "types":
				telemetryCreateFlags.types = []string{"bad"}
			case "name":
				telemetryCreateFlags.name = " "
			case "endpoint":
				telemetryCreateFlags.endpoint = " "
			case "secret-file":
				telemetryCreateFlags.secret = ""
				telemetryCreateFlags.secretFile = filepath.Join(t.TempDir(), "missing")
			}
			_, err := buildTelemetryRequest()
			require.Error(t, err)
		})
	}
}

func TestTelemetryCommandHTTPFailureBranches(t *testing.T) {
	const collection = "/v2/nvcf/telemetries"
	const details = collection + "/tel-1"
	for _, tc := range []struct {
		action       string
		wantRequests []string
		wantError    string
		httpFailure  bool
	}{
		{action: "create", wantRequests: []string{"POST " + collection}, wantError: "failed to create telemetry", httpFailure: true},
		{action: "list", wantRequests: []string{"GET " + collection}, wantError: "failed to list telemetries", httpFailure: true},
		{action: "get", wantRequests: []string{"GET " + details}, wantError: "failed to get telemetry", httpFailure: true},
		{action: "delete lookup", wantRequests: []string{"GET " + details}, wantError: "failed to get telemetry for confirmation", httpFailure: true},
		{action: "delete", wantRequests: []string{"DELETE " + details}, wantError: "failed to delete telemetry", httpFailure: true},
		{action: "update lookup", wantRequests: []string{"GET " + details}, wantError: "failed to get telemetry", httpFailure: true},
		{action: "update", wantRequests: []string{"GET " + details, "PUT /v2/nvcf/secrets/telemetries/tel-1"}, wantError: "failed to update telemetry secret", httpFailure: true},
		{action: "empty list", wantRequests: []string{"GET " + collection}},
		{action: "get json", wantRequests: []string{"GET " + details}},
		{action: "delete eof", wantRequests: []string{"GET " + details}, wantError: "failed to read confirmation"},
		{action: "secret read", wantError: "failed to read secret from file"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			resetTelemetryFlags(t)
			requests := make(chan string, 8)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.Method + " " + r.URL.Path
				w.Header().Set("Content-Type", "application/json")
				if tc.action == "empty list" {
					_, _ = w.Write([]byte(`{"telemetries":[]}`))
					return
				}
				if tc.action == "get json" || tc.action == "delete eof" || (tc.action == "update" && r.Method == http.MethodGet) {
					_, _ = w.Write([]byte(`{"telemetry":` + telemetryFixture + `}`))
					return
				}
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"fixture denied"}`))
			}))
			t.Cleanup(srv.Close)
			configureAdminTest(t, srv.URL)
			telemetryCreateFlags.provider = "GRAFANA_CLOUD"
			telemetryCreateFlags.protocol = "HTTP"
			telemetryCreateFlags.types = []string{"LOGS"}
			telemetryCreateFlags.name = "fixture"
			telemetryCreateFlags.endpoint = "https://otlp.fixture.invalid"
			telemetryCreateFlags.secret = `{"instanceId":"1","apiKey":"dummy"}`
			telemetryCreateFlags.secretFile = ""
			telemetrySecretFlags.secret = telemetryCreateFlags.secret
			telemetrySecretFlags.secretFile = ""
			telemetryDeleteFlags.force = tc.action == "delete"
			telemetryStdin = strings.NewReader("")
			var err error
			switch tc.action {
			case "create":
				err = runTelemetryCreate(&cobra.Command{}, nil)
			case "list", "empty list":
				err = runTelemetryList(&cobra.Command{}, nil)
			case "get", "get json":
				if tc.action == "get json" {
					withTelemetryJSONOutput(t)
				}
				err = runTelemetryGet(&cobra.Command{}, []string{"tel-1"})
			case "delete lookup", "delete", "delete eof":
				err = runTelemetryDelete(&cobra.Command{}, []string{"tel-1"})
			default:
				if tc.action == "secret read" {
					telemetrySecretFlags.secret = ""
					telemetrySecretFlags.secretFile = filepath.Join(t.TempDir(), "missing")
				}
				err = runTelemetryUpdateSecret(&cobra.Command{}, []string{"tel-1"})
			}
			var observed []string
			for len(requests) > 0 {
				observed = append(observed, <-requests)
			}
			assert.Equal(t, tc.wantRequests, observed)
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
			if tc.httpFailure {
				require.ErrorContains(t, err, "API error 403")
				require.ErrorContains(t, err, "fixture denied")
			} else if tc.action == "secret read" {
				require.ErrorIs(t, err, os.ErrNotExist)
			} else if tc.action == "delete eof" {
				require.ErrorIs(t, err, io.EOF)
			}
		})
	}
}

func TestClusterIdentityConfigurationErrorAndContext(t *testing.T) {
	old := loadClusterIdentityConfig
	t.Cleanup(func() { loadClusterIdentityConfig = old })
	sentinel := errors.New("fixture config failure")
	loadClusterIdentityConfig = func() (*client.Config, error) { return nil, sentinel }
	_, err := clusterIdentityConfig("fixture")
	require.ErrorIs(t, err, sentinel)
	_, _, _, err = fetchClusterIdentity(context.Background(), "fixture")
	require.ErrorIs(t, err, sentinel)
	loadClusterIdentityConfig = func() (*client.Config, error) { return &client.Config{}, nil }
	cfg, err := clusterIdentityConfig("fixture")
	require.NoError(t, err)
	require.Equal(t, "fixture", cfg.KubeContext)
}

func TestControlPlaneProfileInputFailures(t *testing.T) {
	configureAdminTest(t, "http://127.0.0.1:1")
	ok, err := shouldSourceControlPlaneRootCA("", "local")
	require.NoError(t, err)
	require.True(t, ok)
	domain, err := loadControlPlaneStackDomain("", "local")
	require.NoError(t, err)
	require.Empty(t, domain)
	for _, content := range []string{"[", "directory"} {
		stack := t.TempDir()
		env := filepath.Join(stack, "environments")
		require.NoError(t, os.MkdirAll(env, 0700))
		p := filepath.Join(env, "base.yaml")
		if content == "directory" {
			require.NoError(t, os.Mkdir(p, 0700))
		} else {
			require.NoError(t, os.WriteFile(p, []byte(content), 0600))
		}
		_, err = loadControlPlaneStackDomain(stack, "local")
		require.Error(t, err)
		_, err = shouldSourceControlPlaneRootCA(stack, "local")
		require.Error(t, err)
		_, err = writeControlPlaneProfile(controlPlaneProfileWriteRequest{StackPath: stack, Env: "local"})
		require.Error(t, err)
		_, err = writeControlPlaneProfile(controlPlaneProfileWriteRequest{StackPath: stack, StackDomain: "fixture", Env: "local", SourceRootCA: true})
		require.Error(t, err)
	}
	old := fetchControlPlaneRootCAPEM
	t.Cleanup(func() { fetchControlPlaneRootCAPEM = old })
	fetchControlPlaneRootCAPEM = func(context.Context, string) (string, error) { return "", errors.New("fixture root CA") }
	_, err = writeControlPlaneProfile(controlPlaneProfileWriteRequest{StackDomain: "fixture", SourceRootCA: true})
	require.ErrorContains(t, err, "fixture root CA")
	_, err = writeControlPlaneProfile(controlPlaneProfileWriteRequest{StackDomain: "fixture", RootCAPEM: "bad certificate"})
	require.ErrorContains(t, err, "fingerprinting")
	require.Empty(t, hostnameFromURL("%"))
	require.Equal(t, "localhost", domainFromHost(""))
	require.Equal(t, "fixture", domainFromHost("fixture"))
	for _, pair := range [][2]string{{"NVCF_ICMS_URL", "http://sis.fixture"}, {"NVCF_SIS_URL", "http://sis.fixture"}} {
		t.Run(pair[0], func(t *testing.T) {
			t.Setenv("NVCF_ICMS_URL", "")
			t.Setenv("NVCF_SIS_URL", "")
			t.Setenv(pair[0], pair[1])
			require.Equal(t, pair[1], resolveProfileICMSURL("", "local", ""))
		})
	}
	for _, key := range []string{"NVCF_BASE_GRPC_URL", "NVCF_GRPC_URL"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("NVCF_BASE_GRPC_URL", "")
			t.Setenv(key, "grpc.fixture:443")
			require.Equal(t, "grpc.fixture:443", resolveProfileGatewayGRPCURL("local", ""))
		})
	}
	viper.Set("base_http_url", "http://api.fixture:8080")
	viper.Set("icms_url", "")
	require.NotEmpty(t, resolveProfileICMSURL("", "local", ""))
	require.NotEmpty(t, controlPlaneRootPKIPath())
	require.Equal(t, "fixture", controlPlaneRootCAOpenBaoConfig("fixture").KubeContext)
}

type fixtureBrokenReader struct{}

func (fixtureBrokenReader) Read([]byte) (int, error) { return 0, errors.New("fixture input failure") }

func TestMaintenanceCommandConstructionAndConfirmationFailures(t *testing.T) {
	old := newAgentMaintainer
	t.Cleanup(func() { newAgentMaintainer = old })
	resetMaintenanceFlags(t)
	for _, action := range []string{"drain", "kill", "kill all"} {
		for _, mode := range []string{"factory", "resolve", "read", "mismatch"} {
			t.Run(action+"/"+mode, func(t *testing.T) {
				fake := &fakeMaintainer{killResult: &clusteragent.KillResult{Affected: []clusteragent.KilledRequest{{Name: "fixture"}}}}
				if mode == "resolve" {
					fake.resolveErr = errors.New("fixture resolution")
				}
				newAgentMaintainer = func(*cobra.Command) (clusteragent.AgentMaintainer, error) {
					if mode == "factory" {
						return nil, errors.New("fixture factory")
					}
					return fake, nil
				}
				cmd := &cobra.Command{}
				cmd.SetIn(fixtureBrokenReader{})
				cmd.SetOut(io.Discard)
				cmd.SetErr(io.Discard)
				cmd.Flags().String(flagExpectClusterID, "", "")
				if mode == "mismatch" {
					require.NoError(t, cmd.Flags().Set(flagExpectClusterID, "different"))
				}
				var err error
				switch action {
				case "drain":
					err = runDrainCommon(cmd, true)
				case "kill":
					err = runClusterAgentKillFunction(cmd, []string{"f", "v"})
				case "kill all":
					err = runClusterAgentKillAll(cmd, nil)
				}
				require.Error(t, err)
			})
		}
	}
	cmd := &cobra.Command{}
	cmd.SetIn(fixtureBrokenReader{})
	cmd.SetOut(io.Discard)
	_, err := confirmSimple(cmd, "fixture", false)
	require.Error(t, err)
	_, err = confirmTypeIn(cmd, "fixture", "cluster", "", false)
	require.Error(t, err)
	sentinel := errors.New("fixture failure")
	require.ErrorIs(t, finishDrain(cmd, nil, true, sentinel), sentinel)
	require.ErrorIs(t, finishKill(cmd, nil, sentinel), sentinel)
	var output bytes.Buffer
	cmd.SetOut(&output)
	printDrainResult(cmd, &clusteragent.DrainResult{ConfigChanged: false}, true)
	require.Contains(t, output.String(), "no change")
	printDrainResult(cmd, &clusteragent.DrainResult{ConfigChanged: true, RolloutComplete: true}, true)
	require.Contains(t, output.String(), "rollout complete")
	printKillResult(cmd, &clusteragent.KillResult{Reason: "fixture reason"})
	require.Contains(t, output.String(), "fixture reason")
}

func TestFunctionConfigValidationAndConversionErrors(t *testing.T) {
	oldCreate, oldUpdate := createFlags, updateFlags
	t.Cleanup(func() { createFlags, updateFlags = oldCreate, oldUpdate })
	for _, cfg := range []*CreateConfig{{}, {Name: "fixture"}, {Name: "fixture", InferenceURL: "/infer"}} {
		require.Error(t, validateCreateConfig(cfg))
	}
	for _, cfg := range []*UpdateConfig{{}, {FunctionID: "f"}} {
		require.Error(t, validateUpdateConfig(cfg))
	}
	_, err := parsePerAccountPriorities(make([]string, 65))
	require.Error(t, err)
	_, err = parseLLMModelStrings([]string{"bad"})
	require.Error(t, err)
	for _, field := range []string{"llm-model", "resources"} {
		cmd := &cobra.Command{}
		cmd.Flags().StringArray(field, nil, "")
		require.NoError(t, cmd.Flags().Set(field, "bad"))
		createFlags.inputFile = ""
		createFlags.llmModels = []string{"bad"}
		createFlags.resources = []string{"bad"}
		_, err = loadCreateConfig(cmd)
		require.Error(t, err)
	}
	cmd := &cobra.Command{}
	cmd.Flags().String("function-id", "", "")
	cmd.Flags().String("version-id", "", "")
	cmd.Flags().StringSlice("tags", nil, "")
	require.NoError(t, cmd.Flags().Set("function-id", "f"))
	require.NoError(t, cmd.Flags().Set("version-id", "v"))
	require.NoError(t, cmd.Flags().Set("tags", "fixture"))
	updateFlags.inputFile = ""
	updateFlags.functionID = "f"
	updateFlags.versionID = "v"
	updateFlags.tags = []string{"fixture"}
	cfg, err := loadUpdateConfig(cmd)
	require.NoError(t, err)
	require.Equal(t, "f", cfg.FunctionID)
	require.Equal(t, "v", cfg.VersionID)
	require.Equal(t, []string{"fixture"}, cfg.Tags)
	cmd.Flags().StringArray("llm-model-update", nil, "")
	require.NoError(t, cmd.Flags().Set("llm-model-update", "bad"))
	updateFlags.llmModelUpdates = []string{"bad"}
	_, err = loadUpdateConfig(cmd)
	require.Error(t, err)
	for _, field := range []string{"Models", "Resources", "Secrets", "Priority"} {
		input := &CreateConfig{}
		switch field {
		case "Models":
			input.Models = []ArtifactConfig{{Name: "fixture", LLMConfig: &LLMConfigInput{}}}
		case "Resources":
			input.Resources = []ArtifactConfig{{Name: "fixture", LLMConfig: &LLMConfigInput{}}}
		case "Secrets":
			input.Secrets = []interface{}{"bad"}
		case "Priority":
			input.LLMInvocationConfig = &LLMInvocationConfigInput{Priority: &PriorityInput{PerAccountPriority: map[string]uint32{"account": 1}}}
		}
		_, _, err = buildCreateFunctionRequest(input)
		require.Error(t, err, field)
	}
	require.NotNil(t, rateLimitToClient(&CreateConfig{RateLimit: "10"}))
	require.NotNil(t, telemetriesToClient(&CreateConfig{LogsTelemetryId: "logs"}))
	require.Equal(t, "OPENAI", createAPIBodyFormat("OPENAI"))
	require.Error(t, writeJSONFile(filepath.Join(t.TempDir(), "bad.json"), make(chan int)))
	require.Error(t, validateInvokeConfig(&InvokeConfig{FunctionID: "f", VersionID: "v"}, false))
}

func TestComputePlaneLocalInputAndHandoffFailures(t *testing.T) {
	resetComputePlaneFlags(t)
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	computePlaneRegisterProfile = ""
	computePlaneRegisterClusterName = ""
	require.Error(t, runSelfHostedComputePlaneRegister(cmd, nil))
	computePlaneRegisterProfile = "fixture"
	require.Error(t, validateComputePlaneRegisterFlags())
	for _, body := range []string{"missing", "[", "{}"} {
		path := filepath.Join(t.TempDir(), "values")
		if body != "missing" {
			require.NoError(t, os.WriteFile(path, []byte(body), 0600))
		}
		computePlaneInstallValues = path
		computePlaneInstallClusterName = ""
		require.Error(t, runSelfHostedComputePlaneInstall(cmd, nil))
	}
	_, _, err := registrationValuesDir(filepath.Join(t.TempDir(), "missing"), "fixture")
	require.ErrorContains(t, err, "reading values file")
	values := filepath.Join(t.TempDir(), "values.yaml")
	require.NoError(t, os.WriteFile(values, []byte("clusterName: fixture\n"), 0600))
	t.Run("temp directory failure", func(t *testing.T) {
		t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
		_, _, err = registrationValuesDir(values, "fixture")
		require.ErrorContains(t, err, "staging values file")
	})
	computePlaneInstallValues = values
	selfHostedComputePlaneStack = filepath.Join(t.TempDir(), "missing")
	require.Error(t, runSelfHostedComputePlaneInstall(cmd, nil))
	stack := writeComputePlaneStackAt(t, t.TempDir())
	selfHostedComputePlaneStack = stack
	resolveSelfHostedHelmRuntimeMode = func(context.Context) (selfhosted.HelmRuntimeMode, error) { return "", errors.New("fixture runtime") }
	require.ErrorContains(t, runSelfHostedComputePlaneInstall(cmd, nil), "fixture runtime")
	computePlaneRegisterOutput = filepath.Join(t.TempDir(), "values.yaml")
	handoff, err := prepareComputePlaneRegisterHandoff(cmd, "fixture")
	require.NoError(t, err)
	require.Equal(t, computePlaneRegisterOutput, handoff.ValuesPath)
	selfHostedComputePlaneStack = t.TempDir()
	_, err = prepareComputePlaneRegisterHandoff(cmd, "fixture")
	require.Error(t, err)
	selfHostedComputePlaneStack = filepath.Join(t.TempDir(), "missing")
	_, err = prepareComputePlaneRegisterHandoff(cmd, "fixture")
	require.Error(t, err)
	_, _, err = loadControlPlaneProfileForComputeRegister(filepath.Join(t.TempDir(), "missing"), "fixture")
	require.Error(t, err)
	require.Empty(t, inferClusterNameFromValuesPath("README"))
	require.Equal(t, "''", shellQuote(""))
	for _, key := range []string{"NVCF_ICMS_URL", "NVCF_SIS_URL"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("NVCF_ICMS_URL", "")
			t.Setenv("NVCF_SIS_URL", " ")
			t.Setenv(key, "http://sis.fixture")
			require.Equal(t, "http://sis.fixture", computePlaneRegisterICMSURL(controlplaneprofile.ControlPlaneProfile{}, selfhosted.ControlPlaneProfileEndpointScopeSelection{}))
		})
	}
	require.Equal(t, selfhosted.HelmRuntimeHelm3Legacy, helmRuntimeModeFromPreflightResults(nil))
	require.Equal(t, selfhosted.HelmRuntimeHelm3Legacy, helmRuntimeModeFromPreflightResults([]selfhosted.CheckResult{{ID: "local-host-tools-helm-runtime", Passed: true, Detail: "unknown"}}))
}

func TestAPIKeyCommandsEmptyStateAndLocalStorageFailures(t *testing.T) {
	for _, mode := range []string{"show empty", "show corrupt", "clear empty", "clear empty json", "clear corrupt", "clear save failure", "generate invalid duration", "generate save failure", "refresh save failure", "refresh denied", "refresh corrupt"} {
		t.Run(mode, func(t *testing.T) {
			resetApikeyFlags(t)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "refresh denied" {
					w.WriteHeader(403)
					return
				}
				if r.URL.Path == "/v1/admin/keys" {
					_, _ = w.Write([]byte(`{"value":"fixture-token","expires_at":"` + time.Now().Add(time.Hour).UTC().Format(time.RFC3339) + `"}`))
					return
				}
				_, _ = w.Write([]byte(`{"value":"fixture-key"}`))
			}))
			defer srv.Close()
			configureApikeyTest(t, srv.URL)
			configureAdminTest(t, srv.URL)
			t.Setenv("api_keys_admin_service_url", srv.URL)
			path := filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state")
			clearForceBefore := clearForce
			t.Cleanup(func() { clearForce = clearForceBefore })
			clearForce = true
			if strings.Contains(mode, "corrupt") {
				require.NoError(t, os.WriteFile(path, []byte("{"), 0600))
			}
			if strings.Contains(mode, "save failure") {
				GetStateManagerForCurrentCommand().GetState().APIKey = "dummy-key"
				require.NoError(t, SaveStateForCurrentCommand())
				require.NoError(t, os.Mkdir(path+".tmp", 0700))
			}
			if mode == "clear empty json" {
				withTelemetryJSONOutput(t)
			}
			var err error
			switch {
			case strings.HasPrefix(mode, "show"):
				err = runShowAPIKey(nil, nil)
			case strings.HasPrefix(mode, "clear"):
				err = runClearAPIKey(nil, nil)
			case strings.HasPrefix(mode, "generate"):
				apikeyFor = "function"
				apikeyScopes = nil
				apikeyValidate = false
				apikeyExpiresIn = "24h"
				if mode == "generate invalid duration" {
					apikeyExpiresIn = "invalid"
				}
				err = runAPIKeyGenerate(nil, nil)
			default:
				err = runRefresh(nil, nil)
			}
			if mode == "clear save failure" || mode == "generate invalid duration" || mode == "refresh denied" || mode == "refresh corrupt" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAPIKeyClearAllEmptyAndLaterIssuerFailures(t *testing.T) {
	for _, mode := range []string{"empty", "empty json", "task list denied", "event list denied"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if (mode == "task list denied" && calls == 2) || (mode == "event list denied" && calls == 3) {
					w.WriteHeader(403)
					return
				}
				_, _ = w.Write([]byte(`{"keys":[]}`))
			}))
			defer srv.Close()
			configureApikeyTest(t, srv.URL)
			configureAdminTest(t, srv.URL)
			if mode == "empty json" {
				withTelemetryJSONOutput(t)
			}
			err := runClearAllAPIKeys(nil, []string{"fixture-owner"})
			if strings.Contains(mode, "denied") {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRegisteredClusterListRenderingAndConfigurationErrors(t *testing.T) {
	for _, mode := range []string{"human", "empty", "denied", "json writer", "no auth", "invalid client"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "denied" {
					w.WriteHeader(403)
					return
				}
				if mode == "empty" {
					_, _ = w.Write([]byte(`[]`))
					return
				}
				_, _ = w.Write([]byte(`[{"clusterId":"id","clusterName":"name","clusterStatus":"Ready","nvcaVersion":"1.0"}]`))
			}))
			defer server.Close()
			configureAdminTest(t, server.URL)
			cmd := &cobra.Command{}
			cmd.Flags().String(clusterFlagNcaID, "fixture", "")
			cmd.Flags().String("icms-url", server.URL, "")
			cmd.SetOut(io.Discard)
			if mode == "no auth" {
				viper.Set("token", "")
				viper.Set("api_key", "")
				viper.Set("oauth2_client_id", "")
				viper.Set("oauth2_client_secret", "")
			}
			if mode == "invalid client" {
				viper.Set("grpc_url", "passthrough:///")
				viper.Set("base_grpc_url", "passthrough:///")
			}
			if mode == "json writer" {
				withTelemetryJSONOutput(t)
				cmd.SetOut(fixtureBrokenWriter{})
			}
			err := runClusterListRegistered(cmd, nil)
			if mode == "human" || mode == "empty" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

type fixtureBrokenWriter struct{}

func (fixtureBrokenWriter) Write([]byte) (int, error) { return 0, errors.New("fixture writer failure") }

func TestDumpOutputFailuresRemainVisible(t *testing.T) {
	resetDumpFlags(t)
	for _, mode := range []string{"archive open", "directory", "output open"} {
		t.Run(mode, func(t *testing.T) {
			dumpBundle = ""
			dumpOutputFile = ""
			cmd := &cobra.Command{}
			cmd.SetOut(io.Discard)
			switch mode {
			case "archive open":
				dumpBundle = filepath.Join(t.TempDir(), "missing", "bundle.tar.gz")
			case "directory":
				dumpBundle = filepath.Join(t.TempDir(), "file")
				require.NoError(t, os.WriteFile(dumpBundle, []byte("fixture"), 0600))
			case "output open":
				dumpOutputFile = filepath.Join(t.TempDir(), "missing", "output")
			}
			require.Error(t, writeDump(cmd, sampleDump(true)))
		})
	}
}

func TestClusterValidatorCommandFailures(t *testing.T) {
	old := newAgentValidator
	t.Cleanup(func() { newAgentValidator = old })
	for _, mode := range []string{"factory", "validate", "deployment", "failed deployment"} {
		t.Run(mode, func(t *testing.T) {
			fake := &fakeValidator{}
			switch mode {
			case "validate":
				fake.err = errors.New("fixture validate")
			case "deployment":
				fake.deployErr = errors.New("fixture deploy")
			case "failed deployment":
				fake.deployResult = &clusteragent.DeploymentValidation{Checks: []clusteragent.CheckResult{{Name: "fixture", Status: clusteragent.CheckFailed}}}
			}
			newAgentValidator = func(*cobra.Command) (clusteragent.AgentValidator, error) {
				if mode == "factory" {
					return nil, errors.New("fixture factory")
				}
				return fake, nil
			}
			cmd := &cobra.Command{}
			cmd.SetOut(io.Discard)
			if mode == "factory" || mode == "validate" {
				require.Error(t, runClusterAgentValidate(cmd, nil))
			}
			if mode != "validate" {
				require.Error(t, runClusterAgentValidateDeployment(cmd, []string{"f", "v"}))
			}
		})
	}
}

func TestRelativePathResolutionWhenWorkingDirectoryWasRemoved(t *testing.T) {
	resetComputePlaneFlags(t)
	cwd, err := os.Getwd()
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.Chdir(dir))
	t.Cleanup(func() { require.NoError(t, os.Chdir(cwd)) })
	require.NoError(t, os.Remove(dir))
	require.Empty(t, localStackBinDir("relative"))
	require.Equal(t, "relative", resolveConfigFilePath("relative"))
	computePlaneInstallValues = "values"
	require.ErrorContains(t, runSelfHostedComputePlaneInstall(&cobra.Command{}, nil), "resolving values path")
	// An absolute stack remains readable; only the requested relative output fails.
	selfHostedComputePlaneStack = writeComputePlaneStackAt(t, t.TempDir())
	computePlaneRegisterOutput = "relative.yaml"
	_, err = prepareComputePlaneRegisterHandoff(&cobra.Command{}, "fixture")
	require.ErrorContains(t, err, "resolving output path")
}

func TestControlPlaneRootCALoaderUsesFixtureKubectl(t *testing.T) {
	original := fetchControlPlaneRootCAPEM
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, mode := range []string{"certificate", "missing", "failure"} {
		body := "{\"data\":{\"certificate\":\"-----BEGIN CERTIFICATE-----\\nMIIB\\n-----END CERTIFICATE-----\\n\"}}"
		status := "200"
		if mode == "missing" {
			body = `{"errors":["no handler for route"]}`
			status = "404"
		}
		script := "#!/bin/sh\nprintf '%s\\n' '" + body + "' '__NVCF_HTTP_STATUS__:" + status + "' '__NVCF_HTTP_CONTENT_TYPE__:application/json'\n"
		if mode == "failure" {
			script = "#!/bin/sh\nexit 7\n"
		}
		require.NoError(t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0700))
		pem, err := original(context.Background(), "fixture")
		switch mode {
		case "certificate":
			require.NoError(t, err)
			require.Contains(t, pem, "BEGIN CERTIFICATE")
		case "missing":
			require.NoError(t, err)
			require.Empty(t, pem)
		default:
			require.Error(t, err)
		}
	}
}

func TestAPIKeyCommandsRejectMissingAuthBeforeNetwork(t *testing.T) {
	for _, action := range []string{"generate", "list", "delete", "revoke", "clear all"} {
		t.Run(action, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				w.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(server.Close)
			configureAdminTest(t, server.URL)
			resetApikeyFlags(t)
			apikeyExpiresIn = "1h"
			apikeyFor = "function"
			viper.Set("token", "")
			viper.Set("api_key", "")
			var err error
			switch action {
			case "generate":
				err = runAPIKeyGenerate(nil, nil)
			case "list":
				err = runListAPIKeys(nil, nil)
			case "delete":
				err = runDeleteAPIKey(nil, []string{"fixture"})
			case "revoke":
				err = runRevokeAPIKey(nil, []string{"fixture"})
			case "clear all":
				err = runClearAllAPIKeys(nil, nil)
			}
			require.ErrorContains(t, err, "missing authentication credentials")
			assert.Zero(t, requests, "missing credentials must be rejected before any request")
		})
	}
}

func TestDeleteCommandPositionalIDsAndCorruptStateFailures(t *testing.T) {
	old := deleteFlags
	t.Cleanup(func() { deleteFlags = old })
	for _, mode := range []string{"corrupt state", "missing input", "positional no auth", "positional bad client"} {
		t.Run(mode, func(t *testing.T) {
			configureAdminTest(t, "http://127.0.0.1:1")
			deleteFlags.inputFile = ""
			deleteFlags.functionID = ""
			deleteFlags.versionID = ""
			var args []string
			switch mode {
			case "corrupt state":
				require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state"), []byte("{"), 0600))
			case "missing input":
				deleteFlags.inputFile = filepath.Join(t.TempDir(), "missing")
			case "positional no auth":
				args = []string{"f", "v"}
				viper.Set("token", "")
				viper.Set("api_key", "")
			case "positional bad client":
				args = []string{"f", "v"}
				viper.Set("grpc_url", "passthrough:///")
				viper.Set("base_grpc_url", "passthrough:///")
			}
			require.Error(t, runDelete(&cobra.Command{}, args))
		})
	}
	env := containerEnvironmentToClient([]ContainerEnvironmentEntry{{Key: "FIXTURE", Value: "value"}})
	require.Len(t, env, 1)
	require.Equal(t, "FIXTURE", env[0].Key)
}

func TestViperFixtureCleanupPreservesFlagAndEnvironmentBindings(t *testing.T) {
	isolateViperConfig(t)
	command := &cobra.Command{}
	command.Flags().String("fixture-image", "", "")
	require.NoError(t, viper.BindPFlag("fixture_image", command.Flags().Lookup("fixture-image")))
	require.NoError(t, viper.BindEnv("fixture_region", "NVCF_UT_FIXTURE_REGION"))
	viper.SetDefault("fixture_default", "default-value")
	t.Setenv("NVCF_UT_FIXTURE_REGION", "before")

	t.Run("isolated configuration", func(t *testing.T) {
		isolateViperConfig(t)
		viper.Set("fixture_image", "isolated-value")
		viper.Set("fixture_region", "isolated-region")
		require.Equal(t, "isolated-value", viper.GetString("fixture_image"))
	})

	require.NoError(t, command.Flags().Set("fixture-image", "new-image"))
	t.Setenv("NVCF_UT_FIXTURE_REGION", "after")
	require.Equal(t, "new-image", viper.GetString("fixture_image"), "cleanup must retain flag bindings without installing old defaults as overrides")
	require.Equal(t, "after", viper.GetString("fixture_region"), "cleanup must retain live environment bindings")
	require.Equal(t, "default-value", viper.GetString("fixture_default"))
}
