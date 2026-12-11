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
	"encoding/json"
	"errors"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"io"
	corev1 "k8s.io/api/core/v1"
	apiextclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apiextfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"net/http"
	"net/http/httptest"
	"nvcf-cli/internal/client"
	"nvcf-cli/internal/clusteragent"
	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/progress"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeploymentUpdateFlagsOverrideEachIdentityField(t *testing.T) {
	previous := deployUpdateFlags
	t.Cleanup(func() { deployUpdateFlags = previous })
	deployUpdateFlags.inputFile = ""
	deployUpdateFlags.functionID = "fixture-f"
	deployUpdateFlags.versionID = "fixture-v"
	deployUpdateFlags.gpu = "H100"
	deployUpdateFlags.instanceType = "fixture-gpu"
	command := &cobra.Command{}
	for _, name := range []string{"function-id", "version-id", "gpu", "instance-type"} {
		command.Flags().String(name, "", "")
		require.NoError(t, command.Flags().Set(name, "fixture"))
	}
	config, err := loadDeployUpdateConfig(command)
	require.NoError(t, err)
	require.Equal(t, "fixture-f", config.FunctionID)
	require.Equal(t, "fixture-v", config.VersionID)
	require.Equal(t, "H100", config.GPU)
	require.Equal(t, "fixture-gpu", config.InstanceType)
	deployUpdateFlags.inputFile = filepath.Join(t.TempDir(), "missing.json")
	require.ErrorContains(t, runDeployUpdate(&cobra.Command{}, nil), "failed to read input file")
	deployUpdateFlags.inputFile = ""
	deployUpdateFlags.functionID = ""
	require.ErrorContains(t, runDeployUpdate(&cobra.Command{}, nil), "function ID is required")
}
func TestDeploymentCreationRejectsAbsentIDsWithCorruptState(t *testing.T) {
	for _, functionID := range []string{"", "fixture-function"} {
		t.Run(functionID, func(t *testing.T) {
			isolateViperConfig(t)
			configureAdminTest(t, "http://127.0.0.1:1")
			previous := deployFlags
			t.Cleanup(func() { deployFlags = previous })
			input := filepath.Join(t.TempDir(), "input.json")
			body, _ := json.Marshal(map[string]any{"functionId": functionID, "deploymentSpecifications": []any{map[string]any{"gpu": "H100", "instanceType": "fixture", "minInstances": 1, "maxInstances": 1}}})
			require.NoError(t, os.WriteFile(input, body, 0600))
			deployFlags.inputFile = input
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state"), []byte("{"), 0600))
			want := "function ID is required"
			if functionID != "" {
				want = "version ID is required"
			}
			require.ErrorContains(t, runDeployCreate(&cobra.Command{}, nil), want)
		})
	}
}
func TestDeploymentGetRequiresIDsAndReportsFixtureFailures(t *testing.T) {
	for _, status := range []int{0, http.StatusServiceUnavailable, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			isolateViperConfig(t)
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				requireMethod := r.Method == http.MethodGet
				if !requireMethod {
					t.Errorf("method=%s", r.Method)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"deployment":{"deploymentSpecifications":[{"gpu":"H100","attributes":["fixture-attribute"]},{"gpu":"A100"}]}}`)
			}))
			t.Cleanup(server.Close)
			configureAdminTest(t, server.URL)
			previous, previousJSON := deployGetFlags, jsonOutput
			t.Cleanup(func() { deployGetFlags = previous; jsonOutput = previousJSON })
			deployGetFlags.functionID = "f"
			deployGetFlags.versionID = "v"
			jsonOutput = false
			if status == 0 {
				deployGetFlags.functionID = ""
				require.ErrorContains(t, runDeployGet(&cobra.Command{}, nil), "function ID and version ID are required")
				require.Zero(t, calls)
				return
			}
			var err error
			output := captureStdout(t, func() { err = runDeployGet(&cobra.Command{}, nil) })
			if status == http.StatusOK {
				require.NoError(t, err)
				require.Contains(t, output, "fixture-attribute")
				require.Contains(t, output, "[2] GPU:")
			} else {
				require.ErrorContains(t, err, "failed to get deployment details")
				require.ErrorContains(t, err, "503")
			}
			require.Equal(t, 1, calls)
		})
	}
}
func TestProfileEndpointsResolveDefaultsWithoutExplicitConfiguration(t *testing.T) {
	isolateViperConfig(t)
	t.Setenv("HOME", t.TempDir())
	for _, key := range []string{"NVCF_ICMS_URL", "NVCF_SIS_URL", "NVCF_BASE_HTTP_URL", "NVCF_BASE_GRPC_URL", "NVCF_GRPC_URL"} {
		t.Setenv(key, "")
	}
	require.NotEmpty(t, resolveProfileICMSURL("", "staging", ""))
	require.Equal(t, "http://api.localhost:8080", resolveProfileGatewayHTTPURL("local", ""))
	require.NotEmpty(t, resolveProfileGatewayGRPCURL("staging", ""))
}
func TestDownClientFactoryRejectsMissingAuthAndMalformedGRPC(t *testing.T) {
	for _, mode := range []string{"auth", "gRPC"} {
		t.Run(mode, func(t *testing.T) {
			isolateViperConfig(t)
			configureAdminTest(t, "http://127.0.0.1:1")
			want := "failed to create client"
			if mode == "auth" {
				want = "failed to load client config"
				for _, key := range []string{"token", "api_key", "oauth2_client_id", "oauth2_client_secret", "oauth2_token_endpoint"} {
					viper.Set(key, "")
				}
				for _, key := range []string{"NVCF_TOKEN", "NVCF_API_KEY", "NVCF_OAUTH2_CLIENT_ID", "NVCF_OAUTH2_CLIENT_SECRET", "NVCF_OAUTH2_TOKEN_ENDPOINT"} {
					t.Setenv(key, "")
				}
			} else {
				viper.Set("grpc_url", "%")
				t.Setenv("NVCF_GRPC_URL", "%")
			}
			result, closeClient, err := newClusterDeleterForDown("http://127.0.0.1:1")
			defer closeClient()
			require.Nil(t, result)
			require.ErrorContains(t, err, want)
		})
	}
}

func TestWatcherConstructorRejectsMalformedKubeconfig(t *testing.T) {
	for _, data := range []string{"not: [valid yaml", "apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: https://127.0.0.1:1\n    certificate-authority-data: bm90LWEtdmFsaWQtY2VydA==\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\ncurrent-context: fixture\n"} {
		config := filepath.Join(t.TempDir(), "kubeconfig")
		require.NoError(t, os.WriteFile(config, []byte(data), 0600))
		t.Setenv("KUBECONFIG", config)
		kube, ext, err := buildKubeClientsForWatcher()
		require.Error(t, err)
		require.Nil(t, kube)
		require.Nil(t, ext)
	}
}
func TestLocalPullSecretSetupRejectsKubeconfigBeforeMutation(t *testing.T) {
	previous := selfHostedEnv
	t.Cleanup(func() { selfHostedEnv = previous })
	run := &selfHostedUpRun{ctx: context.Background(), sink: discardProgressSink{}}
	selfHostedEnv = "staging"
	require.NoError(t, run.ensureLocalImagePullSecrets("fixture", 4))
	selfHostedEnv = "local"
	t.Setenv("NGC_IMAGE_PULL_API_KEY", "fixture-key")
	path := filepath.Join(t.TempDir(), "bad-kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte("not: [yaml"), 0600))
	t.Setenv("KUBECONFIG", path)
	require.ErrorContains(t, run.ensureLocalImagePullSecrets("fixture", 4), "build kube client for pull secrets")
	require.ErrorContains(t, run.applyControlPlane("unused"), "build kube client for pull secrets")
	require.ErrorContains(t, run.applyComputePlane("unused", upClusterRegistration{}), "build kube client for pull secrets")
}
func TestTaskIDResolutionRetainsCorruptStateErrorBoundary(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	path := filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0600))
	got, err := resolveTaskID(nil)
	require.Empty(t, got)
	require.ErrorContains(t, err, "task ID is required")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "{", string(data))
}
func TestDeploymentParentCommandRendersHelp(t *testing.T) {
	command := &cobra.Command{Use: "fixture", Short: "fixture deployment commands"}
	var output bytes.Buffer
	command.SetOut(&output)
	require.NoError(t, deployCmd.RunE(command, nil))
	require.Contains(t, output.String(), "fixture")
}

func TestUtilityClusterTokenGuardsRejectMissingConfiguration(t *testing.T) {
	got, err := parseTokenFromOutput("token")
	require.Empty(t, got)
	require.ErrorContains(t, err, "could not parse token")
	got, err = executeKubectlRun(&client.Config{}, "fixture", nil)
	require.Empty(t, got)
	require.ErrorContains(t, err, "cluster configuration not available")
	got, err = executeKubectlRunWithImage(&client.Config{}, "fixture", "fixture-image", nil)
	require.Empty(t, got)
	require.ErrorContains(t, err, "cluster configuration not available")
}
func TestUndeployRejectsCorruptStateAndMalformedDirectClient(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	path := filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state")
	require.NoError(t, os.WriteFile(path, []byte("{"), 0600))
	require.ErrorContains(t, runUndeploy(&cobra.Command{}, nil), "admin token required")
	cfg := &client.Config{BaseGRPCURL: "%", Token: "fixture", AuthType: client.AuthTypeBearer}
	require.ErrorContains(t, undeployFunctionDirect(cfg, "f", "v"), "failed to create client")
}

var defaultClusterFactoryForCoverage = newClusterClientForSelfHosted
var defaultTrustedClusterFactoryForCoverage = newClusterClientForSelfHostedWithTrust

func TestDefaultClusterFactoriesRejectMalformedGRPC(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	viper.Set("grpc_url", "%")
	t.Setenv("NVCF_GRPC_URL", "%")
	got, err := defaultClusterFactoryForCoverage("http://127.0.0.1:1")
	require.Nil(t, got)
	require.ErrorContains(t, err, "invalid URL escape")
	got, err = defaultTrustedClusterFactoryForCoverage("http://127.0.0.1:1", nil)
	require.Nil(t, got)
	require.ErrorContains(t, err, "invalid URL escape")
}
func TestClusterDeleteAndLookupPreserveClientAndHTTPFailures(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	command := &cobra.Command{}
	command.Flags().Bool("force", true, "")
	viper.Set("grpc_url", "%")
	t.Setenv("NVCF_GRPC_URL", "%")
	require.ErrorContains(t, runClusterDelete(command, nil), "invalid URL escape")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requireMethod := r.Method == http.MethodGet
		if !requireMethod {
			t.Errorf("method=%s", r.Method)
		}
		w.WriteHeader(503)
	}))
	t.Cleanup(srv.Close)
	api, err := client.NewClient(&client.Config{BaseHTTPURL: srv.URL, BaseGRPCURL: "127.0.0.1:1", Token: "fixture", AuthType: client.AuthTypeBearer, DefaultTimeout: time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, api.Close()) })
	_, _, err = lookupExistingCluster(context.Background(), api, srv.URL, "account", "fixture")
	require.ErrorContains(t, err, "failed to list clusters from ICMS")
	require.ErrorContains(t, err, "503")
}
func TestCorruptStateDoesNotBypassInvocationAndEventLedgerInputValidation(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOME"), ".nvcf-cli.admin-test.state"), []byte("{"), 0600))
	previous, previousVersion := invokeFlags, eventLedgerFunctionVersionFlag
	t.Cleanup(func() { invokeFlags = previous; eventLedgerFunctionVersionFlag = previousVersion })
	invokeFlags.inputFile = filepath.Join(t.TempDir(), "missing")
	require.ErrorContains(t, runInvoke(&cobra.Command{}, nil), "input file")
	eventLedgerFunctionVersionFlag = ""
	_, _, _, err := newEventLedgerClient()
	require.Error(t, err)
}
func TestTelemetryCommandsRejectClientConfigurationBeforeAPIRequests(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	previousCreate, previousSecret := telemetryCreateFlags, telemetrySecretFlags
	t.Cleanup(func() { telemetryCreateFlags = previousCreate; telemetrySecretFlags = previousSecret })
	telemetryCreateFlags.name = "fixture"
	telemetryCreateFlags.endpoint = "https://otlp.example.invalid"
	telemetryCreateFlags.provider = "GRAFANA_CLOUD"
	telemetryCreateFlags.protocol = "grpc"
	telemetryCreateFlags.types = []string{"LOGS"}
	telemetryCreateFlags.secret = `{"instanceId":"fixture","apiKey":"fixture"}`
	telemetryCreateFlags.secretFile = ""
	telemetrySecretFlags.secret = "fixture"
	telemetrySecretFlags.secretFile = ""
	viper.Set("grpc_url", "%")
	t.Setenv("NVCF_GRPC_URL", "%")
	require.ErrorContains(t, runTelemetryCreate(&cobra.Command{}, nil), "invalid URL escape")
	require.ErrorContains(t, runTelemetryUpdateSecret(&cobra.Command{}, []string{"fixture"}), "invalid URL escape")
}
func TestCheckRendererFailureAndLifecycleStart(t *testing.T) {
	for _, fail := range []bool{true, false} {
		t.Run(map[bool]string{true: "renderer error", false: "renderer start"}[fail], func(t *testing.T) {
			previous := selectCheckRendererFn
			t.Cleanup(func() { selectCheckRendererFn = previous })
			cause := errors.New("fixture renderer unavailable")
			sink := &lifecycleStatusSink{}
			selectCheckRendererFn = func(io.Writer, bool, func()) (progress.EventSink, error) {
				if fail {
					return nil, cause
				}
				return sink, nil
			}
			err, _ := runCheckWithBudget(t, time.Second, func(context.Context) selfhosted.ClusterValidatorResult { return selfhosted.ClusterValidatorResult{} })
			if fail {
				require.ErrorIs(t, err, cause)
			} else {
				require.ErrorContains(t, err, "pre-flight checks failed")
				require.Equal(t, 1, sink.starts)
				require.Equal(t, 1, sink.closes)
			}
		})
	}
}
func TestCheckRejectsAbsentScopeFlags(t *testing.T) {
	resetCheckFlags(t)
	checkPre, checkControlPlane, checkComputePlane, checkAll = false, false, false, false
	require.ErrorContains(t, runSelfHostedCheck(&cobra.Command{}, nil), "at least one of")
}
func TestBackendHealthReturnsEmptyWhenNeitherFieldExists(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	require.NoError(t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte("#!/bin/sh\nexit 0\n"), 0700))
	got, err := getNVCFBackendHealth(context.Background(), "fixture", "fixture")
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestLocalStackToolsAndRegistrySecretInputFailures(t *testing.T) {
	stack := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(stack, "bin"), 0700))
	require.Equal(t, filepath.Join(stack, "bin"), localStackBinDir(stack))
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	command := &cobra.Command{}
	command.Flags().String("secret-file", filepath.Join(t.TempDir(), "missing"), "")
	require.ErrorContains(t, runAddRegistryCredential(command, nil), "no such file")
}
func TestKillAllRequiresAResolvableClusterIdentityBeforeMutation(t *testing.T) {
	maintainer := &fakeMaintainer{target: &clusteragent.ClusterTarget{}, killResult: &clusteragent.KillResult{Affected: []clusteragent.KilledRequest{{Name: "fixture"}}}}
	withFakeMaintainer(t, maintainer)
	_, err := executeMaintenance(t, "", "cluster", "agent", "kill-all", "--yes")
	require.ErrorContains(t, err, "cannot determine a cluster name or id")
	require.Zero(t, maintainer.killAllCalls)
	require.Equal(t, 1, maintainer.killAllDryRunCalls)
}
func TestWatcherStartsAndStopsWithInjectedKubernetesClients(t *testing.T) {
	previous := buildKubeClientsForWatcher
	t.Cleanup(func() { buildKubeClientsForWatcher = previous })
	buildKubeClientsForWatcher = func() (kubernetes.Interface, apiextclientset.Interface, error) {
		return fake.NewSimpleClientset(), apiextfake.NewSimpleClientset(), nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stop, done := startWatcher(ctx, discardProgressSink{}, 4, "fixture", []string{"fixture"})
	defer stop()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not stop with its canceled parent")
	}
}

func TestTerminatingNamespacePreservesWaitFailure(t *testing.T) {
	now := metav1.Now()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fixture", DeletionTimestamp: &now}}
	kube := fake.NewSimpleClientset(namespace)
	cause := errors.New("fixture namespace read unavailable")
	calls := 0
	kube.PrependReactor("get", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls > 1 {
			return true, nil, cause
		}
		return false, nil, nil
	})
	require.ErrorIs(t, ensureNamespace(context.Background(), kube, "fixture"), cause)
	require.GreaterOrEqual(t, calls, 2)
}
func TestFunctionUpdateRejectsInvalidModelConversionBeforeRequest(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	previous := updateFlags
	t.Cleanup(func() { updateFlags = previous })
	path := filepath.Join(t.TempDir(), "input.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"functionId":"f","versionId":"v","modelUpdates":[{"modelName":"fixture"}]}`), 0600))
	updateFlags.inputFile = path
	require.ErrorContains(t, runUpdate(&cobra.Command{}, nil), "llmConfig is required")
}
