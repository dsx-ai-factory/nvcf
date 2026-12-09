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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"nvcf-cli/internal/client"
	"nvcf-cli/internal/clusteragent"
	"nvcf-cli/internal/k8s"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestICMSEnrichmentDistinguishesConfigurationAndTokenFailures(t *testing.T) {
	for _, mode := range []string{"no credentials", "API key only", "invalid gRPC"} {
		t.Run(mode, func(t *testing.T) {
			isolateViperConfig(t)
			configureAdminTest(t, "http://api.example.invalid")
			want := "invalid URL escape"
			if mode == "invalid gRPC" {
				viper.Set("grpc_url", "%")
				t.Setenv("NVCF_GRPC_URL", "%")
			} else {
				for _, key := range []string{"token", "api_key", "oauth2_client_id", "oauth2_client_secret", "oauth2_token_endpoint"} {
					viper.Set(key, "")
					t.Setenv("NVCF_"+strings.ToUpper(key), "")
				}
				want = "missing authentication credentials"
				if mode == "API key only" {
					viper.Set("api_key", "fixture-key")
					want = "requires NVCF_TOKEN"
				}
			}
			got := enrichStatusFromICMS(&cobra.Command{}, context.Background(), "account", &clusteragent.AgentStatus{ClusterID: "fixture"})
			require.NotNil(t, got)
			assert.False(t, got.Available)
			assert.Contains(t, got.Note, want)
		})
	}
}

func TestAgentStatusRendersAvailableControlPlaneAndRejectsInvalidPhase(t *testing.T) {
	output := captureStdout(t, func() {
		printAgentStatus(&clusteragent.AgentStatus{ClusterName: "edge", ControlPlane: &clusteragent.ICMSInfo{Available: true, ClusterStatus: "Ready", NVCAVersion: "1.2.3", NVCALastConnected: "2026-12-08T00:00:00Z"}})
	})
	for _, want := range []string{"edge", "Ready", "1.2.3", "2026-12-08T00:00:00Z"} {
		assert.Contains(t, output, want)
	}
	assert.Nil(t, matchICMSCluster([]client.ICMSCluster{{ClusterName: "other"}}, "", "missing"))
	previous := clusterAgentFlags
	t.Cleanup(func() { clusterAgentFlags = previous })
	clusterAgentFlags.phase = "invalid"
	require.ErrorContains(t, runClusterAgentListFunctions(&cobra.Command{}, nil), "invalid --phase")
}

func TestMatchICMSCluster(t *testing.T) {
	clusters := []client.ICMSCluster{
		{ClusterID: "id-1", ClusterName: "alpha"},
		{ClusterID: "id-2", ClusterName: "beta"},
	}

	t.Run("matches by id", func(t *testing.T) {
		got := matchICMSCluster(clusters, "id-2", "")
		if got == nil || got.ClusterName != "beta" {
			t.Fatalf("got %+v, want beta", got)
		}
	})

	t.Run("prefers id over name", func(t *testing.T) {
		got := matchICMSCluster(clusters, "id-1", "beta")
		if got == nil || got.ClusterName != "alpha" {
			t.Fatalf("got %+v, want alpha (id wins)", got)
		}
	})

	t.Run("falls back to name", func(t *testing.T) {
		got := matchICMSCluster(clusters, "", "beta")
		if got == nil || got.ClusterID != "id-2" {
			t.Fatalf("got %+v, want id-2", got)
		}
	})

	t.Run("id not found does not fall back to name", func(t *testing.T) {
		got := matchICMSCluster(clusters, "missing-id", "alpha")
		if got != nil {
			t.Fatalf("got %+v, want nil: ID miss must not fall back to name", got)
		}
	})

	t.Run("no match", func(t *testing.T) {
		if got := matchICMSCluster(clusters, "missing", "missing"); got != nil {
			t.Fatalf("got %+v, want nil", got)
		}
	})
}

func TestEnrichStatusFromSISSkipsWithoutNCAID(t *testing.T) {
	info := enrichStatusFromICMS(&cobra.Command{}, context.Background(), "", &clusteragent.AgentStatus{})
	if info == nil || info.Available {
		t.Fatalf("expected unavailable ICMSInfo, got %+v", info)
	}
	if !strings.Contains(info.Note, "nca-id") {
		t.Errorf("note = %q, want a hint about --nca-id", info.Note)
	}
}

func TestBuildListOptions(t *testing.T) {
	newCmd := func() *cobra.Command {
		c := &cobra.Command{}
		c.Flags().String(flagNamespace, "", "")
		return c
	}

	t.Run("defaults to no filter", func(t *testing.T) {
		clusterAgentFlags.phase = ""
		opts, err := buildListOptions(newCmd())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts.PhaseFilter != "" {
			t.Errorf("got %+v, want empty PhaseFilter", opts)
		}
	})

	t.Run("accepts lowercase phase", func(t *testing.T) {
		clusterAgentFlags.phase = "draining"
		defer func() { clusterAgentFlags.phase = "" }()
		opts, err := buildListOptions(newCmd())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts.PhaseFilter != clusteragent.PhaseDraining {
			t.Errorf("PhaseFilter = %q, want DRAINING", opts.PhaseFilter)
		}
	})

	t.Run("rejects unknown phase", func(t *testing.T) {
		clusterAgentFlags.phase = "bogus"
		defer func() { clusterAgentFlags.phase = "" }()
		if _, err := buildListOptions(newCmd()); err == nil {
			t.Fatal("expected error for invalid phase")
		}
	})

	t.Run("accepts FAILED phase", func(t *testing.T) {
		clusterAgentFlags.phase = "FAILED"
		defer func() { clusterAgentFlags.phase = "" }()
		opts, err := buildListOptions(newCmd())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if opts.PhaseFilter != clusteragent.PhaseFailed {
			t.Errorf("PhaseFilter = %q, want FAILED", opts.PhaseFilter)
		}
	})
}

func TestClusterAgentHumanReadableOutput(t *testing.T) {
	tests := []struct {
		name string
		run  func()
		want []string
	}{
		{
			name: "status with GPU and unavailable control plane",
			run: func() {
				printAgentStatus(&clusteragent.AgentStatus{
					ClusterName: "edge", ClusterID: "c1", Namespace: "nvca-operator",
					GPU: []clusteragent.GPUUsage{{Name: "A100", Capacity: 8, Available: 3, Allocated: 5}},
					ControlPlane: &clusteragent.ICMSInfo{Note: "enrichment skipped"},
				})
			},
			want: []string{"edge (c1)", "A100", "8", "3", "5", "enrichment skipped"},
		},
		{
			name: "empty status defaults",
			run:  func() { printAgentStatus(&clusteragent.AgentStatus{}) },
			want: []string{"(none reported)", "unavailable", "NVCA Status"},
		},
		{
			name: "empty scheduled function list",
			run:  func() { printScheduledFunctions(nil) },
			want: []string{"No functions scheduled on this cluster."},
		},
		{
			name: "scheduled function row",
			run: func() {
				printScheduledFunctions([]clusteragent.ScheduledFunction{{
					FunctionID: "f1", FunctionVersionID: "v1", Namespace: "functions",
					Phase: clusteragent.PhaseActive, InstanceCount: 2, RequestStatus: "Ready",
				}})
			},
			want: []string{"FUNCTION ID", "f1", "v1", "functions", "ACTIVE", "2", "Ready", "Total: 1 functions"},
		},
		{
			name: "function detail without instances",
			run:  func() { printFunctionDetail(&clusteragent.FunctionDetail{ScheduledFunction: clusteragent.ScheduledFunction{FunctionID: "f1"}}) },
			want: []string{"Function ID:         f1", "Version ID:          -", "(none)"},
		},
		{
			name: "function detail with reconcile error and instance",
			run: func() {
				printFunctionDetail(&clusteragent.FunctionDetail{
					ScheduledFunction: clusteragent.ScheduledFunction{FunctionID: "f2", Action: "Update", Phase: clusteragent.PhaseFailed},
					LastReconcileError: "failed", ReconcileErrors: 3,
					Instances:          []clusteragent.Instance{{ID: "i1", Status: "Running"}},
				})
			},
			want: []string{"Reconcile Errors:    3", "Last Reconcile Err:  failed", "INSTANCE ID", "i1", "Running"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := captureClusterAgentStdout(t, tt.run)
			for _, want := range tt.want {
				if !strings.Contains(got, want) {
					t.Errorf("output missing %q:\n%s", want, got)
				}
			}
		})
	}
}

func captureClusterAgentStdout(t *testing.T, fn func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = w
	done := make(chan string, 1)
	go func() {
		var b bytes.Buffer
		_, _ = io.Copy(&b, r)
		done <- b.String()
	}()
	fn()
	if err := w.Close(); err != nil {
		t.Fatalf("close stdout writer: %v", err)
	}
	os.Stdout = old
	return <-done
}

func TestK8sClientHTTPHelpers(t *testing.T) {
	type apiResponse struct {
		status int
		body   any
	}
	responses := map[string]apiResponse{}
	writeJSON := func(w http.ResponseWriter, status int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if err := json.NewEncoder(w).Encode(body); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path
		if key == "/api/v1/namespaces" {
			key = "namespaces"
		}
		resp, ok := responses[key]
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404, "message": "not found"})
			return
		}
		writeJSON(w, resp.status, resp.body)
	}))
	defer server.Close()

	responses["/api/v1/namespaces/test/secrets/values"] = apiResponse{http.StatusOK, map[string]any{
		"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "values", "namespace": "test"},
		// Secret.data values use base64 on the Kubernetes JSON wire. The
		// encoded value is itself base64 text because GetBase64SecretData
		// decodes the bytes returned by GetSecretData.
		"data": map[string]string{"plain": "cGxhaW4tdmFsdWU=", "encoded": "WW1sdVlYSjVMWFpoYkhWbA==", "invalid": "JSUl"},
	}}
	responses["/api/v1/namespaces/test/pods/worker"] = apiResponse{http.StatusOK, map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": "worker", "namespace": "test"}}}
	responses["namespaces"] = apiResponse{http.StatusOK, map[string]any{"apiVersion": "v1", "kind": "NamespaceList", "items": []any{}}}

	kubeconfig := filepath.Join(t.TempDir(), "config")
	contents := fmt.Sprintf("apiVersion: v1\nkind: Config\ncurrent-context: local\nclusters:\n- name: local\n  cluster:\n    server: %s\n    insecure-skip-tls-verify: true\nusers:\n- name: local\n  user: {}\ncontexts:\n- name: local\n  context:\n    cluster: local\n    user: local\n", server.URL)
	if err := os.WriteFile(kubeconfig, []byte(contents), 0600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	c, err := k8s.NewClient(&k8s.ClientConfig{KubeconfigPath: kubeconfig, Debug: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c.Clientset() == nil || c.Dynamic() == nil {
		t.Fatal("expected typed and dynamic clients")
	}
	ctx := context.Background()
	if got, err := c.GetSecretData(ctx, "test", "values", "plain"); err != nil || got != "plain-value" {
		t.Errorf("GetSecretData = %q, %v; want plain-value", got, err)
	}
	if got, err := c.GetBase64SecretData(ctx, "test", "values", "encoded"); err != nil || got != "binary-value" {
		t.Errorf("GetBase64SecretData = %q, %v; want binary-value", got, err)
	}
	if exists, err := c.CheckPodExists(ctx, "test", "worker"); err != nil || !exists {
		t.Errorf("CheckPodExists = %v, %v; want true", exists, err)
	}
	if err := c.TestConnection(ctx); err != nil {
		t.Errorf("TestConnection: %v", err)
	}

	checks := []struct {
		name  string
		check func() (bool, error)
		want  string
	}{
		{"missing secret", func() (bool, error) { _, e := c.GetSecret(ctx, "test", "missing"); return false, e }, "failed to get secret test/missing"},
		{"missing key", func() (bool, error) { _, e := c.GetSecretData(ctx, "test", "values", "absent"); return false, e }, "key absent not found"},
		{"invalid base64", func() (bool, error) { _, e := c.GetBase64SecretData(ctx, "test", "values", "invalid"); return false, e }, "failed to base64 decode"},
		{"missing pod", func() (bool, error) { return c.CheckPodExists(ctx, "test", "missing") }, "not found"},
		{"failed namespace list", func() (bool, error) {
			responses["namespaces"] = apiResponse{http.StatusInternalServerError, map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "InternalError", "code": 500, "message": "list failed"}}
			return false, c.TestConnection(ctx)
		}, "failed to test Kubernetes connection"},
	}
	for _, tt := range checks {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.check()
			if got {
				t.Errorf("unexpected true result")
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want context %q", err, tt.want)
			}
		})
	}
}

func TestEnrichStatusFromICMSHTTPResponses(t *testing.T) {
	isolateViperConfig(t)
	viper.SetEnvPrefix("NVCF")
	viper.AutomaticEnv()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_TOKEN", "test-token")
	t.Setenv("NVCF_ICMS_URL", "")

	tests := []struct {
		name                                       string
		statusCode                                 int
		body                                       string
		available                                  bool
		wantVersion, wantStatus, wantLastConnected string
		wantNote                                   string
	}{
		{
			name:        "matching cluster enrichment",
			statusCode:  http.StatusOK,
			body:        `[{"clusterId":"cluster-1","clusterName":"edge","nvcaVersion":"1.2.3","status":"Ready","nvcaLastConnected":"2026-12-02T00:00:00Z"}]`,
			available:   true,
			wantVersion: "1.2.3", wantStatus: "Ready", wantLastConnected: "2026-12-02T00:00:00Z",
		},
		{
			name:       "matching cluster with empty enrichment fields",
			statusCode: http.StatusOK,
			body:       `[{"clusterId":"cluster-1","clusterName":"edge"}]`,
			available:  false,
			wantNote:   "no enrichment fields",
		},
		{
			name:       "listing without matching cluster",
			statusCode: http.StatusOK,
			body:       `[{"clusterId":"other","clusterName":"other"}]`,
			available:  false,
			wantNote:   "cluster not found",
		},
		{
			name:       "non-200 response",
			statusCode: http.StatusInternalServerError,
			body:       `{"message":"unavailable"}`,
			available:  false,
			wantNote:   "ICMS enrichment failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v1/accounts/nca-1/clusters" {
					t.Errorf("request = %s %s, want GET /v1/accounts/nca-1/clusters", r.Method, r.URL.Path)
				}
				w.WriteHeader(tt.statusCode)
				_, _ = io.WriteString(w, tt.body)
			}))
			defer server.Close()
			t.Setenv("NVCF_ICMS_URL", server.URL)

			cmd := &cobra.Command{}
			addClusterICMSURLFlags(cmd)
			status := &clusteragent.AgentStatus{ClusterID: "cluster-1", ClusterName: "edge"}
			got := enrichStatusFromICMS(cmd, context.Background(), "nca-1", status)
			if got.Available != tt.available {
				t.Fatalf("Available = %v, want %v; info = %+v", got.Available, tt.available, got)
			}
			assert.Equal(t, tt.wantVersion, got.NVCAVersion, "NVCA version")
			assert.Equal(t, tt.wantStatus, got.ClusterStatus, "cluster status")
			assert.Equal(t, tt.wantLastConnected, got.NVCALastConnected, "last connected timestamp")
			if tt.wantNote != "" && !strings.Contains(got.Note, tt.wantNote) {
				t.Errorf("Note = %q, want substring %q", got.Note, tt.wantNote)
			}
		})
	}
}

func TestClusterAgentCommandsAgainstLocalKubernetes(t *testing.T) {
	for _, action := range []string{"status", "list", "get"} {
		for _, mode := range []string{"human", "json", "api error", "invalid kubeconfig"} {
			t.Run(action+"/"+mode, func(t *testing.T) {
				previousJSON, previousFlags := jsonOutput, clusterAgentFlags
				t.Cleanup(func() { jsonOutput = previousJSON; clusterAgentFlags = previousFlags })
				jsonOutput = mode == "json"
				clusterAgentFlags.ncaID, clusterAgentFlags.phase = "", ""
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if mode == "api error" {
						w.WriteHeader(http.StatusForbidden)
						_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`)
						return
					}
					switch {
					case strings.HasSuffix(r.URL.Path, "/nvcfbackends"):
						_, _ = io.WriteString(w, `{"apiVersion":"nvcf.nvidia.io/v1","kind":"NVCFBackendList","items":[{"apiVersion":"nvcf.nvidia.io/v1","kind":"NVCFBackend","metadata":{"name":"backend"},"spec":{"version":"1.2.3","clusterConfig":{"clusterId":"c1","clusterName":"fixture-cluster"}},"status":{"agentStatus":"Ready"}}]}`)
					case strings.HasSuffix(r.URL.Path, "/icmsrequests"):
						_, _ = io.WriteString(w, `{"apiVersion":"nvca.nvcf.nvidia.io/v2beta1","kind":"ICMSRequestList","items":[{"apiVersion":"nvca.nvcf.nvidia.io/v2beta1","kind":"ICMSRequest","metadata":{"name":"request","namespace":"fixture"},"spec":{"functionDetails":{"functionId":"function-1","functionVersionId":"version-1"},"action":"Create"},"status":{"requestStatus":"Ready"}}]}`)
					default:
						t.Errorf("unexpected Kubernetes request %s", r.URL.Path)
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer server.Close()
				home := t.TempDir()
				t.Setenv("HOME", home)
				config := filepath.Join(home, "kubeconfig")
				data := fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: %s\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user: {}\n", server.URL)
				if mode == "invalid kubeconfig" {
					data = "invalid: ["
				}
				if err := os.WriteFile(config, []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
				command := &cobra.Command{}
				command.Flags().String(flagKubeconfig, config, "")
				command.Flags().String(flagComputePlaneContext, "fixture", "")
				command.Flags().String(flagNamespace, "fixture", "")
				command.Flags().String(flagNVCAURL, server.URL, "")
				validator, validatorErr := loadAgentValidator(command)
				maintainer, maintainerErr := loadAgentMaintainer(command)
				if mode == "invalid kubeconfig" {
					if validatorErr == nil || maintainerErr == nil {
						t.Fatal("expected factory configuration errors")
					}
				} else if validatorErr != nil || maintainerErr != nil || validator == nil || maintainer == nil {
					t.Fatalf("factory errors: %v, %v", validatorErr, maintainerErr)
				}
				var runErr error
				output := captureClusterAgentStdout(t, func() {
					switch action {
					case "status":
						runErr = runClusterAgentStatus(command, nil)
					case "list":
						runErr = runClusterAgentListFunctions(command, nil)
					case "get":
						runErr = runClusterAgentGetFunction(command, []string{"function-1", "version-1"})
					}
				})
				if mode == "api error" || mode == "invalid kubeconfig" {
					if runErr == nil {
						t.Fatal("expected local fixture error")
					}
				} else {
					if runErr != nil {
						t.Fatal(runErr)
					}
					if mode == "json" {
						switch action {
						case "status":
							var status clusteragent.AgentStatus
							require.NoError(t, json.Unmarshal([]byte(output), &status))
							assert.Equal(t, "fixture-cluster", status.ClusterName)
						case "list":
							var functions []clusteragent.ScheduledFunction
							require.NoError(t, json.Unmarshal([]byte(output), &functions))
							require.Len(t, functions, 1)
							assert.Equal(t, "function-1", functions[0].FunctionID)
						case "get":
							var detail clusteragent.FunctionDetail
							require.NoError(t, json.Unmarshal([]byte(output), &detail))
							assert.Equal(t, "function-1", detail.FunctionID)
						}
					} else {
						want := "function-1"
						if action == "status" {
							want = "fixture-cluster"
						}
						if !strings.Contains(output, want) {
							t.Errorf("output %q missing %q", output, want)
						}
					}
				}
			})
		}
	}
}

func TestDeploymentValidationOutputIncludesAllCheckStates(t *testing.T) {
	for _, version := range []string{"", "version-1"} {
		var output bytes.Buffer
		command := &cobra.Command{}
		command.SetOut(&output)
		result := &clusteragent.DeploymentValidation{FunctionID: "function-1", FunctionVersionID: version, Checks: []clusteragent.CheckResult{
			{Name: "pass", Status: clusteragent.CheckPassed}, {Name: "warning", Status: clusteragent.CheckWarning},
			{Name: "fail", Status: clusteragent.CheckFailed}, {Name: "skip", Status: clusteragent.CheckSkipped},
		}}
		printDeploymentValidation(command, result)
		for _, value := range []string{"function-1", "1 passed", "1 warning", "1 failed", "1 skipped"} {
			if !strings.Contains(output.String(), value) {
				t.Errorf("missing %q in %s", value, output.String())
			}
		}
	}
}
