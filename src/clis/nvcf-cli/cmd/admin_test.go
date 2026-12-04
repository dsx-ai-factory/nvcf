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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"nvcf-cli/internal/client"
	"nvcf-cli/internal/state"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newAccountsUpdateTestCmd builds a throwaway *cobra.Command carrying the
// same flag set as accountsUpdateCmd, bound to a fresh accountUpdateFlags
// value. Using a fresh command per test avoids Changed() state leaking
// across tests via the package-level singleton.
func newAccountsUpdateTestCmd(t *testing.T) *cobra.Command {
	t.Helper()
	accountUpdateFlags = struct {
		ncaId                  string
		name                   string
		maxFunctions           int
		maxTasks               int
		maxTelemetries         int
		maxRegistryCredentials int
	}{}
	cmd := &cobra.Command{Use: "update"}
	cmd.Flags().StringVar(&accountUpdateFlags.ncaId, "nca-id", "", "")
	cmd.Flags().StringVar(&accountUpdateFlags.name, "name", "", "")
	cmd.Flags().IntVar(&accountUpdateFlags.maxFunctions, "max-functions", 0, "")
	cmd.Flags().IntVar(&accountUpdateFlags.maxTasks, "max-tasks", 0, "")
	cmd.Flags().IntVar(&accountUpdateFlags.maxTelemetries, "max-telemetries", 0, "")
	cmd.Flags().IntVar(&accountUpdateFlags.maxRegistryCredentials, "max-registry-credentials", 0, "")
	return cmd
}

// Note: the NVCF_CLI_ENABLE_ADMIN env guard is evaluated in init() at package
// import time, so it cannot be re-exercised after the test binary starts. The
// tests here exercise the run* handlers directly and verify (a) the
// NVCF_TOKEN fail-fast helper, (b) --json output shapes, and (c) request
// auth headers via an httptest mock backend.

// captureStdout runs fn while redirecting os.Stdout to a pipe, returning
// whatever fn wrote.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = w

	fn()

	require.NoError(t, w.Close())
	os.Stdout = oldStdout

	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)
	return buf.String()
}

// configureAdminTest points the CLI at the given mock server URL and installs
// a fake admin token. Resets viper on cleanup so tests do not bleed into one
// another.
func configureAdminTest(t *testing.T, srvURL string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("NVCF_API_KEY", "")
	t.Setenv("NVCF_TOKEN", "")

	oldCfgFile := cfgFile
	oldStateManager := configStateManager
	oldStateManagerKey := configStateManagerKey
	oldDefaultStateManager := state.DefaultStateManager
	viper.Reset()
	viper.Set("base_http_url", srvURL)
	viper.Set("base_grpc_url", "localhost:50051")
	viper.Set("token", "test-admin-token")
	cfgFile = filepath.Join(home, "admin-test.yaml")
	configStateManager = nil
	configStateManagerKey = ""
	state.DefaultStateManager = state.NewStateManager()
	t.Cleanup(func() {
		cfgFile = oldCfgFile
		configStateManager = oldStateManager
		configStateManagerKey = oldStateManagerKey
		state.DefaultStateManager = oldDefaultStateManager
		viper.Reset()
	})
}

// isolateCredentialState prevents a developer's real ~/.nvcf-cli.state (or
// inherited NVCF_TOKEN/NVCF_API_KEY env vars) from leaking into credential
// fallback lookups. Config loading falls back to the on-disk state file via
// os.UserHomeDir, so redirecting HOME to an empty temp dir and rebuilding
// the package-level state manager is required for a deterministic "no
// credentials configured" test; viper.Reset alone does not cover this path.
func isolateCredentialState(t *testing.T) {
	t.Helper()
	t.Cleanup(state.ResetDefaultStateManager)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_TOKEN", "")
	t.Setenv("NVCF_API_KEY", "")
	state.ResetDefaultStateManager()
}

// withJSONOutput flips the package-level jsonOutput flag for the duration of
// the calling test.
func withJSONOutput(t *testing.T) {
	t.Helper()
	jsonOutput = true
	t.Cleanup(func() { jsonOutput = false })
}

func TestRequireAdminToken(t *testing.T) {
	t.Run("token set returns nil", func(t *testing.T) {
		err := requireAdminToken(&client.Config{Token: "abc"})
		assert.NoError(t, err)
	})

	t.Run("token unset returns error mentioning NVCF_TOKEN", func(t *testing.T) {
		err := requireAdminToken(&client.Config{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "NVCF_TOKEN")
		assert.Contains(t, err.Error(), "NVCF_API_KEY is not accepted")
	})

	t.Run("api key only is rejected", func(t *testing.T) {
		err := requireAdminToken(&client.Config{APIKey: "user-key"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "NVCF_TOKEN")
	})
}

func TestRunAccountsList_JSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v2/nvcf/accounts", r.URL.Path)
		assert.Equal(t, "Bearer test-admin-token", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"cloudAccounts":[{"ncaId":"nca-1","name":"Acme","maxFunctionsAllowed":5,"maxTasksAllowed":3,"maxTelemetriesAllowed":2,"maxRegistryCredentialsAllowed":1,"adminClientIds":["client-1"]}]}`))
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)
	withJSONOutput(t)

	output := captureStdout(t, func() {
		require.NoError(t, runAccountsList(nil, nil))
	})

	var parsed map[string]any
	require.NoError(t, json.Unmarshal([]byte(output), &parsed))
	accounts, ok := parsed["cloudAccounts"].([]any)
	require.True(t, ok, "expected cloudAccounts array in output, got: %s", output)
	require.Len(t, accounts, 1)
	first := accounts[0].(map[string]any)
	assert.Equal(t, "nca-1", first["ncaId"])
	assert.Equal(t, "Acme", first["name"])
}

func TestRunAccountsList_HumanOutputCases(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		response   string
		want       []string
		wantError  string
	}{
		{
			name:       "empty results",
			statusCode: http.StatusOK,
			response:   `{"cloudAccounts":[]}`,
			want:       []string{"Listing all NVIDIA Cloud Accounts...", "No accounts found."},
		},
		{
			name:       "accounts with no client IDs",
			statusCode: http.StatusOK,
			response:   `{"cloudAccounts":[{"ncaId":"nca-none","name":"No Clients","maxFunctionsAllowed":1,"maxTasksAllowed":2,"maxTelemetriesAllowed":3,"maxRegistryCredentialsAllowed":4}]}`,
			want:       []string{"nca-none", "No Clients", "1", "2", "3", "4", "None", "Total: 1 accounts"},
		},
		{
			name:       "account with one client ID",
			statusCode: http.StatusOK,
			response:   `{"cloudAccounts":[{"ncaId":"nca-one","name":"One Client","maxFunctionsAllowed":5,"maxTasksAllowed":6,"maxTelemetriesAllowed":7,"maxRegistryCredentialsAllowed":8,"adminClientIds":["client-one"]}]}`,
			want:       []string{"nca-one", "One Client", "5", "6", "7", "8", "client-one", "Total: 1 accounts"},
		},
		{
			name:       "account with multiple client IDs",
			statusCode: http.StatusOK,
			response:   `{"cloudAccounts":[{"ncaId":"nca-many","name":"Many Clients","maxFunctionsAllowed":9,"maxTasksAllowed":10,"maxTelemetriesAllowed":11,"maxRegistryCredentialsAllowed":12,"adminClientIds":["client-first","client-second","client-third"]}]}`,
			want:       []string{"nca-many", "Many Clients", "9", "10", "11", "12", "client-first (+2 more)", "Total: 1 accounts"},
		},
		{
			name:       "backend error",
			statusCode: http.StatusServiceUnavailable,
			response:   `{"message":"unavailable"}`,
			wantError:  "failed to list accounts",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Cleanup(func() { jsonOutput = false })
			jsonOutput = false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/v2/nvcf/accounts", r.URL.Path)
				assert.Equal(t, "Bearer test-admin-token", r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.statusCode)
				_, _ = w.Write([]byte(tt.response))
			}))
			defer srv.Close()
			configureAdminTest(t, srv.URL)

			var err error
			output := captureStdout(t, func() {
				err = runAccountsList(nil, nil)
			})
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				assert.Contains(t, output, "Listing all NVIDIA Cloud Accounts...")
				return
			}
			require.NoError(t, err)
			for _, want := range tt.want {
				assert.Contains(t, output, want)
			}
		})
	}
}

const wantAdminTokenRequiredError = "admin commands require NVCF_TOKEN with the appropriate admin scope; NVCF_API_KEY is not accepted"

func TestRunAccountsList_NoToken_FailsFast(t *testing.T) {
	isolateCredentialState(t)
	viper.Reset()
	viper.Set("base_http_url", "http://unused")
	viper.Set("base_grpc_url", "localhost:50051")
	viper.Set("api_key", "user-key-only")
	t.Cleanup(func() { viper.Reset() })

	err := runAccountsList(nil, nil)
	require.Error(t, err)
	assert.Equal(t, wantAdminTokenRequiredError, err.Error())
}

// TestRunAccountsList_NoCredentialsAtAll_FailsFastWithAdminMessage is a
// regression test: when neither NVCF_TOKEN nor NVCF_API_KEY is configured,
// the generic "missing authentication credentials" error from LoadConfig
// must not fire ahead of requireAdminToken's Admin Accounts-specific
// message, and the error must not tell the user to set NVCF_API_KEY.
func TestRunAccountsList_NoCredentialsAtAll_FailsFastWithAdminMessage(t *testing.T) {
	isolateCredentialState(t)
	viper.Reset()
	viper.Set("base_http_url", "http://unused")
	viper.Set("base_grpc_url", "localhost:50051")
	t.Cleanup(func() { viper.Reset() })

	err := runAccountsList(nil, nil)
	require.Error(t, err)
	assert.Equal(t, wantAdminTokenRequiredError, err.Error())
}

func TestRunQueuesVersion_JSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t,
			"/v2/nvcf/accounts/nca-1/queues/functions/fn-1/versions/ver-1",
			r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"functionId":"fn-1","queues":[{"functionVersionId":"ver-1","functionName":"hello","functionStatus":"ACTIVE","queueDepth":7}]}`))
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)
	withJSONOutput(t)

	queueFlags.ncaId = "nca-1"
	queueFlags.functionId = "fn-1"
	queueFlags.versionId = "ver-1"
	t.Cleanup(func() {
		queueFlags = struct {
			ncaId      string
			functionId string
			versionId  string
		}{}
	})

	output := captureStdout(t, func() {
		require.NoError(t, runQueuesVersion(nil, nil))
	})

	var parsed map[string]any
	require.NoError(t, json.Unmarshal([]byte(output), &parsed))
	assert.Equal(t, "fn-1", parsed["functionId"])
	queues, ok := parsed["queues"].([]any)
	require.True(t, ok)
	require.Len(t, queues, 1)
	assert.Equal(t, float64(7), queues[0].(map[string]any)["queueDepth"])
}

func TestRunSecretsUpdateFunction_JSONEnvelope(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t,
			"/v2/nvcf/accounts/nca-1/secrets/functions/fn-1/versions/ver-1",
			r.URL.Path)
		// Backend returns 204 with no body for secret updates.
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)
	withJSONOutput(t)

	secretUpdateFlags.ncaId = "nca-1"
	secretUpdateFlags.functionId = "fn-1"
	secretUpdateFlags.versionId = "ver-1"
	secretUpdateFlags.secretsJSON = `{"FOO":"bar"}`
	t.Cleanup(func() {
		secretUpdateFlags = struct {
			ncaId       string
			functionId  string
			versionId   string
			telemetryId string
			inputFile   string
			secretsJSON string
		}{}
	})

	output := captureStdout(t, func() {
		require.NoError(t, runSecretsUpdateFunction(nil, nil))
	})

	var parsed map[string]string
	require.NoError(t, json.Unmarshal([]byte(output), &parsed))
	assert.Equal(t, "ok", parsed["status"])
	assert.Equal(t, "nca-1", parsed["ncaId"])
	assert.Equal(t, "fn-1", parsed["functionId"])
	assert.Equal(t, "ver-1", parsed["versionId"])
}

func TestLoadSecretPayload(t *testing.T) {
	tests := []struct {
		name        string
		inputFile   func(*testing.T) string
		secretsJSON string
		want        map[string]interface{}
		wantError   string
		wantWarning bool
	}{
		{name: "neither input", wantError: "either --input-file or --secrets must be provided"},
		{name: "both inputs", inputFile: func(t *testing.T) string { return "unused.json" }, secretsJSON: `{}`, wantError: "only one of --input-file or --secrets can be provided"},
		{name: "unreadable input file", inputFile: func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing.json") }, wantError: "failed to read input file"},
		{name: "malformed file JSON", inputFile: func(t *testing.T) string { path := filepath.Join(t.TempDir(), "invalid.json"); require.NoError(t, os.WriteFile(path, []byte("{"), 0600)); return path }, wantError: "failed to parse JSON from file"},
		{name: "malformed inline JSON", secretsJSON: `{`, wantError: "failed to parse JSON from --secrets", wantWarning: true},
		{name: "valid inline JSON", secretsJSON: `{"TOKEN":"abc"}`, want: map[string]interface{}{"TOKEN": "abc"}, wantWarning: true},
		{name: "valid file JSON", inputFile: func(t *testing.T) string { path := filepath.Join(t.TempDir(), "secrets.json"); require.NoError(t, os.WriteFile(path, []byte(`{"TOKEN":"abc"}`), 0600)); return path }, want: map[string]interface{}{"TOKEN": "abc"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			secretUpdateFlags = struct {
				ncaId       string
				functionId  string
				versionId   string
				telemetryId string
				inputFile   string
				secretsJSON string
			}{}
			t.Cleanup(func() {
				secretUpdateFlags = struct {
					ncaId       string
					functionId  string
					versionId   string
					telemetryId string
					inputFile   string
					secretsJSON string
				}{}
			})
			if tt.inputFile != nil {
				secretUpdateFlags.inputFile = tt.inputFile(t)
			}
			secretUpdateFlags.secretsJSON = tt.secretsJSON

			oldStderr := os.Stderr
			r, w, err := os.Pipe()
			require.NoError(t, err)
			os.Stderr = w
			payload, loadErr := loadSecretPayload()
			_ = w.Close()
			os.Stderr = oldStderr
			stderr, readErr := io.ReadAll(r)
			_ = r.Close()
			require.NoError(t, readErr)

			if tt.wantError != "" {
				require.Error(t, loadErr)
				assert.Contains(t, loadErr.Error(), tt.wantError)
				if secretUpdateFlags.inputFile != "" && strings.Contains(tt.wantError, "input file") || strings.Contains(tt.wantError, "from file") {
					assert.Contains(t, loadErr.Error(), secretUpdateFlags.inputFile)
				}
				return
			}
			require.NoError(t, loadErr)
			assert.Equal(t, tt.want, payload)
			assert.Equal(t, tt.wantWarning, strings.Contains(string(stderr), "WARNING"))
		})
	}
}

func TestRunAccountsList_HumanOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"cloudAccounts":[{"ncaId":"nca-42","name":"Globex","maxFunctionsAllowed":10,"maxTasksAllowed":10,"maxTelemetriesAllowed":5,"maxRegistryCredentialsAllowed":3,"adminClientIds":[]}]}`))
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)
	// jsonOutput stays false: this exercises the human-readable table path.

	output := captureStdout(t, func() {
		require.NoError(t, runAccountsList(nil, nil))
	})

	// Human output should mention the account ID and name as a table row.
	assert.True(t, strings.Contains(output, "nca-42"), "output missing ncaId: %s", output)
	assert.True(t, strings.Contains(output, "Globex"), "output missing name: %s", output)
	// And should not be parseable as JSON.
	var parsed map[string]any
	assert.Error(t, json.Unmarshal([]byte(output), &parsed),
		"human output should not be valid JSON")
}

func TestRunQueues_HumanOutputCases(t *testing.T) {
	tests := []struct {
		name       string
		version    bool
		response   string
		wantPath   string
		wantOutput []string
	}{
		{
			name:       "function empty queue",
			response:   `{"functionId":"fn-1","queues":[]}`,
			wantPath:   "/v2/nvcf/accounts/nca-1/queues/functions/fn-1",
			wantOutput: []string{"Getting queue details for function fn-1 in account nca-1...", "No queue details found for this function."},
		},
		{
			name:     "function queue rows",
			response: `{"functionId":"fn-1","queues":[{"functionVersionId":"ver-1","functionName":"hello","functionStatus":"ACTIVE","queueDepth":7}]}`,
			wantPath: "/v2/nvcf/accounts/nca-1/queues/functions/fn-1",
			wantOutput: []string{"Getting queue details for function fn-1 in account nca-1...",
				"Function ID", "Version ID", "Function Name", "Status", "Queue Depth", "fn-1", "ver-1", "hello", "ACTIVE", "7"},
		},
		{
			name:       "version empty queue",
			version:    true,
			response:   `{"functionId":"fn-1","queues":[]}`,
			wantPath:   "/v2/nvcf/accounts/nca-1/queues/functions/fn-1/versions/ver-1",
			wantOutput: []string{"Getting queue details for function fn-1 version ver-1 in account nca-1...", "No queue details found for this function version."},
		},
		{
			name:     "version queue rows",
			version:  true,
			response: `{"functionId":"fn-1","queues":[{"functionVersionId":"ver-1","functionName":"hello","functionStatus":"ACTIVE","queueDepth":7}]}`,
			wantPath: "/v2/nvcf/accounts/nca-1/queues/functions/fn-1/versions/ver-1",
			wantOutput: []string{"Getting queue details for function fn-1 version ver-1 in account nca-1...",
				"Function ID", "Version ID", "Function Name", "Status", "Queue Depth", "fn-1", "ver-1", "hello", "ACTIVE", "7"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldJSONOutput := jsonOutput
			oldQueueFlags := queueFlags
			t.Cleanup(func() {
				jsonOutput = oldJSONOutput
				queueFlags = oldQueueFlags
			})
			jsonOutput = false
			queueFlags.ncaId = "nca-1"
			queueFlags.functionId = "fn-1"
			queueFlags.versionId = "ver-1"

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, tt.wantPath, r.URL.Path)
				assert.Equal(t, "Bearer test-admin-token", r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tt.response))
			}))
			defer srv.Close()
			configureAdminTest(t, srv.URL)

			var err error
			output := captureStdout(t, func() {
				if tt.version {
					err = runQueuesVersion(nil, nil)
				} else {
					err = runQueuesFunction(nil, nil)
				}
			})
			require.NoError(t, err)
			for _, want := range tt.wantOutput {
				assert.Contains(t, output, want)
			}
		})
	}
}

func TestBuildAccountUpdateRequest_NoFieldsProvided(t *testing.T) {
	cmd := newAccountsUpdateTestCmd(t)

	req, err := buildAccountUpdateRequest(cmd)
	require.Error(t, err)
	assert.Nil(t, req)
	assert.Contains(t, err.Error(), "at least one update field must be provided")
}

func TestBuildAccountUpdateRequest_ValidQuotas(t *testing.T) {
	cmd := newAccountsUpdateTestCmd(t)
	require.NoError(t, cmd.Flags().Set("max-functions", "5"))
	require.NoError(t, cmd.Flags().Set("max-tasks", "3"))
	require.NoError(t, cmd.Flags().Set("max-telemetries", "10"))
	require.NoError(t, cmd.Flags().Set("max-registry-credentials", "2"))

	req, err := buildAccountUpdateRequest(cmd)
	require.NoError(t, err)
	require.NotNil(t, req)
	require.NotNil(t, req.MaxFunctionsAllowed)
	require.NotNil(t, req.MaxTasksAllowed)
	require.NotNil(t, req.MaxTelemetriesAllowed)
	require.NotNil(t, req.MaxRegistryCredentialsAllowed)
	assert.Equal(t, 5, *req.MaxFunctionsAllowed)
	assert.Equal(t, 3, *req.MaxTasksAllowed)
	assert.Equal(t, 10, *req.MaxTelemetriesAllowed)
	assert.Equal(t, 2, *req.MaxRegistryCredentialsAllowed)
}

func TestBuildAccountUpdateRequest_ZeroIsAllowed(t *testing.T) {
	// 0 is a legitimate quota value, not the "unset" sentinel: it must
	// reach the request when the flag is explicitly passed.
	cmd := newAccountsUpdateTestCmd(t)
	require.NoError(t, cmd.Flags().Set("max-functions", "0"))

	req, err := buildAccountUpdateRequest(cmd)
	require.NoError(t, err)
	require.NotNil(t, req.MaxFunctionsAllowed)
	assert.Equal(t, 0, *req.MaxFunctionsAllowed)
}

func TestBuildAccountUpdateRequest_NegativeQuota_RejectedPerFlag(t *testing.T) {
	tests := []struct {
		flag        string
		wantErrText string
	}{
		{"max-functions", "--max-functions must be greater than or equal to 0"},
		{"max-tasks", "--max-tasks must be greater than or equal to 0"},
		{"max-telemetries", "--max-telemetries must be greater than or equal to 0"},
		{"max-registry-credentials", "--max-registry-credentials must be greater than or equal to 0"},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			cmd := newAccountsUpdateTestCmd(t)
			require.NoError(t, cmd.Flags().Set(tt.flag, "-2"))

			req, err := buildAccountUpdateRequest(cmd)
			require.Error(t, err)
			assert.Nil(t, req)
			assert.Equal(t, tt.wantErrText, err.Error())
		})
	}
}

func TestBuildAccountUpdateRequest_QuotaAboveMax_Rejected(t *testing.T) {
	tests := []struct {
		flag        string
		wantErrText string
	}{
		{"max-telemetries", "max-telemetries cannot exceed 50"},
		{"max-registry-credentials", "max-registry-credentials cannot exceed 50"},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			cmd := newAccountsUpdateTestCmd(t)
			require.NoError(t, cmd.Flags().Set(tt.flag, "51"))

			req, err := buildAccountUpdateRequest(cmd)
			require.Error(t, err)
			assert.Nil(t, req)
			assert.Equal(t, tt.wantErrText, err.Error())
		})
	}
}

func TestRunAccountsUpdate_NegativeQuota_NoRequestSent(t *testing.T) {
	// Regression test for the empty-PATCH bug: a negative quota flag must
	// be rejected client-side before any HTTP request reaches the backend.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("unexpected request sent to backend: %s %s", r.Method, r.URL.Path)
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)

	cmd := newAccountsUpdateTestCmd(t)
	accountUpdateFlags.ncaId = "nca-1"
	require.NoError(t, cmd.Flags().Set("max-functions", "-2"))

	err := runAccountsUpdate(cmd, nil)
	require.Error(t, err)
	assert.Equal(t, "--max-functions must be greater than or equal to 0", err.Error())
}

func TestRunAccountsUpdate_ValidQuota_SendsPatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPatch, r.Method)
		assert.Equal(t, "/v2/nvcf/accounts/nca-1", r.URL.Path)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		var parsed map[string]any
		require.NoError(t, json.Unmarshal(body, &parsed))
		assert.Equal(t, float64(5), parsed["maxFunctionsAllowed"])

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"account":{"ncaId":"nca-1","name":"Acme","maxFunctionsAllowed":5,"maxTasksAllowed":3,"maxTelemetriesAllowed":2,"maxRegistryCredentialsAllowed":1,"adminClientIds":[]}}`))
	}))
	defer srv.Close()

	configureAdminTest(t, srv.URL)
	withJSONOutput(t)

	cmd := newAccountsUpdateTestCmd(t)
	accountUpdateFlags.ncaId = "nca-1"
	require.NoError(t, cmd.Flags().Set("max-functions", "5"))

	output := captureStdout(t, func() {
		require.NoError(t, runAccountsUpdate(cmd, nil))
	})

	var parsed map[string]map[string]any
	require.NoError(t, json.Unmarshal([]byte(output), &parsed))
	assert.Equal(t, "nca-1", parsed["account"]["ncaId"])
}

func TestAdminAccountAndSecretCommandsLocalResponses(t *testing.T) {
	for _, action := range []string{"account", "function secrets", "telemetry secrets"} {
		for _, mode := range []string{"human", "json", "rejected"} {
			t.Run(action+"/"+mode, func(t *testing.T) {
				previousAccount, previousSecrets, previousJSON := accountUpdateFlags, secretUpdateFlags, jsonOutput
				t.Cleanup(func() {
					accountUpdateFlags, secretUpdateFlags, jsonOutput = previousAccount, previousSecrets, previousJSON
				})
				hits := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits++
					expectedMethod := http.MethodPut
					if action == "account" {
						expectedMethod = http.MethodPatch
					}
					assert.Equal(t, expectedMethod, r.Method)
					assert.Equal(t, "Bearer test-admin-token", r.Header.Get("Authorization"))
					expected := "/v2/nvcf/accounts/nca-1"
					if action == "function secrets" {
						expected += "/secrets/functions/fn-1/versions/ver-1"
					}
					if action == "telemetry secrets" {
						expected += "/secrets/telemetries/tel-1"
					}
					assert.Equal(t, expected, r.URL.Path)
					var payload map[string]interface{}
					if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload)) {
						http.Error(w, "invalid fixture request", http.StatusBadRequest)
						return
					}
					if action == "account" {
						assert.Equal(t, "fixture-account", payload["name"])
					} else {
						assert.Equal(t, "fixture", payload["FOO"])
					}
					if mode == "rejected" {
						w.WriteHeader(http.StatusForbidden)
						_, _ = io.WriteString(w, "fixture denied")
						return
					}
					_, _ = io.WriteString(w, `{"account":{"ncaId":"nca-1","name":"fixture-account","adminClientIds":["a","b","c"]}}`)
				}))
				defer server.Close()
				configureAdminTest(t, server.URL)
				jsonOutput = mode == "json"
				command := newAccountsUpdateTestCmd(t)
				require.NoError(t, command.Flags().Set("name", "fixture-account"))
				accountUpdateFlags.ncaId = "nca-1"
				secretUpdateFlags.ncaId, secretUpdateFlags.functionId, secretUpdateFlags.versionId = "nca-1", "fn-1", "ver-1"
				secretUpdateFlags.telemetryId, secretUpdateFlags.inputFile, secretUpdateFlags.secretsJSON = "tel-1", "", `{"FOO":"fixture"}`
				var runErr error
				output := captureStdout(t, func() {
					switch action {
					case "account":
						runErr = runAccountsUpdate(command, nil)
					case "function secrets":
						runErr = runSecretsUpdateFunction(command, nil)
					case "telemetry secrets":
						runErr = runSecretsUpdateTelemetry(command, nil)
					}
				})
				assert.Equal(t, 1, hits)
				if mode == "rejected" {
					assert.ErrorContains(t, runErr, "fixture denied")
				} else {
					require.NoError(t, runErr)
					if mode == "json" {
						assert.True(t, json.Valid([]byte(output)), output)
					} else {
						assert.Contains(t, output, "successfully")
					}
				}
			})
		}
	}
	assert.Equal(t, "None", formatClientIds(nil))
	assert.Equal(t, "only", formatClientIds([]string{"only"}))
}

func TestStatusCommandExpiredAndVisibleFixtureCredentials(t *testing.T) {
	for _, jsonMode := range []bool{false, true} {
		for _, show := range []bool{false, true} {
			t.Run(fmt.Sprintf("json=%v/show=%v", jsonMode, show), func(t *testing.T) {
				configureAdminTest(t, "http://127.0.0.1:1")
				previousJSON, previousShow := jsonOutput, statusShowTokens
				t.Cleanup(func() { jsonOutput, statusShowTokens = previousJSON, previousShow })
				jsonOutput, statusShowTokens = jsonMode, show
				sm := GetStateManagerForCurrentCommand()
				sm.SetTokens("fixture-admin-token-expired", "fixture-api-key-expired", time.Now().Add(-time.Hour), time.Now().Add(-time.Hour))
				sm.SetFunction("function-fixture", "version-fixture", "fixture")
				sm.GetState().ClusterMode = false
				require.NoError(t, SaveStateForCurrentCommand())
				var runErr error
				output := captureStdout(t, func() { runErr = runStatus(&cobra.Command{}, nil) })
				require.NoError(t, runErr)
				assert.Contains(t, output, "Admin token has expired")
				assert.Contains(t, output, "API key has expired")
				assert.Contains(t, output, "function-fixture")
				if show {
					assert.Contains(t, output, "fixture-admin-token-expired")
				} else {
					assert.NotContains(t, output, "fixture-admin-token-expired")
				}
			})
		}
	}
}

func TestStatusCommandEmptyAndValidLocalState(t *testing.T) {
	for _, mode := range []string{"empty", "valid", "corrupt"} {
		for _, jsonMode := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/json=%v", mode, jsonMode), func(t *testing.T) {
				configureAdminTest(t, "http://127.0.0.1:1")
				previous := jsonOutput
				t.Cleanup(func() { jsonOutput = previous })
				jsonOutput = jsonMode
				cfgFile, configStateManager, configStateManagerKey = "", nil, ""
				sm := GetStateManagerForCurrentCommand()
				if mode == "valid" {
					sm.SetTokens("short-key", "key", time.Now().Add(time.Hour), time.Now().Add(time.Hour))
				}
				sm.GetState().ConfigFile = "saved-fixture-config.yaml"
				require.NoError(t, SaveStateForCurrentCommand())
				if mode == "corrupt" {
					require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOME"), ".nvcf-cli.state"), []byte("{"), 0o600))
				}
				var err error
				output := captureStdout(t, func() { err = runStatus(&cobra.Command{}, nil) })
				require.NoError(t, err)
				if mode == "valid" && jsonMode {
					assert.Contains(t, output, `"valid"`)
				}
				if mode == "empty" && jsonMode {
					assert.Contains(t, output, `"not_set"`)
				}
				if mode == "empty" && !jsonMode {
					assert.Contains(t, output, "No function selected")
				}
			})
		}
	}
}

func TestCommandsPropagateConfigurationAndClientErrors(t *testing.T) {
	commands := []struct {
		name string
		run  func(*cobra.Command, []string) error
	}{
		{"task list", runTaskList}, {"task bulk", runTaskBulk}, {"task get", runTaskGet},
		{"task delete", runTaskDelete}, {"task cancel", runTaskCancel}, {"task events", runTaskEvents},
		{"task results", runTaskResults}, {"task secrets", runTaskUpdateSecrets},
		{"function list", runListFunctions}, {"function identifiers", runListFunctionIDs},
		{"function versions", runListVersions}, {"function get", runGetFunction},
		{"function queue", runQueueStatus}, {"queue position", runQueuePosition},
		{"registry list", runListRegistryCredentials}, {"registry get", runGetRegistryCredential},
		{"registry add", runAddRegistryCredential}, {"registry update", runUpdateRegistryCredential},
		{"registry delete", runDeleteRegistryCredential}, {"recognized registries", runListRecognizedRegistries},
		{"telemetry list", runTelemetryList}, {"telemetry get", runTelemetryGet}, {"telemetry delete", runTelemetryDelete},
		{"deployment get", runDeployGet},
	}
	for _, entry := range commands {
		for _, failure := range []string{"configuration", "client"} {
			t.Run(entry.name+"/"+failure, func(t *testing.T) {
				configureAdminTest(t, "http://127.0.0.1:1")
				previousBulk, previousSecrets, previousDeployment := taskBulkFlags, taskUpdateSecretsFlags, deployGetFlags
				t.Cleanup(func() {
					taskBulkFlags, taskUpdateSecretsFlags, deployGetFlags = previousBulk, previousSecrets, previousDeployment
				})
				taskBulkFlags.inputFile, taskBulkFlags.taskIDs = "", []string{"fixture"}
				taskUpdateSecretsFlags.inputFile, taskUpdateSecretsFlags.secrets = "", []string{"key=fixture"}
				deployGetFlags.functionID, deployGetFlags.versionID = "function-1", "version-1"
				if failure == "configuration" {
					viper.Set("token", "")
					viper.Set("api_key", "")
					viper.Set("oauth2_client_id", "")
					viper.Set("oauth2_client_secret", "")
					viper.Set("oauth2_token_endpoint", "")
				} else {
					viper.Set("base_grpc_url", "passthrough:///")
					viper.Set("grpc_url", "passthrough:///")
				}
				command := &cobra.Command{}
				command.Flags().String("function-id", "function-1", "")
				command.Flags().String("version-id", "version-1", "")
				err := entry.run(command, []string{"fixture", "version-1"})
				require.Error(t, err)
				if failure == "configuration" {
					require.Contains(t, err.Error(), "missing authentication credentials")
				} else {
					require.Contains(t, err.Error(), "gRPC connection")
				}
			})
		}
	}
}

func TestConfiguredMutationCommandsRejectInputAndClientFailures(t *testing.T) {
	cases := []struct {
		name, payload string
		run           func(*cobra.Command, []string) error
	}{
		{"create", `{"name":"fixture","inferenceUrl":"/echo","inferencePort":8080,"containerImage":"registry.example.test/fixture:v1"}`, runCreate},
		{"update", `{"functionId":"fixture","versionId":"version","tags":["fixture"]}`, runUpdate},
		{"invoke", `{"functionId":"fixture","versionId":"version","requestBody":{"message":"fixture"},"timeout":1}`, runInvoke},
		{"deploy", `{"functionId":"fixture","versionId":"version","deploymentSpecifications":[{"gpu":"H100","instanceType":"gpu","minInstances":1,"maxInstances":1}]}`, runDeployCreate},
		{"task", `{"name":"fixture","gpuSpecification":{"gpu":"H100","instanceType":"gpu"},"containerImage":"registry.example.test/fixture:v1"}`, runTaskCreate},
	}
	for _, row := range cases {
		for _, mode := range []string{"missing input", "malformed input", "configuration", "client"} {
			t.Run(row.name+"/"+mode, func(t *testing.T) {
				configureAdminTest(t, "http://127.0.0.1:1")
				previousCreate, previousUpdate, previousInvoke, previousDeploy, previousTask := createFlags, updateFlags, invokeFlags, deployFlags, taskCreateFlags
				t.Cleanup(func() {
					createFlags, updateFlags, invokeFlags, deployFlags, taskCreateFlags = previousCreate, previousUpdate, previousInvoke, previousDeploy, previousTask
				})
				input := filepath.Join(t.TempDir(), "input.json")
				payload := row.payload
				if mode == "malformed input" {
					payload = "{"
				}
				if mode != "missing input" {
					require.NoError(t, os.WriteFile(input, []byte(payload), 0o600))
				}
				createFlags.inputFile, updateFlags.inputFile, invokeFlags.inputFile, deployFlags.inputFile, taskCreateFlags.inputFile = input, input, input, input, input
				invokeFlags.useGRPC = false
				if mode == "configuration" {
					viper.Set("token", "")
					viper.Set("api_key", "")
					viper.Set("oauth2_client_id", "")
					viper.Set("oauth2_client_secret", "")
					viper.Set("oauth2_token_endpoint", "")
				}
				if mode == "client" {
					viper.Set("grpc_url", "passthrough:///")
					viper.Set("base_grpc_url", "passthrough:///")
				}
				err := row.run(&cobra.Command{}, nil)
				require.Error(t, err)
				expected := "input file"
				if mode == "malformed input" {
					expected = "parse"
				}
				if mode == "configuration" {
					expected = "missing authentication credentials"
				}
				if mode == "client" {
					expected = "gRPC connection"
				}
				require.Contains(t, err.Error(), expected)
			})
		}
	}
}

func TestTaskCommandsRejectMissingIdentityAndInvalidTimeout(t *testing.T) {
	for _, row := range []struct {
		name string
		run  func(*cobra.Command, []string) error
	}{
		{"get", runTaskGet}, {"delete", runTaskDelete}, {"cancel", runTaskCancel}, {"events", runTaskEvents}, {"results", runTaskResults}, {"secrets", runTaskUpdateSecrets},
	} {
		t.Run(row.name+"/missing task", func(t *testing.T) {
			configureAdminTest(t, "http://127.0.0.1:1")
			GetCurrentState().TaskID = ""
			require.NoError(t, SaveStateForCurrentCommand())
			require.Error(t, row.run(&cobra.Command{}, nil))
		})
	}
	for _, row := range []struct {
		name string
		run  func(*cobra.Command, []string) error
	}{
		{"get", runTaskGet}, {"events", runTaskEvents}, {"results", runTaskResults},
	} {
		t.Run(row.name+"/invalid timeout", func(t *testing.T) {
			configureAdminTest(t, "http://127.0.0.1:1")
			previousGet, previousEvents, previousResults := taskGetFlags, taskPaginationFlags, taskResultsPaginationFlags
			t.Cleanup(func() {
				taskGetFlags, taskPaginationFlags, taskResultsPaginationFlags = previousGet, previousEvents, previousResults
			})
			taskGetFlags.timeoutSeconds, taskPaginationFlags.timeoutSeconds, taskResultsPaginationFlags.timeoutSeconds = -1, -1, -1
			require.ErrorContains(t, row.run(&cobra.Command{}, []string{"fixture"}), "timeout must be")
		})
	}
}
