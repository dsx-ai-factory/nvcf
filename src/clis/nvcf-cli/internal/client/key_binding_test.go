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

package client

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"nvcf-cli/internal/state"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	trustedAPI    = "https://api.trusted.example"
	trustedInvoke = "https://invoke.trusted.example"
)

// setupBindingTest isolates HOME, Viper, and the default state manager, and
// writes configBody to configPath when it is set.
func setupBindingTest(t *testing.T, configPath, configBody string) {
	t.Helper()
	viper.Reset()
	viper.SetEnvPrefix("NVCF")
	viper.AutomaticEnv()
	t.Cleanup(func() { viper.Reset() })
	for _, k := range []string{"NVCF_TOKEN", "NVCF_API_KEY", "NVCF_NVCT_API_KEY", "NVCF_EVENT_LEDGER_API_KEY", "NVCF_BASE_HTTP_URL", "NVCF_INVOKE_URL", "NVCF_CLIENT_ID"} {
		t.Setenv(k, "")
	}
	t.Setenv("HOME", t.TempDir())
	state.ResetDefaultStateManager()
	t.Cleanup(state.ResetDefaultStateManager)

	if configPath != "" {
		require.NoError(t, os.WriteFile(configPath, []byte(configBody), 0o600))
		viper.SetConfigFile(configPath)
		require.NoError(t, viper.ReadInConfig())
	}
}

func saveDefaultState(t *testing.T, mutate func(sm *state.StateManager)) {
	t.Helper()
	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	mutate(sm)
	require.NoError(t, sm.Save())
}

func trustedRoute() *Config {
	return &Config{
		ClientID:      "nvcf-default",
		BaseHTTPURL:   trustedAPI,
		BaseInvokeURL: trustedInvoke,
		BaseGRPCURL:   "grpc.nvcf.nvidia.com:443",
		BaseNVCTURL:   "https://api.nvct.nvidia.com",

		APIKeysServiceURL: DefaultAPIKeysServiceURL,
	}
}

func seedTrustedCredentials(t *testing.T) {
	t.Helper()
	exp := time.Now().Add(time.Hour)
	saveDefaultState(t, func(sm *state.StateManager) {
		sm.SetTokens("saved-admin-token", "saved-function-key", exp, exp)
		sm.SetNVCTAPIKey("saved-task-key", exp)
		sm.SetAPIKeyBindings(FunctionKeyBinding(trustedRoute()), TaskKeyBinding(trustedRoute()), "", "")
		sm.SetTokenBinding(AdminTokenBinding(trustedRoute()))
		sm.SetEndpoints(trustedAPI, trustedInvoke, "nvcf-default")
	})
}

func TestLoadConfig_ProjectConfigDoesNotReceiveHomeCredentials(t *testing.T) {
	projectDir := t.TempDir()
	setupBindingTest(t, filepath.Join(projectDir, ".nvcf-cli.yaml"), `
base_http_url: "https://api.untrusted.example"
invoke_url: "https://invoke.untrusted.example"
`)
	seedTrustedCredentials(t)

	cfg, err := LoadConfigWithoutAuth()
	require.NoError(t, err)
	assert.Empty(t, cfg.APIKey)
	assert.Empty(t, cfg.Token)
	assert.Empty(t, cfg.NVCTAPIKey)
}

func TestLoadConfig_IgnoresSavedCredentialsBoundToAnotherRoute(t *testing.T) {
	home := t.TempDir()
	setupBindingTest(t, "", "")
	t.Setenv("HOME", home)
	state.ResetDefaultStateManager()
	configPath := filepath.Join(home, ".nvcf-cli.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(`
base_http_url: "https://api.untrusted.example"
invoke_url: "https://invoke.untrusted.example"
base_nvct_url: "https://nvct.untrusted.example"
`), 0o600))
	viper.SetConfigFile(configPath)
	require.NoError(t, viper.ReadInConfig())
	seedTrustedCredentials(t)

	cfg, err := LoadConfigWithoutAuth()
	require.NoError(t, err)
	assert.Empty(t, cfg.APIKey)
	assert.Empty(t, cfg.Token)
	assert.Empty(t, cfg.NVCTAPIKey)

	_, err = LoadConfig()
	require.Error(t, err)
}

func TestLoadConfig_KeepsSavedCredentialsForSameRoute(t *testing.T) {
	setupBindingTest(t, "", "")
	t.Setenv("NVCF_BASE_HTTP_URL", trustedAPI+"/")
	t.Setenv("NVCF_INVOKE_URL", trustedInvoke)
	seedTrustedCredentials(t)

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "saved-function-key", cfg.APIKey)
	assert.Equal(t, "saved-admin-token", cfg.Token)
	assert.Equal(t, "saved-task-key", cfg.NVCTAPIKey)
}

func TestLoadConfig_ExplicitDefaultAPIKeysURLKeepsAdminToken(t *testing.T) {
	setupBindingTest(t, "", "")
	t.Setenv("api_keys_service_url", "")
	// The token is saved while api_keys_service_url is unset, as init does.
	exp := time.Now().Add(time.Hour)
	saveDefaultState(t, func(sm *state.StateManager) {
		sm.SetTokens("saved-admin-token", "", exp, exp)
		sm.SetTokenBinding(AdminTokenBinding(loadRouteConfig()))
	})
	// Setting the URL the commands already use is not a route change.
	t.Setenv("api_keys_service_url", DefaultAPIKeysServiceURL)

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "saved-admin-token", cfg.Token)
}

func TestBoundStateCredentials(t *testing.T) {
	route := trustedRoute()
	other := trustedRoute()
	other.BaseHTTPURL = "https://api.other.example"

	bound := &state.State{
		APIKey: "k", APIKeyBinding: FunctionKeyBinding(route),
		Token: "t", TokenBinding: AdminTokenBinding(route),
	}
	got := boundStateCredentials(bound, other)
	assert.Empty(t, got.APIKey)
	assert.Empty(t, got.Token)
	assert.Equal(t, "k", bound.APIKey, "the caller's state is not modified")

	got = boundStateCredentials(bound, route)
	assert.Equal(t, "k", got.APIKey)
	assert.Equal(t, "t", got.Token)

	el := &state.State{EventLedgerAPIKey: "e", EventLedgerAPIKeyBinding: EventLedgerKeyBinding(route)}
	assert.Equal(t, "e", boundStateCredentials(el, route).EventLedgerAPIKey)
	assert.Empty(t, boundStateCredentials(el, other).EventLedgerAPIKey)
}

func TestBoundStateCredentials_LegacyCredentials(t *testing.T) {
	route := &Config{ClientID: "acct", BaseHTTPURL: "https://api.example", BaseInvokeURL: "https://invoke.example"}
	legacy := func() *state.State {
		return &state.State{
			APIKey: "k", Token: "t", NVCTAPIKey: "n", EventLedgerAPIKey: "e",
			LastAccount: "acct", LastBaseURL: "https://api.example", LastInvokeURL: "https://invoke.example",
		}
	}

	// Even at the endpoints init recorded, the Host override the credential
	// was issued with is unknown, so it is not reused.
	saved := legacy()
	got := boundStateCredentials(saved, route)
	assert.Empty(t, got.APIKey, "unbound legacy function key is dropped")
	assert.Empty(t, got.Token, "unbound legacy admin token is dropped")
	assert.Empty(t, got.NVCTAPIKey, "unbound legacy task key is dropped")
	assert.Empty(t, got.EventLedgerAPIKey, "unbound legacy Event Ledger key is dropped")
	assert.Equal(t, legacy(), saved, "the caller's state is not modified")
}

func TestBoundStateCredentials_AdminTokenBindsHostOverrideAndAccount(t *testing.T) {
	route := &Config{ClientID: "acct", BaseHTTPURL: "https://gw.example", APIHost: "api.a.example", BaseInvokeURL: "https://gw.example"}
	s := &state.State{Token: "t", TokenBinding: AdminTokenBinding(route)}
	assert.Equal(t, "t", boundStateCredentials(s, route).Token)

	otherHost := *route
	otherHost.APIHost = "api.b.example"
	assert.Empty(t, boundStateCredentials(s, &otherHost).Token, "Host override change drops the admin token")

	otherAccount := *route
	otherAccount.ClientID = "other"
	assert.Empty(t, boundStateCredentials(s, &otherAccount).Token, "account change drops the admin token")
}

func TestAdminTokenBinding_CoversEveryTokenDestination(t *testing.T) {
	base := &Config{
		ClientID: "acct", BaseHTTPURL: "https://api.example", BaseInvokeURL: "https://invoke.example",
		BaseNVCTURL: "https://nvct.example", ICMSURL: "https://icms.example",
		APIKeysServiceURL: "https://api-keys.example",
	}
	s := &state.State{Token: "t", TokenBinding: AdminTokenBinding(base)}
	require.Equal(t, "t", boundStateCredentials(s, base).Token)

	changes := map[string]func(c *Config){
		"task URL":              func(c *Config) { c.BaseNVCTURL = "https://nvct.other.example" },
		"task Host":             func(c *Config) { c.NVCTHost = "tasks.other.example" },
		"ICMS URL":              func(c *Config) { c.ICMSURL = "https://icms.other.example" },
		"ICMS Host":             func(c *Config) { c.ICMSHost = "sis.other.example" },
		"API Keys service URL":  func(c *Config) { c.APIKeysServiceURL = "https://api-keys.other.example" },
		"API Keys service Host": func(c *Config) { c.APIKeysHost = "api-keys.other.example" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			moved := *base
			change(&moved)
			assert.Empty(t, boundStateCredentials(s, &moved).Token, "%s change must drop the saved admin token", name)
		})
	}
}

func TestBoundStateCredentials_ICMSKeyFollowsConfiguredICMSEndpoint(t *testing.T) {
	t.Setenv("NVCF_ICMS_URL", "")
	route := &Config{ClientID: "acct", BaseHTTPURL: "https://api.example", ICMSURL: "https://sis.example"}
	saved := &state.State{ICMSAPIKey: "icms-key", ICMSAPIKeyBinding: ICMSKeyBinding(route)}

	assert.Equal(t, "icms-key", boundStateCredentials(saved, route).ICMSAPIKey)

	moved := *route
	moved.ICMSURL = "https://sis.other.example"
	assert.Empty(t, boundStateCredentials(saved, &moved).ICMSAPIKey)

	t.Setenv("NVCF_ICMS_URL", "https://sis.env.example")
	assert.Empty(t, boundStateCredentials(saved, route).ICMSAPIKey, "NVCF_ICMS_URL changes the destination too")
}

func TestICMSKeyBinding_DerivesFromAPIURL(t *testing.T) {
	t.Setenv("NVCF_ICMS_URL", "")
	c := &Config{ClientID: "acct", BaseHTTPURL: "https://api.example:8443"}
	assert.Equal(t, KeyBinding("acct", "https://sis.example:8443", ""), ICMSKeyBinding(c))
}

// Every destination a client sends a saved credential to must be part of that
// credential's binding: changing it must change the binding, so the saved
// credential is not loaded for the new destination.
func TestBindingsCoverEveryDestinationOfTheirCredential(t *testing.T) {
	t.Setenv("NVCF_ICMS_URL", "")
	base := func() *Config {
		return &Config{
			ClientID:    "acct",
			BaseHTTPURL: "https://api.example", APIHost: "api.host",
			BaseInvokeURL: "https://invoke.example", InvokeHost: "invoke.host",
			BaseGRPCURL: "grpc.example:443",
			BaseNVCTURL: "https://tasks.example", NVCTHost: "tasks.host",
			ICMSURL: "https://sis.example", ICMSHost: "sis.host",
			APIKeysServiceURL: "https://keys.example", APIKeysHost: "keys.host",
		}
	}
	destinations := map[string]func(*Config){
		"account":      func(c *Config) { c.ClientID = "other" },
		"API URL":      func(c *Config) { c.BaseHTTPURL = "https://api.other" },
		"API host":     func(c *Config) { c.APIHost = "other" },
		"invoke URL":   func(c *Config) { c.BaseInvokeURL = "https://invoke.other" },
		"invoke host":  func(c *Config) { c.InvokeHost = "other" },
		"gRPC URL":     func(c *Config) { c.BaseGRPCURL = "grpc.other:443" },
		"NVCT URL":     func(c *Config) { c.BaseNVCTURL = "https://tasks.other" },
		"NVCT host":    func(c *Config) { c.NVCTHost = "other" },
		"ICMS URL":     func(c *Config) { c.ICMSURL = "https://sis.other" },
		"ICMS host":    func(c *Config) { c.ICMSHost = "other" },
		"API Keys URL": func(c *Config) { c.APIKeysServiceURL = "https://keys.other" },
		"API Keys host": func(c *Config) {
			c.APIKeysHost = "other"
		},
	}
	for _, tc := range []struct {
		credential string
		binding    func(*Config) string
		sentTo     []string
	}{
		{"function API key", FunctionKeyBinding, []string{"account", "API URL", "API host", "invoke URL", "invoke host", "gRPC URL"}},
		{"admin token", AdminTokenBinding, []string{"account", "API URL", "API host", "invoke URL", "invoke host",
			"NVCT URL", "NVCT host", "ICMS URL", "ICMS host", "API Keys URL", "API Keys host"}},
		{"task API key", TaskKeyBinding, []string{"account", "NVCT URL", "NVCT host"}},
		{"ICMS API key", ICMSKeyBinding, []string{"account", "ICMS URL", "ICMS host"}},
		// Derived from the API URL when event_ledger_url is not set.
		{"Event Ledger API key", EventLedgerKeyBinding, []string{"account", "API URL"}},
	} {
		for _, dest := range tc.sentTo {
			t.Run(tc.credential+"/"+dest, func(t *testing.T) {
				moved := base()
				destinations[dest](moved)
				assert.NotEqual(t, tc.binding(base()), tc.binding(moved))
			})
		}
	}
}

func captureDroppedCredentialWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prevOut := droppedCredentialOutput
	droppedCredentialOutput = &buf
	warnedDroppedCredentials = sync.Map{}
	t.Cleanup(func() {
		droppedCredentialOutput = prevOut
		warnedDroppedCredentials = sync.Map{}
	})
	return &buf
}

func TestBoundStateCredentials_WarnsWithReasonAndRecovery(t *testing.T) {
	route := &Config{ClientID: "acct", BaseHTTPURL: "https://api.example"}
	other := &Config{ClientID: "acct", BaseHTTPURL: "https://api.other"}

	t.Run("saved by an older CLI", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		boundStateCredentials(&state.State{APIKey: "nvapi-secret-value", Token: "admin-secret-value"}, route)
		got := out.String()
		assert.Contains(t, got, "Saved function API key for account acct is not used: it was saved by an older nvcf-cli")
		assert.Contains(t, got, "nvcf-cli api-key generate --for function")
		assert.Contains(t, got, "Saved admin token for account acct is not used")
		assert.Contains(t, got, "nvcf-cli init")
		assert.NotContains(t, got, "secret-value")
	})

	t.Run("issued for other endpoints", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		saved := &state.State{NVCTAPIKey: "task-secret", NVCTAPIKeyBinding: TaskKeyBinding(&Config{ClientID: "acct", BaseNVCTURL: "https://tasks.other"})}
		boundStateCredentials(saved, other)
		assert.Contains(t, out.String(), "Saved task API key for account acct is not used: it was issued for different endpoints")
		assert.Contains(t, out.String(), "nvcf-cli api-key generate --for task")
	})

	t.Run("once per command", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		for i := 0; i < 3; i++ {
			boundStateCredentials(&state.State{APIKey: "k"}, route)
		}
		assert.Equal(t, 1, strings.Count(out.String(), "[WARNING]"))
	})

	t.Run("silent when supplied explicitly", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		viper.Set("api_key", "explicit-key")
		t.Cleanup(func() { viper.Set("api_key", "") })
		got := boundStateCredentials(&state.State{APIKey: "k"}, route)
		assert.Empty(t, got.APIKey)
		assert.Empty(t, out.String())
	})

	t.Run("silent when expired", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		boundStateCredentials(&state.State{APIKey: "k", APIKeyExpiration: time.Now().Add(-time.Hour)}, route)
		assert.Empty(t, out.String())
	})

	t.Run("silent when bound", func(t *testing.T) {
		out := captureDroppedCredentialWarnings(t)
		boundStateCredentials(&state.State{APIKey: "k", APIKeyBinding: FunctionKeyBinding(route)}, route)
		assert.Empty(t, out.String())
	})
}

// init and refresh replace the saved admin token, so they do not tell the user
// to run init about it. Saved API keys are still reported.
func TestLoadConfigToReplaceAdminToken_DoesNotReportTheTokenItReplaces(t *testing.T) {
	settings, previousState := viper.AllSettings(), state.DefaultStateManager
	viper.Reset()
	t.Cleanup(func() {
		viper.Reset()
		for key, value := range settings {
			viper.Set(key, value)
		}
		state.DefaultStateManager = previousState
	})
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_ICMS_URL", "")
	state.DefaultStateManager = state.NewStateManager()
	state.DefaultStateManager.SetTokens("legacy-admin-token", "legacy-api-key", time.Now().Add(time.Hour), time.Now().Add(time.Hour))
	require.NoError(t, state.DefaultStateManager.Save())

	out := captureDroppedCredentialWarnings(t)
	cfg, err := LoadConfigToReplaceAdminToken()
	require.NoError(t, err)
	assert.Empty(t, cfg.Token)
	assert.Empty(t, cfg.APIKey)
	assert.NotContains(t, out.String(), "admin token")
	assert.Contains(t, out.String(), "Saved function API key")

	out = captureDroppedCredentialWarnings(t)
	_, err = LoadConfigWithoutAuth()
	require.NoError(t, err)
	assert.Contains(t, out.String(), "Saved admin token")
}
