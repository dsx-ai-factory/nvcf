/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package plugins

import (
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/config"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/oauth/test_helpers"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"go.uber.org/zap/zaptest"
)

// TestInitializePlugins_NkeyDoesNotClobberAccountName is a regression test for
// the nkey plugin special-case in initializePlugins. The nkey plugin maintains
// its own internal account list, so it is registered under an empty account
// name. That special-case must not overwrite the account loop variable: a
// plugin processed after the nkey entry for the same account must still be
// registered under that account's name.
func TestInitializePlugins_NkeyDoesNotClobberAccountName(t *testing.T) {
	cfg := &config.ServiceConfig{
		AccountConfigs: map[string]config.AccountConfig{
			"APP": {
				EnabledPlugins: []config.EnabledPlugin{
					{ID: "nkey"},
					{ID: "webhook", Alias: "webhook"},
				},
			},
		},
		PluginConfigs: map[string]config.PluginConfig{
			"nkey": {
				PluginType: "nkey",
				Config:     map[string]any{},
			},
			"webhook": {
				PluginType: "webhook",
				Config: map[string]any{
					"url": "https://example.com/hook",
				},
			},
		},
	}

	pm := NewManager(cfg, zaptest.NewLogger(t))

	if _, ok := pm.plugins[PluginKey{AccountName: "APP", PluginName: "webhook"}]; !ok {
		t.Errorf("webhook plugin for account APP was not registered under APP; got keys %v", pluginKeys(pm.plugins))
	}
	if _, ok := pm.plugins[PluginKey{AccountName: "", PluginName: "webhook"}]; ok {
		t.Errorf("webhook plugin was registered under an empty account name")
	}
	if _, ok := pm.plugins[PluginKey{AccountName: "", PluginName: "nkey"}]; !ok {
		t.Errorf("nkey plugin was not registered under the empty account name; got keys %v", pluginKeys(pm.plugins))
	}
}

func pluginKeys(m map[PluginKey]types.AuthPlugin) []PluginKey {
	ks := make([]PluginKey, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

func sharedOAuthConfig(t *testing.T, accountClaim string, accounts ...string) *config.ServiceConfig {
	t.Helper()
	server := test_helpers.CreateMockJWKSServer(t)
	oauthConfig := map[string]any{
		"jwks_endpoint_url": server.URL + "/.well-known/jwks.json",
		"issuer":            "https://test-issuer.example.com",
		"audience":          "test-account",
	}
	if accountClaim != "" {
		oauthConfig["account_claim"] = accountClaim
	}
	cfg := &config.ServiceConfig{
		AccountConfigs: map[string]config.AccountConfig{},
		PluginConfigs: map[string]config.PluginConfig{
			"oauth": {PluginType: "oauth", Config: oauthConfig},
		},
	}
	for _, account := range accounts {
		cfg.AccountConfigs[account] = config.AccountConfig{
			EnabledPlugins: []config.EnabledPlugin{{ID: "oauth"}},
		}
	}
	return cfg
}

func TestInitializePlugins_SharedOAuthWithoutAccountClaimIsSkipped(t *testing.T) {
	pm := NewManager(sharedOAuthConfig(t, "", "APP", "OTHER"), zaptest.NewLogger(t))

	for _, account := range []string{"APP", "OTHER"} {
		if _, ok := pm.plugins[PluginKey{AccountName: account, PluginName: "oauth"}]; ok {
			t.Errorf("unbound oauth plugin shared across accounts was registered for %s", account)
		}
	}
}

func TestInitializePlugins_OAuthRegisteredWhenSingleAccountOrBound(t *testing.T) {
	single := NewManager(sharedOAuthConfig(t, "", "APP"), zaptest.NewLogger(t))
	if _, ok := single.plugins[PluginKey{AccountName: "APP", PluginName: "oauth"}]; !ok {
		t.Errorf("oauth plugin for a single account was not registered; got keys %v", pluginKeys(single.plugins))
	}

	bound := NewManager(sharedOAuthConfig(t, "nats_accounts", "APP", "OTHER"), zaptest.NewLogger(t))
	for _, account := range []string{"APP", "OTHER"} {
		if _, ok := bound.plugins[PluginKey{AccountName: account, PluginName: "oauth"}]; !ok {
			t.Errorf("bound oauth plugin was not registered for %s; got keys %v", account, pluginKeys(bound.plugins))
		}
	}
}

func TestMetricLabels_UnknownNamesShareOneLabel(t *testing.T) {
	cfg := &config.ServiceConfig{
		AccountConfigs: map[string]config.AccountConfig{
			"APP": {EnabledPlugins: []config.EnabledPlugin{{ID: "webhook", Alias: "webhook"}}},
		},
		PluginConfigs: map[string]config.PluginConfig{
			"webhook": {PluginType: "webhook", Config: map[string]any{"url": "https://example.com/hook"}},
		},
	}
	pm := NewManager(cfg, zaptest.NewLogger(t))

	cases := []struct {
		plugin, account         string
		wantPlugin, wantAccount string
	}{
		{"webhook", "APP", "webhook", "APP"},
		{"webhook", "attacker-chosen-account", "webhook", UnknownLabel},
		{"attacker-chosen-plugin", "APP", UnknownLabel, "APP"},
		{"attacker-chosen-plugin", "attacker-chosen-account", UnknownLabel, UnknownLabel},
		{"", "", UnknownLabel, UnknownLabel},
	}
	for _, c := range cases {
		gotPlugin, gotAccount := pm.MetricLabels(c.plugin, c.account)
		if gotPlugin != c.wantPlugin || gotAccount != c.wantAccount {
			t.Errorf("MetricLabels(%q, %q) = (%q, %q), want (%q, %q)",
				c.plugin, c.account, gotPlugin, gotAccount, c.wantPlugin, c.wantAccount)
		}
	}
}
