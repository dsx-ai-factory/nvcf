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
	"context"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/config"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/oauth/test_helpers"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

func TestOAuthAccountBinding(t *testing.T) {
	server := test_helpers.CreateMockJWKSServer(t)
	oauthConfig := map[string]any{
		"jwks_endpoint_url": server.URL + "/.well-known/jwks.json",
		"issuer":            "https://test-issuer.example.com",
		"audience":          "test-account",
		"scope_permissions": map[string]*types.Permissions{
			"read": {Subscribe: &types.SubPermissions{Allow: []string{"test.api.>"}}},
		},
	}
	cfg := &config.ServiceConfig{
		AccountConfigs: map[string]config.AccountConfig{
			"APP": {EnabledPlugins: []config.EnabledPlugin{{ID: "oauth", Alias: "old"}, {ID: "oauth", Alias: "new"}}},
		},
		PluginConfigs: map[string]config.PluginConfig{
			"oauth": {PluginType: "oauth", Config: oauthConfig},
		},
	}
	token := test_helpers.CreateValidJWT(t, "test-user", []string{"read"})

	t.Run("single account accepts both aliases with no claim", func(t *testing.T) {
		manager := NewManager(cfg, zaptest.NewLogger(t))
		for _, alias := range []string{"old", "new"} {
			result, err := manager.Authenticate(context.Background(), &types.Request{Account: "APP", PluginName: alias, Payload: token})
			require.NoError(t, err)
			require.Equal(t, "APP", result.Account)
		}
	})

	cfg.AccountConfigs["APP2"] = config.AccountConfig{EnabledPlugins: []config.EnabledPlugin{{ID: "oauth", Alias: "new"}}}
	t.Run("shared plugin requires a configured claim", func(t *testing.T) {
		manager := NewManager(cfg, zaptest.NewLogger(t))
		require.Empty(t, manager.plugins)
	})

	oauthConfig["account_claim"] = "nats_accounts"
	manager := NewManager(cfg, zaptest.NewLogger(t))
	tests := []struct {
		name    string
		claims  map[string]any
		account string
		alias   string
		allowed bool
	}{
		{"matching string", map[string]any{"nats_accounts": "APP"}, "APP", "old", true},
		{"matching array", map[string]any{"nats_accounts": []string{"APP", "APP2"}}, "APP2", "new", true},
		{"missing claim", nil, "APP", "new", false},
		{"partial match", map[string]any{"nats_accounts": "APP2"}, "APP", "new", false},
		{"case mismatch", map[string]any{"nats_accounts": "app"}, "APP", "new", false},
		{"wrong type", map[string]any{"nats_accounts": 42}, "APP", "new", false},
		{"empty array", map[string]any{"nats_accounts": []string{}}, "APP", "new", false},
		{"mixed array", map[string]any{"nats_accounts": []any{"APP", 42}}, "APP", "new", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			token := test_helpers.CreateJWTWithClaims(t, "test-user", []string{"read"}, tt.claims)
			result, err := manager.Authenticate(context.Background(), &types.Request{Account: tt.account, PluginName: tt.alias, Payload: token})
			if tt.allowed {
				require.NoError(t, err)
				require.Equal(t, tt.account, result.Account)
				return
			}
			require.ErrorContains(t, err, "account not permitted")
			require.Nil(t, result)
		})
	}
}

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
