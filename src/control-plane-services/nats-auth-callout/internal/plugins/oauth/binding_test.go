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

package oauth

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/oauth/test_helpers"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
)

func newBindingTestPlugin(t *testing.T, accountClaim string) *OAuthPlugin {
	t.Helper()
	server := test_helpers.CreateMockJWKSServer(t)
	plugin, err := NewPlugin(Config{
		JWKSEndpointURL: server.URL + "/.well-known/jwks.json",
		Issuer:          "https://test-issuer.example.com",
		Audience:        "test-account",
		AccountClaim:    accountClaim,
		ScopePermissions: map[string]*types.Permissions{
			"read": {Subscribe: &types.SubPermissions{Allow: []string{"test.api.>"}}},
		},
	}, zaptest.NewLogger(t))
	require.NoError(t, err)
	return plugin
}

func TestAuthenticate_AccountClaimBindsAccount(t *testing.T) {
	plugin := newBindingTestPlugin(t, "nats_accounts")
	assert.True(t, plugin.BindsAccount())

	tests := []struct {
		name    string
		claims  map[string]any
		account string
		wantErr bool
	}{
		{"string claim matches", map[string]any{"nats_accounts": "APP"}, "APP", false},
		{"array claim matches", map[string]any{"nats_accounts": []string{"OTHER", "APP"}}, "APP", false},
		{"other account rejected", map[string]any{"nats_accounts": []string{"APP"}}, "VICTIM", true},
		{"missing claim rejected", nil, "APP", true},
		{"non-string claim rejected", map[string]any{"nats_accounts": 7}, "APP", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			token := test_helpers.CreateJWTWithClaims(t, "test-user", []string{"read"}, time.Hour, tt.claims)
			result, err := plugin.Authenticate(context.Background(), &types.Request{
				Account: tt.account, PluginName: "oauth", Payload: token,
			})
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, result)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.account, result.Account)
		})
	}
}

func TestBindsAccount_FalseWithoutAccountClaim(t *testing.T) {
	assert.False(t, newBindingTestPlugin(t, "").BindsAccount())
}
