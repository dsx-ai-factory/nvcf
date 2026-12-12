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

package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/config"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"github.com/nats-io/jwt/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

// Failed logins name their plugin and account in the client's connect token.
// Those names must not become metric labels, or any client could create one
// permanent series per request.
func TestHandleAuthRequest_FailuresDoNotCreateSeriesPerClientName(t *testing.T) {
	cfg := &config.ServiceConfig{
		AccountConfigs: map[string]config.AccountConfig{
			"APP": {EnabledPlugins: []config.EnabledPlugin{{ID: "webhook", Alias: "webhook"}}},
		},
		PluginConfigs: map[string]config.PluginConfig{
			"webhook": {PluginType: "webhook", Config: map[string]any{"url": "https://example.com/hook"}},
		},
	}
	ah := NewAuthHandler(plugins.NewManager(cfg, zaptest.NewLogger(t)), zaptest.NewLogger(t), nil)

	attempt := func(i int) {
		payload, err := json.Marshal(types.Request{
			Account:    fmt.Sprintf("fake-account-%d", i),
			PluginName: fmt.Sprintf("fake-plugin-%d", i),
			Payload:    "token",
		})
		require.NoError(t, err)
		req := &jwt.AuthorizationRequest{}
		req.ConnectOptions.Token = base64.RawURLEncoding.EncodeToString(payload)
		_, err = ah.HandleAuthRequest(context.Background(), req)
		require.Error(t, err)
	}

	attempt(0)
	before := testutil.CollectAndCount(AuthRequestsTotal)
	for i := 1; i <= 20; i++ {
		attempt(i)
	}
	require.Equal(t, before, testutil.CollectAndCount(AuthRequestsTotal),
		"failed logins with new client-chosen names created new metric series")
	require.Equal(t, float64(21), testutil.ToFloat64(
		AuthRequestsTotal.WithLabelValues("failure", plugins.UnknownLabel, plugins.UnknownLabel, string(CauseClient))))
}
