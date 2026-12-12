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

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/oauth/test_helpers"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
)

func TestAuthenticate_SessionTTLFollowsTokenExpiry(t *testing.T) {
	plugin := newBindingTestPlugin(t, "")
	token := test_helpers.CreateJWTWithClaims(t, "test-user", []string{"read"}, 10*time.Minute, nil)

	result, err := plugin.Authenticate(context.Background(), &types.Request{
		Account: "test-account", PluginName: "oauth", Payload: token,
	})
	require.NoError(t, err)
	assert.Greater(t, result.TTL, 9*time.Minute)
	assert.LessOrEqual(t, result.TTL, 10*time.Minute)
	assert.WithinDuration(t, time.Now().Add(10*time.Minute), result.ExpiresAt, 2*time.Second)
}

func TestSessionTTL_NeverOutlivesToken(t *testing.T) {
	now := time.Now()
	assert.LessOrEqual(t, sessionTTL(now.Add(-5*time.Second), now), time.Duration(0))
	assert.Equal(t, time.Duration(0), sessionTTL(now.Add(900*time.Millisecond), now))
	assert.Equal(t, time.Hour, sessionTTL(now.Add(time.Hour), now))
}

// The parser accepts a token up to its leeway past exp, but the token must
// not start a session once it has expired.
func TestAuthenticate_RejectsTokenExpiredWithinLeeway(t *testing.T) {
	plugin := newBindingTestPlugin(t, "")
	token := test_helpers.CreateJWTWithClaims(t, "test-user", []string{"read"}, -5*time.Second, nil)

	result, err := plugin.Authenticate(context.Background(), &types.Request{
		Account: "test-account", PluginName: "oauth", Payload: token,
	})
	require.Error(t, err)
	assert.Nil(t, result)
}
