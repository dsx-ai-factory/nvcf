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
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

func expiryTestHandler(t *testing.T, now time.Time) (*AuthHandler, *jwt.AuthorizationRequest) {
	t.Helper()
	account, err := nkeys.CreateAccount()
	require.NoError(t, err)
	user, err := nkeys.CreateUser()
	require.NoError(t, err)
	userPub, err := user.PublicKey()
	require.NoError(t, err)

	ah := NewAuthHandler(nil, zaptest.NewLogger(t), account)
	ah.now = func() time.Time { return now }
	return ah, &jwt.AuthorizationRequest{UserNkey: userPub}
}

// The plugin computes its TTL when it authenticates, and signing happens
// later. The NATS JWT must still expire no later than the credential.
func TestGenerateJWTFromResult_ExpiresWithCredentialAfterClockAdvances(t *testing.T) {
	tokenExpiry := time.Unix(1010, 0)
	authenticatedAt := time.Unix(1000, 200_000_000)
	signedAt := authenticatedAt.Add(2 * time.Second)

	ah, req := expiryTestHandler(t, signedAt)
	token, err := ah.generateJWTFromResult(req, &types.Result{
		Account:   "APP",
		TTL:       tokenExpiry.Sub(authenticatedAt).Truncate(time.Second),
		ExpiresAt: tokenExpiry,
	})
	require.NoError(t, err)

	claims, err := jwt.DecodeUserClaims(token)
	require.NoError(t, err)
	require.Equal(t, tokenExpiry.Unix(), claims.Expires)
}

func TestGenerateJWTFromResult_RejectsCredentialExpiredBeforeSigning(t *testing.T) {
	ah, req := expiryTestHandler(t, time.Unix(1010, 500_000_000))
	_, err := ah.generateJWTFromResult(req, &types.Result{
		Account:   "APP",
		TTL:       time.Second,
		ExpiresAt: time.Unix(1010, 0),
	})
	require.Error(t, err)
}

func TestGenerateJWTFromResult_TTLOnlyResultsKeepRelativeExpiry(t *testing.T) {
	ah, req := expiryTestHandler(t, time.Unix(1000, 0))
	token, err := ah.generateJWTFromResult(req, &types.Result{Account: "APP", TTL: time.Minute})
	require.NoError(t, err)

	claims, err := jwt.DecodeUserClaims(token)
	require.NoError(t, err)
	require.Equal(t, int64(1060), claims.Expires)
}
