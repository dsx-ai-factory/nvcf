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

package oauth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	jose "github.com/go-jose/go-jose/v4"
	josejwt "github.com/go-jose/go-jose/v4/jwt"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oversizedRSAJWK returns a public RSA JWK whose modulus is one bit above
// jose.MaxRSAModulusBits, which go-jose rejects when parsing.
func oversizedRSAJWK(t *testing.T, kid string) json.RawMessage {
	t.Helper()
	n := new(big.Int).Lsh(big.NewInt(1), uint(jose.MaxRSAModulusBits))
	n.Add(n, big.NewInt(1))
	return rawJWK(t, map[string]string{
		"kty": "RSA",
		"kid": kid,
		"n":   base64.RawURLEncoding.EncodeToString(n.Bytes()),
		"e":   "AQAB",
	})
}

func unsupportedCurveJWK(t *testing.T, kid string) json.RawMessage {
	t.Helper()
	coord := base64.RawURLEncoding.EncodeToString(make([]byte, 24))
	return rawJWK(t, map[string]string{
		"kty": "EC",
		"kid": kid,
		"crv": "P-192",
		"x":   coord,
		"y":   coord,
	})
}

func rawJWK(t *testing.T, fields map[string]string) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(fields)
	require.NoError(t, err)
	return b
}

func publicJWK(t *testing.T, key *rsa.PrivateKey, kid string) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(jose.JSONWebKey{Key: &key.PublicKey, KeyID: kid, Algorithm: string(jose.RS256), Use: "sig"})
	require.NoError(t, err)
	return b
}

func jwksBody(t *testing.T, keys ...json.RawMessage) []byte {
	t.Helper()
	b, err := json.Marshal(map[string][]json.RawMessage{"keys": keys})
	require.NoError(t, err)
	return b
}

func serveJWKS(t *testing.T, body []byte) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(s.Close)
	return s
}

func signRS256(t *testing.T, key *rsa.PrivateKey, kid string) string {
	t.Helper()
	signer, err := jose.NewSigner(
		jose.SigningKey{Algorithm: jose.RS256, Key: key},
		(&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", kid),
	)
	require.NoError(t, err)
	now := time.Now()
	token, err := josejwt.Signed(signer).Claims(josejwt.Claims{
		Subject:  "test-subject",
		IssuedAt: josejwt.NewNumericDate(now),
		Expiry:   josejwt.NewNumericDate(now.Add(time.Hour)),
	}).Serialize()
	require.NoError(t, err)
	return token
}

func TestJWKSVerifier_SkipsUnusableKeysDuringRefresh(t *testing.T) {
	goodKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	s := serveJWKS(t, jwksBody(t,
		oversizedRSAJWK(t, "rollover-too-big"),
		publicJWK(t, goodKey, "good"),
		unsupportedCurveJWK(t, "unsupported-curve"),
	))

	ctx, hook := core.WithTestingLogger(context.Background())
	verifier := NewJWKSVerifier(s.URL)

	ok, err := verifier.VerifyToken(ctx, signRS256(t, goodKey, "good"))
	require.NoError(t, err)
	assert.True(t, ok)

	keys := verifier.jwksCache.GetJSONWebKeySet().Keys
	require.Len(t, keys, 1)
	assert.Equal(t, "good", keys[0].KeyID)

	skipped := map[string]string{}
	for _, entry := range hook.AllEntries() {
		if entry.Level != logrus.WarnLevel {
			continue
		}
		kid, _ := entry.Data["kid"].(string)
		skipped[kid] = fmt.Sprint(entry.Data["kty"], " ", entry.Data["reason"])
		assert.NotContains(t, entry.Data, logrus.ErrorKey)
		assert.NotContains(t, entry.Data, "n")
	}
	assert.Equal(t, map[string]string{
		"rollover-too-big":  "RSA unsupported key type, curve, or key size",
		"unsupported-curve": "EC unsupported key type, curve, or key size",
	}, skipped)
}

func TestJWKSCache_SkipWarningDoesNotLogX5UContents(t *testing.T) {
	const sentinel = "SENTINEL-SECRET-7f3c9a"

	goodKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	var fields map[string]any
	require.NoError(t, json.Unmarshal(publicJWK(t, otherKey, "bad-x5u"), &fields))
	fields["x5u"] = "https://svc:" + sentinel + "@keys.example.invalid/%zz?sig=" + sentinel
	badX5U, err := json.Marshal(fields)
	require.NoError(t, err)

	// The raw go-jose error embeds the URL, which is why it must not be logged.
	var probe jose.JSONWebKey
	probeErr := probe.UnmarshalJSON(badX5U)
	require.Error(t, probeErr)
	require.Contains(t, probeErr.Error(), sentinel)

	s := serveJWKS(t, jwksBody(t, badX5U, publicJWK(t, goodKey, "good")))
	ctx, hook := core.WithTestingLogger(context.Background())
	jc := NewJWKSCache(s.URL)
	require.NoError(t, jc.RefreshWithContext(ctx))
	require.Len(t, jc.GetJSONWebKeySet().Keys, 1)

	var warnings int
	for _, entry := range hook.AllEntries() {
		line, err := entry.String()
		require.NoError(t, err)
		assert.NotContains(t, line, sentinel)
		if entry.Level == logrus.WarnLevel {
			warnings++
			assert.Equal(t, "bad-x5u", entry.Data["kid"])
			assert.Equal(t, "invalid x5u URL", entry.Data["reason"])
		}
	}
	assert.Equal(t, 1, warnings)
}

func TestJWKSCache_RefreshFailsWhenNoKeyIsUsable(t *testing.T) {
	s := serveJWKS(t, jwksBody(t,
		oversizedRSAJWK(t, "too-big"),
		unsupportedCurveJWK(t, "unsupported-curve"),
	))

	jc := NewJWKSCache(s.URL)
	err := jc.RefreshWithContext(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "none of the 2 keys are usable")
}

func TestJWKSCache_RefreshAcceptsEmptyKeySet(t *testing.T) {
	s := serveJWKS(t, []byte(`{"keys":[]}`))

	jc := NewJWKSCache(s.URL)
	require.NoError(t, jc.Refresh())
	assert.Empty(t, jc.GetJSONWebKeySet().Keys)
}
