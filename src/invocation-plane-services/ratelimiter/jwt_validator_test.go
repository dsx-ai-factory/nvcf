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

package ratelimiter

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/auth0/go-jwt-middleware/v3/core"
	"github.com/auth0/go-jwt-middleware/v3/validator"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testIssuer   = "https://issuer.example.com/"
	testAudience = "ratelimiter"
	testKeyID    = "test-key"
	testScope    = "ratelimit:check_invocation"
)

func b64JSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func validClaims() map[string]any {
	now := time.Now()
	return map[string]any{
		"iss":    testIssuer,
		"sub":    "caller",
		"aud":    []string{testAudience},
		"exp":    now.Add(time.Hour).Unix(),
		"iat":    now.Unix(),
		"scopes": []string{testScope},
	}
}

func withClaim(key string, value any) map[string]any {
	c := validClaims()
	c[key] = value
	return c
}

func esHeader(kid string) map[string]any {
	h := map[string]any{"alg": "ES256", "typ": "JWT"}
	if kid != "" {
		h["kid"] = kid
	}
	return h
}

// signJWS builds a compact JWS with an arbitrary protected header so tests
// can control every header field, including ones a JWT library would refuse
// to emit.
func signJWS(t *testing.T, key crypto.Signer, header, claims map[string]any) string {
	t.Helper()
	input := b64JSON(t, header) + "." + b64JSON(t, claims)
	var sig []byte
	switch k := key.(type) {
	case *ecdsa.PrivateKey:
		size := (k.Curve.Params().BitSize + 7) / 8
		var digest []byte
		if size == 32 {
			d := sha256.Sum256([]byte(input))
			digest = d[:]
		} else {
			d := sha512.Sum384([]byte(input))
			digest = d[:]
		}
		r, s, err := ecdsa.Sign(rand.Reader, k, digest)
		require.NoError(t, err)
		sig = make([]byte, 2*size)
		r.FillBytes(sig[:size])
		s.FillBytes(sig[size:])
	case *rsa.PrivateKey:
		d := sha256.Sum256([]byte(input))
		var err error
		sig, err = rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, d[:])
		require.NoError(t, err)
	default:
		t.Fatalf("unsupported key type %T", key)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func newECKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return key
}

func jwkJSON(t *testing.T, raw any, fields map[string]any) map[string]any {
	t.Helper()
	key, err := jwk.Import(raw)
	require.NoError(t, err)
	for k, v := range fields {
		require.NoError(t, key.Set(k, v))
	}
	buf, err := json.Marshal(key)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(buf, &out))
	return out
}

// jwksServer serves a JWKS and lets tests count, fail, or hold requests and
// rotate the served keys.
type jwksServer struct {
	*httptest.Server
	hits   atomic.Int32
	status atomic.Int32
	mu     sync.Mutex
	body   []byte
	hold   chan struct{}
}

func newJWKSServer(t *testing.T, keys ...map[string]any) *jwksServer {
	t.Helper()
	s := &jwksServer{}
	s.status.Store(http.StatusOK)
	s.setKeys(t, keys...)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.hits.Add(1)
		code := int(s.status.Load())
		// Take the response body when the request arrives, so a held
		// request answers with the keys that were current at that time.
		s.mu.Lock()
		body, hold := s.body, s.hold
		s.hold = nil
		s.mu.Unlock()
		if hold != nil {
			<-hold
		}
		if code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *jwksServer) setKeys(t *testing.T, keys ...map[string]any) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"keys": keys})
	require.NoError(t, err)
	s.mu.Lock()
	s.body = body
	s.mu.Unlock()
}

// holdNextRequest makes the next request block until release is called.
// Later requests are not held. release is safe to call more than once and
// also runs at cleanup, before the server closes, so a failed assertion
// cannot leave the handler blocked and hang the test.
func (s *jwksServer) holdNextRequest(t *testing.T) (release func()) {
	t.Helper()
	ch := make(chan struct{})
	s.mu.Lock()
	s.hold = ch
	s.mu.Unlock()
	var once sync.Once
	release = func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return release
}

func ecJWKS(t *testing.T, key *ecdsa.PrivateKey) map[string]any {
	return ecJWKSWithKID(t, key, testKeyID)
}

func ecJWKSWithKID(t *testing.T, key *ecdsa.PrivateKey, kid string) map[string]any {
	return jwkJSON(t, &key.PublicKey, map[string]any{
		jwk.KeyIDKey: kid, jwk.AlgorithmKey: "ES256", jwk.KeyUsageKey: "sig",
	})
}

func newTestValidator(t *testing.T, srv *jwksServer, ttl time.Duration) *validator.Validator {
	t.Helper()
	issuer, err := url.Parse(testIssuer)
	require.NoError(t, err)
	jwksURL, err := url.Parse(srv.URL)
	require.NoError(t, err)
	v, err := newJWTValidator(issuer, jwksURL, testAudience, ttl)
	require.NoError(t, err)
	return v
}

// requireBadSignature accepts either code the library uses for a signature
// that does not verify. It reports invalid_signature or token_malformed
// depending on the jwx error text.
func requireBadSignature(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var verr *core.ValidationError
	require.True(t, errors.As(err, &verr), "expected a validation error, got %v", err)
	assert.Contains(t, []string{core.ErrorCodeInvalidSignature, core.ErrorCodeTokenMalformed}, verr.Code, "error: %v", err)
	assert.Contains(t, err.Error(), "could not verify message")
}

func requireCode(t *testing.T, err error, code string) {
	t.Helper()
	require.Error(t, err)
	var verr *core.ValidationError
	require.True(t, errors.As(err, &verr), "expected a validation error, got %v", err)
	assert.Equal(t, code, verr.Code, "error: %v", err)
}

func TestNewJWTValidatorRequiresAudience(t *testing.T) {
	issuer, _ := url.Parse(testIssuer)
	jwksURL, _ := url.Parse("https://keys.example.com/jwks.json")
	_, err := newJWTValidator(issuer, jwksURL, "", jwksCacheTTL)
	assert.Error(t, err)
}

func TestValidateTokenAcceptsValidES256Token(t *testing.T) {
	key := newECKey(t)
	srv := newJWKSServer(t, ecJWKS(t, key))
	v := newTestValidator(t, srv, jwksCacheTTL)

	got, err := v.ValidateToken(context.Background(), signJWS(t, key, esHeader(testKeyID), validClaims()))
	require.NoError(t, err)
	claims, ok := got.(*validator.ValidatedClaims)
	require.True(t, ok)
	assert.Equal(t, testIssuer, claims.RegisteredClaims.Issuer)
	assert.Equal(t, "caller", claims.RegisteredClaims.Subject)
	custom, ok := claims.CustomClaims.(*CustomClaims)
	require.True(t, ok)
	assert.Equal(t, []string{testScope}, custom.Scopes)
}

// inconsistentRSAPrivateJWK returns a private RSA JWK whose primes do not
// multiply to its modulus. Any code that built and validated this key would
// fail, so a token carrying it can only pass if the key is never validated.
func inconsistentRSAPrivateJWK(t *testing.T) map[string]any {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	out := jwkJSON(t, k, nil)
	bogus := new(big.Int).Add(k.Primes[0], big.NewInt(2))
	out["p"] = base64.RawURLEncoding.EncodeToString(bogus.Bytes())
	require.Contains(t, out, "d")
	return out
}

func TestValidateTokenIgnoresHeaderEmbeddedPrivateKey(t *testing.T) {
	key := newECKey(t)
	srv := newJWKSServer(t, ecJWKS(t, key))
	v := newTestValidator(t, srv, jwksCacheTTL)

	header := esHeader(testKeyID)
	header["jwk"] = inconsistentRSAPrivateJWK(t)
	_, err := v.ValidateToken(context.Background(), signJWS(t, key, header, validClaims()))
	require.NoError(t, err, "the embedded key must be neither validated nor used")
	assert.Equal(t, int32(1), srv.hits.Load())
}

func TestValidateTokenDoesNotTrustHeaderEmbeddedKey(t *testing.T) {
	trusted := newECKey(t)
	attacker := newECKey(t)
	attackerRSA, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	cases := map[string]map[string]any{
		"public key, trusted kid":  jwkJSON(t, &attacker.PublicKey, nil),
		"private key, trusted kid": jwkJSON(t, attacker, nil),
		"private RSA key":          jwkJSON(t, attackerRSA, nil),
	}
	for name, embedded := range cases {
		for _, kid := range []string{testKeyID, ""} {
			t.Run(name+"/kid="+kid, func(t *testing.T) {
				srv := newJWKSServer(t, ecJWKS(t, trusted))
				v := newTestValidator(t, srv, jwksCacheTTL)
				header := esHeader(kid)
				header["jwk"] = embedded
				_, err := v.ValidateToken(context.Background(), signJWS(t, attacker, header, validClaims()))
				requireBadSignature(t, err)
			})
		}
	}
}

func TestValidateTokenRejectsDisallowedAlgorithms(t *testing.T) {
	ecKey := newECKey(t)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)

	pub := jwkJSON(t, &ecKey.PublicKey, nil)
	pubBytes, err := json.Marshal(pub)
	require.NoError(t, err)
	hsInput := b64JSON(t, map[string]any{"alg": "HS256", "kid": testKeyID}) + "." + b64JSON(t, validClaims())
	mac := hmac.New(sha256.New, pubBytes)
	mac.Write([]byte(hsInput))

	cases := map[string]struct {
		token string
		keys  []map[string]any
	}{
		"RS256": {
			signJWS(t, rsaKey, map[string]any{"alg": "RS256", "kid": testKeyID}, validClaims()),
			[]map[string]any{jwkJSON(t, &rsaKey.PublicKey, map[string]any{jwk.KeyIDKey: testKeyID})},
		},
		"ES384": {
			signJWS(t, p384, map[string]any{"alg": "ES384", "kid": testKeyID}, validClaims()),
			[]map[string]any{jwkJSON(t, &p384.PublicKey, map[string]any{jwk.KeyIDKey: testKeyID})},
		},
		"HS256 keyed with the public key": {
			hsInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)),
			[]map[string]any{ecJWKS(t, ecKey)},
		},
		"none": {
			b64JSON(t, map[string]any{"alg": "none", "kid": testKeyID}) + "." + b64JSON(t, validClaims()) + ".",
			[]map[string]any{ecJWKS(t, ecKey)},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := newJWKSServer(t, tc.keys...)
			v := newTestValidator(t, srv, jwksCacheTTL)
			_, err := v.ValidateToken(context.Background(), tc.token)
			require.Error(t, err)
			assert.Zero(t, srv.hits.Load(), "disallowed algorithms must fail before the JWKS lookup")
		})
	}
}

func TestValidateTokenClaims(t *testing.T) {
	key := newECKey(t)
	other := newECKey(t)
	now := time.Now()

	cases := map[string]struct {
		token string
		code  string // empty means the token is accepted
	}{
		"malformed":      {"not-a-jwt", core.ErrorCodeTokenMalformed},
		"unknown kid":    {signJWS(t, key, esHeader("other-key"), validClaims()), core.ErrorCodeJWKSKeyNotFound},
		"wrong issuer":   {signJWS(t, key, esHeader(testKeyID), withClaim("iss", "https://evil.example.com/")), core.ErrorCodeInvalidIssuer},
		"missing issuer": {signJWS(t, key, esHeader(testKeyID), withClaim("iss", "")), core.ErrorCodeInvalidIssuer},
		"wrong audience": {signJWS(t, key, esHeader(testKeyID), withClaim("aud", []string{"other"})), core.ErrorCodeInvalidAudience},
		"expired beyond skew": {
			signJWS(t, key, esHeader(testKeyID), withClaim("exp", now.Add(-time.Minute).Unix())),
			core.ErrorCodeTokenExpired,
		},
		"expired within skew": {
			signJWS(t, key, esHeader(testKeyID), withClaim("exp", now.Add(-5*time.Second).Unix())),
			"",
		},
		"not yet valid": {
			signJWS(t, key, esHeader(testKeyID), withClaim("nbf", now.Add(time.Minute).Unix())),
			core.ErrorCodeTokenNotYetValid,
		},
		"missing scope": {
			signJWS(t, key, esHeader(testKeyID), withClaim("scopes", []string{"other:scope"})),
			core.ErrorCodeInvalidClaims,
		},
		// With a single key in the JWKS the library uses it for a token
		// without a kid. The signature is still verified against that key.
		"missing kid, trusted signer": {signJWS(t, key, esHeader(""), validClaims()), ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := newJWKSServer(t, ecJWKS(t, key))
			v := newTestValidator(t, srv, jwksCacheTTL)
			_, err := v.ValidateToken(context.Background(), tc.token)
			if tc.code == "" {
				assert.NoError(t, err)
				return
			}
			requireCode(t, err, tc.code)
		})
	}

	t.Run("wrong issuer is rejected before the JWKS lookup", func(t *testing.T) {
		srv := newJWKSServer(t, ecJWKS(t, key))
		v := newTestValidator(t, srv, jwksCacheTTL)
		_, err := v.ValidateToken(context.Background(),
			signJWS(t, key, esHeader(testKeyID), withClaim("iss", "https://evil.example.com/")))
		require.Error(t, err)
		assert.Zero(t, srv.hits.Load())
	})

	t.Run("untrusted signer", func(t *testing.T) {
		srv := newJWKSServer(t, ecJWKS(t, key))
		v := newTestValidator(t, srv, jwksCacheTTL)
		_, err := v.ValidateToken(context.Background(), signJWS(t, other, esHeader(testKeyID), validClaims()))
		requireBadSignature(t, err)
	})

	t.Run("tampered payload", func(t *testing.T) {
		srv := newJWKSServer(t, ecJWKS(t, key))
		v := newTestValidator(t, srv, jwksCacheTTL)
		orig := strings.Split(signJWS(t, key, esHeader(testKeyID), validClaims()), ".")
		forged := strings.Split(signJWS(t, other, esHeader(testKeyID), withClaim("sub", "admin")), ".")
		_, err := v.ValidateToken(context.Background(), orig[0]+"."+forged[1]+"."+orig[2])
		requireBadSignature(t, err)
	})
}

func TestJWKSCachesKeys(t *testing.T) {
	key := newECKey(t)
	srv := newJWKSServer(t, ecJWKS(t, key))
	v := newTestValidator(t, srv, jwksCacheTTL)
	token := signJWS(t, key, esHeader(testKeyID), validClaims())

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := v.ValidateToken(context.Background(), token)
			assert.NoError(t, err)
		}()
	}
	wg.Wait()
	for range 5 {
		_, err := v.ValidateToken(context.Background(), token)
		require.NoError(t, err)
	}
	assert.Equal(t, int32(1), srv.hits.Load())
}

// TestJWKSRefresh covers the refresh cycle with a short TTL. The library
// refreshes in the background once 80% of the TTL has passed, keeps serving
// the cached keys while that refresh runs or if it fails, and fetches
// synchronously once the TTL has fully expired.
func TestJWKSRefresh(t *testing.T) {
	const ttl = 3 * time.Second
	key := newECKey(t)
	srv := newJWKSServer(t, ecJWKS(t, key))
	v := newTestValidator(t, srv, ttl)
	token := signJWS(t, key, esHeader(testKeyID), validClaims())
	validate := func() error {
		_, err := v.ValidateToken(context.Background(), token)
		return err
	}

	require.NoError(t, validate())
	require.Equal(t, int32(1), srv.hits.Load())

	// Inside the refresh window, a held refresh request must not block
	// validation.
	time.Sleep(ttl * 9 / 10)
	release := srv.holdNextRequest(t)
	done := make(chan error, 1)
	go func() { done <- validate() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("validation blocked on the background JWKS refresh")
	}
	require.Eventually(t, func() bool { return srv.hits.Load() == 2 }, time.Second, 10*time.Millisecond)
	refreshed := time.Now()
	release()

	// A failed background refresh keeps the cached keys.
	srv.status.Store(http.StatusInternalServerError)
	time.Sleep(time.Until(refreshed.Add(ttl * 9 / 10)))
	require.NoError(t, validate())
	require.Eventually(t, func() bool { return srv.hits.Load() == 3 }, time.Second, 10*time.Millisecond)

	// After the TTL expires the fetch is synchronous and its error surfaces.
	time.Sleep(time.Until(refreshed.Add(ttl + 200*time.Millisecond)))
	requireCode(t, validate(), core.ErrorCodeJWKSFetchFailed)

	srv.status.Store(http.StatusOK)
	require.NoError(t, validate())
}

// fakeClock is a manually advanced clock for the JWKS cache.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// TestJWKSLateBackgroundRefreshKeepsNewerKeys covers a background refresh
// that is still in flight when the signing key rotates and the cache expires.
// The synchronous fetch that follows installs the rotated key. When the
// background refresh then returns the old key set, it must not replace the
// newer one.
func TestJWKSLateBackgroundRefreshKeepsNewerKeys(t *testing.T) {
	oldKey, newKey := newECKey(t), newECKey(t)
	srv := newJWKSServer(t, ecJWKSWithKID(t, oldKey, "old-key"))
	jwksURL, err := url.Parse(srv.URL)
	require.NoError(t, err)
	issuer, err := url.Parse(testIssuer)
	require.NoError(t, err)
	clock := &fakeClock{now: time.Now()}
	cache := newJWKSCache(jwksURL, jwksCacheTTL)
	cache.now = clock.Now
	v, err := newJWTValidatorWithKeys(issuer, testAudience, cache)
	require.NoError(t, err)

	oldToken := signJWS(t, oldKey, esHeader("old-key"), validClaims())
	newToken := signJWS(t, newKey, esHeader("new-key"), validClaims())
	validate := func(token string) error {
		_, err := v.ValidateToken(context.Background(), token)
		return err
	}

	require.NoError(t, validate(oldToken))
	require.Equal(t, int32(1), srv.hits.Load())

	// Enter the refresh window and hold the background refresh, which
	// receives the old key set.
	clock.Advance(jwksCacheTTL * 9 / 10)
	release := srv.holdNextRequest(t)
	require.NoError(t, validate(oldToken))
	require.Eventually(t, func() bool { return srv.hits.Load() == 2 }, 5*time.Second, time.Millisecond)

	// Rotate the signing key and let the cache expire. The synchronous fetch
	// installs the new key set.
	srv.setKeys(t, ecJWKSWithKID(t, newKey, "new-key"))
	clock.Advance(jwksCacheTTL)
	require.NoError(t, validate(newToken))
	require.Equal(t, int32(3), srv.hits.Load())

	// Let the background refresh deliver the old key set and finish.
	release()
	require.Eventually(t, func() bool { return !cache.refreshing.Load() }, 5*time.Second, time.Millisecond)

	require.NoError(t, validate(newToken), "the late background refresh replaced the newer key set")
	requireCode(t, validate(oldToken), core.ErrorCodeJWKSKeyNotFound)
	assert.Equal(t, int32(3), srv.hits.Load(), "the newer key set must stay cached")
}

func TestJWKSRejectsBadResponses(t *testing.T) {
	key := newECKey(t)
	token := signJWS(t, key, esHeader(testKeyID), validClaims())

	t.Run("non-200", func(t *testing.T) {
		srv := newJWKSServer(t, ecJWKS(t, key))
		srv.status.Store(http.StatusServiceUnavailable)
		v := newTestValidator(t, srv, jwksCacheTTL)
		_, err := v.ValidateToken(context.Background(), token)
		requireCode(t, err, core.ErrorCodeJWKSFetchFailed)
	})

	t.Run("malformed body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("not json"))
		}))
		t.Cleanup(srv.Close)
		v := newTestValidator(t, &jwksServer{Server: srv}, jwksCacheTTL)
		_, err := v.ValidateToken(context.Background(), token)
		requireCode(t, err, core.ErrorCodeJWKSFetchFailed)
	})
}
