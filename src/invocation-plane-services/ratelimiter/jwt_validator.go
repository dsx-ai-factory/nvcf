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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/auth0/go-jwt-middleware/v3/validator"
	"github.com/lestrrat-go/jwx/v3/jwk"
)

const (
	jwksCacheTTL = 12 * time.Hour
	jwtClockSkew = 10 * time.Second

	jwksFetchTimeout    = 30 * time.Second
	jwksMaxResponseSize = 1 << 20
)

// newJWTValidator builds the validator for inbound gRPC bearer tokens. Only
// ES256 is accepted, verification keys come only from the JWKS at jwksURL,
// and the issuer, audience, time-based claims, and required scope are checked.
func newJWTValidator(issuer, jwksURL *url.URL, audience string, cacheTTL time.Duration) (*validator.Validator, error) {
	return newJWTValidatorWithKeys(issuer, audience, newJWKSCache(jwksURL, cacheTTL))
}

func newJWTValidatorWithKeys(issuer *url.URL, audience string, keys *jwksCache) (*validator.Validator, error) {
	return validator.New(
		validator.WithKeyFunc(keys.KeyFunc),
		validator.WithAlgorithm(validator.ES256),
		validator.WithIssuer(issuer.String()),
		validator.WithAudience(audience),
		validator.WithAllowedClockSkew(jwtClockSkew),
		validator.WithCustomClaims(func() *CustomClaims { return &CustomClaims{} }),
	)
}

// jwksCache fetches and caches the JWKS used to verify bearer tokens. Cached
// keys are served until the TTL expires and are refreshed in the background
// once 80% of the TTL has passed. Once they have expired, the next caller
// fetches them synchronously. A token whose kid is not in the cached set is
// rejected without a refetch.
//
// Each fetch is numbered when its request starts, and its result is installed
// only if it is newer than the installed set. A background refresh that
// finishes after a later synchronous fetch, for example one that picked up a
// rotated signing key, therefore cannot replace that newer set with the keys
// it saw earlier.
type jwksCache struct {
	url    string
	ttl    time.Duration
	client *http.Client
	now    func() time.Time

	fetchMu    sync.Mutex  // one synchronous fetch at a time
	refreshing atomic.Bool // one background refresh at a time

	mu        sync.Mutex
	lastSeq   uint64 // number of the most recently started fetch
	set       jwk.Set
	setSeq    uint64 // number of the fetch that produced set
	expiresAt time.Time
	refreshAt time.Time
}

func newJWKSCache(jwksURL *url.URL, ttl time.Duration) *jwksCache {
	return &jwksCache{
		url:    jwksURL.String(),
		ttl:    ttl,
		client: &http.Client{Timeout: jwksFetchTimeout},
		now:    time.Now,
	}
}

// KeyFunc returns the current key set as a jwk.Set, as validator.WithKeyFunc
// expects.
func (c *jwksCache) KeyFunc(ctx context.Context) (any, error) {
	if set := c.cached(); set != nil {
		return set, nil
	}

	c.fetchMu.Lock()
	defer c.fetchMu.Unlock()
	// Another caller may have fetched the keys while this one waited.
	if set := c.cached(); set != nil {
		return set, nil
	}
	set, err := c.fetch(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not fetch JWKS: %w", err)
	}
	return set, nil
}

// cached returns the cached key set, or nil if there is none or it has
// expired. It starts a background refresh if one is due.
func (c *jwksCache) cached() jwk.Set {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if c.set == nil || !now.Before(c.expiresAt) {
		return nil
	}
	if !now.Before(c.refreshAt) && c.refreshing.CompareAndSwap(false, true) {
		go c.refresh()
	}
	return c.set
}

func (c *jwksCache) refresh() {
	defer c.refreshing.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), jwksFetchTimeout)
	defer cancel()
	// On failure the cached keys stay in use until they expire.
	_, _ = c.fetch(ctx)
}

// fetch downloads the key set and installs it unless a fetch that started
// later has already installed its result. It returns the installed set.
func (c *jwksCache) fetch(ctx context.Context) (jwk.Set, error) {
	c.mu.Lock()
	c.lastSeq++
	seq := c.lastSeq
	c.mu.Unlock()

	set, err := c.download(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if seq > c.setSeq {
		now := c.now()
		c.set, c.setSeq = set, seq
		c.expiresAt = now.Add(c.ttl)
		c.refreshAt = now.Add(c.ttl * 4 / 5)
	}
	return c.set, nil
}

func (c *jwksCache) download(ctx context.Context) (jwk.Set, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("request returned status %d, expected 200", resp.StatusCode)
	}
	set, err := jwk.ParseReader(io.LimitReader(resp.Body, jwksMaxResponseSize))
	if err != nil {
		return nil, fmt.Errorf("parse JWKS: %w", err)
	}
	return set, nil
}
