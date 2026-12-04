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
	"fmt"
	"net/url"
	"time"

	"github.com/auth0/go-jwt-middleware/v3/jwks"
	"github.com/auth0/go-jwt-middleware/v3/validator"
)

const (
	jwksCacheTTL = 12 * time.Hour
	jwtClockSkew = 10 * time.Second
)

// newJWTValidator builds the validator for inbound gRPC bearer tokens. Only
// ES256 is accepted, verification keys come only from the JWKS at jwksURL,
// and the issuer, audience, time-based claims, and required scope are checked.
func newJWTValidator(issuer, jwksURL *url.URL, audience string, cacheTTL time.Duration) (*validator.Validator, error) {
	provider, err := jwks.NewCachingProvider(
		jwks.WithIssuerURL(issuer),
		jwks.WithCustomJWKSURI(jwksURL),
		jwks.WithCacheTTL(cacheTTL),
	)
	if err != nil {
		return nil, fmt.Errorf("create JWKS provider: %w", err)
	}
	return validator.New(
		validator.WithKeyFunc(provider.KeyFunc),
		validator.WithAlgorithm(validator.ES256),
		validator.WithIssuer(issuer.String()),
		validator.WithAudience(audience),
		validator.WithAllowedClockSkew(jwtClockSkew),
		validator.WithCustomClaims(func() *CustomClaims { return &CustomClaims{} }),
	)
}
