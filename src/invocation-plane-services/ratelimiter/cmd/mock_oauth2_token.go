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

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jwt"
	"google.golang.org/grpc"
)

func generateECDSAKey() (*ecdsa.PrivateKey, error) {
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	return privateKey, nil
}

// CreateMockOAuth2Token builds test gRPC per-RPC credentials and a JWKS-backed key id for local tests.
func CreateMockOAuth2Token(iss string, aud []string, scopes []string) (grpc.DialOption, *ecdsa.PublicKey, *uuid.UUID, error) {
	now := time.Now()
	token, err := jwt.NewBuilder().
		Subject("sub"). // invoking service subject in real deployments
		Issuer(iss).    // OAuth2 issuer
		Expiration(now.Add(time.Hour)).
		IssuedAt(now).
		Audience(aud).
		Claim("scopes", scopes).
		Build()
	if err != nil {
		return nil, nil, nil, err
	}

	kid, _ := uuid.NewRandom()
	privateKey, err := generateECDSAKey()
	if err != nil {
		return nil, nil, nil, err
	}
	signingKey, err := jwk.Import(privateKey)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := signingKey.Set(jwk.KeyIDKey, kid.String()); err != nil {
		return nil, nil, nil, err
	}

	signed, err := jwt.Sign(token, jwt.WithKey(jwa.ES256(), signingKey))
	if err != nil {
		return nil, nil, nil, err
	}
	tokenString := string(signed)
	creds := grpc.WithPerRPCCredentials(newTokenCredentials(tokenString))

	return creds, &privateKey.PublicKey, &kid, nil
}

func StartPublicKeyServer(publicKey ecdsa.PublicKey, kid uuid.UUID) error {
	jwkKey, err := jwk.Import(&publicKey)
	if err != nil {
		log.Fatal(err)
		return err
	}
	err = jwkKey.Set(jwk.KeyIDKey, kid.String())
	if err != nil {
		log.Fatal(err)
		return err
	}
	err = jwkKey.Set(jwk.AlgorithmKey, jwa.ES256())
	if err != nil {
		log.Fatal(err)
		return err
	}
	go func() {
		http.HandleFunc("/.well-known/jwks.json", func(w http.ResponseWriter, request *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			keys := map[string]interface{}{
				"keys": []interface{}{jwkKey},
			}
			json.NewEncoder(w).Encode(keys)
		})
		fmt.Println("Server is running at http://localhost:8081")
		log.Fatal(http.ListenAndServe(":8081", nil))
	}()
	return nil
}

type tokenCredentials struct {
	token string
}

func newTokenCredentials(token string) *tokenCredentials {
	return &tokenCredentials{token}
}

func (c *tokenCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + c.token,
	}, nil
}

func (c *tokenCredentials) RequireTransportSecurity() bool {
	return false
}
