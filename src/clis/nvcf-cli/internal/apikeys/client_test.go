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

package apikeys

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureRequest spins up a test server, calls GenerateAPIKey with the given
// config and scopes, and returns the parsed request body and the headers the
// client sent.
func captureRequest(t *testing.T, cfg *Config, customScopes []string) (payload map[string]any, headers http.Header) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers = r.Header.Clone()
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &payload)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"value":"nvapi-test-key"}`))
	}))
	t.Cleanup(srv.Close)
	cfg.ServiceURL = srv.URL
	_, err := NewClient(cfg).GenerateAPIKey(context.Background(), "test", time.Now().Add(time.Hour), customScopes)
	require.NoError(t, err)
	return payload, headers
}

func generateAPIKeyFromResponse(t *testing.T, responseBody string) (string, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(responseBody))
	}))
	t.Cleanup(srv.Close)

	return NewClient(&Config{
		ServiceURL: srv.URL,
		ServiceID:  "svc-id",
	}).GenerateAPIKey(context.Background(), "test", time.Now().Add(time.Hour), nil)
}

func policyFrom(t *testing.T, payload map[string]any) map[string]any {
	t.Helper()
	auths, _ := payload["authorizations"].(map[string]any)
	policies, _ := auths["policies"].([]any)
	require.Len(t, policies, 1, "expected exactly one policy")
	return policies[0].(map[string]any)
}

func scopesFrom(policy map[string]any) []string {
	raw, _ := policy["scopes"].([]any)
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		out = append(out, s.(string))
	}
	return out
}

func resourceTypesFrom(policy map[string]any) []string {
	raw, _ := policy["resources"].([]any)
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		rm := r.(map[string]any)
		out = append(out, rm["type"].(string))
	}
	return out
}

// --- Scope fallback chain ---

func TestGenerateAPIKey_UsesCustomScopesWhenProvided(t *testing.T) {
	payload, _ := captureRequest(t, &Config{
		ServiceID:     "svc-id",
		DefaultScopes: []string{"default_scope"},
	}, []string{"custom_scope_a", "custom_scope_b"})

	scopes := scopesFrom(policyFrom(t, payload))
	assert.Equal(t, []string{"custom_scope_a", "custom_scope_b"}, scopes)
}

func TestGenerateAPIKey_FallsBackToDefaultScopes(t *testing.T) {
	payload, _ := captureRequest(t, &Config{
		ServiceID:     "svc-id",
		DefaultScopes: []string{"launch_task", "list_tasks"},
	}, nil)

	scopes := scopesFrom(policyFrom(t, payload))
	assert.Equal(t, []string{"launch_task", "list_tasks"}, scopes)
}

func TestGenerateAPIKey_FallsBackToNVCFBuiltins(t *testing.T) {
	payload, _ := captureRequest(t, &Config{ServiceID: "svc-id"}, nil)

	scopes := scopesFrom(policyFrom(t, payload))
	assert.Contains(t, scopes, "invoke_function")
	assert.Contains(t, scopes, "list_functions")
}

// --- Product and resources ---

func TestGenerateAPIKey_NVCFProductAndResources(t *testing.T) {
	payload, _ := captureRequest(t, &Config{ServiceID: "nvidia-cloud-functions-ncp-service-id-aketm"}, nil)

	policy := policyFrom(t, payload)
	assert.Equal(t, "nv-cloud-functions", policy["product"])

	types := resourceTypesFrom(policy)
	assert.Contains(t, types, "account-functions")
	assert.Contains(t, types, "authorized-functions")
}

func TestGenerateAPIKey_NVCTProductAndResources(t *testing.T) {
	payload, _ := captureRequest(t, &Config{
		ServiceID:       "nvidia-cloud-tasks-ncp-service-id-nvcttasks",
		Product:         "nv-cloud-tasks",
		PolicyResources: []map[string]string{{"id": "*", "type": "account-tasks"}},
		DefaultScopes:   []string{"launch_task", "list_tasks"},
	}, nil)

	policy := policyFrom(t, payload)
	assert.Equal(t, "nv-cloud-tasks", policy["product"])
	assert.Equal(t, "nvidia-cloud-tasks-ncp-service-id-nvcttasks", policy["aud"])

	types := resourceTypesFrom(policy)
	assert.Equal(t, []string{"account-tasks"}, types)
}

// --- Request headers ---

func TestGenerateAPIKey_SetsIssuerHeaders(t *testing.T) {
	_, headers := captureRequest(t, &Config{
		ServiceID:     "my-service-id",
		IssuerService: "my-issuer",
		OwnerID:       "svc@my-service.local",
		JWTToken:      "my-jwt",
	}, nil)

	assert.Equal(t, "Bearer my-jwt", headers.Get("Authorization"))
	assert.Equal(t, "my-issuer", headers.Get("Key-Issuer-Service"))
	assert.Equal(t, "my-service-id", headers.Get("Key-Issuer-Id"))
	assert.Equal(t, "svc@my-service.local", headers.Get("Key-Owner-Id"))
}

// --- Response parsing ---

func TestGenerateAPIKey_ParsesJSONResponse(t *testing.T) {
	key, err := generateAPIKeyFromResponse(t, `{"value":"nvapi-test-key"}`)

	require.NoError(t, err)
	assert.Equal(t, "nvapi-test-key", key)
}

func TestGenerateAPIKey_ParsesJSONAfterAttachWarnings(t *testing.T) {
	key, err := generateAPIKeyFromResponse(t, "warning: could not attach to pod/mock\n"+
		"warning: could not attach to pod/mock-sidecar\n"+
		`{"value":"nvapi-test-key"}`)

	require.NoError(t, err)
	assert.Equal(t, "nvapi-test-key", key)
}

func TestGenerateAPIKey_RejectsUnexpectedResponsePrefix(t *testing.T) {
	_, err := generateAPIKeyFromResponse(t, "notice: proxy output\n"+
		`{"value":"nvapi-test-key"}`)

	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to parse API key response")
	assert.ErrorContains(t, err, "invalid character")
}

func TestGenerateAPIKey_EventLedgerDefaultScopes(t *testing.T) {
	payload, _ := captureRequest(t, &Config{
		ServiceID:     "svc-id",
		DefaultScopes: DefaultEventLedgerScopes(),
	}, nil)

	assert.Equal(t, []string{"fnds:getEvents"}, scopesFrom(policyFrom(t, payload)))
}

func TestDefaultScopes_IncludeManageTelemetries(t *testing.T) {
	assert.Contains(t, DefaultScopes(), "manage_telemetries")

	payload, _ := captureRequest(t, &Config{ServiceID: "svc-id"}, nil)
	assert.Contains(t, scopesFrom(policyFrom(t, payload)), "manage_telemetries")
}

func TestDeleteAPIKey_ErrorResponses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		wantErr string
	}{
		{"problem details", http.StatusForbidden, `{"type":"about:blank","title":"Forbidden","status":403,"detail":"Access denied"}`, "API error 403: Forbidden - Access denied"},
		{"title only", http.StatusUnauthorized, `{"title":"Unauthorized"}`, "API error 401: Unauthorized"},
		{"detail only", http.StatusForbidden, `{"detail":"Access denied"}`, "API error 403: Access denied"},
		{"plain text", http.StatusInternalServerError, "upstream unavailable", "API error 500: upstream unavailable"},
		{"malformed JSON", http.StatusInternalServerError, `{"title":`, `API error 500: {"title":`},
		{"unknown JSON", http.StatusInternalServerError, `{"error":"unavailable"}`, `API error 500: {"error":"unavailable"}`},
		{"invalid field type", http.StatusForbidden, `{"title":403}`, `API error 403: {"title":403}`},
		{"HTTP status wins", http.StatusForbidden, `{"title":"Forbidden","status":404,"detail":"Access denied"}`, "API error 403: Forbidden - Access denied"},
		{"not found", http.StatusNotFound, `{"title":"Not Found","detail":"Key not found"}`, `api key not found: {"title":"Not Found","detail":"Key not found"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodDelete, r.Method)
				assert.Equal(t, "/v1/keys/test-key", r.URL.Path)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			err := NewClient(&Config{ServiceURL: srv.URL}).DeleteAPIKey(context.Background(), "test-key")
			require.EqualError(t, err, tc.wantErr)
			if tc.status == http.StatusNotFound {
				assert.ErrorIs(t, err, ErrKeyNotFound)
			} else {
				assert.NotErrorIs(t, err, ErrKeyNotFound)
			}
		})
	}
}

// Only the "issuer not registered" rejection marks a stack that predates an
// issuer. Other failures must stay distinguishable so callers do not treat
// them as an empty key list.
func TestListAPIKeys_ServiceNotRegistered(t *testing.T) {
	for _, tc := range []struct {
		name          string
		status        int
		body          string
		notRegistered bool
	}{
		{"unregistered issuer", http.StatusBadRequest, `{"detail":"Caller service not registered","status":400,"title":"Bad Request"}`, true},
		{"other bad request", http.StatusBadRequest, `{"detail":"Invalid owner","status":400}`, false},
		{"unauthorized", http.StatusUnauthorized, `{"title":"Unauthorized"}`, false},
		{"server error", http.StatusInternalServerError, "upstream unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			keys, err := NewClient(&Config{ServiceURL: srv.URL}).ListAPIKeys(context.Background())
			require.Error(t, err)
			assert.Nil(t, keys)
			assert.Equal(t, tc.notRegistered, errors.Is(err, ErrServiceNotRegistered), err.Error())
		})
	}
}

func TestCreateAPIKeyReturnsIDAndValue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"key-123","value":"nvapi-secret-value"}`))
	}))
	t.Cleanup(srv.Close)

	var key *APIKey
	debugOutput := captureStdout(t, func() {
		var err error
		key, err = NewClient(&Config{ServiceURL: srv.URL, ServiceID: "svc-id", Debug: true}).
			CreateAPIKey(context.Background(), "test", time.Now().Add(time.Hour), nil)
		require.NoError(t, err)
	})

	assert.Equal(t, "key-123", key.ID)
	assert.Equal(t, "nvapi-secret-value", key.Value)
	assert.Contains(t, debugOutput, "API key generation response status: 201")
	assert.NotContains(t, debugOutput, "nvapi-secret-value", "debug output must not print the new key")
}

func TestCreateAPIKeyWithoutIDInResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"value":"nvapi-secret-value"}`))
	}))
	t.Cleanup(srv.Close)

	key, err := NewClient(&Config{ServiceURL: srv.URL, ServiceID: "svc-id"}).
		CreateAPIKey(context.Background(), "test", time.Now().Add(time.Hour), nil)

	require.NoError(t, err)
	assert.Empty(t, key.ID)
	assert.Equal(t, "nvapi-secret-value", key.Value)
}

// captureStdout returns what fn writes to stdout, where debug logging goes.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	orig := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = orig }()
	done := make(chan string)
	go func() {
		out, _ := io.ReadAll(r)
		done <- string(out)
	}()
	fn()
	require.NoError(t, w.Close())
	return <-done
}
