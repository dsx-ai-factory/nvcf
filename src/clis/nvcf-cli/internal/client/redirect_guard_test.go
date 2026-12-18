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

package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type headerRecorder struct {
	mu      sync.Mutex
	headers []http.Header
}

func (r *headerRecorder) server(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.headers = append(r.headers, req.Header.Clone())
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (r *headerRecorder) last(t *testing.T) http.Header {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.headers, "redirect target was not reached")
	return r.headers[len(r.headers)-1]
}

func redirectingServer(t *testing.T, target string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/landing" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, req, target+"/v2/nvcf/deployments/functions/f/versions/v", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newRedirectTestClient(t *testing.T, apiKey, token, nvctKey string) *Client {
	t.Helper()
	c, err := NewClient(&Config{
		AuthType:       AuthTypeBearer,
		APIKey:         apiKey,
		Token:          token,
		NVCTAPIKey:     nvctKey,
		BaseGRPCURL:    "localhost:0",
		DefaultTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestHTTPClients_DoNotSendCredentialsOnCrossOriginRedirect(t *testing.T) {
	tests := []struct {
		name   string
		client func(c *Client) *http.Client
		apiKey string
		token  string
		nvct   string
	}{
		{name: "multi-token transport", client: func(c *Client) *http.Client { return c.httpClient }, apiKey: "nvapi-user", token: "admin-jwt"},
		{name: "single bearer transport", client: func(c *Client) *http.Client { return c.httpClient }, apiKey: "nvapi-user"},
		{name: "task client", client: func(c *Client) *http.Client { return c.nvctHTTPClient }, apiKey: "nvapi-user", nvct: "nvapi-task"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &headerRecorder{}
			other := rec.server(t)
			origin := redirectingServer(t, other.URL)

			c := newRedirectTestClient(t, tt.apiKey, tt.token, tt.nvct)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, origin.URL+"/v2/nvcf/functions", nil)
			require.NoError(t, err)
			req.Header.Set("Cookie", "session=secret")
			resp, err := tt.client(c).Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()

			got := rec.last(t)
			assert.Empty(t, got.Get("Authorization"))
			assert.Empty(t, got.Get("Cookie"))
		})
	}
}

func TestHTTPClient_KeepsCredentialsOnSameOriginRedirect(t *testing.T) {
	var gotAuth string
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/next" {
			gotAuth = req.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, req, srv.URL+"/next", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	c := newRedirectTestClient(t, "nvapi-user", "", "")
	resp, err := c.httpClient.Get(srv.URL + "/v2/nvcf/functions")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "Bearer nvapi-user", gotAuth)
}

func TestUpdateFunctionSecrets_RefusesCrossOriginBodyRedirect(t *testing.T) {
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var hits int
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			hits++
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(target.Close)
		// Same host, another port: a different origin.
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			http.Redirect(w, req, target.URL+req.URL.Path, code)
		}))
		t.Cleanup(src.Close)

		c, err := NewClient(&Config{
			AuthType:       AuthTypeBearer,
			APIKey:         "nvapi-user",
			BaseHTTPURL:    src.URL,
			BaseGRPCURL:    "localhost:0",
			DefaultTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })

		err = c.UpdateFunctionSecrets(context.Background(), "f", "v",
			map[string]any{"secrets": []map[string]string{{"name": "k", "value": "secret-value"}}})
		require.Error(t, err, "status %d", code)
		assert.Zero(t, hits, "status %d: secret body was replayed to another origin", code)
	}
}

func TestHostOverride_SurvivesRedirectToEquivalentHost(t *testing.T) {
	var gotHost, gotAuth string
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/end" {
			gotHost, gotAuth = req.Host, req.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}
		// Same endpoint, spelled in lowercase: an absolute redirect drops the
		// caller's Host header, so the override must be applied again.
		http.Redirect(w, req, strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)+"/end", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	base := strings.Replace(srv.URL, "127.0.0.1", "LOCALHOST", 1)

	c, err := NewClient(&Config{
		AuthType:       AuthTypeBearer,
		APIKey:         "nvapi-user",
		BaseHTTPURL:    base,
		APIHost:        "api.example.test",
		BaseGRPCURL:    "localhost:0",
		DefaultTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	resp, err := c.httpClient.Get(base + "/start")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "api.example.test", gotHost)
	assert.Equal(t, "Bearer nvapi-user", gotAuth)
}
