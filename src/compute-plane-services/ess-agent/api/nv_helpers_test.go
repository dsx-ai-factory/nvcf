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

package api

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/vault/sdk/helper/consts"
	"github.com/stretchr/testify/require"
)

func TestLogRequestId(t *testing.T) {
	tests := map[string]struct {
		reqMethod      string
		respBody       []byte
		reqURL         string
		respStatusCode int
		expcetedLog    string
	}{
		"ess: success log": {
			reqMethod:      "GET",
			respBody:       []byte(`success`),
			reqURL:         "http://ess.agent.com/v1/testpath",
			respStatusCode: http.StatusOK,
			expcetedLog:    "ESS request | ESS Agent Id: 987654321 | Namespace: test | URL: GET http://ess.agent.com/v1/testpath | Code: 200 | Request Id: 123456",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var logOutput bytes.Buffer

			// Create a logger with the logOutput buffer
			logger := hclog.New(&hclog.LoggerOptions{
				Name:   "test",
				Output: &logOutput,
				Level:  hclog.Info,
			})

			resp := createTestResponse(tt.respStatusCode, string(tt.respBody), tt.reqMethod, tt.reqURL)
			resp.Response.Request.Header.Add(HttpHeaderNameEssAgentID, "987654321")
			LogRequestId("test", &resp, logger)
			require.Contains(t, logOutput.String(), tt.expcetedLog)
		})
	}
}

func TestRedirectCredentialForwarding(t *testing.T) {
	type capture struct {
		mu    sync.Mutex
		hits  int
		token string
		mfa   string
		auth  string
		extra string
	}
	record := func(c *capture) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.hits++
			c.token = req.Header.Get(consts.AuthHeaderName)
			c.mfa = req.Header.Get("X-ESS-MFA")
			c.auth = req.Header.Get("Authorization")
			c.extra = req.Header.Get("X-Extra")
			w.Write([]byte("ok"))
		}
	}

	// A separate listener on the same host name but a different port is a
	// different origin.
	other := &capture{}
	otherConfig, otherLn := testHTTPServer(t, record(other))
	defer otherLn.Close()
	otherPort := otherConfig.Address
	// The same listener reached through a different host name.
	otherHost := strings.Replace(otherConfig.Address, "127.0.0.1", "localhost", 1)

	tests := map[string]struct {
		location  func(self string) string
		target    *capture
		wantToken string
	}{
		"same origin keeps credentials": {
			location:  func(self string) string { return self },
			wantToken: "secret-token",
		},
		"different port drops credentials": {
			location: func(string) string { return otherPort },
			target:   other,
		},
		"different host drops credentials": {
			location: func(string) string { return otherHost },
			target:   other,
		},
	}

	for name, tc := range tests {
		for _, mode := range []string{"retryable", "http"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				self := &capture{}
				var selfAddr string
				mux := http.NewServeMux()
				mux.HandleFunc("/v1/secret/data", func(w http.ResponseWriter, req *http.Request) {
					w.Header().Set("Location", tc.location(selfAddr)+"/v1/target")
					w.WriteHeader(http.StatusTemporaryRedirect)
				})
				mux.HandleFunc("/v1/target", record(self))
				config, ln := testHTTPServer(t, mux)
				defer ln.Close()
				selfAddr = config.Address

				target := tc.target
				if target == nil {
					target = self
				}
				target.mu.Lock()
				target.hits, target.token, target.mfa = 0, "unset", "unset"
				target.mu.Unlock()

				client, err := NewClient(config)
				require.NoError(t, err)
				client.SetToken("secret-token")

				req := client.NewRequest(http.MethodGet, "/v1/secret/data")
				req.MFAHeaderVals = []string{"mfa-method:123456"}
				// Written directly, so the keys are not canonical.
				req.Headers["authorization"] = []string{"Bearer direct"}
				req.Headers["x-extra"] = []string{"kept"}

				var resp *Response
				if mode == "retryable" {
					resp, err = client.rawRequestWithContext(context.Background(), req)
				} else {
					resp, err = client.httpRequestWithContext(context.Background(), req)
				}
				require.NoError(t, err)
				if resp != nil && resp.Body != nil {
					resp.Body.Close()
				}

				target.mu.Lock()
				defer target.mu.Unlock()
				require.Equal(t, 1, target.hits)
				require.Equal(t, tc.wantToken, target.token)
				if tc.wantToken == "" {
					require.Empty(t, target.mfa)
				}
				// Request.Headers is sent only on the retryable path.
				if mode == "retryable" {
					require.Equal(t, "kept", target.extra)
					if tc.wantToken == "" {
						require.Empty(t, target.auth)
					} else {
						require.Equal(t, "Bearer direct", target.auth)
					}
				}
			})
		}
	}
}

func TestSameRedirectHost(t *testing.T) {
	cases := []struct {
		from, to string
		want     bool
	}{
		{"https://ess.example:8200/v1/a", "https://ess.example:8200/v1/b", true},
		{"https://ESS.example:8200/v1/a", "https://ess.EXAMPLE:8200/v1/b", true},
		{"https://ess.example/v1/a", "https://ess.example:443/v1/b", true},
		{"http://ess.example/v1/a", "http://ess.example:80/v1/b", true},
		{"https://ess.example:8200/v1/a", "https://ess.example:8443/v1/b", false},
		{"https://ess.example/v1/a", "https://ess.example:8443/v1/b", false},
		{"http://ess.example/v1/a", "https://ess.example/v1/b", false},
		{"https://ess.example/v1/a", "https://other.example/v1/b", false},
		// Distinct Unicode letters must not be folded together.
		{"https://\u03c3.example/v1/a", "https://\u03c2.example/v1/b", false},
		{"https://\u03c3.example/v1/a", "https://\u03a3.example/v1/b", false},
	}
	for _, tc := range cases {
		from, err := url.Parse(tc.from)
		require.NoError(t, err)
		to, err := url.Parse(tc.to)
		require.NoError(t, err)
		require.Equal(t, tc.want, sameRedirectHost(from, to), "%s -> %s", tc.from, tc.to)
	}
}
