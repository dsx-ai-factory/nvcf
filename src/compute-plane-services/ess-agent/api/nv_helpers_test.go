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
	var mu sync.Mutex
	var gotToken, gotMFA string
	var targetHits int
	target := func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		targetHits++
		gotToken = req.Header.Get(consts.AuthHeaderName)
		gotMFA = req.Header.Get("X-ESS-MFA")
		w.Write([]byte("ok"))
	}
	targetConfig, targetLn := testHTTPServer(t, http.HandlerFunc(target))
	defer targetLn.Close()

	// The target listens on 127.0.0.1; "localhost" names a different host.
	otherHostAddr := strings.Replace(targetConfig.Address, "127.0.0.1", "localhost", 1)

	tests := map[string]struct {
		location  string
		wantToken string
	}{
		"same host keeps credentials":      {location: targetConfig.Address, wantToken: "secret-token"},
		"different host drops credentials": {location: otherHostAddr, wantToken: ""},
	}

	for name, tc := range tests {
		for _, mode := range []string{"retryable", "http"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				mu.Lock()
				gotToken, gotMFA, targetHits = "unset", "unset", 0
				mu.Unlock()

				redirector := func(w http.ResponseWriter, req *http.Request) {
					w.Header().Set("Location", tc.location+"/v1/secret/data")
					w.WriteHeader(http.StatusTemporaryRedirect)
				}
				config, ln := testHTTPServer(t, http.HandlerFunc(redirector))
				defer ln.Close()

				client, err := NewClient(config)
				require.NoError(t, err)
				client.SetToken("secret-token")

				req := client.NewRequest(http.MethodGet, "/v1/secret/data")
				req.MFAHeaderVals = []string{"mfa-method:123456"}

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

				mu.Lock()
				defer mu.Unlock()
				require.Equal(t, 1, targetHits)
				require.Equal(t, tc.wantToken, gotToken)
				if tc.wantToken == "" {
					require.Empty(t, gotMFA)
				}
			})
		}
	}
}
