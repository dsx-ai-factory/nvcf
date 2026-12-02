// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func namedHandler(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Handler", name)
		w.WriteHeader(http.StatusOK)
	})
}

// TestRegisterAPIProxiesForwardsOnlySPAReads checks that only the reads the SPA
// issues reach the token-injecting proxies. Every other path under a proxied API
// prefix must be rejected rather than forwarded with the service token.
func TestRegisterAPIProxiesForwardsOnlySPAReads(t *testing.T) {
	router := http.NewServeMux()
	registerAPIProxies(router, namedHandler("nvcf"), namedHandler("sis"))
	router.Handle("/", namedHandler("spa"))

	tests := []struct {
		method      string
		path        string
		wantStatus  int
		wantHandler string
	}{
		{http.MethodGet, "/v2/nvcf/accounts", http.StatusOK, "nvcf"},
		{http.MethodGet, "/v2/nvcf/accounts/acct/functions?limit=10", http.StatusOK, "nvcf"},
		{http.MethodGet, "/v2/nvcf/accounts/acct/functions/fn/versions/ver", http.StatusOK, "nvcf"},
		{http.MethodGet, "/v2/nvcf/accounts/acct/deployments", http.StatusOK, "nvcf"},
		{http.MethodGet, "/v2/nvcf/accounts/acct/deployments/functions/fn/versions/ver", http.StatusOK, "nvcf"},
		{http.MethodHead, "/v2/nvcf/accounts/acct/functions", http.StatusOK, "nvcf"},
		{http.MethodGet, "/v1/si/accounts/acct/clusters", http.StatusOK, "sis"},
		{http.MethodGet, "/v1/si/accounts/acct/clusters/cluster", http.StatusOK, "sis"},

		{http.MethodGet, "/v2/nvcf/accounts/", http.StatusNotFound, ""},
		{http.MethodGet, "/v2/nvcf/accounts/acct/registry-credentials", http.StatusNotFound, ""},
		{http.MethodGet, "/v2/nvcf/accounts/acct/secrets", http.StatusNotFound, ""},
		{http.MethodGet, "/v2/nvcf/accounts/acct/functions/fn/versions/ver/instances", http.StatusNotFound, ""},
		{http.MethodGet, "/v2/nvcf/queues/functions/fn", http.StatusNotFound, ""},
		{http.MethodGet, "/v1/nvct/accounts/acct/tasks", http.StatusNotFound, ""},
		{http.MethodGet, "/v1/si/accounts/acct/clusters/cluster/credentials", http.StatusNotFound, ""},
		{http.MethodPost, "/v2/nvcf/accounts/acct/functions", http.StatusNotFound, ""},

		{http.MethodGet, "/clusters", http.StatusOK, "spa"},
	}

	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if got := rec.Header().Get("X-Handler"); got != tt.wantHandler {
				t.Errorf("handler = %q, want %q", got, tt.wantHandler)
			}
		})
	}
}

// TestRegisterAPIProxiesRejectsEncodedTraversal checks that an allowlisted
// route does not forward an ID that decodes to a path separator or a dot
// segment, which the upstream could resolve to a different path.
func TestRegisterAPIProxiesRejectsEncodedTraversal(t *testing.T) {
	router := http.NewServeMux()
	registerAPIProxies(router, namedHandler("nvcf"), namedHandler("sis"))
	router.Handle("/", namedHandler("spa"))

	paths := []string{
		"/v2/nvcf/accounts/acct%2Fsecrets/functions",
		"/v2/nvcf/accounts/acct%2fsecrets/functions",
		"/v2/nvcf/accounts/acct%5Csecrets/functions",
		"/v2/nvcf/accounts/%2E%2E/functions",
		"/v2/nvcf/accounts/acct/functions/%2e%2e/versions/ver",
		"/v2/nvcf/accounts/acct/functions/fn/versions/%2E",
		"/v1/si/accounts/acct/clusters/..%2F..%2Fsecrets",
	}
	for _, p := range paths {
		t.Run(p, func(t *testing.T) {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))

			if got := rec.Header().Get("X-Handler"); got == "nvcf" || got == "sis" {
				t.Errorf("forwarded to %s with status %d", got, rec.Code)
			}
			if rec.Code == http.StatusOK {
				t.Errorf("status = %d, want an error", rec.Code)
			}
		})
	}
}
