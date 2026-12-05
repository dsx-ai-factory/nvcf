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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminMockHandlerRoutes(t *testing.T) {
	for _, row := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/v2/nvcf/accounts", 200},
		{"GET", "/v2/nvcf/accounts/account/queues/functions/function", 200},
		{"GET", "/v2/nvcf/accounts/account/queues/functions/function/versions/version", 200},
		{"PATCH", "/v2/nvcf/accounts/account", 200},
		{"PUT", "/v2/nvcf/accounts/account/secrets/functions/function/versions/version", 204},
		{"PUT", "/v2/nvcf/accounts/account/secrets/telemetries/telemetry", 204},
		{"GET", "/missing", 404}, {"PATCH", "/missing", 404}, {"PUT", "/missing", 404}, {"DELETE", "/missing", 404},
	} {
		t.Run(row.method+row.path, func(t *testing.T) {
			request := httptest.NewRequest(row.method, row.path, strings.NewReader(`{"fixture":true}`))
			response := httptest.NewRecorder()
			handler(response, request)
			if response.Code != row.status {
				t.Fatalf("HTTP %d, want %d", response.Code, row.status)
			}
			if row.status == 200 {
				if response.Header().Get("Content-Type") != "application/json" {
					t.Error("missing JSON content type")
				}
				if !json.Valid(response.Body.Bytes()) {
					t.Fatalf("invalid JSON response: %s", response.Body)
				}
				if strings.Contains(row.path, "/queues/") && !strings.Contains(response.Body.String(), `"functionId":"function"`) {
					t.Error("function identity missing from queue response")
				}
			}
		})
	}
}

func TestAdminMockJSONEncodingFailure(t *testing.T) {
	response := httptest.NewRecorder()
	okJSON(response, make(chan int))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("HTTP %d, want 500", response.Code)
	}
	drainRequestBody(&http.Request{})
}
