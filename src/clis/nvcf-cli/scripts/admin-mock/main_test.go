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
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func runAdminMockProcess(t *testing.T, name, port string) ([]byte, error) {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, "-test.run=^"+name+"$")
	command.Env = append(os.Environ(), "NVCF_ADMIN_MOCK_UT_ENTRY="+name, "NVCF_ADMIN_MOCK_UT_PORT="+port)
	// Go's coverage exit hooks also collect counters from nonzero subprocess exits.
	if dir := flag.Lookup("test.gocoverdir"); dir != nil && dir.Value.String() != "" {
		command.Env = append(command.Env, "GOCOVERDIR="+dir.Value.String())
	}
	output, err := command.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("mock process did not exit: %v", ctx.Err())
	}
	return output, err
}

func TestAdminMockRejectsInvalidPortInMain(t *testing.T) {
	if os.Getenv("NVCF_ADMIN_MOCK_UT_ENTRY") == "TestAdminMockRejectsInvalidPortInMain" {
		os.Args = []string{os.Args[0], os.Getenv("NVCF_ADMIN_MOCK_UT_PORT")}
		main()
		return
	}
	for _, port := range []string{"not-a-number", "0", "65536"} {
		t.Run(port, func(t *testing.T) {
			output, err := runAdminMockProcess(t, "TestAdminMockRejectsInvalidPortInMain", port)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 2 || !strings.Contains(string(output), "invalid port") {
				t.Fatalf("exit = %v, output = %s", err, output)
			}
		})
	}
}

func TestAdminMockReportsOccupiedPortInMain(t *testing.T) {
	if os.Getenv("NVCF_ADMIN_MOCK_UT_ENTRY") == "TestAdminMockReportsOccupiedPortInMain" {
		os.Args = []string{os.Args[0], os.Getenv("NVCF_ADMIN_MOCK_UT_PORT")}
		main()
		return
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	// Keep the listener reserved through child exit: this exercises a bind failure without a port handoff race.
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	output, err := runAdminMockProcess(t, "TestAdminMockReportsOccupiedPortInMain", port)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), "server error:") || !strings.Contains(string(output), "address already in use") {
		t.Fatalf("exit = %v, output = %s", err, output)
	}
}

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
