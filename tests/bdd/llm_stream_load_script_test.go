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

package bdd_tmp

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestLLMStreamLoadScript drives the undeploy-under-load script against a fake
// streaming gateway. The action creates a marker file the until command reads,
// and the server degrades its responses once the marker exists, the way a
// Pylon without a registration drain fails while its instance stops.
func TestLLMStreamLoadScript(t *testing.T) {
	const complete = "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"a fixed \"}}]}\n\n" +
		"data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"response\"},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: [DONE]\n\n"
	for _, tc := range []struct {
		name       string
		afterBody  string
		afterCode  int
		dropAfter  bool
		actionFail bool
		neverEnds  bool
		untilHangs bool
		trickle    bool
		wantError  string
	}{
		{name: "complete streams", afterBody: complete},
		{name: "502 after removal", afterCode: http.StatusBadGateway, wantError: "HTTP 502"},
		{name: "stream cut before done", afterBody: strings.TrimSuffix(complete, "data: [DONE]\n\n"), wantError: "without data: [DONE]"},
		{name: "error event", afterBody: "data: {\"error\":{\"message\":\"upstream closed\"}}\n\ndata: [DONE]\n\n", wantError: "error event"},
		{name: "missing content", afterBody: "data: {\"choices\":[{\"delta\":{\"content\":\"a fixed \"}}]}\n\ndata: [DONE]\n\n", wantError: "content is incomplete"},
		{name: "non-string content", afterBody: "data: {\"choices\":[{\"delta\":{\"content\":7}}]}\n\ndata: [DONE]\n\n", wantError: "non-string content"},
		{name: "malformed choices", afterBody: "data: {\"choices\":{\"delta\":{}}}\n\ndata: [DONE]\n\n", wantError: "malformed choices"},
		{name: "connection dropped", dropAfter: true, wantError: "transport error"},
		{name: "stream never finishes", trickle: true, wantError: "unfinished"},
		{name: "action fails", afterBody: complete, actionFail: true, wantError: "action exited 1"},
		{name: "removal never observed", afterBody: complete, neverEnds: true, wantError: "did not print"},
		{name: "until command hangs", afterBody: complete, untilHangs: true, wantError: "did not print"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "removed")
			var calls atomic.Int32
			var sawKey atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				sawKey.Store(r.Header.Get("Authorization") == "Bearer test-function-key")
				body, code := complete, http.StatusOK
				if _, err := os.Stat(marker); err == nil {
					if tc.dropAfter {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err == nil {
							_ = conn.Close()
						}
						return
					}
					if tc.trickle {
						// Send a byte faster than the socket timeout so only a
						// total deadline can end the request.
						w.Header().Set("Content-Type", "text/event-stream")
						w.WriteHeader(http.StatusOK)
						for {
							_, _ = fmt.Fprint(w, ":\n")
							w.(http.Flusher).Flush()
							select {
							case <-r.Context().Done():
								return
							case <-time.After(200 * time.Millisecond):
							}
						}
					}
					body = tc.afterBody
					if tc.afterCode != 0 {
						code = tc.afterCode
					}
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(code)
				_, _ = fmt.Fprint(w, body)
			}))
			defer server.Close()
			defer server.CloseClientConnections()
			state := filepath.Join(dir, "cli.state")
			if err := os.WriteFile(state, []byte(`{"token":"admin-jwt","apiKey":"test-function-key"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			action := "touch " + marker
			if tc.actionFail {
				action = "false"
			}
			until := "cat " + marker
			if tc.neverEnds {
				until = "echo two-instances"
			}
			if tc.untilHangs {
				until = "sleep 5"
			}
			requestTimeout := "5"
			if tc.trickle {
				requestTimeout = "1"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "python3", "scripts/llm-stream-load.py",
				"--url", server.URL+"/v1/chat/completions",
				"--body", `{"model":"function-1/openai-compatible-sample","stream":true}`,
				"--state-file", state, "--expect-content", "fixed response",
				"--concurrency", "2", "--warmup", "0.2", "--action", action,
				"--until", until, "--until-output", "", "--until-timeout", "0.5",
				"--poll-interval", "0.05", "--tail", "0.2", "--request-timeout", requestTimeout, "--command-timeout", "0.2")
			output, err := cmd.CombinedOutput()
			if tc.wantError == "" {
				if err != nil || !strings.Contains(string(output), "llm stream load passed") {
					t.Fatalf("load failed: %v, output %s", err, output)
				}
			} else if err == nil || !strings.Contains(string(output), tc.wantError) || strings.Contains(string(output), "Traceback") {
				t.Fatalf("load error = %v, output %s, want %q", err, output, tc.wantError)
			}
			if strings.Contains(string(output), "test-function-key") || strings.Contains(string(output), "admin-jwt") {
				t.Fatal("load script exposed a credential")
			}
			if calls.Load() == 0 || !sawKey.Load() {
				t.Fatal("load script did not send authenticated requests")
			}
		})
	}
}

// TestLLMStreamLoadScriptRequiresAPIKey fails before sending load when the CLI
// state has no function API key.
func TestLLMStreamLoadScriptRequiresAPIKey(t *testing.T) {
	state := filepath.Join(t.TempDir(), "cli.state")
	if err := os.WriteFile(state, []byte(`{"token":"admin-jwt"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	output, err := exec.Command("python3", "scripts/llm-stream-load.py",
		"--url", "http://127.0.0.1:9/v1/chat/completions", "--body", "{}", "--state-file", state,
		"--action", "true", "--until", "true", "--until-output", "").CombinedOutput()
	if err == nil || !strings.Contains(string(output), "no function API key") || strings.Contains(string(output), "admin-jwt") {
		t.Fatalf("missing API key error = %v, output %s", err, output)
	}
}
