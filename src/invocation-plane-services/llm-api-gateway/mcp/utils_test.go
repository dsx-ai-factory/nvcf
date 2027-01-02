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

package mcp

import "testing"

func TestRedactServerURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "internal connector is preserved",
			input:    "http://mcp-connectors.orion.svc.cluster.local:8080/googlecalendar/",
			expected: "http://mcp-connectors.orion.svc.cluster.local:8080/googlecalendar/",
		},
		{
			name:     "external path is redacted",
			input:    "https://external-server.com/api/v1/endpoint",
			expected: "https://external-server.com/<redacted>",
		},
		{
			name:     "external query is redacted",
			input:    "https://external-server.com?token=secret",
			expected: "https://external-server.com/?<redacted>",
		},
		{
			name:     "external root is preserved",
			input:    "https://external-server.com/",
			expected: "https://external-server.com/",
		},
		{
			name:     "invalid url is preserved",
			input:    "not-a-url",
			expected: "not-a-url",
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := RedactServerURL(tt.input); got != tt.expected {
				t.Fatalf("RedactServerURL(%q) = %q, want %q", tt.input, got, tt.expected)
			}
		})
	}
}

type approvalTestToolStub struct {
	approval   *RequireApproval
	requires   bool
	calledWith string
}

func (s *approvalTestToolStub) GetRequireApproval() *RequireApproval {
	return s.approval
}

func (s *approvalTestToolStub) RequiresApprovalForTool(toolName string) bool {
	s.calledWith = toolName
	return s.requires
}

func TestRequireApprovalObjectHasAlways(t *testing.T) {
	t.Parallel()

	if (&RequireApprovalObject{}).HasAlways() {
		t.Fatal("empty object should not report always")
	}
	if !(&RequireApprovalObject{Always: []byte("always")}).HasAlways() {
		t.Fatal("object with always payload should report always")
	}
}

func TestRequiresApprovalAlwaysCollection(t *testing.T) {
	t.Parallel()

	always := "always"
	never := "never"

	tests := []struct {
		name  string
		tools []ApprovalTool
		want  bool
	}{
		{name: "no tools", tools: nil, want: false},
		{name: "nil approval", tools: []ApprovalTool{&approvalTestToolStub{}}, want: false},
		{name: "string always", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{String: &always}}}, want: true},
		{name: "string never", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{String: &never}}}, want: false},
		{name: "string never overrides object always", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{String: &never, Object: &RequireApprovalObject{Always: []byte("always")}}}}, want: false},
		{name: "object always", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{Object: &RequireApprovalObject{Always: []byte("always")}}}}, want: true},
		{name: "object without always", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{Object: &RequireApprovalObject{}}}}, want: false},
		{name: "both fields nil", tools: []ApprovalTool{&approvalTestToolStub{approval: &RequireApproval{}}}, want: false},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := RequiresApprovalAlways(tt.tools); got != tt.want {
				t.Fatalf("RequiresApprovalAlways() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRequiresApprovalForToolDelegation(t *testing.T) {
	t.Parallel()

	if RequiresApprovalForTool(nil, "search") {
		t.Fatal("nil tool should not require approval")
	}

	tool := &approvalTestToolStub{requires: true}
	if !RequiresApprovalForTool(tool, "search") {
		t.Fatal("delegated tool should report approval requirement")
	}
	if tool.calledWith != "search" {
		t.Fatalf("delegated tool called with %q, want %q", tool.calledWith, "search")
	}

	noApproval := &approvalTestToolStub{requires: false}
	if RequiresApprovalForTool(noApproval, "lookup") {
		t.Fatal("delegated tool should report no approval requirement")
	}
	if noApproval.calledWith != "lookup" {
		t.Fatalf("delegated tool called with %q, want %q", noApproval.calledWith, "lookup")
	}
}

func TestSanitizeServerLabelNormalization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "mixed characters", input: "My Server/Name!!", want: "my_server_name"},
		{name: "underscores and digits", input: "Google_Calendar-2024", want: "google_calendar_2024"},
		{name: "collapses and trims underscores", input: "___ABC___", want: "abc"},
		{name: "already sanitized", input: "lowercase_123", want: "lowercase_123"},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := SanitizeServerLabel(tt.input); got != tt.want {
				t.Fatalf("SanitizeServerLabel(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestSanitizeServerLabelEmptyFallback(t *testing.T) {
	t.Parallel()

	fallback := SanitizeServerLabel("")
	if fallback != "server" {
		t.Fatalf("SanitizeServerLabel(\"\") = %q, want server", fallback)
	}
	for _, input := range []string{"", "!!!", "---", "___", " / "} {
		got := SanitizeServerLabel(input)
		if got != fallback {
			t.Fatalf("SanitizeServerLabel(%q) = %q, want fallback %q", input, got, fallback)
		}
		if input != "" && got == input {
			t.Fatalf("SanitizeServerLabel(%q) should replace invalid characters", input)
		}
		if got != "" && (got[0] == '_' || got[len(got)-1] == '_') {
			t.Fatalf("SanitizeServerLabel(%q) = %q should not retain edge underscores", input, got)
		}
	}
}

func TestIsInternalConnectorBehavior(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "empty url", input: "", want: false},
		{name: "internal connector host", input: "http://mcp-connectors.orion.svc.cluster.local:8080/googlecalendar/", want: true},
		{name: "mcp-connectors host without cluster suffix", input: "https://mcp-connectors.example.com/path", want: true},
		{name: "cluster local host", input: "http://service.namespace.svc.cluster.local", want: true},
		{name: "external host", input: "https://external-server.com/api/v1", want: false},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := IsInternalConnector(tt.input); got != tt.want {
				t.Fatalf("IsInternalConnector(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

func TestIsInternalConnectorMalformedURLReturnsFalse(t *testing.T) {
	t.Parallel()

	malformed := []string{
		"http://[::1",
		"http://example.com/%zz",
		"http://example.com/\x7f",
	}

	for _, input := range malformed {
		input := input
		t.Run(input, func(t *testing.T) {
			t.Parallel()

			if IsInternalConnector(input) {
				t.Fatalf("IsInternalConnector(%q) = true, want false for malformed URL", input)
			}
		})
	}
}

func TestRedactServerURLMalformedURLPreserved(t *testing.T) {
	t.Parallel()

	malformed := []string{
		"http://[::1",
		"http://example.com/%zz",
		"http://example.com/\x7f",
	}

	for _, input := range malformed {
		input := input
		t.Run(input, func(t *testing.T) {
			t.Parallel()

			if got := RedactServerURL(input); got != input {
				t.Fatalf("RedactServerURL(%q) = %q, want unchanged malformed URL", input, got)
			}
		})
	}
}
