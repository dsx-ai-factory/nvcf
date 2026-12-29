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

package output

import "testing"

func TestXMLThinkReasoningConfigAdditional(t *testing.T) {
	cfg := XMLThinkReasoningConfig()
	if cfg == nil {
		t.Fatal("XMLThinkReasoningConfig() returned nil")
	}
	if got := cfg.Prefill(); got != "" {
		t.Errorf("Prefill() = %q, want %q", got, "")
	}

	beginCases := []struct {
		token string
		want  bool
	}{
		{"<think>", true},
		{"<think>suffix", true},
		{"<think>\ncontent", true},
		{"<thin", false},
		{"<Think>", false},
		{"prefix<think>", false},
		{"", false},
	}
	for _, tc := range beginCases {
		if got := cfg.IsBegin(tc.token); got != tc.want {
			t.Errorf("IsBegin(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}

	endCases := []struct {
		token string
		want  bool
	}{
		{"</think>", true},
		{"</think>suffix", false},
		{"prefix</think>", false},
		{"</think", false},
		{"", false},
	}
	for _, tc := range endCases {
		if got := cfg.IsEnd(tc.token); got != tc.want {
			t.Errorf("IsEnd(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}
}

func TestXMLThinkWithPrefillReasoningConfigAdditional(t *testing.T) {
	cfg := XMLThinkWithPrefillReasoningConfig()
	if cfg == nil {
		t.Fatal("XMLThinkWithPrefillReasoningConfig() returned nil")
	}

	const wantPrefill = "\n<think>\n"
	if got := cfg.Prefill(); got != wantPrefill {
		t.Errorf("Prefill() = %q, want %q", got, wantPrefill)
	}

	beginCases := []struct {
		token string
		want  bool
	}{
		{wantPrefill, true},
		{wantPrefill + "suffix", true},
		{"\n<think>", false},
		{"<think>\n", false},
		{"prefix" + wantPrefill, false},
		{"", false},
	}
	for _, tc := range beginCases {
		if got := cfg.IsBegin(tc.token); got != tc.want {
			t.Errorf("IsBegin(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}

	endCases := []struct {
		token string
		want  bool
	}{
		{"</think>", true},
		{"</think>\n", false},
		{"prefix</think>", false},
		{"</think", false},
		{"", false},
	}
	for _, tc := range endCases {
		if got := cfg.IsEnd(tc.token); got != tc.want {
			t.Errorf("IsEnd(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}
}

func TestNewReasoningConfigImplCustomAdditional(t *testing.T) {
	const (
		begin   = "<BEGIN>"
		end     = "<END>"
		prefill = "PREFILL"
	)

	cfg := NewReasoningConfigImpl(begin, end, prefill)
	if cfg == nil {
		t.Fatal("NewReasoningConfigImpl() returned nil")
	}
	if got := cfg.Prefill(); got != prefill {
		t.Errorf("Prefill() = %q, want %q", got, prefill)
	}

	beginCases := []struct {
		token string
		want  bool
	}{
		{begin, true},
		{begin + "suffix", true},
		{"prefix" + begin, false},
		{"<BEGIN", false},
		{"", false},
	}
	for _, tc := range beginCases {
		if got := cfg.IsBegin(tc.token); got != tc.want {
			t.Errorf("IsBegin(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}

	endCases := []struct {
		token string
		want  bool
	}{
		{end, true},
		{end + "suffix", false},
		{"prefix" + end, false},
		{"<EN", false},
		{"", false},
	}
	for _, tc := range endCases {
		if got := cfg.IsEnd(tc.token); got != tc.want {
			t.Errorf("IsEnd(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}
}

func TestNewCohereReasoningConfigAdditional(t *testing.T) {
	cfg := NewCohereReasoningConfig()
	if cfg == nil {
		t.Fatal("NewCohereReasoningConfig() returned nil")
	}
	if got := cfg.Prefill(); got != "" {
		t.Errorf("Prefill() = %q, want %q", got, "")
	}

	beginCases := []struct {
		token string
		want  bool
	}{
		{"<|START_THINKING|>", true},
		{"<|START_THINKING|>suffix", true},
		{"prefix<|START_THINKING|>", false},
		{"<|START_THINKING|", false},
		{"<|start_thinking|>", false},
		{"", false},
	}
	for _, tc := range beginCases {
		if got := cfg.IsBegin(tc.token); got != tc.want {
			t.Errorf("IsBegin(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}

	endCases := []struct {
		token string
		want  bool
	}{
		{"<|END_THINKING|>", true},
		{"<|END_THINKING|>suffix", false},
		{"prefix<|END_THINKING|>", false},
		{"<|END_THINKING|", false},
		{"<|end_thinking|>", false},
		{"", false},
	}
	for _, tc := range endCases {
		if got := cfg.IsEnd(tc.token); got != tc.want {
			t.Errorf("IsEnd(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}
}
