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

package prompt

import "testing"

func TestTemplateQueryAdditional(t *testing.T) {
	const systemPrompt = "<|im_start|>system\nJudge whether the Document meets the requirements based on the Query and the Instruct provided. Note that the answer can only be 'yes' or 'no'.<|im_end|>\n<|im_start|>user\n"

	tests := []struct {
		name        string
		instruction string
		query       string
		want        string
	}{
		{
			name:        "default instruction",
			instruction: "",
			query:       "how do I reset my password?",
			want: systemPrompt +
				"<Instruct>: Check if the query is relevant to the document given\n" +
				"<Query>: how do I reset my password?\n",
		},
		{
			name:        "custom instruction",
			instruction: "Rank documents by relevance.",
			query:       "best running shoes",
			want: systemPrompt +
				"<Instruct>: Rank documents by relevance.\n" +
				"<Query>: best running shoes\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := TemplateQuery(tt.instruction, tt.query); got != tt.want {
				t.Fatalf("TemplateQuery() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTemplateDocumentAdditional(t *testing.T) {
	const document = "exact document formatting"
	want := "<Document>: exact document formatting<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n"

	if got := TemplateDocument(document); got != want {
		t.Fatalf("TemplateDocument() = %q, want %q", got, want)
	}
}

func TestExtractDocumentFromTemplateAdditional(t *testing.T) {
	const document = "document body"

	embeddedDocument := "start " +
		RerankDocumentPrefix + "embedded prefix should remain; " +
		RerankAssistantSuffix + "embedded suffix should remain end"

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "full wrapper",
			input: RerankDocumentPrefix + document + RerankAssistantSuffix,
			want:  document,
		},
		{
			name:  "missing prefix",
			input: document + RerankAssistantSuffix,
			want:  document,
		},
		{
			name:  "missing suffix",
			input: RerankDocumentPrefix + document,
			want:  document,
		},
		{
			name:  "missing prefix and suffix",
			input: document,
			want:  document,
		},
		{
			name:  "embedded prefix and suffix remain",
			input: RerankDocumentPrefix + embeddedDocument + RerankAssistantSuffix,
			want:  embeddedDocument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ExtractDocumentFromTemplate(tt.input); got != tt.want {
				t.Fatalf("ExtractDocumentFromTemplate() = %q, want %q", got, tt.want)
			}
		})
	}
}
