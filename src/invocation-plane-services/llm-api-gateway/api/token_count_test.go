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
	"encoding/json"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/api/adapters/openairesponses"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
)

func TestMediaInputContributesToTokenEstimate(t *testing.T) {
	for _, kind := range []string{"audio_url", "video_url", "input_audio"} {
		t.Run(kind, func(t *testing.T) {
			estimate := func(data string) int {
				var request *models.ChatCompletionRequest
				if kind == "input_audio" {
					var responseRequest openairesponses.CreateRequest
					body := `{"model":"model","input":[{"role":"user","content":[{"type":"input_audio","input_audio":{"format":"ogg","data":"` + data + `"}}]}]}`
					if err := json.Unmarshal([]byte(body), &responseRequest); err != nil {
						t.Fatal(err)
					}
					request = ConvertToChatCompletionRequest(&responseRequest)
				} else {
					body := `{"model":"model","messages":[{"role":"user","content":[{"type":"` + kind + `","` + kind + `":{"url":"data:media;base64,` + data + `"}}]}]}`
					if err := json.Unmarshal([]byte(body), &request); err != nil {
						t.Fatal(err)
					}
				}
				return estimatedInputTokensForNormalizedRequest(request.Model, request)
			}
			if short, long := estimate("AAAA"), estimate(strings.Repeat("AAAA", 128)); long <= short {
				t.Fatalf("media omitted from estimate: short=%d long=%d", short, long)
			}
		})
	}
}

func TestEstimatedInputTokensIncludesForwardedToolPayloads(t *testing.T) {
	t.Parallel()

	description := strings.Repeat("lookup field ", 32)
	parameters := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{
				"type":        "string",
				"description": description,
			},
		},
	}
	request := &models.ChatCompletionRequest{
		Model: "test-model",
		Messages: &[]models.ChatMessage{
			{
				Role:    models.ChatCompletionRoleUser,
				Content: models.SingleTextContent("hello"),
			},
		},
	}
	baseline := estimatedInputTokensForNormalizedRequest(request.Model, request)

	request.Tools = &[]models.ChatTool{
		{
			Type: models.ToolTypeFunction,
			Function: models.ChatFunctionSpec{
				Name:        "lookup",
				Description: &description,
				Parameters:  &parameters,
			},
		},
	}

	got := estimatedInputTokensForNormalizedRequest(request.Model, request)
	if got <= baseline {
		t.Fatalf("estimated input tokens = %d, want > baseline %d", got, baseline)
	}
}

func TestEstimatedInputTokensIncludesForwardedMultimodalPayloads(t *testing.T) {
	t.Parallel()

	request := &models.ChatCompletionRequest{
		Model: "test-model",
		Messages: &[]models.ChatMessage{
			{
				Role: models.ChatCompletionRoleUser,
				Content: []models.ContentPart{
					models.ContentPartText("describe this"),
				},
			},
		},
	}
	baseline := estimatedInputTokensForNormalizedRequest(request.Model, request)

	(*request.Messages)[0].Content = append(
		(*request.Messages)[0].Content,
		&models.ContentPartImageURL{
			URL:    "data:image/png;base64," + strings.Repeat("a", 512),
			Detail: "high",
		},
		models.ContentPartDocument{
			Data: map[string]any{
				"title": "specification",
				"body":  strings.Repeat("document content ", 64),
			},
		},
	)

	got := estimatedInputTokensForNormalizedRequest(request.Model, request)
	if got <= baseline {
		t.Fatalf("estimated input tokens = %d, want > baseline %d", got, baseline)
	}
}

func TestEstimatedTokenCountForValueFallsBackWhenJSONMarshalFails(t *testing.T) {
	t.Parallel()

	got := estimatedTokenCountForValue(make(chan int))
	if got == 0 {
		t.Fatal("estimated token count = 0, want fallback estimate")
	}
}

func TestConvertToChatCompletionRequestNamespaceToolsAndContentOutput(t *testing.T) {
	var request openairesponses.CreateRequest
	body := `{"model":"model",
		"tools":[
			{"type":"namespace","name":"a","description":"A","tools":[
				{"type":"function","name":"run","description":"Run a","parameters":{"type":"object"}}]},
			{"type":"namespace","name":"b","description":"B","tools":[
				{"type":"function","name":"run","description":"Run b","parameters":{"type":"object"}},
				{"type":"function","name":"stop","parameters":{"type":"object"}}]},
			{"type":"function","name":"top","parameters":{"type":"object"}}],
		"input":[
			{"type":"function_call","namespace":"a","name":"run","call_id":"c1","arguments":"{}"},
			{"type":"function_call_output","call_id":"c1","output":[{"type":"input_text","text":"picked question"}]},
			{"type":"function_call","name":"top","call_id":"c2","arguments":"{}"},
			{"type":"function_call_output","call_id":"c2","output":"plain"}]}`
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		t.Fatal(err)
	}
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}

	chat := ConvertToChatCompletionRequest(&request)

	var names []string
	for _, tool := range *chat.Tools {
		names = append(names, tool.Function.Name)
	}
	if got, want := strings.Join(names, ","), "run,run,stop,top"; got != want {
		t.Fatalf("tool names = %s, want %s", got, want)
	}

	var toolTexts []string
	for _, message := range *chat.Messages {
		if message.Role != models.ChatCompletionRoleTool {
			continue
		}
		for _, part := range message.Content {
			if text, ok := part.(models.ContentPartText); ok {
				toolTexts = append(toolTexts, text.String())
			}
		}
	}
	if got, want := strings.Join(toolTexts, ","), "picked question,plain"; got != want {
		t.Fatalf("tool output text = %s, want %s", got, want)
	}
}

func TestConvertToChatCompletionRequestCustomTools(t *testing.T) {
	var request openairesponses.CreateRequest
	body := `{"model":"model",
		"tools":[
			{"type":"custom","name":"apply_patch","description":"Apply a patch"},
			{"type":"namespace","name":"editor","description":"Editing","tools":[
				{"type":"custom","name":"insert"},
				{"type":"function","name":"open","parameters":{"type":"object"}}]}],
		"input":[
			{"type":"custom_tool_call","call_id":"c1","name":"apply_patch","input":"*** Begin Patch"},
			{"type":"custom_tool_call_output","call_id":"c1","output":[{"type":"input_text","text":"applied"}]}]}`
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		t.Fatal(err)
	}
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}

	chat := ConvertToChatCompletionRequest(&request)

	var names []string
	for _, tool := range *chat.Tools {
		names = append(names, tool.Function.Name)
	}
	if got, want := strings.Join(names, ","), "apply_patch,insert,open"; got != want {
		t.Fatalf("tool names = %s, want %s", got, want)
	}

	messages := *chat.Messages
	if len(messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(messages))
	}
	call := (*messages[0].ToolCalls)[0]
	if call.ID != "c1" || call.Function.Name != "apply_patch" || call.Function.Arguments != "*** Begin Patch" {
		t.Fatalf("unexpected tool call: %+v", call)
	}
	if messages[1].Role != models.ChatCompletionRoleTool || *messages[1].ToolCallID != "c1" {
		t.Fatalf("unexpected tool result: %+v", messages[1])
	}
	if estimatedInputTokensForNormalizedRequest(chat.Model, chat) <= 0 {
		t.Fatal("expected a positive token estimate")
	}
}

func TestCustomToolFormatText(t *testing.T) {
	var request openairesponses.CreateRequest
	body := `{"model":"model","input":"hi","tools":[
		{"type":"custom","name":"a","format":{"type":"text"}},
		{"type":"custom","name":"b"},
		{"type":"namespace","name":"ns","description":"d","tools":[
			{"type":"custom","name":"c","format":{"type":"grammar","syntax":"lark","definition":"start: /x/"}},
			{"type":"function","name":"f"}]}]}`
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		t.Fatal(err)
	}

	got := customToolFormatText(request.Tools)
	want := `{"type":"text"}{"type":"grammar","syntax":"lark","definition":"start: /x/"}`
	if got != want {
		t.Fatalf("format text = %s, want %s", got, want)
	}
	if estimatedTokenCountForText(got) <= 0 {
		t.Fatal("expected format text to contribute tokens")
	}
}

func inlineMediaBlob(prefix string, payload int) string {
	return prefix + strings.Repeat("A", payload)
}

func chatRequestEstimate(t *testing.T, body string) int {
	t.Helper()

	var request models.ChatCompletionRequest
	if err := json.Unmarshal([]byte(body), &request); err != nil {
		t.Fatal(err)
	}
	return estimatedInputTokensForNormalizedRequest(request.Model, &request) +
		estimatedTokenCountForUnmodeledChatFields([]byte(body), *request.Messages)
}

func contentPartEstimate(raw string) int {
	return estimatedTokenCountForMessageContent(models.ChatMessageContent{models.ContentPartRaw(raw)})
}

func TestInlineMediaLookalikesOutsideMediaPartsAreCountedInFull(t *testing.T) {
	t.Parallel()

	blob := inlineMediaBlob("data:image/png;base64,", 1<<20)
	filler := strings.Repeat("x", len(blob))
	const fullCharge = 200_000

	requests := map[string]string{
		"text part":            `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"%s"}]}]}`,
		"string content":       `{"model":"m","messages":[{"role":"user","content":"%s"}]}`,
		"system message":       `{"model":"m","messages":[{"role":"system","content":"%s"},{"role":"user","content":"hi"}]}`,
		"tool call arguments":  `{"model":"m","messages":[{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":"%s"}}]}]}`,
		"tool result text":     `{"model":"m","messages":[{"role":"tool","tool_call_id":"c","content":"%s"}]}`,
		"metadata":             `{"model":"m","metadata":{"k":"%s"},"messages":[{"role":"user","content":"hi"}]}`,
		"unmodeled member":     `{"model":"m","extra":{"type":"image_url","image_url":{"url":"%s"}},"messages":[{"role":"user","content":"hi"}]}`,
		"unmodeled message":    `{"model":"m","messages":[{"role":"user","content":"hi","extra":{"type":"input_audio","input_audio":{"data":"%s","format":"wav"}}}]}`,
		"text part media keys": `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi","image_url":{"url":"%s"},"format":"wav"}]}]}`,
	}
	for name, template := range requests {
		t.Run("chat "+name, func(t *testing.T) {
			t.Parallel()

			got := chatRequestEstimate(t, strings.ReplaceAll(template, "%s", blob))
			if want := chatRequestEstimate(t, strings.ReplaceAll(template, "%s", filler)); got != want {
				t.Fatalf("estimate = %d, want %d, the same as plain text of that length", got, want)
			}
			if got < fullCharge {
				t.Fatalf("estimate = %d, want at least %d", got, fullCharge)
			}
		})
	}

	b64 := strings.Repeat("A", 1<<20)
	prose := strings.Repeat("hello world ", 1<<17)
	parts := []struct {
		name, template, payload string
	}{
		{"text part with media keys", `{"type":"text","text":"hi","input_audio":{"data":"%s","format":"wav"}}`, b64},
		{"unknown type with media keys", `{"type":"custom","image_url":{"url":"%s"}}`, blob},
		{"no type", `{"image_url":{"url":"%s"}}`, blob},
		{"image_url as a string", `{"type":"image_url","image_url":"%s"}`, blob},
		{"image_url with an audio URL", `{"type":"image_url","image_url":{"url":"data:audio/wav;base64,%s"}}`, b64},
		{"audio_url with an image URL", `{"type":"audio_url","audio_url":{"url":"data:image/png;base64,%s"}}`, b64},
		{"video_url with a text URL", `{"type":"video_url","video_url":{"url":"data:text/plain;base64,%s"}}`, b64},
		{"input_audio that is not base64", `{"type":"input_audio","input_audio":{"data":"%s","format":"wav"}}`, prose},
		{"input_file with a text file", `{"type":"input_file","file_data":"data:text/plain;base64,%s"}`, b64},
		{"file with a plain string", `{"type":"file","file":{"file_data":"%s"}}`, b64},
		{"capitalized type key", `{"Type":"image_url","image_url":{"url":"%s"}}`, blob},
		{"payload under another key", `{"type":"image_url","image_url":{"detail":"%s"}}`, blob},
		{"image_url with prose after the prefix", `{"type":"image_url","image_url":{"url":"data:image/png;base64,%s"}}`, prose},
	}
	for _, tt := range parts {
		t.Run("part "+tt.name, func(t *testing.T) {
			t.Parallel()

			raw := strings.ReplaceAll(tt.template, "%s", tt.payload)
			if got, want := contentPartEstimate(raw), estimatedTokenCountForRawJSON([]byte(raw)); got != want {
				t.Fatalf("estimate = %d, want %d, the whole part counted as text", got, want)
			}
			if got := contentPartEstimate(raw); got < fullCharge {
				t.Fatalf("estimate = %d, want at least %d", got, fullCharge)
			}
		})
	}

	anthropic := map[string]string{
		"text block with a source":  `[{"role":"user","content":[{"type":"text","text":"hi","source":{"type":"base64","media_type":"image/png","data":"%s"}}]}]`,
		"url source":                `[{"role":"user","content":[{"type":"image","source":{"type":"url","media_type":"image/png","data":"%s"}}]}]`,
		"text media type":           `[{"role":"user","content":[{"type":"document","source":{"type":"base64","media_type":"text/plain","data":"%s"}}]}]`,
		"data that is not base64":   `[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"%s!"}}]}]`,
		"tool result content":       `[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"%s"}}]}]}]`,
		"media outside the content": `[{"role":"user","source":{"type":"base64","media_type":"image/png","data":"%s"},"content":"hi"}]`,
		"string content":            `[{"role":"user","content":"%s"}]`,
	}
	for name, template := range anthropic {
		t.Run("anthropic "+name, func(t *testing.T) {
			t.Parallel()

			raw := strings.ReplaceAll(template, "%s", strings.Repeat("A", 1<<20))
			if got, want := estimatedTokenCountForMessagesJSON([]byte(raw)), estimatedTokenCountForText(raw); got != want {
				t.Fatalf("estimate = %d, want %d, the whole array counted as text", got, want)
			}
		})
	}
}

func TestInlineImagesInImagePartsAreCapped(t *testing.T) {
	t.Parallel()

	const payload = 1 << 20
	b64 := strings.Repeat("A", payload)
	wantAtMost := func(images int) int { return images*(inlineImageTokens+16) + 64 }

	t.Run("typed image_url", func(t *testing.T) {
		t.Parallel()

		body := `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"describe"},{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,` + b64 + `"}}]}]}`
		if got := chatRequestEstimate(t, body); got > wantAtMost(1) {
			t.Fatalf("estimate = %d, want at most %d", got, wantAtMost(1))
		}
	})

	raw := map[string]string{
		"image_url":              `{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,%s"}}`,
		"input_image":            `{"type":"input_image","image_url":"data:image/png;base64,%s"}`,
		"image source":           `{"type":"image","source":{"type":"base64","media_type":"image/png","data":"%s"}}`,
		"image source reordered": `{"type":"image","source":{"data":"%s","media_type":"image/webp","type":"base64"}}`,
	}
	for name, template := range raw {
		part := strings.ReplaceAll(template, "%s", b64)
		t.Run("raw "+name, func(t *testing.T) {
			t.Parallel()

			if got := contentPartEstimate(part); got > wantAtMost(1) {
				t.Fatalf("estimate = %d, want at most %d", got, wantAtMost(1))
			}
			body := `{"role":"user","content":[` + part + `]}`
			if got := estimatedTokenCountForMessages([]models.ChatMessage{{Raw: json.RawMessage(body)}}); got > wantAtMost(1) {
				t.Fatalf("raw message estimate = %d, want at most %d", got, wantAtMost(1))
			}
		})
	}

	t.Run("anthropic messages", func(t *testing.T) {
		t.Parallel()

		text := `[{"role":"user","content":[
			{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + b64 + `"}},
			{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"` + b64 + `"}},
			{"type":"text","text":"describe"}]}]`
		if got := estimatedTokenCountForMessagesJSON([]byte(text)); got > wantAtMost(2) {
			t.Fatalf("estimate = %d, want at most %d for two images", got, wantAtMost(2))
		}
	})

	t.Run("responses", func(t *testing.T) {
		t.Parallel()

		var request openairesponses.CreateRequest
		body := `{"model":"m","input":[{"role":"user","content":[
			{"type":"input_text","text":"describe"},
			{"type":"input_image","image_url":"data:image/jpeg;base64,` + b64 + `"}]}]}`
		if err := json.Unmarshal([]byte(body), &request); err != nil {
			t.Fatal(err)
		}
		chat := ConvertToChatCompletionRequest(&request)
		if got := estimatedInputTokensForNormalizedRequest(chat.Model, chat); got > wantAtMost(1) {
			t.Fatalf("estimate = %d, want at most %d", got, wantAtMost(1))
		}
	})
}

func TestInlineImageEstimateDoesNotGrowWithPayloadSize(t *testing.T) {
	t.Parallel()

	estimate := func(payload int) int {
		part := `{"type":"image_url","image_url":{"url":"` + inlineMediaBlob("data:image/png;base64,", payload) + `"}}`
		return contentPartEstimate(part)
	}
	if small, large := estimate(100_000), estimate(40<<20); small != large {
		t.Fatalf("estimate grew with payload size: %d for 100 KB, %d for 40 MiB", small, large)
	}
}

func TestInlineAudioVideoAndDocumentsInMediaPartsAreCountedInFull(t *testing.T) {
	t.Parallel()

	b64 := strings.Repeat("A", 1<<20)
	filler := strings.Repeat("x", 1<<20)
	const fullCharge = 200_000

	requests := map[string]string{
		"audio_url":   `{"model":"m","messages":[{"role":"user","content":[{"type":"audio_url","audio_url":{"url":"data:audio/wav;base64,%s"}}]}]}`,
		"video_url":   `{"model":"m","messages":[{"role":"user","content":[{"type":"video_url","video_url":{"url":"data:video/mp4;base64,%s"}}]}]}`,
		"input_audio": `{"model":"m","messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"%s","format":"wav"}}]}]}`,
	}
	for name, template := range requests {
		t.Run("typed "+name, func(t *testing.T) {
			t.Parallel()

			got := chatRequestEstimate(t, strings.ReplaceAll(template, "%s", b64))
			if want := chatRequestEstimate(t, strings.ReplaceAll(template, "%s", filler)); got != want {
				t.Fatalf("estimate = %d, want %d, the same as plain text of that length", got, want)
			}
			if got < fullCharge {
				t.Fatalf("estimate = %d, want at least %d", got, fullCharge)
			}
		})
	}

	parts := map[string]string{
		"audio_url":          `{"type":"audio_url","audio_url":{"url":"data:audio/wav;base64,%s"}}`,
		"video_url":          `{"type":"video_url","video_url":{"url":"data:video/mp4;base64,%s"}}`,
		"input_audio":        `{"type":"input_audio","input_audio":{"data":"%s","format":"wav"}}`,
		"file":               `{"type":"file","file":{"file_data":"data:application/pdf;base64,%s","filename":"a.pdf"}}`,
		"input_file":         `{"type":"input_file","file_data":"data:application/pdf;base64,%s"}`,
		"document file_data": `{"type":"document","file_data":"data:application/pdf;base64,%s"}`,
		"document source":    `{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"%s"}}`,
		"image with a PDF":   `{"type":"image_url","image_url":{"url":"data:application/pdf;base64,%s"}}`,
		"source with a PDF":  `{"type":"image","source":{"type":"base64","media_type":"application/pdf","data":"%s"}}`,
	}
	for name, template := range parts {
		t.Run("raw "+name, func(t *testing.T) {
			t.Parallel()

			raw := strings.ReplaceAll(template, "%s", b64)
			got := contentPartEstimate(raw)
			if want := estimatedTokenCountForRawJSON([]byte(raw)); got != want {
				t.Fatalf("estimate = %d, want %d, the whole part counted as text", got, want)
			}
			if got < fullCharge {
				t.Fatalf("estimate = %d, want at least %d", got, fullCharge)
			}
		})
	}

	t.Run("anthropic document", func(t *testing.T) {
		t.Parallel()

		text := `[{"role":"user","content":[{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"` + b64 + `"}}]}]`
		if got, want := estimatedTokenCountForMessagesJSON([]byte(text)), estimatedTokenCountForText(text); got != want {
			t.Fatalf("estimate = %d, want %d, the whole array counted as text", got, want)
		}
	})

	t.Run("responses input_audio", func(t *testing.T) {
		t.Parallel()

		estimate := func(data string) int {
			var request openairesponses.CreateRequest
			body := `{"model":"m","input":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"` + data + `","format":"wav"}}]}]}`
			if err := json.Unmarshal([]byte(body), &request); err != nil {
				t.Fatal(err)
			}
			chat := ConvertToChatCompletionRequest(&request)
			return estimatedInputTokensForNormalizedRequest(chat.Model, chat)
		}
		got := estimate(b64)
		if want := estimate(filler); got != want || got < fullCharge {
			t.Fatalf("estimate = %d, want %d (at least %d), counted as plain text", got, want, fullCharge)
		}
	})
}

func TestInlineMediaUnderTheCapAndTextOnlyPartsKeepTheirEstimate(t *testing.T) {
	t.Parallel()

	for name, raw := range map[string]string{
		"text only":      `{"type":"text","text":"` + strings.Repeat("hello ", 5000) + `"}`,
		"image URL":      `{"type":"image_url","image_url":{"url":"https://example.com/dog.jpg"}}`,
		"under the cap":  `{"type":"image_url","image_url":{"url":"` + inlineMediaBlob("data:image/png;base64,", inlineImageMaxBytes-100) + `"}}`,
		"malformed JSON": `{"type":"image_url","image_url":{"url":"` + inlineMediaBlob("data:image/png;base64,", 100_000),
		"not an object":  `["` + inlineMediaBlob("data:image/png;base64,", 100_000) + `"]`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got, want := contentPartEstimate(raw), estimatedTokenCountForRawJSON([]byte(raw)); got != want {
				t.Fatalf("estimate = %d, want %d", got, want)
			}
		})
	}
}
