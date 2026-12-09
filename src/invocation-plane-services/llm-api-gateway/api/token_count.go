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
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/models"
)

const (
	tokensPerMessage = 3
	tokensPerName    = 1
	tokensPerRole    = 2
)

// inlineMediaTokens is the most one inline base64 media payload adds to the
// estimate, at 4 bytes per token. The backend's cost for media is unrelated to
// its encoded size.
const (
	inlineMediaTokens   = 1024
	inlineMediaMaxBytes = 4 * inlineMediaTokens
)

var tokenExtraForModel = map[string]int{
	"llama2-70b-4096":    15,
	"mixtral-8x7b-32768": 1,
	"gemma-7b-it":        2,
}

func estimatedTokenCountForRequest(model string, request *models.ChatCompletionRequest) int {
	if request == nil {
		return 0
	}

	totalTokens := tokenExtraForModel[model]
	if request.Messages != nil {
		totalTokens += estimatedTokenCountForMessages(*request.Messages)
	}

	totalTokens += estimatedTokenCountForValue(request.Tools)
	totalTokens += estimatedTokenCountForValue(request.Functions)
	totalTokens += estimatedTokenCountForToolChoice(request.ToolChoice)
	totalTokens += estimatedTokenCountForFunctionChoice(request.FunctionChoice)
	totalTokens += estimatedTokenCountForValue(request.ResponseFormat)
	totalTokens += estimatedTokenCountForStop(request.Stop)
	totalTokens += estimatedTokenCountForStringPtr(request.User)
	totalTokens += estimatedTokenCountForStringPtr(request.ReasoningFormat)
	totalTokens += estimatedTokenCountForStringPtr(request.ReasoningEffort)
	totalTokens += estimatedTokenCountForValue(request.Metadata)
	for _, value := range request.UndecodedMembers {
		totalTokens += estimatedTokenCountForRawJSON(value)
	}

	return totalTokens
}

func estimatedTokenCountForMessages(messages []models.ChatMessage) int {
	totalTokens := 0
	for _, message := range messages {
		if message.Raw != nil {
			totalTokens += estimatedTokenCountForMediaJSON(message.Raw, inlineMediaExcessInMessage(message.Raw))
			continue
		}
		totalTokens += tokensPerMessage
		totalTokens += tokensPerRole

		totalTokens += estimatedTokenCountForMessageContent(message.Content)
		if message.Name != nil {
			totalTokens += estimatedTokenCountForStringPtr(message.Name)
			totalTokens += tokensPerName
		}
		totalTokens += estimatedTokenCountForStringPtr(message.ToolCallID)
		totalTokens += estimatedTokenCountForStringPtr(message.Reasoning)
		totalTokens += estimatedTokenCountForText(message.Channel)
		totalTokens += estimatedTokenCountForValue(message.ToolCalls)
		totalTokens += estimatedTokenCountForValue(message.FunctionCall)
	}

	return totalTokens
}

func estimatedTokenCountForMessageContent(content models.ChatMessageContent) int {
	totalTokens := 0
	for _, part := range content {
		switch typed := part.(type) {
		case models.ContentPartText:
			totalTokens += len(typed.String()) / 4
			continue
		case models.ContentPartRaw:
			totalTokens += estimatedTokenCountForMediaJSON(typed, inlineMediaExcessInPart(typed))
			continue
		}
		totalTokens += estimatedTokenCountForTypedPart(part)
	}

	return totalTokens
}

func estimatedTokenCountForToolChoice(choice models.ChatCompletionToolChoiceField) int {
	totalTokens := estimatedTokenCountForStringPtr(choice.String)
	totalTokens += estimatedTokenCountForValue(choice.ToolChoice)
	return totalTokens
}

func estimatedTokenCountForFunctionChoice(choice models.ChatCompletionFunctionChoiceField) int {
	totalTokens := estimatedTokenCountForStringPtr(choice.String)
	totalTokens += estimatedTokenCountForValue(choice.FunctionCall)
	return totalTokens
}

func estimatedTokenCountForStop(stop models.ChatCompletionStopField) int {
	totalTokens := 0
	for _, value := range stop {
		totalTokens += estimatedTokenCountForText(value)
	}
	return totalTokens
}

func estimatedTokenCountForStringPtr(value *string) int {
	if value == nil {
		return 0
	}
	return estimatedTokenCountForText(*value)
}

func estimatedTokenCountForValue(value any) int {
	if value == nil {
		return 0
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return estimatedTokenCountForText(fmt.Sprint(value))
	}
	if string(raw) == "null" {
		return 0
	}
	return estimatedTokenCountForText(string(raw))
}

func estimatedInputTokensForNormalizedRequest(
	model string,
	request *models.ChatCompletionRequest,
) int {
	return max(0, estimatedTokenCountForRequest(model, request))
}

// estimatedTokenCountForUnmodeledChatFields estimates members of the raw chat
// body that ChatCompletionRequest and ChatMessage do not declare. They are
// forwarded upstream and can carry prompt text (for example
// chat_template_kwargs or messages[].reasoning_content), so their JSON text is
// counted as a conservative admission estimate. Messages that failed to decode
// are counted whole by estimatedTokenCountForMessages, so they are skipped.
func estimatedTokenCountForUnmodeledChatFields(rawBody []byte, messages []models.ChatMessage) int {
	totalTokens := 0
	for _, value := range models.UnmodeledMembers(rawBody, models.ChatCompletionRequest{}) {
		totalTokens += estimatedTokenCountForText(string(value))
	}

	var body struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(rawBody, &body); err != nil {
		return totalTokens
	}
	for i, message := range body.Messages {
		if i < len(messages) && messages[i].Raw != nil {
			continue
		}
		for _, value := range models.UnmodeledMembers(message, models.ChatMessage{}) {
			totalTokens += estimatedTokenCountForText(string(value))
		}
	}
	return totalTokens
}

// estimatedTokenCountForRawJSON counts JSON that the gateway keeps raw. Whitespace
// between JSON tokens is not content, so the same element costs the same however
// the client formats it.
func estimatedTokenCountForRawJSON(raw []byte) int {
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return estimatedTokenCountForText(string(raw))
	}
	return estimatedTokenCountForText(compact.String())
}

func estimatedTokenCountForText(text string) int {
	return estimatedTokenCountForLength(len(text))
}

func estimatedTokenCountForLength(length int) int {
	if length <= 0 {
		return 0
	}

	return 5 + int(math.Ceil(float64(length)/4.0))
}

// estimatedTokenCountForMediaJSON is estimatedTokenCountForRawJSON with excess
// bytes of inline media payload left out.
func estimatedTokenCountForMediaJSON(raw []byte, excess int) int {
	if excess <= 0 {
		return estimatedTokenCountForRawJSON(raw)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return estimatedTokenCountForRawJSON(raw)
	}
	return estimatedTokenCountForLength(compact.Len() - excess)
}

// estimatedTokenCountForMessagesJSON estimates an Anthropic messages array.
func estimatedTokenCountForMessagesJSON(raw []byte) int {
	return estimatedTokenCountForLength(len(raw) - inlineMediaExcessInMessages(raw))
}

// estimatedTokenCountForTypedPart is estimatedTokenCountForValue for a content
// part the gateway decoded, with excess bytes of inline media payload left out.
func estimatedTokenCountForTypedPart(part models.ContentPart) int {
	excess := inlineMediaExcessInTypedPart(part)
	if excess <= 0 {
		return estimatedTokenCountForValue(part)
	}
	raw, err := json.Marshal(part)
	if err != nil {
		return estimatedTokenCountForValue(part)
	}
	return estimatedTokenCountForLength(len(raw) - excess)
}

// Inline base64 media is charged at most inlineMediaMaxBytes per payload, and
// only where a part's type says the bytes are media: the part is an element of
// a message's content array and the payload sits in the field that type
// defines. A data: string anywhere else, such as text, tool arguments,
// metadata or an unmodeled member, is plain text and counted in full.

func inlineMediaExcessInTypedPart(part models.ContentPart) int {
	switch typed := part.(type) {
	case models.ContentPartImageURL:
		return dataURLExcess(typed.URL, "image/")
	case *models.ContentPartImageURL:
		if typed != nil {
			return dataURLExcess(typed.URL, "image/")
		}
	case models.ContentPartAudioURL:
		return dataURLExcess(typed.URL, "audio/")
	case *models.ContentPartAudioURL:
		if typed != nil {
			return dataURLExcess(typed.URL, "audio/")
		}
	case models.ContentPartVideoURL:
		return dataURLExcess(typed.URL, "video/")
	case *models.ContentPartVideoURL:
		if typed != nil {
			return dataURLExcess(typed.URL, "video/")
		}
	case models.ContentPartInputAudio:
		return base64Excess(typed.Data)
	case *models.ContentPartInputAudio:
		if typed != nil {
			return base64Excess(typed.Data)
		}
	}
	return 0
}

// inlineMediaExcessInMessage reads a raw chat or Anthropic message.
func inlineMediaExcessInMessage(raw []byte) int {
	if len(raw) <= inlineMediaMaxBytes {
		return 0
	}
	message := exactKeyObject(raw)
	return inlineMediaExcessInContent(message["content"])
}

// inlineMediaExcessInMessages reads an Anthropic messages array.
func inlineMediaExcessInMessages(raw []byte) int {
	if len(raw) <= inlineMediaMaxBytes {
		return 0
	}
	var messages []json.RawMessage
	if json.Unmarshal(raw, &messages) != nil {
		return 0
	}
	excess := 0
	for _, message := range messages {
		excess += inlineMediaExcessInMessage(message)
	}
	return excess
}

func inlineMediaExcessInContent(raw json.RawMessage) int {
	var parts []json.RawMessage
	if json.Unmarshal(raw, &parts) != nil {
		return 0
	}
	excess := 0
	for _, part := range parts {
		excess += inlineMediaExcessInPart(part)
	}
	return excess
}

func inlineMediaExcessInPart(raw []byte) int {
	if len(raw) <= inlineMediaMaxBytes {
		return 0
	}
	part := exactKeyObject(raw)
	switch exactKeyString(part["type"]) {
	case "image_url":
		return dataURLExcess(exactKeyString(exactKeyObject(part["image_url"])["url"]), "image/")
	case "audio_url":
		return dataURLExcess(exactKeyString(exactKeyObject(part["audio_url"])["url"]), "audio/")
	case "video_url":
		return dataURLExcess(exactKeyString(exactKeyObject(part["video_url"])["url"]), "video/")
	case "input_image":
		return dataURLExcess(exactKeyString(part["image_url"]), "image/")
	case "input_audio":
		return base64Excess(exactKeyString(exactKeyObject(part["input_audio"])["data"]))
	case "file":
		return fileDataExcess(exactKeyString(exactKeyObject(part["file"])["file_data"]))
	case "input_file":
		return fileDataExcess(exactKeyString(part["file_data"]))
	case "image":
		return base64SourceExcess(part["source"])
	case "document":
		return base64SourceExcess(part["source"]) + fileDataExcess(exactKeyString(part["file_data"]))
	}
	return 0
}

// base64SourceExcess reads an Anthropic source of type base64 with an image or
// PDF media type.
func base64SourceExcess(raw json.RawMessage) int {
	source := exactKeyObject(raw)
	if exactKeyString(source["type"]) != "base64" {
		return 0
	}
	mediaType := exactKeyString(source["media_type"])
	if !strings.HasPrefix(mediaType, "image/") && mediaType != "application/pdf" {
		return 0
	}
	return base64Excess(exactKeyString(source["data"]))
}

func fileDataExcess(data string) int {
	if n := dataURLExcess(data, "application/pdf"); n > 0 {
		return n
	}
	return dataURLExcess(data, "image/")
}

// dataURLExcess returns how far the base64 payload of a data URL whose media
// type starts with mediaType exceeds inlineMediaMaxBytes.
func dataURLExcess(url, mediaType string) int {
	rest, ok := strings.CutPrefix(url, "data:")
	if !ok {
		return 0
	}
	header, payload, ok := strings.Cut(rest, ";base64,")
	if !ok || !strings.HasPrefix(header, mediaType) {
		return 0
	}
	return base64Excess(payload)
}

func base64Excess(payload string) int {
	if len(payload) <= inlineMediaMaxBytes || !isBase64Text(payload) {
		return 0
	}
	return len(payload) - inlineMediaMaxBytes
}

// isBase64Text reports whether text is a run of standard or URL-safe base64
// characters, with padding.
func isBase64Text(text string) bool {
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case c == '+', c == '/', c == '=', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// exactKeyObject reads a JSON object with exact-case keys, as the backend does. It
// returns nil for anything else.
func exactKeyObject(raw []byte) map[string]json.RawMessage {
	var object map[string]json.RawMessage
	if json.Unmarshal(raw, &object) != nil {
		return nil
	}
	return object
}

// exactKeyString reads a JSON string and returns "" for anything else.
func exactKeyString(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) != nil {
		return ""
	}
	return text
}

func maxOutputTokensForRequest(request *models.ChatCompletionRequest) int {
	if request == nil {
		return 0
	}
	if request.MaxCompletionTokens != nil {
		return int(*request.MaxCompletionTokens)
	}
	if request.MaxTokens != nil {
		return int(*request.MaxTokens)
	}
	return 1
}
