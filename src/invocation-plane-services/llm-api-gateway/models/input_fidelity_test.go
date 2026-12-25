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

package models

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestChatInputAudioRoundTrip(t *testing.T) {
	for _, format := range []string{"wav", "mp3"} {
		t.Run(format, func(t *testing.T) {
			body := `[{"type":"input_audio","input_audio":{"data":"UklGRg==","format":"` + format + `"}}]`
			var content ChatMessageContent
			if err := json.Unmarshal([]byte(body), &content); err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(content)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != body {
				t.Fatalf("got %s, want %s", got, body)
			}
		})
	}
}

func TestChatInputAudioKeepsPartsMissingDataOrFormatRaw(t *testing.T) {
	for _, member := range []string{``, `,"input_audio":null`, `,"input_audio":{}`, `,"input_audio":{"data":"UklGRg=="}`, `,"input_audio":{"format":"wav"}`, `,"input_audio":{"data":"","format":"wav"}`, `,"input_audio":{"data":"UklGRg==","format":""}`} {
		t.Run(member, func(t *testing.T) {
			part := `{"type":"input_audio"` + member + `}`
			var content ChatMessageContent
			if err := json.Unmarshal([]byte(`[`+part+`]`), &content); err != nil {
				t.Fatal(err)
			}
			if raw, ok := content[0].(ContentPartRaw); !ok || string(raw) != part {
				t.Fatalf("part = %#v, want raw %s", content[0], part)
			}
		})
	}
}

func TestEmbeddingInputPreservesTextAndTokenValues(t *testing.T) {
	for _, tt := range []struct{ input, want string }{
		{`"hello"`, `["hello"]`},
		{`["hello","world"]`, `["hello","world"]`},
		{`[0,123,456]`, `[[0,123,456]]`},
		{`[[0,123],[456]]`, `[[0,123],[456]]`},
		// Other inputs stay raw for the backend to validate.
		{`1`, `[1]`},
		{`true`, `[true]`},
		{`{"type":"image_url"}`, `[{"type":"image_url"}]`},
		{`[1.5]`, `[[1.5]]`},
		{`[-1]`, `[[-1]]`},
		{`[4294967296]`, `[[4294967296]]`},
		{`[1,null]`, `[[1,null]]`},
		{`[[1,null]]`, `[[1,null]]`},
		{`[1,"hello"]`, `[[1,"hello"]]`},
		{`[[1],"hello",{}]`, `[[1],"hello",{}]`},
		{`[1,[2]]`, `[[1,[2]]]`},
	} {
		t.Run(tt.input, func(t *testing.T) {
			var input EmbeddingInputField
			if err := json.Unmarshal([]byte(tt.input), &input); err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			var wantValue, gotValue any
			if err := json.Unmarshal([]byte(tt.want), &wantValue); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(got, &gotValue); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(wantValue, gotValue) {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestEmbeddingInputRawDoesNotAliasDecoderInput(t *testing.T) {
	t.Parallel()

	data := []byte(`{"image":"a"}`)
	var input EmbeddingInputField
	if err := input.UnmarshalJSON(data); err != nil {
		t.Fatal(err)
	}
	copy(data, `{"image":"b"}`)

	got, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `[{"image":"a"}]` {
		t.Fatalf("got %s, want the bytes from decode time", got)
	}
}

func TestUnmarshalErrorFormatsFieldAndMsg(t *testing.T) {
	err := &UnmarshalError{Field: "messages", Msg: "must be an array"}
	if got, want := err.Error(), "`messages`: must be an array"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestChatResponseFormatTypeString(t *testing.T) {
	for _, tt := range []struct {
		format ChatResponseFormatType
		want   string
	}{
		{ChatResponseTextFormatType, "text"},
		{ChatResponseJSONObjectFormatType, "json_object"},
		{ChatResponseJSONSchemaFormatType, "json_schema"},
	} {
		if got := tt.format.String(); got != tt.want {
			t.Fatalf("String() = %q, want %q", got, tt.want)
		}
	}
}

func TestIsValidChatToolSelectionValues(t *testing.T) {
	for _, tt := range []struct {
		selection string
		want      bool
	}{
		{ChatToolSelectionNone, true},
		{ChatToolSelectionAuto, true},
		{ChatToolSelectionRequired, true},
		{"", false},
		{"function", false},
		{"REQUIRED", false},
	} {
		if got := IsValidChatToolSelection(tt.selection); got != tt.want {
			t.Fatalf("IsValidChatToolSelection(%q) = %v, want %v", tt.selection, got, tt.want)
		}
	}
}

func TestChatToolPreservesAndMarshalsUndecodableRawJSON(t *testing.T) {
	want := `{"type":"function","headers":"not-a-map","function":{}}`
	data := []byte(want)
	var tool ChatTool
	if err := tool.UnmarshalJSON(data); err != nil {
		t.Fatalf("UnmarshalJSON returned error: %v", err)
	}
	if string(tool.Raw) != want {
		t.Fatalf("Raw = %s, want %s", tool.Raw, want)
	}

	// Mutating the decoder input must not mutate the forwarded tool.
	data[0] = ' '
	got, err := json.Marshal(tool)
	if err != nil {
		t.Fatalf("MarshalJSON returned error: %v", err)
	}
	if string(got) != want {
		t.Fatalf("MarshalJSON = %s, want %s", got, want)
	}
}

func TestContentPartTypeStringsAndContentTypeMethods(t *testing.T) {
	docID := "doc-1"
	parts := []struct {
		name string
		part ContentPart
		want ContentPartType
	}{
		{"text", ContentPartText("hello"), ContentPartTypeText},
		{"image_url", ContentPartImageURL{URL: "https://example.test/image.png", Detail: "high"}, ContentPartTypeImageURL},
		{"audio_url", ContentPartAudioURL{URL: "https://example.test/audio.wav"}, ContentPartTypeAudioURL},
		{"input_audio", ContentPartInputAudio{Data: "UklGRg==", Format: "wav"}, ContentPartTypeInputAudio},
		{"video_url", ContentPartVideoURL{URL: "https://example.test/video.mp4"}, ContentPartTypeVideoURL},
		{"document", ContentPartDocument{Data: map[string]any{"name": "doc"}, ID: &docID}, ContentPartTypeDocument},
		{"raw", ContentPartRaw(`{"type":"custom","value":1}`), ContentPartType("custom")},
	}
	for _, tt := range parts {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.part.ContentType(); got != tt.want {
				t.Fatalf("ContentType() = %q, want %q", got, tt.want)
			}
			if got := tt.part.ContentType().String(); got != string(tt.want) {
				t.Fatalf("ContentType().String() = %q, want %q", got, tt.want)
			}
		})
	}

	if got := ContentPartText("hello").String(); got != "hello" {
		t.Fatalf("ContentPartText.String() = %q, want %q", got, "hello")
	}
}

func TestContentPartRawContentTypeHandlesKnownUnknownAndInvalidJSON(t *testing.T) {
	tests := []struct {
		name string
		raw  ContentPartRaw
		want ContentPartType
	}{
		{"known", ContentPartRaw(`{"type":"text"}`), ContentPartTypeText},
		{"unknown", ContentPartRaw(`{"type":"custom","x":1}`), ContentPartType("custom")},
		{"missing_type", ContentPartRaw(`{"x":1}`), ContentPartType("")},
		{"invalid_json", ContentPartRaw(`not-json`), ContentPartType("")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.raw.ContentType(); got != tt.want {
				t.Fatalf("ContentType() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestChatMessageContentRoundTripAllPartTypes(t *testing.T) {
	docID := "doc-1"
	content := ChatMessageContent{
		ContentPartText("hello"),
		ContentPartImageURL{URL: "https://example.test/image.png", Detail: "high"},
		ContentPartAudioURL{URL: "https://example.test/audio.wav"},
		ContentPartInputAudio{Data: "UklGRg==", Format: "wav"},
		ContentPartVideoURL{URL: "https://example.test/video.mp4"},
		ContentPartDocument{Data: map[string]any{"name": "doc"}, ID: &docID},
		ContentPartRaw(`{"type":"custom","value":1}`),
	}
	wantTypes := []ContentPartType{
		ContentPartTypeText,
		ContentPartTypeImageURL,
		ContentPartTypeAudioURL,
		ContentPartTypeInputAudio,
		ContentPartTypeVideoURL,
		ContentPartTypeDocument,
		ContentPartType("custom"),
	}

	got, err := json.Marshal(content)
	if err != nil {
		t.Fatalf("Marshal returned error: %v", err)
	}
	var wire []map[string]any
	if err := json.Unmarshal(got, &wire); err != nil {
		t.Fatalf("unmarshal marshaled content: %v", err)
	}
	if len(wire) != len(wantTypes) {
		t.Fatalf("marshaled %d parts, want %d: %s", len(wire), len(wantTypes), got)
	}
	for i, wantType := range wantTypes {
		partType, ok := wire[i]["type"].(string)
		if !ok {
			t.Fatalf("part %d has no string type: %#v", i, wire[i])
		}
		if partType != string(wantType) {
			t.Fatalf("part %d type = %q, want %q", i, partType, wantType)
		}
	}

	var decoded ChatMessageContent
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("Unmarshal returned error: %v", err)
	}
	if len(decoded) != len(wantTypes) {
		t.Fatalf("decoded %d parts, want %d: %s", len(decoded), len(wantTypes), got)
	}
	for i, wantType := range wantTypes {
		if decoded[i] == nil {
			t.Fatalf("decoded part %d is nil", i)
		}
		if gotType := decoded[i].ContentType(); gotType != wantType {
			t.Fatalf("decoded part %d type = %q, want %q", i, gotType, wantType)
		}
	}

	roundTrip, err := json.Marshal(decoded)
	if err != nil {
		t.Fatalf("Marshal decoded content returned error: %v", err)
	}
	if string(roundTrip) != string(got) {
		t.Fatalf("round trip = %s, want %s", roundTrip, got)
	}
}

func TestChatMessageContentNullAndEmptyArray(t *testing.T) {
	var content ChatMessageContent
	if err := json.Unmarshal([]byte("null"), &content); err != nil {
		t.Fatalf("Unmarshal null returned error: %v", err)
	}
	if len(content) != 0 {
		t.Fatalf("len(content after null) = %d, want 0", len(content))
	}

	if err := json.Unmarshal([]byte("[]"), &content); err != nil {
		t.Fatalf("Unmarshal [] returned error: %v", err)
	}
	if len(content) != 0 {
		t.Fatalf("len(content after []) = %d, want 0", len(content))
	}
	for i, part := range content {
		t.Fatalf("unexpected part %d after decoding empty array: %#v", i, part)
	}

	got, err := json.Marshal(content)
	if err != nil {
		t.Fatalf("Marshal empty content returned error: %v", err)
	}
	if s := string(got); s != "null" && s != "[]" {
		t.Fatalf("Marshal empty content = %s, want null or []", s)
	}
}

func TestEmbeddingInputFieldNullAndEmptyStringBecomeNil(t *testing.T) {
	for _, body := range []string{"null", `""`, " null ", " \"\" "} {
		t.Run(body, func(t *testing.T) {
			field := EmbeddingInputField{{Text: "previous"}}
			if err := json.Unmarshal([]byte(body), &field); err != nil {
				t.Fatal(err)
			}
			if field != nil {
				t.Fatalf("field = %#v, want nil", field)
			}
			got, err := json.Marshal(field)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != "null" {
				t.Fatalf("Marshal(nil field) = %s, want null", got)
			}
		})
	}
}

func TestEmbeddingInputFieldReportsArrayUnmarshalErrors(t *testing.T) {
	for _, body := range []string{"[", "[1,", `["hello",`} {
		field := EmbeddingInputField{{Text: "previous"}}
		if err := json.Unmarshal([]byte(body), &field); err == nil {
			t.Fatalf("Unmarshal(%q) succeeded, want error", body)
		}
	}
}

func TestEmbeddingEmbeddingMarshalJSONVectorBase64AndUnset(t *testing.T) {
	vector := []float32{0.5, -1.25}
	emptyVector := []float32{}
	base64 := "AQID"
	tests := []struct {
		name      string
		embedding EmbeddingEmbedding
		want      string
		wantErr   bool
	}{
		{"vector", EmbeddingEmbedding{Vector: &vector}, `[0.5,-1.25]`, false},
		{"empty_vector", EmbeddingEmbedding{Vector: &emptyVector}, `[]`, false},
		{"base64", EmbeddingEmbedding{Base64: &base64}, `"AQID"`, false},
		{"vector_takes_precedence", EmbeddingEmbedding{Vector: &vector, Base64: &base64}, `[0.5,-1.25]`, false},
		{"unset", EmbeddingEmbedding{}, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.embedding.MarshalJSON()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("MarshalJSON() = %s, want error", got)
				}
				if got != nil {
					t.Fatalf("MarshalJSON() bytes = %s, want nil", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("MarshalJSON() returned error: %v", err)
			}
			if string(got) != tt.want {
				t.Fatalf("MarshalJSON() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestMergeJSONMembersReturnsErrorForNonObjectEncoded(t *testing.T) {
	extra := map[string]json.RawMessage{"extra": json.RawMessage(`true`)}
	for _, encoded := range []string{`not-json`, `{`, `[]`, `"text"`} {
		t.Run(encoded, func(t *testing.T) {
			got, err := MergeJSONMembers([]byte(encoded), extra)
			if err == nil {
				t.Fatalf("MergeJSONMembers(%q) succeeded, want error", encoded)
			}
			if got != nil {
				t.Fatalf("MergeJSONMembers(%q) = %s, want nil", encoded, got)
			}
		})
	}
}

func TestDecodeMembersReturnsErrorForNonObjectData(t *testing.T) {
	type decodeTarget struct {
		Name string `json:"name"`
	}
	for _, data := range []string{`not-json`, `{`, `[]`, `"text"`} {
		t.Run(data, func(t *testing.T) {
			failed, err := DecodeMembers([]byte(data), &decodeTarget{})
			if err == nil {
				t.Fatalf("DecodeMembers(%q) succeeded, want error", data)
			}
			if failed != nil {
				t.Fatalf("DecodeMembers(%q) failed = %#v, want nil", data, failed)
			}
		})
	}
}

func TestJSONFieldNameFallsBackToStructFieldName(t *testing.T) {
	type fieldNames struct {
		Plain    string
		EmptyTag string `json:",omitempty"`
		Named    string `json:"named,omitempty"`
		Ignored  string `json:"-"`
		hidden   string
	}
	typ := reflect.TypeOf(fieldNames{})
	tests := []struct {
		name string
		want string
	}{
		{"plain", "Plain"},
		{"empty_tag", "EmptyTag"},
		{"named", "named"},
		{"ignored", ""},
		{"unexported", ""},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jsonFieldName(typ.Field(i)); got != tt.want {
				t.Fatalf("jsonFieldName(%q) = %q, want %q", typ.Field(i).Name, got, tt.want)
			}
		})
	}
}

func TestJSONFieldNamesPointerAnonymousAndUnexported(t *testing.T) {
	type EmbeddedMember struct {
		Inner string `json:"inner"`
	}
	type fieldsTarget struct {
		EmbeddedMember
		Own     string
		hidden  string
		Skipped string `json:"-"`
		Named   string `json:"named,omitempty"`
	}
	want := []string{"inner", "Own", "named"}

	if got := jsonFieldNames(reflect.TypeOf(fieldsTarget{})); !reflect.DeepEqual(got, want) {
		t.Fatalf("jsonFieldNames(fieldsTarget) = %#v, want %#v", got, want)
	}

	var ptr *fieldsTarget
	if got := jsonFieldNames(reflect.TypeOf(ptr)); !reflect.DeepEqual(got, want) {
		t.Fatalf("jsonFieldNames(*fieldsTarget) = %#v, want %#v", got, want)
	}

	type pointerEmbeddedTarget struct {
		*EmbeddedMember
		Visible string `json:"visible"`
	}
	wantPointerEmbedded := []string{"inner", "visible"}
	if got := jsonFieldNames(reflect.TypeOf(pointerEmbeddedTarget{})); !reflect.DeepEqual(got, wantPointerEmbedded) {
		t.Fatalf("jsonFieldNames(pointerEmbeddedTarget) = %#v, want %#v", got, wantPointerEmbedded)
	}
}

func TestTextToSpeechRequestGettersDefaultAndExplicitValues(t *testing.T) {
	t.Parallel()

	var zero TextToSpeechRequest
	if got := zero.GetSpeed(); got != DefaultTTSSpeed {
		t.Fatalf("GetSpeed() = %v, want default %v", got, DefaultTTSSpeed)
	}
	if got := zero.GetSampleRate(); got != DefaultTTSSampleRate {
		t.Fatalf("GetSampleRate() = %d, want default %d", got, DefaultTTSSampleRate)
	}
	if got := zero.GetResponseFormat(); got != DefaultTTSResponseFormat {
		t.Fatalf("GetResponseFormat() = %q, want default %q", got, DefaultTTSResponseFormat)
	}
	if got := zero.GetTemperature(); got != DefaultTTSTemperature {
		t.Fatalf("GetTemperature() = %v, want default %v", got, DefaultTTSTemperature)
	}

	speed := float32(1.25)
	sampleRate := uint32(24000)
	responseFormat := AudioFormatWav
	temperature := float32(0.75)
	request := TextToSpeechRequest{
		Speed:          &speed,
		SampleRate:     &sampleRate,
		ResponseFormat: &responseFormat,
		Temperature:    &temperature,
	}
	if got := request.GetSpeed(); got != speed {
		t.Fatalf("GetSpeed() = %v, want %v", got, speed)
	}
	if got := request.GetSampleRate(); got != sampleRate {
		t.Fatalf("GetSampleRate() = %d, want %d", got, sampleRate)
	}
	if got := request.GetResponseFormat(); got != responseFormat {
		t.Fatalf("GetResponseFormat() = %q, want %q", got, responseFormat)
	}
	if got := request.GetTemperature(); got != temperature {
		t.Fatalf("GetTemperature() = %v, want %v", got, temperature)
	}
}

func TestTextToSpeechRequestInputTokensCountsRunes(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		input string
		want  int
	}{
		{"empty", "", 0},
		{"ascii", "hello", 5},
		{"accented", "héllo", 5},
		{"cjk", "你好世界", 4},
		{"emoji", "a🎉b", 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := TextToSpeechRequest{Input: tt.input}
			if got := request.InputTokens(); got != tt.want {
				t.Fatalf("InputTokens() = %d, want %d for %q", got, tt.want, tt.input)
			}
		})
	}
}

func TestOpenAIChatMessageContentHasNoMultimodalContentPaths(t *testing.T) {
	tests := []struct {
		name    string
		content ChatMessageContent
		want    bool
	}{
		{name: "empty", content: ChatMessageContent{}, want: true},
		{name: "single_text", content: ChatMessageContent{ContentPartText("hello")}, want: true},
		{name: "multiple_text", content: ChatMessageContent{ContentPartText("hello"), ContentPartText(" world")}, want: true},
		{name: "text_and_image", content: ChatMessageContent{ContentPartText("hello"), ContentPartImageURL{URL: "https://example.test/image.png"}}, want: false},
		{name: "image_only", content: ChatMessageContent{ContentPartImageURL{URL: "https://example.test/image.png"}}, want: false},
		{name: "text_and_raw", content: ChatMessageContent{ContentPartText("hello"), ContentPartRaw(`{"type":"custom"}`)}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			content := tt.content
			if got := content.HasNoMultimodalContent(); got != tt.want {
				t.Fatalf("HasNoMultimodalContent() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestOpenAIChatMessageContentTrySingleTextPaths(t *testing.T) {
	tests := []struct {
		name    string
		content ChatMessageContent
		want    string
		wantErr bool
	}{
		{name: "empty", content: ChatMessageContent{}, wantErr: true},
		{name: "single_text", content: ChatMessageContent{ContentPartText("hello")}, want: "hello"},
		{name: "multiple_text", content: ChatMessageContent{ContentPartText("hello"), ContentPartText(" world")}, want: "hello world"},
		{name: "single_non_text", content: ChatMessageContent{ContentPartImageURL{URL: "https://example.test/image.png"}}, wantErr: true},
		{name: "mixed", content: ChatMessageContent{ContentPartText("hello"), ContentPartImageURL{URL: "https://example.test/image.png"}}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			content := tt.content
			got, err := content.TrySingleText()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("TrySingleText() = %q, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("TrySingleText() returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("TrySingleText() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestOpenAIChatCompletionChunkDeltaMarksNilContent(t *testing.T) {
	t.Run("send_nil_content", func(t *testing.T) {
		role := "assistant"
		delta := &ChatCompletionChunkDelta{Role: &role, SendNilContent: true}
		got, err := json.Marshal(delta)
		if err != nil {
			t.Fatalf("Marshal returned error: %v", err)
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(got, &members); err != nil {
			t.Fatalf("unmarshal marshaled delta: %v", err)
		}
		content, ok := members["content"]
		if !ok {
			t.Fatalf("marshaled delta missing content member: %s", got)
		}
		if string(content) != "null" {
			t.Fatalf("content = %s, want null", content)
		}
		if string(members["role"]) != `"assistant"` {
			t.Fatalf("role = %s, want assistant", members["role"])
		}
	})
	t.Run("omit_content_when_not_requested", func(t *testing.T) {
		delta := &ChatCompletionChunkDelta{}
		got, err := json.Marshal(delta)
		if err != nil {
			t.Fatalf("Marshal returned error: %v", err)
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(got, &members); err != nil {
			t.Fatalf("unmarshal marshaled delta: %v", err)
		}
		if content, ok := members["content"]; ok {
			t.Fatalf("content = %s, want member omitted", content)
		}
	})
}

func TestOpenAIChatCompletionChunkDeltaUnmarshalContentShapes(t *testing.T) {
	t.Run("explicit_null", func(t *testing.T) {
		var delta ChatCompletionChunkDelta
		if err := json.Unmarshal([]byte(`{"role":"assistant","content":null}`), &delta); err != nil {
			t.Fatalf("Unmarshal returned error: %v", err)
		}
		if delta.Role == nil || *delta.Role != "assistant" {
			t.Fatalf("Role = %v, want assistant", delta.Role)
		}
		if delta.Content != nil {
			t.Fatalf("Content = %v, want nil", *delta.Content)
		}
	})
	t.Run("absent_content", func(t *testing.T) {
		var delta ChatCompletionChunkDelta
		if err := json.Unmarshal([]byte(`{"role":"assistant"}`), &delta); err != nil {
			t.Fatalf("Unmarshal returned error: %v", err)
		}
		if delta.Content != nil {
			t.Fatalf("Content = %v, want nil", *delta.Content)
		}
		got, err := json.Marshal(&delta)
		if err != nil {
			t.Fatalf("Marshal returned error: %v", err)
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(got, &members); err != nil {
			t.Fatalf("unmarshal marshaled delta: %v", err)
		}
		if content, ok := members["content"]; ok {
			t.Fatalf("content = %s, want member omitted", content)
		}
	})
	t.Run("string_content", func(t *testing.T) {
		var delta ChatCompletionChunkDelta
		if err := json.Unmarshal([]byte(`{"content":"hello"}`), &delta); err != nil {
			t.Fatalf("Unmarshal returned error: %v", err)
		}
		if delta.SendNilContent {
			t.Fatal("SendNilContent = true, want false")
		}
		if delta.Content == nil || *delta.Content != "hello" {
			t.Fatalf("Content = %v, want hello", delta.Content)
		}
	})
	t.Run("invalid_json", func(t *testing.T) {
		for _, body := range []string{"[]", `"not-an-object"`, `{"content":`} {
			var delta ChatCompletionChunkDelta
			if err := json.Unmarshal([]byte(body), &delta); err == nil {
				t.Fatalf("Unmarshal(%s) succeeded, want error", body)
			}
		}
	})
}

func TestOpenAIChatCompletionMessageUnmarshalsDeclaredFields(t *testing.T) {
	body := `{"role":"assistant","content":"hello","reasoning_content":"r","tool_calls":[{"id":"call_1","type":"function","function":{"name":"f","arguments":"{}"}}]}`
	var message ChatCompletionMessage
	if err := json.Unmarshal([]byte(body), &message); err != nil {
		t.Fatalf("Unmarshal returned error: %v", err)
	}
	if message.Role != "assistant" {
		t.Fatalf("Role = %q, want assistant", message.Role)
	}
	if message.Content == nil || *message.Content != "hello" {
		t.Fatalf("Content = %v, want hello", message.Content)
	}
	if message.ReasoningContent == nil || *message.ReasoningContent != "r" {
		t.Fatalf("ReasoningContent = %v, want r", message.ReasoningContent)
	}
	if message.ToolCalls == nil || len(*message.ToolCalls) != 1 {
		t.Fatalf("ToolCalls = %#v, want one tool call", message.ToolCalls)
	}
	if got := (*message.ToolCalls)[0].ID; got != "call_1" {
		t.Fatalf("ToolCalls[0].ID = %q, want call_1", got)
	}
}

func TestOpenAIChatCompletionMessageMarshalManualExtensions(t *testing.T) {
	content := "hello"
	message := ChatCompletionMessage{
		Role:    "assistant",
		Content: &content,
		Extensions: map[string]json.RawMessage{
			"vendor_extension": json.RawMessage(`{"nested":true}`),
		},
	}
	got, err := message.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON returned error: %v", err)
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(got, &members); err != nil {
		t.Fatalf("unmarshal marshaled message: %v", err)
	}
	if string(members["role"]) != `"assistant"` {
		t.Fatalf("marshaled role = %s, want assistant", members["role"])
	}
	if string(members["content"]) != `"hello"` {
		t.Fatalf("marshaled content = %s, want hello", members["content"])
	}
	if _, ok := members["vendor_extension"]; !ok {
		t.Fatalf("marshaled message missing vendor_extension: %s", got)
	}
}

func TestOpenAIChatCompletionMessageUnmarshalErrors(t *testing.T) {
	for _, body := range []string{"[]", `"not-an-object"`, `{"role":`, `{"role":123}`} {
		var message ChatCompletionMessage
		if err := json.Unmarshal([]byte(body), &message); err == nil {
			t.Fatalf("Unmarshal(%s) succeeded, want error", body)
		}
	}
}

func TestChatCompletionExtensionCarriersMarshalManualExtensions(t *testing.T) {
	t.Run("logprobs", func(t *testing.T) {
		logprobs := ChatCompletionLogprobs{Extensions: map[string]json.RawMessage{
			"vendor_logprobs": json.RawMessage(`{"confidence":0.9}`),
		}}
		assertExtensionMember(t, logprobs, "vendor_logprobs", `{"confidence":0.9}`)
	})

	t.Run("choice", func(t *testing.T) {
		choice := ChatCompletionChoice{Index: 7, FinishReason: "stop", Extensions: map[string]json.RawMessage{
			"vendor_choice": json.RawMessage(`{"rank":1}`),
		}}
		assertExtensionMember(t, choice, "vendor_choice", `{"rank":1}`)
	})

	t.Run("response", func(t *testing.T) {
		response := ChatCompletionResponse{ID: "chatcmpl-test", Object: ObjectChatCompletion, Extensions: map[string]json.RawMessage{
			"vendor_response": json.RawMessage(`{"keep":true}`),
		}}
		assertExtensionMember(t, response, "vendor_response", `{"keep":true}`)
	})

	t.Run("message", func(t *testing.T) {
		message := ChatCompletionMessage{Role: "assistant", Extensions: map[string]json.RawMessage{
			"vendor_message": json.RawMessage(`{"source":"test"}`),
		}}
		assertExtensionMember(t, message, "vendor_message", `{"source":"test"}`)
	})
}

func assertExtensionMember(t *testing.T, value any, key, want string) {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &members); err != nil {
		t.Fatal(err)
	}
	got, ok := members[key]
	if !ok {
		t.Fatalf("marshaled value missing extension %q: %s", key, encoded)
	}
	if string(got) != want {
		t.Fatalf("extension %q = %s, want %s", key, got, want)
	}
}

func TestChatCompletionMarshalErrorsFromNestedRawMessages(t *testing.T) {
	bad := json.RawMessage(`{"token":`)
	logprobs := ChatCompletionLogprobs{Content: []json.RawMessage{bad}}
	if got, err := json.Marshal(logprobs); err == nil {
		t.Fatalf("logprobs marshal = %s, want error", got)
	}
	if got, err := json.Marshal(ChatCompletionChoice{Logprobs: &logprobs}); err == nil {
		t.Fatalf("choice marshal = %s, want error", got)
	}
	if got, err := json.Marshal(ChatCompletionResponse{Choices: []ChatCompletionChoice{{Logprobs: &logprobs}}}); err == nil {
		t.Fatalf("response marshal = %s, want error", got)
	}
}

func TestChatCompletionResponseFirstFinishReasonEdgeCases(t *testing.T) {
	var nilResponse *ChatCompletionResponse
	if got := nilResponse.FirstFinishReason(); got != "" {
		t.Fatalf("nil FirstFinishReason() = %q, want empty", got)
	}
	if got := (&ChatCompletionResponse{}).FirstFinishReason(); got != "" {
		t.Fatalf("empty FirstFinishReason() = %q, want empty", got)
	}
	response := &ChatCompletionResponse{Choices: []ChatCompletionChoice{
		{},
		{FinishReason: ""},
		{FinishReason: "stop"},
		{FinishReason: "length"},
	}}
	if got := response.FirstFinishReason(); got != "stop" {
		t.Fatalf("FirstFinishReason() = %q, want stop", got)
	}
}

func TestChatMessageContentMarshalRejectsNilPointerContentParts(t *testing.T) {
	tests := []struct {
		name string
		part ContentPart
	}{
		{"image_url", (*ContentPartImageURL)(nil)},
		{"audio_url", (*ContentPartAudioURL)(nil)},
		{"input_audio", (*ContentPartInputAudio)(nil)},
		{"video_url", (*ContentPartVideoURL)(nil)},
		{"document", (*ContentPartDocument)(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := json.Marshal(ChatMessageContent{tt.part}); err == nil {
				t.Fatal("marshal succeeded, want error for nil content part")
			}
		})
	}
}

func TestChatMessageContentUnmarshalEmptyBytesIsNoop(t *testing.T) {
	content := ChatMessageContent{ContentPartText("keep")}
	for _, data := range [][]byte{nil, []byte{}} {
		if err := content.UnmarshalJSON(data); err != nil {
			t.Fatal(err)
		}
		if len(content) != 1 {
			t.Fatalf("content length = %d, want 1", len(content))
		}
		text, ok := content[0].(ContentPartText)
		if !ok || text != ContentPartText("keep") {
			t.Fatalf("content = %#v, want keep", content)
		}
	}
}

func TestChatCompletionExtensionCarriersRejectNonObjectJSON(t *testing.T) {
	for _, tt := range []struct {
		name   string
		target any
	}{
		{"logprobs", &ChatCompletionLogprobs{}},
		{"choice", &ChatCompletionChoice{}},
		{"response", &ChatCompletionResponse{}},
		{"message", &ChatCompletionMessage{}},
		{"delta", &ChatCompletionChunkDelta{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(`[]`), tt.target); err == nil {
				t.Fatal("unmarshal succeeded, want error")
			}
		})
	}
}

func TestEmbeddingInputFieldMalformedArrayReturnsErrorAndKeepsPreviousValue(t *testing.T) {
	for _, body := range []string{"[", "[1,", `["hello"`, `[{"x":1}`} {
		t.Run(body, func(t *testing.T) {
			field := EmbeddingInputField{{Text: "previous"}}
			if err := field.UnmarshalJSON([]byte(body)); err == nil {
				t.Fatalf("UnmarshalJSON(%q) succeeded, want error", body)
			}
			if len(field) != 1 || field[0].Text != "previous" {
				t.Fatalf("field after error = %#v, want previous value", field)
			}
		})
	}
}

func TestDecodeContentPartReturnsRawWhenTypedDecodeFails(t *testing.T) {
	input := json.RawMessage(`{"type":"text","text":123}`)
	got := decodeContentPart(input)
	raw, ok := got.(ContentPartRaw)
	if !ok {
		t.Fatalf("decodeContentPart() = %#v, want ContentPartRaw", got)
	}
	if string(raw) != string(input) {
		t.Fatalf("decodeContentPart() = %s, want %s", raw, input)
	}

	copy(input, `{"type":"text","text":456}`)
	if string(raw) != `{"type":"text","text":123}` {
		t.Fatalf("returned raw aliases decoder input: got %s", raw)
	}
}

func TestChatCompletionChoiceFieldsMarshalJSONDefaultAndString(t *testing.T) {
	toolNull, err := (ChatCompletionToolChoiceField{}).MarshalJSON()
	if err != nil {
		t.Fatalf("ChatCompletionToolChoiceField zero MarshalJSON returned error: %v", err)
	}
	if string(toolNull) != "null" {
		t.Fatalf("ChatCompletionToolChoiceField zero MarshalJSON = %s, want null", toolNull)
	}

	selection := ChatToolSelectionRequired
	toolString, err := (ChatCompletionToolChoiceField{String: &selection}).MarshalJSON()
	if err != nil {
		t.Fatalf("ChatCompletionToolChoiceField string MarshalJSON returned error: %v", err)
	}
	if string(toolString) != `"required"` {
		t.Fatalf("ChatCompletionToolChoiceField string MarshalJSON = %s, want %q", toolString, "required")
	}

	functionNull, err := (ChatCompletionFunctionChoiceField{}).MarshalJSON()
	if err != nil {
		t.Fatalf("ChatCompletionFunctionChoiceField zero MarshalJSON returned error: %v", err)
	}
	if string(functionNull) != "null" {
		t.Fatalf("ChatCompletionFunctionChoiceField zero MarshalJSON = %s, want null", functionNull)
	}

	functionSelection := "auto"
	functionString, err := (ChatCompletionFunctionChoiceField{String: &functionSelection}).MarshalJSON()
	if err != nil {
		t.Fatalf("ChatCompletionFunctionChoiceField string MarshalJSON returned error: %v", err)
	}
	if string(functionString) != `"auto"` {
		t.Fatalf("ChatCompletionFunctionChoiceField string MarshalJSON = %s, want %q", functionString, "auto")
	}
}

func TestChatCompletionChoiceFieldsUnmarshalJSONStringSelection(t *testing.T) {
	var toolField ChatCompletionToolChoiceField
	if err := toolField.UnmarshalJSON([]byte(`"required"`)); err != nil {
		t.Fatalf("ChatCompletionToolChoiceField.UnmarshalJSON returned error: %v", err)
	}
	if toolField.String == nil || *toolField.String != ChatToolSelectionRequired {
		t.Fatalf("ChatCompletionToolChoiceField.String = %#v, want %q", toolField.String, ChatToolSelectionRequired)
	}
	if toolField.ToolChoice != nil {
		t.Fatalf("ChatCompletionToolChoiceField.ToolChoice = %#v, want nil", toolField.ToolChoice)
	}

	var functionField ChatCompletionFunctionChoiceField
	if err := functionField.UnmarshalJSON([]byte(`"auto"`)); err != nil {
		t.Fatalf("ChatCompletionFunctionChoiceField.UnmarshalJSON returned error: %v", err)
	}
	if functionField.String == nil || *functionField.String != "auto" {
		t.Fatalf("ChatCompletionFunctionChoiceField.String = %#v, want %q", functionField.String, "auto")
	}
	if functionField.FunctionCall != nil {
		t.Fatalf("ChatCompletionFunctionChoiceField.FunctionCall = %#v, want nil", functionField.FunctionCall)
	}
}

func TestChatCompletionToolChoiceFieldUnmarshalJSONRejectsInvalidShapes(t *testing.T) {
	for _, body := range []string{`123`, `[]`, `true`} {
		t.Run(body, func(t *testing.T) {
			var field ChatCompletionToolChoiceField
			err := field.UnmarshalJSON([]byte(body))
			if err == nil {
				t.Fatalf("UnmarshalJSON(%s) succeeded, want error", body)
			}
			unmarshalErr, ok := err.(*UnmarshalError)
			if !ok {
				t.Fatalf("UnmarshalJSON(%s) error = %#v, want *UnmarshalError", body, err)
			}
			if unmarshalErr.Field != "tool_choice" {
				t.Fatalf("UnmarshalError.Field = %q, want %q", unmarshalErr.Field, "tool_choice")
			}
			if want := "Must be either a string or a tool_choice object"; unmarshalErr.Msg != want {
				t.Fatalf("UnmarshalError.Msg = %q, want %q", unmarshalErr.Msg, want)
			}
		})
	}
}

func TestChatCompletionFunctionChoiceFieldUnmarshalJSONRejectsInvalidShapes(t *testing.T) {
	for _, body := range []string{`123`, `[]`, `false`} {
		t.Run(body, func(t *testing.T) {
			var field ChatCompletionFunctionChoiceField
			err := field.UnmarshalJSON([]byte(body))
			if err == nil {
				t.Fatalf("UnmarshalJSON(%s) succeeded, want error", body)
			}
			unmarshalErr, ok := err.(*UnmarshalError)
			if !ok {
				t.Fatalf("UnmarshalJSON(%s) error = %#v, want *UnmarshalError", body, err)
			}
			if unmarshalErr.Field != "function_choice" {
				t.Fatalf("UnmarshalError.Field = %q, want %q", unmarshalErr.Field, "function_choice")
			}
			if want := "Must be either a string or a function_choice object"; unmarshalErr.Msg != want {
				t.Fatalf("UnmarshalError.Msg = %q, want %q", unmarshalErr.Msg, want)
			}
		})
	}
}
