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
