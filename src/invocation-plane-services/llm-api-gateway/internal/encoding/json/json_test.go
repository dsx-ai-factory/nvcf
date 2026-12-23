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

package json

import "testing"

func TestMarshalNoEscapeHTMLKeepsHTMLCharacters(t *testing.T) {
	t.Parallel()

	got, err := MarshalNoEscapeHTML(map[string]string{"text": "<b>a & b</b>"})
	if err != nil {
		t.Fatalf("MarshalNoEscapeHTML: %v", err)
	}
	// No escapes and no trailing newline from the encoder.
	const want = `{"text":"<b>a & b</b>"}`
	if string(got) != want {
		t.Fatalf("MarshalNoEscapeHTML = %q, want %q", got, want)
	}
}

func TestUnmarshalStringValidJSON(t *testing.T) {
	t.Parallel()

	var dst struct {
		Name  string `json:"name"`
		Count int    `json:"count"`
	}
	if err := UnmarshalString(`{"name":"gpu","count":2}`, &dst); err != nil {
		t.Fatalf("UnmarshalString: %v", err)
	}
	if dst.Name != "gpu" || dst.Count != 2 {
		t.Fatalf("UnmarshalString decoded %+v, want name gpu and count 2", dst)
	}
}

func TestUnmarshalStringInvalidJSON(t *testing.T) {
	t.Parallel()

	var dst any
	if err := UnmarshalString(`{"name":`, &dst); err == nil {
		t.Fatal("UnmarshalString accepted invalid JSON")
	}
}

func TestMarshalJSONBSafeNullByteHandling(t *testing.T) {
	t.Parallel()

	got, err := MarshalJSONBSafe(struct {
		Text string `json:"text"`
	}{Text: "a\x00b\x00c"})
	if err != nil {
		t.Fatalf("MarshalJSONBSafe: %v", err)
	}
	const want = `{"text":"abc"}`
	if string(got) != want {
		t.Fatalf("MarshalJSONBSafe = %q, want %q", got, want)
	}

	// Removing the escape from an encoded literal backslash-u sequence leaves
	// malformed JSON, which MarshalJSONBSafe must reject.
	if got, err := MarshalJSONBSafe(`\u0000`); err == nil {
		t.Fatalf("MarshalJSONBSafe returned %q for invalid resulting JSON, want error", got)
	} else if got != nil {
		t.Fatalf("MarshalJSONBSafe returned data %q with an error", got)
	}
}

func TestMarshalJSONBSafeRejectsUnsupportedValue(t *testing.T) {
	t.Parallel()

	got, err := MarshalJSONBSafe(make(chan int))
	if err == nil {
		t.Fatal("MarshalJSONBSafe accepted an unsupported channel value")
	}
	if got != nil {
		t.Fatalf("MarshalJSONBSafe returned data %q with an error", got)
	}
}

func TestMarshalNoEscapeHTMLRejectsUnsupportedValue(t *testing.T) {
	t.Parallel()

	got, err := MarshalNoEscapeHTML(make(chan int))
	if err == nil {
		t.Fatal("MarshalNoEscapeHTML accepted an unsupported channel value")
	}
	if got != nil {
		t.Fatalf("MarshalNoEscapeHTML returned data %q with an error", got)
	}
}

func TestNewBufferedEncoderStartsEmpty(t *testing.T) {
	t.Parallel()

	enc := NewBufferedEncoder()
	if enc == nil {
		t.Fatal("NewBufferedEncoder returned nil")
	}
	if got := enc.Bytes(); len(got) != 0 {
		t.Fatalf("Bytes() = %q, want empty", got)
	}
	if got := enc.String(); got != "" {
		t.Fatalf("String() = %q, want empty", got)
	}
	if got := enc.TrimmedString(); got != "" {
		t.Fatalf("TrimmedString() = %q, want empty", got)
	}
	if got := enc.TrimmedBytes(); got != nil {
		t.Fatalf("TrimmedBytes() = %q, want nil", got)
	}
	if got := enc.Buffer().Len(); got != 0 {
		t.Fatalf("Buffer().Len() = %d, want 0", got)
	}
}

func TestNewBufferedEncoderWithPositiveCapacityGrowsBuffer(t *testing.T) {
	t.Parallel()

	const capacity = 128
	enc := NewBufferedEncoderWithCapacity(capacity)
	if got := enc.Buffer().Cap(); got < capacity {
		t.Fatalf("Buffer().Cap() = %d, want at least %d", got, capacity)
	}
}

func TestBufferedEncoderStringAndTrimmedString(t *testing.T) {
	t.Parallel()

	enc := NewBufferedEncoder()
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]string{"text": "<b>a & b</b>"}); err != nil {
		t.Fatalf("Encode: %v", err)
	}

	const wantJSON = `{"text":"<b>a & b</b>"}`
	if got := enc.String(); got != wantJSON+"\n" {
		t.Fatalf("String() = %q, want %q", got, wantJSON+"\n")
	}
	if got := enc.TrimmedString(); got != wantJSON {
		t.Fatalf("TrimmedString() = %q, want %q", got, wantJSON)
	}
	if got := string(enc.Bytes()); got != wantJSON+"\n" {
		t.Fatalf("Bytes() = %q, want %q", got, wantJSON+"\n")
	}
	if got := string(enc.TrimmedBytes()); got != wantJSON {
		t.Fatalf("TrimmedBytes() = %q, want %q", got, wantJSON)
	}

	enc.Buffer().Reset()
	if got := enc.String(); got != "" {
		t.Fatalf("String() after Reset = %q, want empty", got)
	}
	if got := enc.TrimmedString(); got != "" {
		t.Fatalf("TrimmedString() after Reset = %q, want empty", got)
	}
	if got := enc.TrimmedBytes(); got != nil {
		t.Fatalf("TrimmedBytes() after Reset = %q, want nil", got)
	}
}

func TestMarshalMatchesStdlibSemanticsForSupportedValue(t *testing.T) {
	t.Parallel()

	type payload struct {
		Name  string `json:"name"`
		Count int    `json:"count"`
		Text  string `json:"text"`
	}

	got, err := Marshal(payload{Name: "gpu", Count: 2, Text: "<b>a & b</b>"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	// Marshal is a pass-through to encoding/json.Marshal, which emits compact
	// JSON and escapes HTML-significant characters by default.
	const want = `{"name":"gpu","count":2,"text":"\u003cb\u003ea \u0026 b\u003c/b\u003e"}`
	if string(got) != want {
		t.Fatalf("Marshal = %q, want %q", got, want)
	}

	var decoded payload
	if err := Unmarshal(got, &decoded); err != nil {
		t.Fatalf("Unmarshal(Marshal(...)): %v", err)
	}
	if decoded.Name != "gpu" || decoded.Count != 2 || decoded.Text != "<b>a & b</b>" {
		t.Fatalf("round-tripped value = %+v, want name gpu, count 2 and original text", decoded)
	}

	escaped, err := Marshal(map[string]any{"html": "<div>&</div>"})
	if err != nil {
		t.Fatalf("Marshal map: %v", err)
	}
	const wantEscaped = `{"html":"\u003cdiv\u003e\u0026\u003c/div\u003e"}`
	if string(escaped) != wantEscaped {
		t.Fatalf("Marshal map = %q, want %q", escaped, wantEscaped)
	}
}

func TestMarshalRejectsUnsupportedValue(t *testing.T) {
	t.Parallel()

	got, err := Marshal(make(chan int))
	if err == nil {
		t.Fatalf("Marshal accepted unsupported channel value, returned %q", got)
	}
	if got != nil {
		t.Fatalf("Marshal returned data %q alongside error, want nil data", got)
	}
}

func TestMarshalIndentFormatsWithIndent(t *testing.T) {
	t.Parallel()

	got, err := MarshalIndent(struct {
		Name string `json:"name"`
	}{Name: "gpu"}, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	const want = "{\n  \"name\": \"gpu\"\n}"
	if string(got) != want {
		t.Fatalf("MarshalIndent = %q, want %q", got, want)
	}

	var decoded struct {
		Name string `json:"name"`
	}
	if err := Unmarshal(got, &decoded); err != nil {
		t.Fatalf("Unmarshal(indented JSON): %v", err)
	}
	if decoded.Name != "gpu" {
		t.Fatalf("decoded name = %q, want gpu", decoded.Name)
	}
}

func TestMarshalIndentFormatsWithPrefix(t *testing.T) {
	t.Parallel()

	got, err := MarshalIndent(struct {
		Name string `json:"name"`
	}{Name: "gpu"}, ">>", "\t")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	// Every line after the first begins with the prefix, and nested values add
	// one copy of the indent per nesting level.
	const want = "{\n>>\t\"name\": \"gpu\"\n>>}"
	if string(got) != want {
		t.Fatalf("MarshalIndent = %q, want %q", got, want)
	}
}

func TestMarshalIndentRejectsUnsupportedValue(t *testing.T) {
	t.Parallel()

	got, err := MarshalIndent(make(chan int), "", "  ")
	if err == nil {
		t.Fatalf("MarshalIndent accepted unsupported channel value, returned %q", got)
	}
	if got != nil {
		t.Fatalf("MarshalIndent returned data %q alongside error, want nil data", got)
	}
}
