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
