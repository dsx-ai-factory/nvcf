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
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"testing"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type formPart struct {
	name, fileName, transferEncoding, content string
}

// multipartBody writes parts as a multipart form and returns it with its
// Content-Type.
func multipartBody(t *testing.T, parts ...formPart) (string, []byte) {
	t.Helper()

	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for _, p := range parts {
		header := textproto.MIMEHeader{}
		disposition := `form-data; name="` + p.name + `"`
		if p.fileName != "" {
			disposition += `; filename="` + p.fileName + `"`
		}
		header.Set("Content-Disposition", disposition)
		if p.transferEncoding != "" {
			header.Set("Content-Transfer-Encoding", p.transferEncoding)
		}
		part, err := w.CreatePart(header)
		require.NoError(t, err)
		_, err = part.Write([]byte(p.content))
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	return w.FormDataContentType(), buf.Bytes()
}

// Every '{', '[' and ',' outside a string opens or separates a JSON value. The
// gateway counts them in the bodies it decodes as JSON: the whole body for
// JSON, and each form value and the llm part of a multipart form.
func TestRequestJSONValuesCountsWhatTheGatewayDecodes(t *testing.T) {
	llm := `{"messages":[{"role":"user","content":"hi"}],"max_tokens":1}`
	stt := `{"language":"en","x":[1,2]}`
	formType, form := multipartBody(t,
		formPart{name: "model", content: "fn/company/model"},
		formPart{name: "llm", content: llm},
		formPart{name: "stt", content: stt},
	)
	fileType, withFile := multipartBody(t,
		formPart{name: "file", fileName: "audio.wav", content: `{[,,,,]}`},
		formPart{name: "llm", content: llm},
	)
	llmFileType, llmFile := multipartBody(t, formPart{name: "llm", fileName: "llm.json", content: `{"a":1,"b":2}`})
	qpType, qp := multipartBody(t, formPart{name: "llm", transferEncoding: "quoted-printable", content: `{"a":1=2C"b":2=2C"c":3}`})
	openType, openString := multipartBody(t,
		formPart{name: "stt", content: `"`},
		formPart{name: "llm", content: `{"a":1,"b":2}`},
	)

	tests := []struct {
		name        string
		contentType string
		body        string
		want        int64
	}{
		{"object members and array items", echo.MIMEApplicationJSON, `{"a":[1,2,{"b":3}],"c":"d"}`, 6},
		{"structure inside strings", echo.MIMEApplicationJSON, `{"a":"x,[{y","b":"]},"}`, 2},
		{"escaped quote inside a string", echo.MIMEApplicationJSON, `{"a":"\",[{","b":1}`, 2},
		{"escaped backslash before the closing quote", echo.MIMEApplicationJSON, `{"a":"\\","b":[1,2]}`, 4},
		{"unicode escape of a quote", echo.MIMEApplicationJSON, `{"a":"\u0022,","b":1}`, 2},
		{"JSON with a charset", "application/json; charset=utf-8", `{"a":[1,2]}`, 3},
		{"no Content-Type is JSON", "", `{"a":[1,2]}`, 3},
		{"body the gateway does not decode", "text/plain", `{"a":[1,2]}`, 0},
		{"form values and the llm part", formType, string(form), 9},
		{"file parts", fileType, string(withFile), 5},
		{"llm part with a file name", llmFileType, string(llmFile), 2},
		{"quoted-printable part as decoded", qpType, string(qp), 3},
		{"open string does not carry into the next part", openType, string(openString), 2},
		{"multipart without a boundary", "multipart/form-data", string(form), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, nil)
			if tt.contentType != "" {
				req.Header.Set(echo.HeaderContentType, tt.contentType)
			}
			require.Equal(t, tt.want, measureRequestBody(req, []byte(tt.body)).values)
		})
	}
}

// Some characters take more bytes once the gateway decodes a JSON string and
// encodes it again: json.Marshal writes <, > and & as 6-byte escapes, Go
// writes U+2028 and U+2029 as 6-byte escapes, and decoding replaces each byte
// of invalid UTF-8 with the 3-byte U+FFFD. The gateway counts the bytes these
// add in the strings of the bodies it decodes.
func TestMeasureRequestBodyCountsHowMuchItsStringsGrow(t *testing.T) {
	fileType, withFile := multipartBody(t,
		formPart{name: "file", fileName: "page.html", content: `"<>&"`},
		formPart{name: "llm", content: `{"a":"<"}`},
	)
	qpType, qp := multipartBody(t, formPart{name: "llm", transferEncoding: "quoted-printable", content: `{"a":"=3C"}`})

	tests := []struct {
		name        string
		contentType string
		body        string
		want        int64
	}{
		{"HTML characters", echo.MIMEApplicationJSON, `{"a":"<b>&"}`, 15},
		{"HTML character in a member name", echo.MIMEApplicationJSON, `{"<":1}`, 5},
		{"HTML characters already escaped", echo.MIMEApplicationJSON, `{"a":"\u003c\u003e\u0026"}`, 0},
		{"HTML character after an escaped quote", echo.MIMEApplicationJSON, `{"a":"\"<"}`, 5},
		{"line and paragraph separators", echo.MIMEApplicationJSON, "{\"a\":\"\u2028\u2029\"}", 6},
		{"characters close to a line separator", echo.MIMEApplicationJSON, "{\"a\":\"\u3028\u2068\"}", 0},
		{"other multibyte characters", echo.MIMEApplicationJSON, "{\"a\":\"\\u00e9 \u00e9 \u4e2d \U0001F600\"}", 0},
		{"invalid byte", echo.MIMEApplicationJSON, "{\"a\":\"\xff\"}", 2},
		{"character cut short", echo.MIMEApplicationJSON, "{\"a\":\"\xe2\x80\"}", 4},
		{"surrogate half", echo.MIMEApplicationJSON, "{\"a\":\"\xed\xa0\x80\"}", 6},
		{"code point past U+10FFFF", echo.MIMEApplicationJSON, "{\"a\":\"\xf4\x90\x80\x80\"}", 8},
		{"overlong encoding", echo.MIMEApplicationJSON, "{\"a\":\"\xe0\x80\xbc\"}", 6},
		{"overlong four-byte encoding", echo.MIMEApplicationJSON, "{\"a\":\"\xf0\x8f\xbf\xbf\"}", 8},
		{"body the gateway does not decode", "text/plain", `{"a":"<"}`, 0},
		{"llm part, not file parts", fileType, string(withFile), 5},
		{"quoted-printable part as decoded", qpType, string(qp), 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, chatCompletionsEndpointPath, nil)
			req.Header.Set(echo.HeaderContentType, tt.contentType)
			require.Equal(t, tt.want, measureRequestBody(req, []byte(tt.body)).growth)
		})
	}
}

// A multipart part reaches the counter in pieces, so a character can be split
// between two writes.
func TestJSONBodyCounterReadsACharacterSplitBetweenWrites(t *testing.T) {
	tests := []struct {
		name   string
		writes []string
		want   int64
	}{
		{"line separator", []string{"{\"a\":\"\xe2\x80", "\xa8\"}"}, 3},
		{"valid character", []string{"{\"a\":\"\xe4\xb8", "\xad\"}"}, 0},
		{"character cut short", []string{"{\"a\":\"\xe2", "\x80\"}"}, 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var counter jsonBodyCounter
			for _, w := range tt.writes {
				_, _ = counter.Write([]byte(w))
			}
			require.Equal(t, tt.want, counter.shape.growth)
		})
	}
}
