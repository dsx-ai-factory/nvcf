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
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"unicode/utf8"

	echo "github.com/labstack/echo/v4"
)

// multipartLLMField is the form part that holds a JSON model request in a
// multipart body. The gateway decodes it whether or not it is sent as a file.
const multipartLLMField = "llm"

// requestBodyShape is what decoding a request body costs beyond its size.
type requestBodyShape struct {
	// values is the number of JSON values the gateway may decode.
	values int64
	// growth is how many bytes the body's JSON strings can add when the
	// gateway decodes and re-encodes them.
	growth int64
}

// measureRequestBody measures the parts of a request body that the gateway may
// decode: the whole body when it is JSON, and each form value and the llm part
// of a multipart form. Other bodies measure zero, as the gateway does not
// decode them.
func measureRequestBody(req *http.Request, body []byte) requestBodyShape {
	mediaType, params, err := mime.ParseMediaType(requestContentType(req))
	if err != nil {
		return requestBodyShape{}
	}
	switch mediaType {
	case echo.MIMEApplicationJSON:
		var counter jsonBodyCounter
		_, _ = counter.Write(body)
		return counter.shape
	case "multipart/form-data":
		return measureMultipartBody(body, params["boundary"])
	default:
		return requestBodyShape{}
	}
}

// measureMultipartBody measures each part of a multipart form that the gateway
// may decode, as the part reads after any transfer encoding. It stops at the
// first malformed part, where the gateway's decoders stop.
func measureMultipartBody(body []byte, boundary string) requestBodyShape {
	var shape requestBodyShape
	if boundary == "" {
		return shape
	}
	reader := multipart.NewReader(bytes.NewReader(body), boundary)
	buf := make([]byte, 32<<10)
	for {
		part, err := reader.NextPart()
		if err != nil {
			return shape
		}
		if part.FileName() != "" && part.FormName() != multipartLLMField {
			continue
		}
		var counter jsonBodyCounter
		_, _ = io.CopyBuffer(&counter, part, buf)
		shape.values += counter.shape.values
		shape.growth += counter.shape.growth
	}
}

// jsonBodyCounter measures the JSON text written to it. It counts the '{', '['
// and ',' outside strings: each opens or separates a value, so the count
// follows the number of values whatever their size. Inside strings it counts
// the bytes that decoding a string and encoding it again can add: 5 for each
// <, > and &, which json.Marshal writes as 6-byte escapes, 3 for each U+2028
// and U+2029, which Go always escapes, and 2 for each byte of invalid UTF-8,
// which decoding replaces with the 3-byte U+FFFD.
type jsonBodyCounter struct {
	shape    requestBodyShape
	inString bool
	escaped  bool
	// A multibyte character read so far: its first two bytes, how many bytes
	// it has and still needs, and the range its next byte must be in.
	lead, second byte
	have, need   int
	lo, hi       byte
}

func (c *jsonBodyCounter) Write(p []byte) (int, error) {
	for _, b := range p {
		switch {
		case c.escaped:
			c.escaped = false
		case c.inString:
			c.stringByte(b)
		case b == '"':
			c.inString = true
		case b == '{', b == '[', b == ',':
			c.shape.values++
		}
	}
	return len(p), nil
}

func (c *jsonBodyCounter) stringByte(b byte) {
	if c.need > 0 {
		if b >= c.lo && b <= c.hi {
			c.continueCharacter(b)
			return
		}
		// The character ends early: each of its bytes decodes to U+FFFD, and
		// b starts afresh.
		c.shape.growth += 2 * int64(c.have)
		c.need = 0
	}
	switch {
	case b == '\\':
		c.escaped = true
	case b == '"':
		c.inString = false
	case b == '<', b == '>', b == '&':
		c.shape.growth += 5
	case b >= utf8.RuneSelf:
		c.startCharacter(b)
	}
}

// startCharacter reads the first byte of a multibyte character, with the
// ranges utf8.DecodeRune accepts.
func (c *jsonBodyCounter) startCharacter(b byte) {
	c.lead, c.have, c.lo, c.hi = b, 1, 0x80, 0xBF
	switch {
	case b >= 0xC2 && b <= 0xDF:
		c.need = 1
	case b == 0xE0:
		c.need, c.lo = 2, 0xA0
	case b == 0xED:
		c.need, c.hi = 2, 0x9F
	case b >= 0xE1 && b <= 0xEF:
		c.need = 2
	case b == 0xF0:
		c.need, c.lo = 3, 0x90
	case b == 0xF4:
		c.need, c.hi = 3, 0x8F
	case b >= 0xF1 && b <= 0xF3:
		c.need = 3
	default:
		// Never the first byte of a character.
		c.shape.growth += 2
	}
}

func (c *jsonBodyCounter) continueCharacter(b byte) {
	if c.have == 1 {
		c.second = b
	}
	c.have++
	c.need--
	c.lo, c.hi = 0x80, 0xBF
	if c.need == 0 && c.lead == 0xE2 && c.second == 0x80 && (b == 0xA8 || b == 0xA9) {
		c.shape.growth += 3
	}
}
