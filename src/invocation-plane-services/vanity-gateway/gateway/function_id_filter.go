/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package gateway

import (
	"bytes"
	"errors"
	"io"
	"strings"

	"ai-api-gateway-service/pool"
)

// functionIDFilter streams an LLM Gateway response with the route's function
// ID taken out. "<id>/" and "<id>\/" (the routed model prefix) are removed and
// a bare "<id>" becomes the public model name, escaped for the JSON string it
// sits in. Matching ignores ASCII case:
// the LLM Gateway lowercases UUID routing keys, so the ID can come back in
// either case. It holds back at most len(id)+1 bytes, and only while they
// could still start a match, so a streamed event that ends in "\n\n" goes out
// as soon as it arrives. Its buffers are reused across reads.
type functionIDFilter struct {
	src     io.ReadCloser
	id      []byte // lowercase
	held    []byte // id + `\/`: the longest form a match can take
	model   []byte // JSON-escaped, without quotes
	buf     []byte // from pool.ByteSlice, returned on Close
	pending []byte // bytes read but not yet filtered
	lower   []byte // pending in lowercase, for matching
	out     []byte // filtered bytes, read from outPos
	outPos  int
	err     error
}

func newFunctionIDFilter(body io.ReadCloser, functionID, publicModel string) io.ReadCloser {
	id := strings.ToLower(functionID)
	model, _ := encodeModelValue(publicModel) // a string always encodes
	return &functionIDFilter{
		src:   body,
		id:    []byte(id),
		held:  []byte(id + `\/`),
		model: model[1 : len(model)-1],
		buf:   pool.ByteSlice.Get(),
	}
}

func (f *functionIDFilter) Read(p []byte) (int, error) {
	for f.outPos == len(f.out) {
		f.out, f.outPos = f.out[:0], 0
		if f.err != nil {
			return 0, f.err
		}
		n, err := f.src.Read(f.buf)
		f.pending = append(f.pending, f.buf[:n]...)
		f.err = err
		// At EOF the held tail is flushed. After any other error it is never
		// emitted, since it may be part of an ID.
		f.process(errors.Is(err, io.EOF))
	}
	n := copy(p, f.out[f.outPos:])
	f.outPos += n
	return n, nil
}

func (f *functionIDFilter) Close() error {
	if f.buf != nil {
		pool.ByteSlice.Put(f.buf)
		f.buf = nil
	}
	return f.src.Close()
}

func (f *functionIDFilter) process(atEOF bool) {
	rest := f.pending
	f.lower = f.lower[:0]
	for _, c := range rest {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		f.lower = append(f.lower, c)
	}
	low := f.lower
	for {
		i := bytes.Index(low, f.id)
		if i < 0 {
			break
		}
		end := i + len(f.id)
		// Up to two more bytes tell "/", `\/` and a bare ID apart.
		if !atEOF && len(rest)-end < 2 && bytes.HasPrefix([]byte(`\/`), rest[end:]) {
			break
		}
		f.out = append(f.out, rest[:i]...)
		switch {
		case bytes.HasPrefix(rest[end:], []byte("/")):
			end++
		case bytes.HasPrefix(rest[end:], []byte(`\/`)):
			end += 2
		default:
			f.out = append(f.out, f.model...)
		}
		rest, low = rest[end:], low[end:]
	}
	keep := 0
	if !atEOF {
		keep = heldSuffixLen(low, f.held)
	}
	f.out = append(f.out, rest[:len(rest)-keep]...)
	// rest is the tail of pending; copy moves it to the front in place.
	f.pending = f.pending[:copy(f.pending, rest[len(rest)-keep:])]
}

// heldSuffixLen is the length of the longest suffix of data that is a proper
// prefix of pattern.
func heldSuffixLen(data, pattern []byte) int {
	for n := min(len(data), len(pattern)-1); n > 0; n-- {
		if bytes.HasPrefix(pattern, data[len(data)-n:]) {
			return n
		}
	}
	return 0
}
