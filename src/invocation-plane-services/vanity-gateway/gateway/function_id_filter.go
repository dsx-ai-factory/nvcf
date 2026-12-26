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

// functionIDFilter streams an LLM Gateway response with the model's function
// ID taken out. The routed model "<id>/<model>", also with every "/" sent as
// "\/", becomes the override name, and so does any other "<id>". The name goes
// in escaped for the JSON string it sits in. Matching ignores ASCII case: the
// LLM Gateway lowercases UUID routing keys, so the ID can come back in either
// case. It holds back at most one routed model's bytes, and only while they
// could still start a match, so a streamed event that ends in "\n\n" goes out
// as soon as it arrives. Its buffers are reused across reads.
type functionIDFilter struct {
	src     io.ReadCloser
	id      []byte    // lowercase
	routed  [2][]byte // "/<model>" and its `\/` form, JSON-escaped, lowercase
	name    []byte    // JSON-escaped, without quotes
	buf     []byte    // from pool.ByteSlice, returned on Close
	pending []byte    // bytes read but not yet filtered
	lower   []byte    // pending in lowercase, for matching
	out     []byte    // filtered bytes, read from outPos
	outPos  int
	err     error
}

func newFunctionIDFilter(body io.ReadCloser, functionID, model, name string) io.ReadCloser {
	routed := "/" + string(appendLower(nil, jsonEscaped(model)))
	return &functionIDFilter{
		src:    body,
		id:     appendLower(nil, []byte(functionID)),
		routed: [2][]byte{[]byte(routed), []byte(strings.ReplaceAll(routed, "/", `\/`))},
		name:   jsonEscaped(name),
		buf:    pool.ByteSlice.Get(),
	}
}

// jsonEscaped is s as it reads inside a JSON string.
func jsonEscaped(s string) []byte {
	v, _ := encodeModelValue(s) // a string always encodes
	return v[1 : len(v)-1]
}

func appendLower(dst, src []byte) []byte {
	for _, c := range src {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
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
	f.lower = appendLower(f.lower[:0], rest)
	low := f.lower
	keep := 0
	for {
		i := bytes.Index(low, f.id)
		if i < 0 {
			if !atEOF {
				keep = heldSuffixLen(low, f.id)
			}
			break
		}
		end := i + len(f.id)
		n, undecided := f.routedLen(low[end:])
		if undecided && !atEOF {
			// Too few bytes yet to tell the routed model from another ID.
			keep = len(low) - i
			break
		}
		f.out = append(f.out, rest[:i]...)
		f.out = append(f.out, f.name...)
		rest, low = rest[end+n:], low[end+n:]
	}
	f.out = append(f.out, rest[:len(rest)-keep]...)
	// rest is the tail of pending; copy moves it to the front in place.
	f.pending = f.pending[:copy(f.pending, rest[len(rest)-keep:])]
}

// routedLen is the length of the routed model that tail starts with, or 0.
// undecided is true while tail is a proper prefix of one.
func (f *functionIDFilter) routedLen(tail []byte) (n int, undecided bool) {
	for _, r := range f.routed {
		if bytes.HasPrefix(tail, r) {
			return len(r), false
		}
		if len(tail) < len(r) && bytes.HasPrefix(r, tail) {
			undecided = true
		}
	}
	return 0, undecided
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
