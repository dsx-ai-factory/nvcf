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
)

// functionIDFilter streams an LLM Gateway response with the route's function
// ID taken out. "<id>/" and "<id>\/" (the routed model prefix) are removed and
// a bare "<id>" becomes the public model name. It holds back at most
// len(id)+1 bytes, and only while they could still start a match, so a
// streamed event that ends in "\n\n" goes out as soon as it arrives.
type functionIDFilter struct {
	src     io.ReadCloser
	id      []byte
	held    []byte // id + `\/`: the longest form a match can take
	model   []byte
	pending []byte
	out     []byte
	err     error
	buf     []byte
}

func newFunctionIDFilter(body io.ReadCloser, functionID, publicModel string) io.ReadCloser {
	return &functionIDFilter{
		src:   body,
		id:    []byte(functionID),
		held:  []byte(functionID + `\/`),
		model: []byte(publicModel),
		buf:   make([]byte, 32<<10),
	}
}

func (f *functionIDFilter) Read(p []byte) (int, error) {
	for len(f.out) == 0 {
		if f.err != nil {
			return 0, f.err
		}
		n, err := f.src.Read(f.buf)
		f.pending = append(f.pending, f.buf[:n]...)
		switch {
		case err == nil:
			f.process(false)
		case errors.Is(err, io.EOF):
			f.err = err
			f.process(true)
		default:
			// The held tail may be part of an ID; drop it rather than emit it.
			f.err = err
			f.process(false)
			f.pending = nil
		}
	}
	n := copy(p, f.out)
	f.out = f.out[n:]
	return n, nil
}

func (f *functionIDFilter) Close() error {
	return f.src.Close()
}

func (f *functionIDFilter) process(atEOF bool) {
	rest := f.pending
	for {
		i := bytes.Index(rest, f.id)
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
		rest = rest[end:]
	}
	keep := 0
	if !atEOF {
		keep = heldSuffixLen(rest, f.held)
	}
	f.out = append(f.out, rest[:len(rest)-keep]...)
	f.pending = append(f.pending[:0:0], rest[len(rest)-keep:]...)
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
