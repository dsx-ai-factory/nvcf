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
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testFID   = "0d8a9f12-3b4c-4d5e-8f60-718293a4b5c6"
	testModel = "GLM-5.3-Flash"
)

// chunkReader returns one chunk per Read, then err (io.EOF when nil).
type chunkReader struct {
	chunks []string
	err    error
	closed bool
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if r.chunks[0] == "" {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

func (r *chunkReader) Close() error {
	r.closed = true
	return nil
}

func filterAll(chunks ...string) (string, error) {
	out, err := io.ReadAll(newFunctionIDFilter(&chunkReader{chunks: chunks}, testFID, testModel))
	return string(out), err
}

var functionIDFilterCases = map[string][2]string{
	"prefixed":       {`"model":"` + testFID + `/GLM-5.3-Flash"`, `"model":"GLM-5.3-Flash"`},
	"escaped slash":  {`"model":"` + testFID + `\/GLM-5.3-Flash"`, `"model":"GLM-5.3-Flash"`},
	"bare":           {`function ` + testFID + ` unavailable`, `function GLM-5.3-Flash unavailable`},
	"bare at EOF":    {`id ` + testFID, `id GLM-5.3-Flash`},
	"bare then bs":   {testFID + `\n`, testModel + `\n`},
	"no match":       {"data: {\"x\":1}\n\n", "data: {\"x\":1}\n\n"},
	"two in one":     {testFID + "/a " + testFID + "/b", "a b"},
	"partial only":   {testFID[:10] + " end", testFID[:10] + " end"},
	"upper prefixed": {`"model":"` + strings.ToUpper(testFID) + `/GLM-5.3-Flash"`, `"model":"GLM-5.3-Flash"`},
	"upper bare":     {`function ` + strings.ToUpper(testFID) + ` unavailable`, `function GLM-5.3-Flash unavailable`},
}

func TestFunctionIDFilterRewrites(t *testing.T) {
	for name, tc := range functionIDFilterCases {
		t.Run(name, func(t *testing.T) {
			out, err := filterAll(tc[0])
			require.NoError(t, err)
			assert.Equal(t, tc[1], out)
			assert.NotContains(t, out, testFID)
		})
	}
}

func TestFunctionIDFilterSplitAtEveryOffset(t *testing.T) {
	for name, tc := range functionIDFilterCases {
		for i := 1; i < len(tc[0]); i++ {
			out, err := filterAll(tc[0][:i], tc[0][i:])
			require.NoError(t, err)
			require.Equal(t, tc[1], out, "%s split at %d", name, i)
		}
	}
}

func TestFunctionIDFilterDropsTailOnReadError(t *testing.T) {
	errBoom := errors.New("boom")
	src := &chunkReader{chunks: []string{"ok " + testFID[:10]}, err: errBoom}
	out, err := io.ReadAll(newFunctionIDFilter(src, testFID, testModel))
	assert.ErrorIs(t, err, errBoom)
	assert.Equal(t, "ok ", string(out))
}

func TestFunctionIDFilterDoesNotWaitForFullBuffer(t *testing.T) {
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	filter := newFunctionIDFilter(pr, testFID, testModel)
	go func() { _, _ = pw.Write([]byte("data: " + testFID + "/m\n\n")) }()

	got := make(chan string, 1)
	go func() {
		p := make([]byte, 32<<10)
		n, _ := filter.Read(p)
		got <- string(p[:n])
	}()
	select {
	case s := <-got:
		assert.Equal(t, "data: m\n\n", s)
	case <-time.After(time.Second):
		t.Fatal("filter held a complete event waiting for more input")
	}
}

func TestFunctionIDFilterClosesSource(t *testing.T) {
	src := &chunkReader{}
	require.NoError(t, newFunctionIDFilter(src, testFID, testModel).Close())
	assert.True(t, src.closed)
}
