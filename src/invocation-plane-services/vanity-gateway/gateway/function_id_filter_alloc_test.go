//go:build !race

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
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
)

// repeatReader returns the same chunk on every Read, like a long stream.
type repeatReader struct{ chunk []byte }

func (r *repeatReader) Read(p []byte) (int, error) { return copy(p, r.chunk), nil }

func TestFunctionIDFilterStreamDoesNotAllocatePerRead(t *testing.T) {
	src := &repeatReader{chunk: []byte(`data: {"model":"` + testFID + `/m"}` + "\n\n")}
	filter := newFunctionIDFilter(io.NopCloser(src), testFID, testModel)
	p := make([]byte, 1024)
	_, _ = filter.Read(p)

	assert.Zero(t, testing.AllocsPerRun(100, func() { _, _ = filter.Read(p) }))
}
