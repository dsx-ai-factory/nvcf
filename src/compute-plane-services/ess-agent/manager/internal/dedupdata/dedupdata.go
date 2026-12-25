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

// Package dedupdata encodes and decodes the dependency data that
// de-duplication leaders share with followers through Consul.
package dedupdata

import (
	"bytes"
	"compress/lzw"
	"encoding/gob"
	"fmt"
	"io"
)

// DefaultMaxDecodedSize bounds the decompressed size of shared dependency
// data. Consul limits the stored value size, but LZW expands highly
// repetitive input by several orders of magnitude.
const DefaultMaxDecodedSize int64 = 64 << 20

// TemplateData is the GOB-encoded dependency data shared for one template.
type TemplateData struct {
	// Version is the version of the agent that created this data. Followers
	// ignore data written by a different version.
	Version string

	// Data maps dependency keys to their values.
	Data map[string]interface{}
}

// Encode GOB-encodes and LZW-compresses td.
func Encode(td *TemplateData) ([]byte, error) {
	var buf bytes.Buffer
	compress := lzw.NewWriter(&buf, lzw.LSB, 8)
	if err := gob.NewEncoder(compress).Encode(td); err != nil {
		return nil, fmt.Errorf("encode failed: %w", err)
	}
	if err := compress.Close(); err != nil {
		return nil, fmt.Errorf("compress failed: %w", err)
	}
	return buf.Bytes(), nil
}

// Decode decompresses and decodes raw. It fails when the decompressed data
// exceeds maxDecodedSize bytes.
func Decode(raw []byte, maxDecodedSize int64) (*TemplateData, error) {
	decompress := lzw.NewReader(bytes.NewReader(raw), lzw.LSB, 8)
	defer decompress.Close()

	decoded, err := io.ReadAll(io.LimitReader(decompress, maxDecodedSize+1))
	if err != nil {
		return nil, fmt.Errorf("decompress failed: %w", err)
	}
	if int64(len(decoded)) > maxDecodedSize {
		return nil, fmt.Errorf("decompressed data exceeds %d bytes", maxDecodedSize)
	}

	var td TemplateData
	if err := gob.NewDecoder(bytes.NewReader(decoded)).Decode(&td); err != nil {
		return nil, fmt.Errorf("decode failed: %w", err)
	}
	return &td, nil
}
