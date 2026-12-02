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

package dedupdata

import (
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	in := &TemplateData{
		Version: "1.2.3",
		Data:    map[string]interface{}{"kv.block(foo)": "bar"},
	}
	raw, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Decode(raw, DefaultMaxDecodedSize)
	if err != nil {
		t.Fatal(err)
	}
	if out.Version != in.Version || out.Data["kv.block(foo)"] != "bar" {
		t.Fatalf("unexpected round trip result: %#v", out)
	}
}

func TestDecodeRejectsOversizedPayload(t *testing.T) {
	const limit = 1 << 20
	raw, err := Encode(&TemplateData{
		Version: "1.2.3",
		Data:    map[string]interface{}{"kv.block(foo)": strings.Repeat("a", 4*limit)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(raw)) >= limit {
		t.Fatalf("test payload should compress below the limit, got %d bytes", len(raw))
	}

	if _, err := Decode(raw, limit); err == nil {
		t.Fatal("expected oversized decompressed payload to be rejected")
	}
}
