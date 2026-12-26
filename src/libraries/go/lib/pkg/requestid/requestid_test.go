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

package requestid

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   string
		want Reason
	}{
		{"missing", "", Missing},
		{"one byte", "a", Valid},
		{"all allowed characters", "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:-", Valid},
		{"maximum length", strings.Repeat("a", MaxLength), Valid},
		{"too long", strings.Repeat("a", MaxLength+1), TooLong},
		{"length takes precedence", strings.Repeat("+", MaxLength+1), TooLong},
		{"space", "caller id", InvalidCharacter},
		{"tab", "caller\tid", InvalidCharacter},
		{"carriage return", "caller\rid", InvalidCharacter},
		{"newline", "caller\nid", InvalidCharacter},
		{"NUL", "caller\x00id", InvalidCharacter},
		{"slash", "caller/id", InvalidCharacter},
		{"plus", "caller+id", InvalidCharacter},
		{"comma", "caller,id", InvalidCharacter},
		{"Unicode", "caller\u00e9", InvalidCharacter},
		{"invalid UTF-8", "abc\xff", InvalidCharacter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Validate(tc.id); got != tc.want {
				t.Errorf("Validate(%q) = %q, want %q", tc.id, got, tc.want)
			}
		})
	}
}
