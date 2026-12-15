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

// Package requestid validates caller-supplied request IDs.
package requestid

// MaxLength is the maximum number of ASCII bytes in a caller request ID.
const MaxLength = 128

// Reason describes why a caller request ID cannot be retained.
type Reason string

const (
	Valid            Reason = ""
	Missing          Reason = "missing"
	TooLong          Reason = "too_long"
	InvalidCharacter Reason = "invalid_character"
)

// Validate returns Valid when id can be retained, or the reason to generate a UUID.
func Validate(id string) Reason {
	if len(id) == 0 {
		return Missing
	}
	if len(id) > MaxLength {
		return TooLong
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == ':' || c == '-' {
			continue
		}
		return InvalidCharacter
	}
	return Valid
}
