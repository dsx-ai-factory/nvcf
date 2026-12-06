// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"encoding/json"
	"errors"
	"strings"
)

// RecordSchemaMax is the newest record schema version this build reads:
// group records, restore records and capture records. A record that names
// no version is version 1. A record of any other version, or one whose
// version is not exactly 1, is a newer agent's: this build never restores
// from it, changes it or retires it.
const RecordSchemaMax = 1

// ErrForeignRecord is returned when a write would replace a record of a
// schema this build does not read (a newer agent's).
var ErrForeignRecord = errors.New("the record is of a schema this agent does not read")

// RecordSchemaKnown reports whether v, a group record's schema version as
// written, is one this build reads. present is false for a record that
// names none, which is version 1.
func RecordSchemaKnown(v string, present bool) bool {
	return !present || v == "1"
}

// SchemaVersion is a capture or restore record's schema version as
// written: the raw JSON of its value, "" when absent or null. It decodes
// whatever a newer writer put there, so an unreadable version marks the
// record foreign instead of failing its decode, and it is written back
// byte for byte.
type SchemaVersion string

// UnmarshalJSON keeps the value as written.
func (v *SchemaVersion) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "null" {
		s = ""
	}
	*v = SchemaVersion(s)
	return nil
}

// MarshalJSON writes the value as it was read. A value set in code that
// is not JSON is written as a string.
func (v SchemaVersion) MarshalJSON() ([]byte, error) {
	if json.Valid([]byte(v)) {
		return []byte(v), nil
	}
	return json.Marshal(string(v))
}

// Known reports whether this build reads a record of schema version v:
// none, 1 or "1".
func (v SchemaVersion) Known() bool {
	return v == "" || v == "1" || v == `"1"`
}

// Display is v for logs: "1" when the record names none, a string
// unquoted.
func (v SchemaVersion) Display() string {
	if v == "" {
		return "1"
	}
	var s string
	if json.Unmarshal([]byte(v), &s) == nil && s != "" {
		return s
	}
	return string(v)
}
