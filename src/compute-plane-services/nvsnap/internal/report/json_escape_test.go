// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package report

import (
	"strings"
	"testing"
)

type textKind int

func (textKind) MarshalText() ([]byte, error) { return []byte("zqcanary7x"), nil }

type jsonKind int

func (jsonKind) MarshalJSON() ([]byte, error) { return []byte(`"zqcanary7x"`), nil }

type ptrJSON struct{ N int }

func (*ptrJSON) MarshalJSON() ([]byte, error) { return []byte(`"zqcanary7x"`), nil }

// JSON refuses what would carry bytes it cannot see: a byte slice or
// array (tool output, base64 or as numbers), and a type that marshals
// itself (MarshalJSON, MarshalText), at any depth.
func TestJSON_RefusesBytesAndSelfMarshalers(t *testing.T) {
	for name, v := range map[string]any{
		"byte slice":           struct{ Raw []byte }{[]byte("tool zqcanary7x")},
		"byte array":           struct{ Raw [16]byte }{},
		"nested byte slice":    struct{ In []struct{ Raw []uint8 } }{},
		"MarshalText":          struct{ K textKind }{1},
		"MarshalJSON":          struct{ K jsonKind }{1},
		"pointer MarshalJSON":  struct{ P *ptrJSON }{&ptrJSON{}},
		"value of pointer one": struct{ P ptrJSON }{},
	} {
		s, err := JSON(v)
		if err == nil || strings.Contains(s.String(), "zqcanary7x") {
			t.Errorf("%s: JSON = %q, %v; want refused", name, s.String(), err)
		}
	}
	// What evidence holds still encodes.
	if _, err := JSON(struct {
		C    Code
		N    []int64
		Refs []LogRef
		F    Failure
	}{}); err != nil {
		t.Errorf("report values refused: %v", err)
	}
}
