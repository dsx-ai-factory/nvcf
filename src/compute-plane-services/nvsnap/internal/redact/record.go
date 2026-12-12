// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
)

// Record is a JSON document every string of which is a Text: what a
// ConfigMap keeps of a failure's evidence. JSON is the only way to make
// one. Its JSON is not redacted again as text: that could cut a JSON
// escape (\") and leave the document invalid.
type Record struct{ s string }

// String is the document; "" for none.
func (r Record) String() string { return r.s }

// Empty is whether there is no document.
func (r Record) Empty() bool { return r.s == "" }

var (
	textType          = reflect.TypeOf(Text{})
	jsonMarshalerType = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	textMarshalerType = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
)

// JSON is v as a Record. It refuses a v whose type can hold a string that
// is not a Text (a string field, element or map value; an interface,
// whose dynamic type is not known; bytes, which encode as a string; a
// type with its own JSON or text encoding): every string a Record holds
// has been through String.
func JSON(v any) (Record, error) { return JSONOf(v) }

// JSONOf is JSON, allowing also the derived types: types whose values
// are never free or tenant text (constants, validated names, catalogue
// IDs, a time.Time), which their package's constructors alone make and
// its tests prove.
func JSONOf(v any, derived ...reflect.Type) (Record, error) {
	if err := onlyText(reflect.TypeOf(v), derived, nil); err != nil {
		return Record{}, err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return Record{}, err
	}
	return Record{string(b)}, nil
}

// onlyText fails when t can hold a string that is not a Text.
func onlyText(t reflect.Type, derived, seen []reflect.Type) error {
	if t == nil {
		return fmt.Errorf("redact: nil has no type")
	}
	if t == textType || slices.Contains(derived, t) {
		return nil
	}
	for _, s := range seen {
		if s == t {
			return nil
		}
	}
	seen = append(seen, t)
	if t.Kind() != reflect.Pointer && (t.Implements(jsonMarshalerType) || t.Implements(textMarshalerType) ||
		reflect.PointerTo(t).Implements(jsonMarshalerType) || reflect.PointerTo(t).Implements(textMarshalerType)) {
		return fmt.Errorf("redact: %s encodes itself, unredacted; use redact.Text", t)
	}
	switch t.Kind() {
	case reflect.String, reflect.Interface:
		return fmt.Errorf("redact: %s can hold unredacted text; use redact.Text", t)
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return fmt.Errorf("redact: %s encodes as an unredacted string; use redact.Text", t)
		}
		return onlyText(t.Elem(), derived, seen)
	case reflect.Pointer:
		return onlyText(t.Elem(), derived, seen)
	case reflect.Map:
		if t.Key().Kind() == reflect.String && t.Key() != textType {
			return fmt.Errorf("redact: map key %s can hold unredacted text", t.Key())
		}
		return onlyText(t.Elem(), derived, seen)
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() || f.Tag.Get("json") == "-" {
				continue // not encoded
			}
			if err := onlyText(f.Type, derived, seen); err != nil {
				return fmt.Errorf("field %s: %w", f.Name, err)
			}
		}
		return nil
	default:
		return nil
	}
}
