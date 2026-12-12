// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"fmt"
	"reflect"
	"regexp"
	"time"

	"github.com/sirupsen/logrus"
)

// NewLogger is a logger whose every entry is redacted (Install) before
// any other hook or its formatter sees it.
func NewLogger() *logrus.Logger {
	l := logrus.New()
	Install(l)
	return l
}

// Install makes l redact every entry: its message and every field, errors
// included. Its hook runs first, before every other hook, which sees the
// entry redacted. Installed again, l still has the one hook.
func Install(l *logrus.Logger) {
	hooks := make(logrus.LevelHooks)
	hooks.Add(hook{})
	for lvl, hs := range l.ReplaceHooks(hooks) {
		for _, h := range hs {
			if _, ok := h.(hook); !ok {
				hooks[lvl] = append(hooks[lvl], h)
			}
		}
	}
}

// secretField is a field key that names a secret (password, hfToken,
// api_key): its value is replaced whatever it is. Not key, overlayKey or
// max_tokens, which name no secret.
var secretFieldRE = regexp.MustCompile(`(?i)(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|credentials?|auths?|authorization|cookies?|signature|api_?keys?|access_?keys?|private_?keys?|secret_?keys?)$`)

// SecretName is whether a field's or an attribute's name names a secret:
// its value is replaced whatever it is.
func SecretName(k string) bool { return secretFieldRE.MatchString(k) }

// hook redacts an entry in place. logrus hands hooks and the formatter a
// copy of the entry (Entry.Dup), with its own Data, so the caller's entry
// keeps its fields.
type hook struct{}

func (hook) Levels() []logrus.Level { return logrus.AllLevels }

func (hook) Fire(e *logrus.Entry) error {
	e.Message = String(e.Message)
	data := make(logrus.Fields, len(e.Data))
	for k, v := range e.Data {
		if v != nil && secretFieldRE.MatchString(k) {
			data[k] = Mark
			continue
		}
		data[k] = Value(v)
	}
	e.Data = data
	return nil
}

// Value is v, redacted: a string, text or []byte redacted (a []byte as
// its text); an error always its redacted text, since a formatter given
// the error would call Error on it (a typed-nil one panics); a Stringer or anything else replaced by its
// redacted text only when redaction changes it (so a field keeps its type
// unless it held a secret). Numbers and booleans are as they are. Its text
// is fmt.Sprint's, which recovers from a typed-nil receiver's panic in
// Error or String.
func Value(v any) any {
	switch x := v.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return v
	case Text:
		return x
	case string:
		return String(x)
	case []byte:
		return String(string(x))
	case error:
		return String(fmt.Sprint(x))
	case []string:
		out := make([]string, len(x))
		for i := range x {
			out[i] = String(x[i])
		}
		return out
	case time.Time, time.Duration:
		return v
	}
	// A struct, a map, a pointer or a slice of anything but scalars prints
	// as Go's %v, whose text has no key a pattern can find
	// ({admin s3cret}): it is replaced whole, by its type.
	switch k := reflect.TypeOf(v).Kind(); {
	case k == reflect.String:
		return String(fmt.Sprint(v))
	case k == reflect.Bool, k >= reflect.Int && k <= reflect.Complex128:
		return v
	case (k == reflect.Slice || k == reflect.Array) && scalarKind(reflect.TypeOf(v).Elem().Kind()):
		return changed(v, fmt.Sprint(v))
	case k == reflect.Map && scalarKind(reflect.TypeOf(v).Key().Kind()) && scalarKind(reflect.TypeOf(v).Elem().Kind()):
		if out, hit := scalarMapOut(reflect.ValueOf(v)); hit {
			return fmt.Sprint(out)
		}
		return v
	}
	if s, ok := v.(fmt.Stringer); ok && reflect.TypeOf(v).Kind() != reflect.Struct && reflect.TypeOf(v).Kind() != reflect.Pointer {
		return String(s.String())
	}
	return fmt.Sprintf("[REDACTED: %T]", v)
}

// secretKeyRE is a map key that names a secret: secretKeys at its end,
// or a secret word inside it, then more of the name (DB_PASSWORD_ENC,
// SECRET_KEY_BASE, db.password.file). As in secretKeys, "tokens" is not
// one: max_tokens_per_s stays.
var secretKeyRE = regexp.MustCompile(`(?i)^(?:[\w.-]*` + secretKeys + `|(?:[\w.-]*[_.-])?(?:secrets?|passwords?|passwd|token|api_?keys?|private_?keys?|credentials?)[_.-][\w.-]+)$`)

// scalarMapOut is scalar map m as a map of strings, each key and value
// redacted, and the value of each key that names a secret replaced whole:
// printed, a map's value has no quotes to end it, so a pattern would cut
// it at its first space. hit: something was replaced.
func scalarMapOut(m reflect.Value) (out map[string]string, hit bool) {
	out = make(map[string]string, m.Len())
	for it := m.MapRange(); it.Next(); {
		k, v := fmt.Sprint(it.Key().Interface()), fmt.Sprint(it.Value().Interface())
		rk, rv := String(k), String(v)
		if secretKeyRE.MatchString(k) {
			rv = Mark
		}
		hit = hit || rk != k || rv != v
		out[rk] = rv
	}
	return out, hit
}

// scalarKind is whether a value of kind k prints as itself: a number, a
// boolean or a string.
func scalarKind(k reflect.Kind) bool {
	return k == reflect.String || k == reflect.Bool || (k >= reflect.Int && k <= reflect.Complex128)
}

// changed is v, or text redacted when redaction changes it.
func changed(v any, text string) any {
	if r := String(text); r != text {
		return r
	}
	return v
}
