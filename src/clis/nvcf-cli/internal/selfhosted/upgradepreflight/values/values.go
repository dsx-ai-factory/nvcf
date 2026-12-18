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

// Package values loads Helmfile environment values, merges them the way
// the stack does (base.yaml, then the environment file), and compares the
// operator's overrides between the old and the new package.
package values

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// Keep decoder details available through errors.Unwrap, never in reports.
type decodeError struct {
	path  string
	cause error
}

var yamlLine = regexp.MustCompile("(?m)^(?:yaml: |  )(line [0-9]+):")

func (e *decodeError) Error() string {
	msg := e.path + ": invalid YAML mapping"
	if location := yamlLine.FindStringSubmatch(e.cause.Error()); location != nil {
		msg += " at " + location[1]
	}
	return msg
}

func (e *decodeError) Unwrap() error { return e.cause }

// Load reads a YAML or JSON values file.
func Load(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	if err := yaml.Unmarshal(raw, &out); err != nil {
		return nil, &decodeError{path: path, cause: err}
	}
	return out, nil
}

// Merge returns base with over applied on top. Maps merge key by key; any
// other value, including a list, is replaced.
func Merge(base, over map[string]any) map[string]any {
	out := make(map[string]any, len(base))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		bm, bok := out[k].(map[string]any)
		om, ook := v.(map[string]any)
		if bok && ook {
			out[k] = Merge(bm, om)
		} else {
			out[k] = v
		}
	}
	return out
}

// Lookup returns the value at a dotted path.
func Lookup(m map[string]any, path string) (any, bool) {
	var cur any = m
	for _, key := range strings.Split(path, ".") {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = mm[key]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// String returns the string at a dotted path, or "" when it is missing or
// not a string.
func String(m map[string]any, path string) string {
	v, _ := Lookup(m, path)
	s, _ := v.(string)
	return s
}

// Flatten returns every leaf by dotted path. A list is one leaf.
func Flatten(m map[string]any) map[string]any {
	out := map[string]any{}
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		mm, ok := v.(map[string]any)
		if !ok || len(mm) == 0 {
			out[prefix] = v
			return
		}
		for k, child := range mm {
			p := k
			if prefix != "" {
				p = prefix + "." + k
			}
			walk(p, child)
		}
	}
	for k, v := range m {
		walk(k, v)
	}
	return out
}

func same(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

var (
	pin         = regexp.MustCompile(`(?i)(^|\.)(tag|imageTag|version|chartVersion|nvcaVersion)$`)
	version     = regexp.MustCompile(`^v?[0-9]{1,6}(\.[0-9]{1,6}){1,3}$`)
	sizing      = regexp.MustCompile(`(^|\.)(replicas|replicaCount|size)$`)
	privatePath = regexp.MustCompile(`(?i)password|credential|token|key|secret|auth|passwd|bearer|header|env|annotation|label`)
)

// Show discloses only constrained, non-secret settings. Free-form strings,
// lists and custom environment variables can contain credentials in any format.
func Show(path string, v any) string {
	if v == nil {
		return "(unset)"
	}
	if !privatePath.MatchString(path) {
		switch x := v.(type) {
		case int:
			if sizing.MatchString(path) {
				return fmt.Sprint(x)
			}
		case string:
			if pin.MatchString(path) && version.MatchString(x) {
				return x
			}
			if path == "observability.profile" && (x == "control" || x == "disabled" || x == "compute" || x == "all") {
				return x
			}
			if path == "highAvailability.mode" && (x == "none" || x == "preferred" || x == "enforced") {
				return x
			}
		}
	}
	return "[hidden]"
}

// Carried describes one override from the old environment file.
type Carried struct {
	Path  string
	State string // carried, not-carried or changed
	Old   string
	New   string
	Pin   bool
}

// CarryOver lists every setting the old environment file changed from the
// old base, and what the new configuration has at the same path:
//
//	carried      the new effective value equals the old override
//	not-carried  the new environment file does not set it, so the new default applies
//	changed      the new environment file sets a different value
func CarryOver(oldBase, oldEnv, newBase, newEnv map[string]any) []Carried {
	oldBaseFlat, oldEnvFlat := Flatten(oldBase), Flatten(oldEnv)
	newEnvFlat, newEffective := Flatten(newEnv), Flatten(Merge(newBase, newEnv))
	var out []Carried
	for path, old := range oldEnvFlat {
		if base, ok := oldBaseFlat[path]; ok && same(base, old) {
			continue // not an override
		}
		cur := newEffective[path]
		c := Carried{Path: path, Old: Show(path, old), New: Show(path, cur), Pin: pin.MatchString(path)}
		switch {
		case same(cur, old):
			c.State = "carried"
		case !explicitOverride(newEnvFlat, path):
			c.State = "not-carried"
		default:
			c.State = "changed"
		}
		out = append(out, c)
	}
	order := map[string]int{"not-carried": 0, "changed": 1, "carried": 2}
	sort.Slice(out, func(i, j int) bool {
		if order[out[i].State] != order[out[j].State] {
			return order[out[i].State] < order[out[j].State]
		}
		return out[i].Path < out[j].Path
	})
	return out
}

// A scalar, list or null at an ancestor replaces the entire old subtree.
// Empty maps merge with the base, so they do not replace child settings.
func explicitOverride(flat map[string]any, path string) bool {
	for p, value := range flat {
		_, mapping := value.(map[string]any)
		if p == path || strings.HasPrefix(p, path+".") || (!mapping && strings.HasPrefix(path, p+".")) {
			return true
		}
	}
	return false
}
