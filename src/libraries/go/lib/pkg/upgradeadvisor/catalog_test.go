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

package upgradeadvisor

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"testing/fstest"
)

func TestLegacyEdition(t *testing.T) {
	const snapshot = `{"schema_version":1,"docs_edition":{"version":"0.9.0","status":"qualified"},
		"stacks":{"control-plane":{"version":"0.9.1"},"compute-plane":{"version":"0.9.2"},"observability":{"version":"0.9.3"}}}`
	const version = "0.9.0"
	const commit = "0123456789abcdef0123456789abcdef01234567"
	hash := func(data string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(data))) }
	makeFiles := func(pin legacyEdition, data string) fstest.MapFS {
		s := fixture()
		s.LegacyEditions = []legacyEdition{pin}
		files := filesFor(t, s)
		files["docs/upgrade-paths/editions/"+pin.Version+".json"] = &fstest.MapFile{Data: []byte(data)}
		return files
	}
	pin := legacyEdition{version, commit, hash(snapshot)}
	files := makeFiles(pin, snapshot)
	cat, err := Load(files)
	if err != nil {
		t.Fatal(err)
	}
	if got := cat.Releases[version]; got != (Release{Version: version, Stacks: Matrix{"0.9.1", "0.9.2", "0.9.3"}}) {
		t.Fatalf("unexpected legacy release: %+v", got)
	}
	h := sha256.New()
	h.Write(files[CatalogPath].Data)
	for _, p := range append(fixture().Manifests, "docs/upgrade-paths/editions/0.9.0.json") {
		fmt.Fprintf(h, "%s\x00%s", p, files[p].Data)
	}
	if cat.Digest != fmt.Sprintf("sha256:%x", h.Sum(nil)) {
		t.Fatal("digest must include the edition path and bytes after the release manifests")
	}
	for name, change := range map[string]func(*legacyEdition, *string){
		"version mismatch": func(p *legacyEdition, _ *string) { p.Version = "0.8.0" },
		"invalid commit":   func(p *legacyEdition, _ *string) { p.Commit = "main" },
		"unsafe version":   func(p *legacyEdition, _ *string) { p.Version = "../0.9.0" },
		"duplicate release": func(p *legacyEdition, data *string) {
			p.Version = a
			*data = strings.Replace(snapshot, version, a, 1)
		},
		"wrong schema": func(_ *legacyEdition, data *string) {
			*data = strings.Replace(snapshot, `"schema_version":1`, `"schema_version":2`, 1)
		},
		"draft":         func(_ *legacyEdition, data *string) { *data = strings.Replace(snapshot, "qualified", "draft", 1) },
		"missing stack": func(_ *legacyEdition, data *string) { *data = strings.Replace(snapshot, "observability", "unknown", 1) },
		"invalid stack": func(_ *legacyEdition, data *string) { *data = strings.Replace(snapshot, "0.9.2", "0.9.2-rc1", 1) },
	} {
		t.Run(name, func(t *testing.T) {
			p, data := pin, snapshot
			change(&p, &data)
			p.SHA256 = hash(data)
			if got, err := Load(makeFiles(p, data)); err == nil || got != nil {
				t.Fatal("expected rejection of whole catalog")
			}
		})
	}
	if got, err := Load(makeFiles(pin, snapshot+"\n")); err == nil || got != nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
		t.Fatalf("expected a digest error for modified bytes, got %v", err)
	}
}

func TestRejectCatalog(t *testing.T) {
	for name, mutate := range map[string]func(*source){
		"schema":                func(s *source) { s.Schema = 2 },
		"empty label":           func(s *source) { s.Version = " " },
		"empty scope":           func(s *source) { s.Manifests = nil },
		"duplicate release":     func(s *source) { s.Manifests = append(s.Manifests, s.Manifests[0]) },
		"unlisted source":       func(s *source) { s.Transitions[0].From = "0.1.0" },
		"unlisted target":       func(s *source) { s.Transitions[0].To = "9.1.0" },
		"outside root":          func(s *source) { s.Manifests[0] = "../manifest.json" },
		"missing manifest":      func(s *source) { s.Manifests[1] = "deploy/releases/9.9.9/manifest.json" },
		"transition ID":         func(s *source) { s.Transitions[0].ID = " " },
		"duplicate transition":  func(s *source) { s.Transitions[0].ID = s.Transitions[1].ID },
		"equal endpoints":       func(s *source) { s.Transitions[0].To = a },
		"backward":              func(s *source) { s.Transitions[0].From = d },
		"priority":              func(s *source) { s.Transitions[0].Priority = 0 },
		"negative priority":     func(s *source) { s.Transitions[0].Priority = -1 },
		"shared priority":       func(s *source) { s.Transitions[0].Priority = s.Transitions[2].Priority },
		"missing support":       func(s *source) { s.Transitions[0].Support = "" },
		"unknown support":       func(s *source) { s.Transitions[0].Support = "illustrative-only" },
		"unknown qualification": func(s *source) { s.Transitions[0].Qualification = "typo" },
		"missing qualification": func(s *source) { s.Transitions[0].Qualification = "" },
		"missing reason":        func(s *source) { s.Transitions[0].Reason = " " },
		"missing evidence":      func(s *source) { s.Transitions[0].Evidence = "" },
		"pipe in evidence":      func(s *source) { s.Transitions[0].Evidence = "https://example.org/results?case=one|two" },
		"pipe in procedure":     func(s *source) { s.Transitions[0].Procedure = "https://example.org/guide/one|two" },
		"bad procedure":         func(s *source) { s.Transitions[0].Procedure = "javascript:alert(1)" },
		"missing checks":        func(s *source) { s.Transitions[0].Checks = nil },
		"blank check":           func(s *source) { s.Transitions[0].Checks = []Check{{Text: " "}} },
		"missing prerequisites": func(s *source) { s.Transitions[0].Prerequisites = nil },
		"missing settings":      func(s *source) { s.Transitions[0].Configuration = nil },
		"missing steps":         func(s *source) { s.Transitions[0].Steps = nil },
		"unknown stack":         func(s *source) { s.Transitions[0].Steps[0].Stack = "control" },
		"missing step check":    func(s *source) { s.Transitions[0].Steps[0].Check = Check{} },
		"undeclared intermediate": func(s *source) {
			leg := &s.Transitions[0]
			leg.Steps = append([]Step{{Stack: "compute-plane", Check: Check{Text: "Check health."}}}, leg.Steps...)
		},
		"wrong final pins": func(s *source) {
			leg := &s.Transitions[0]
			leg.Steps[0].Stack = "compute-plane"
			leg.Allowed = []Matrix{{a, peer, peer}}
		},
		"empty stop ID":       func(s *source) { s.Stops[0].ID = "" },
		"duplicate stop":      func(s *source) { s.Stops = append(s.Stops, stop(b)) },
		"shared ID":           func(s *source) { s.Stops[0].ID = s.Transitions[0].ID },
		"unknown stop":        func(s *source) { s.Stops[0].Version = "3.0.0" },
		"bad from range":      func(s *source) { s.Stops[0].From = "!" },
		"bad to range":        func(s *source) { s.Stops[0].To = "not-a-version" },
		"empty range":         func(s *source) { s.Stops[0].From = " " },
		"missing stop reason": func(s *source) { s.Stops[0].Reason = " " },
		"missing stop checks": func(s *source) { s.Stops[0].Checks = nil },
		"empty stop check":    func(s *source) { s.Stops[0].Checks = []Check{{Text: " "}} },
	} {
		t.Run(name, func(t *testing.T) {
			s := fixture()
			s.Stops = []StopRule{stop(b)}
			mutate(&s)
			if got, err := Load(filesFor(t, s)); err == nil || got != nil {
				t.Fatal("expected rejection of whole catalog")
			}
		})
	}
}

func TestEncodedPipeInLinks(t *testing.T) {
	s := fixture()
	s.Transitions[0].Evidence = "https://example.org/results?case=one%7Ctwo"
	s.Transitions[0].Procedure = "https://example.org/guide/one%7Ctwo"
	loadFixture(t, s)
}

func TestRejectMalformedInputs(t *testing.T) {
	s := fixture()
	first := s.Manifests[0]
	for _, test := range []struct{ file, old, new string }{
		{CatalogPath, "schema_version:", "typo:"},
		{CatalogPath, "priority:", "typo:"},
		{CatalogPath, "stack:", "version:"},
		{CatalogPath, "schema_version: 1", "schema_version: 1\nschema_version: 1"},
		{CatalogPath, "", "---\nschema_version: 1\n"},
		{first, `"schema_version":2`, `"schema_version":1`},
		{first, `"version":"1.0.0"`, `"version":"1.0.0-rc1"`},
		{first, `"version":"1.0.0"`, `"version":"4.0.0"`},
		{first, `"version":"2.0.0"`, `"version":"2.0.0+local"`},
		{first, `"previous_version":""`, `"previous_version":"1.10.0"`},
		{first, `"compute-plane":"2.0.0"`, `"compute-plane":"1.0.0"`},
		{first, `"compute-plane":{"version"`, `"unknown":{"version"`},
		{first, `"observability":"2.0.0"`, `"typo":"2.0.0"`},
		{first, "", "{}"},
	} {
		files := filesFor(t, s)
		data := string(files[test.file].Data)
		updated := strings.Replace(data, test.old, test.new, 1)
		if test.old == "" {
			updated = data + test.new
		}
		if data == updated {
			t.Fatalf("missing fixture value %q", test.old)
		}
		files[test.file].Data = []byte(updated)
		if got, err := Load(files); err == nil || got != nil {
			t.Errorf("accepted replacement %q -> %q in %s", test.old, test.new, test.file)
		}
	}
}
