// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runner

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/request-trace-uploader/config"
)

// commandEnv is the environment of the uploader container that kubectl exec
// runs the command in.
func commandEnv(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		config.EnvSourceDir:   t.TempDir(),
		config.EnvBackend:     string(config.BackendDebug),
		config.EnvSecretsFile: filepath.Join(t.TempDir(), "secrets.json"),
	}
}

func written(t *testing.T, env map[string]string) []map[string]any {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(env[config.EnvSourceDir], "request-trace-uploader-state", "release-requests", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var req map[string]any
		if err := json.Unmarshal(data, &req); err != nil {
			t.Fatal(err)
		}
		out = append(out, req)
	}
	return out
}

// release-stranded writes a request into the state directory of the
// container's configuration, for the uploader running there to apply.
func TestReleaseStrandedWritesARequestForTheRunningUploader(t *testing.T) {
	for name, tt := range map[string]struct {
		args []string
		all  bool
		ids  []string
	}{
		"by id": {args: []string{"20261202T230056Z-dd37a8eca1cb50bc", "b2"}, ids: []string{"20261202T230056Z-dd37a8eca1cb50bc", "b2"}},
		"all":   {args: []string{"--all"}, all: true},
	} {
		t.Run(name, func(t *testing.T) {
			env := commandEnv(t)
			var stdout, stderr bytes.Buffer
			code, handled := command(append([]string{"release-stranded"}, tt.args...), lookupOf(env), environOf(env), options{}, &stdout, &stderr)
			if !handled || code != 0 {
				t.Fatalf("handled %v, code %d, want 0\n%s", handled, code, stderr.String())
			}
			reqs := written(t, env)
			if len(reqs) != 1 {
				t.Fatalf("requests = %d, want 1", len(reqs))
			}
			all, _ := reqs[0]["all"].(bool)
			var ids []string
			for _, id := range asSlice(reqs[0]["batches"]) {
				ids = append(ids, id.(string))
			}
			if all != tt.all || !slices.Equal(ids, tt.ids) {
				t.Fatalf("request all %v batches %v, want all %v batches %v", all, ids, tt.all, tt.ids)
			}
			if !strings.Contains(stdout.String(), "next poll") {
				t.Fatalf("stdout = %q, want it to say when the request is applied", stdout.String())
			}
		})
	}
}

func asSlice(v any) []any {
	s, _ := v.([]any)
	return s
}

// A command with no batch, with both --all and ids, or under a
// configuration that does not load writes nothing and exits 2.
func TestReleaseStrandedRefusesABadCall(t *testing.T) {
	for name, tt := range map[string]struct {
		args  []string
		unset string
	}{
		"no batch":     {args: nil},
		"all and ids":  {args: []string{"--all", "b1"}},
		"bad id":       {args: []string{"../b1"}},
		"unknown flag": {args: []string{"--force"}},
		"bad config":   {args: []string{"b1"}, unset: config.EnvSourceDir},
	} {
		t.Run(name, func(t *testing.T) {
			env := commandEnv(t)
			source := env[config.EnvSourceDir]
			if tt.unset != "" {
				delete(env, tt.unset)
			}
			var stdout, stderr bytes.Buffer
			code, handled := command(append([]string{"release-stranded"}, tt.args...), lookupOf(env), environOf(env), options{}, &stdout, &stderr)
			if !handled || code != 2 {
				t.Fatalf("handled %v, code %d, want 2", handled, code)
			}
			if stderr.Len() == 0 {
				t.Fatal("no error on stderr")
			}
			env[config.EnvSourceDir] = source
			if reqs := written(t, env); len(reqs) != 0 {
				t.Fatalf("requests written = %d, want none", len(reqs))
			}
		})
	}
}

// Without a command the process runs the uploader, as it always has.
func TestNoCommandRunsTheUploader(t *testing.T) {
	for _, args := range [][]string{nil, {"-test.run=x"}} {
		if _, handled := command(args, lookupOf(nil), nil, options{}, &bytes.Buffer{}, &bytes.Buffer{}); handled {
			t.Fatalf("args %q handled as a command, want the uploader to run", args)
		}
	}
}
