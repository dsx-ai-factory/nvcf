//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
)

// Run the compiled test binary with the Cassandra password on stdin after
// installing the source stack, preparing the target and taking backups.
func TestUpgradePreflight(t *testing.T) {
	requireE2E(t)
	release := os.Getenv("PREFLIGHT_RELEASE_DIR")
	if release == "" {
		t.Skip("set PREFLIGHT_RELEASE_DIR to the prepared target bundle")
	}
	password, err := io.ReadAll(io.LimitReader(os.Stdin, 4099))
	if err != nil || len(bytes.TrimSpace(password)) == 0 || len(password) > 4098 {
		t.Fatal("supply one Cassandra password on stdin")
	}
	defer clear(password)
	const marker = "pf-diagnostic-credential-fixture"
	for _, tc := range []struct {
		name, phase, id string
		code            int
		extra           []string
	}{
		{"prepare", "prepare", "installed-version", 0, nil},
		{"window", "window", "nats-drained", 0, nil},
		{"missing backup", "window", "backups-present", 2, []string{"--backup-dir", t.TempDir()}},
		{"missing registration", "prepare", "registration-file", 2, []string{"--registration-dir", t.TempDir()}},
		{"no password", "prepare", "migration-ledger-clean", 4, nil},
		{"invalid password", "prepare", "migration-ledger-clean", 4, []string{"--cassandra-password-stdin", "--debug"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			path := filepath.Join(t.TempDir(), "report.json")
			args := []string{"self-hosted", "upgrade", "preflight", "--release-dir", release, "--phase", tc.phase, "--non-interactive", "--report", path, "--json"}
			if rules := os.Getenv("PREFLIGHT_RULES"); rules != "" {
				args = append(args, "--rules", rules)
			}
			if tc.code != 4 {
				args = append(args, "--cassandra-password-stdin")
			}
			cmd := exec.CommandContext(ctx, requireNvcfBin(t), append(args, tc.extra...)...)
			if tc.name == "invalid password" {
				cmd.Stdin = bytes.NewBufferString(marker + "\n")
			} else if tc.code != 4 {
				cmd.Stdin = bytes.NewReader(password)
			}
			output, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(data, []byte(marker)) || bytes.Contains(output, []byte(marker)) {
				t.Fatal("administrator password in output")
			}
			var r report.Report
			if err = json.Unmarshal(data, &r); err != nil {
				t.Fatal(err)
			}
			if r.ExitCode() != tc.code || cmd.ProcessState.ExitCode() != tc.code || r.Phase != tc.phase || r.RulesDigest == "" {
				t.Fatalf("phase %s, exit %d, report %d, want %d", r.Phase, cmd.ProcessState.ExitCode(), r.ExitCode(), tc.code)
			}
			if src := os.Getenv("PREFLIGHT_EXPECTED_SOURCE"); src != "" {
				if r.RulesOverride || r.IndexDigest == "" || r.IndexPath != filepath.Join(release, "upgrade-preflight.yaml") ||
					r.RulesPath != filepath.Join(release, "upgrade-preflight", "from-"+src+".yaml") || r.Installed["umbrella"] != "NVCF "+src {
					t.Fatalf("unexpected rule selection for %s: index %q, rules %q", src, r.IndexPath, r.RulesPath)
				}
			}
			want := map[int]report.Status{0: report.Satisfied, 2: report.Failed, 4: report.Unknown}[tc.code]
			if tc.name == "no password" {
				_, _, unknown := r.Counts()
				if unknown != 1 {
					t.Fatalf("got %d unknown results, want only migration-ledger-clean", unknown)
				}
			}
			found := false
			for _, result := range r.Results {
				if result.Guide == "" || result.Remedy == "" || len(result.Observations) == 0 {
					t.Errorf("missing evidence or advice for %s", result.ID)
				}
				if result.ID == tc.id && result.Status == want {
					found = true
				}
			}
			if !found {
				t.Errorf("missing %s %s", tc.id, want)
			}
		})
	}
}
