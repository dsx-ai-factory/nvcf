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

package report

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func sample() *Report {
	at := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	r := &Report{
		SchemaVersion: 1, RulesPath: "upgrade-preflight.yaml", RulesDigest: "sha256:sample", Tool: "nvcf-cli self-hosted upgrade preflight", RuleVersion: "2026-12-03.1", Target: "1.1.1",
		GuidePage: "docs/overview/release-notes/1.0.4-to-1.1.1-upgrade.md", Phase: "window",
		StartedAt: at, FinishedAt: at.Add(14 * time.Second),
		Installed: map[string]string{"control-plane": "Self-Managed 1.0.10", "umbrella": "NVCF 1.0.4"},
		Results: []Result{
			{ID: "tools", Group: "inputs", Status: Satisfied, Summary: "helm 3.21.4, helmfile 1.1.9, helm-diff plugin 3.11.0", Guide: "before-starting", Remedy: "Use helm 3.12 or later."},
			{ID: "images-match-release", Group: "configuration", Status: Failed, Summary: "1 image differs from the release",
				Observations: []string{"nvcf-service-oss: the render pulls 1.18.2, NVCF 1.1.1 ships 1.28.4"},
				Guide:        "carry-your-settings-into-the-new-packages", Remedy: "Remove the pin and run the preflight again."},
			{ID: "migration-ledger-clean", Group: "installation", Status: Unknown, Summary: "no Cassandra administrator password was entered; the ledger was not read",
				Guide: "back-up-persistent-state", Remedy: "Resolve a dirty ledger before you continue."},
			{ID: "compute-ready", Group: "compute clusters", Cluster: "gpu-1", Status: Satisfied, Summary: "2 nodes Ready, backend healthy", Guide: "set-the-variables", Remedy: "Check the backend and node readiness."},
		},
		Skipped: []Skipped{{ID: "ha-capacity", Reason: "highAvailability.mode is none"}},
		Applies: []Applies{
			{ID: "cassandra-expansion", Title: "Expand a single-member Cassandra first", Guide: "expand-a-single-member-cassandra-first", Answer: "no", Reason: "highAvailability.mode is none"},
			{ID: "openbao-member-replacement", Title: "Replace OpenBao members that are not updated", Guide: "check-the-openbao-pods", Answer: "later", Reason: "known only after the apply"},
		},
		Review: []ReviewItem{
			{Path: "nats.cluster.size", State: "not-carried", Old: "1", New: "3"},
			{Path: "gateway.replicas", State: "changed", Old: "1", New: "2"},
			{Path: "api.image.tag", State: "carried", Old: "1.0.7", New: "1.0.7", Pin: true},
			{Path: "global.domain", State: "carried", Old: "[hidden]", New: "[hidden]"},
		},
		NotChecked: []string{"Receipt image pull test on the nodes; it creates a Pod."},
	}
	for i := range r.Results {
		if len(r.Results[i].Observations) == 0 {
			r.Results[i].Observations = []string{r.Results[i].Summary}
		}
	}
	return r
}

func TestCountsAndExitCode(t *testing.T) {
	r := sample()
	if s, f, u := r.Counts(); s != 2 || f != 1 || u != 1 {
		t.Errorf("counts %d %d %d", s, f, u)
	}
	if r.ExitCode() != 2 {
		t.Errorf("a failed check: exit %d", r.ExitCode())
	}
	r.Results[1].Status = Satisfied
	if r.ExitCode() != 4 {
		t.Errorf("an unknown check and no failed one: exit %d", r.ExitCode())
	}
	r.Results[2].Status = Satisfied
	if r.ExitCode() != 0 {
		t.Errorf("every check satisfied: exit %d", r.ExitCode())
	}
	// A status the tool does not know is never counted as satisfied.
	r.Results[0].Status = "skipped"
	if r.ExitCode() != 4 {
		t.Errorf("an unrecognised status: exit %d", r.ExitCode())
	}
}

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test ./internal/selfhosted/upgradepreflight/report -update)", err)
	}
	if got != string(want) {
		t.Errorf("%s differs from the golden file; run go test ./internal/selfhosted/upgradepreflight/report -update and review the diff.\n%s", name, got)
	}
}

func TestExitStatusGolden(t *testing.T) {
	r := sample()
	fail := r.ExitCode()
	r.Results = append(r.Results[:1], r.Results[2:]...)
	unknown := r.ExitCode()
	r.Results = r.Results[:1]
	golden(t, "exit-codes.txt", fmt.Sprintf("satisfied %d\nunknown %d\nfailed and unknown %d\n", r.ExitCode(), unknown, fail))
}

func TestText(t *testing.T) {
	golden(t, "report.txt", Text(sample()))
	ok := sample()
	ok.Results = ok.Results[:1]
	ok.Skipped, ok.Applies, ok.Review, ok.NotChecked, ok.Installed = nil, nil, nil, nil, nil
	golden(t, "report-satisfied.txt", Text(ok))
}

func TestJSON(t *testing.T) {
	raw, err := JSON(sample())
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "report.json", string(raw))
	var back Report
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.RuleVersion != "2026-12-03.1" || len(back.Results) != 4 || back.Results[1].Guide == "" || len(back.Review) != 4 {
		t.Errorf("round trip: %+v", back)
	}
}
