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

package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/secretinput"
)

func TestUpgradePreflightTargets(t *testing.T) {
	t.Setenv("CLUSTER_NAME", "gpu")
	t.Setenv("COMPUTE_KUBECONFIG", "compute.conf")
	a, err := computeTargets(nil, "cp", "")
	if err != nil || len(a) != 1 || a[0].file != "compute.conf" {
		t.Fatal(a, err)
	}
	a, err = computeTargets(nil, "cp", "remote")
	if err != nil || len(a) != 1 || a[0] != (computeTarget{"gpu", "cp", "remote"}) {
		t.Fatal(a, err)
	}
	a, err = computeTargets([]string{"one=file1", "two=file2:ctx"}, "cp", "remote")
	if err != nil || len(a) != 2 || a[1] != (computeTarget{"two", "file2", "ctx"}) {
		t.Fatal(a, err)
	}
	for _, path := range []string{"C:\\Users\\qa\\config", "D:/kube/config"} {
		for _, suffix := range []string{"", ":gpu"} {
			a, err = computeTargets([]string{"one=" + path + suffix}, "", "")
			if err != nil || len(a) != 1 || a[0].file != path || a[0].context != strings.TrimPrefix(suffix, ":") {
				t.Fatal(a, err)
			}
		}
	}
	for _, inputs := range [][]string{{"gpu"}, {"../a=file"}, {"a=f:"}, {"a=f", "a=g"}} {
		if _, err = computeTargets(inputs, "", ""); err == nil {
			t.Errorf("accepted %v", inputs)
		}
	}
}

func TestUpgradePreflightWithoutCluster(t *testing.T) {
	dir := t.TempDir()
	write := func(path, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.json", `{"version":"2.0.0","stacks":{"control-plane":{"version":"2"},"compute-plane":{"version":"2"},"observability":{"version":"1"}}}`)
	const rules = `schema_version: 1
rule_version: test
target: "2.0.0"
guide: guide.md
sources: [{umbrella: "1", control_plane: "1", nvca_operator_chart: "1"}]
default_advice: Check your version
checks:
  installed-version: {guide: receipt}
  migration-ledger-clean: {guide: ledger}
  future-check: {guide: future}
`
	write("upgrade-preflight.yaml", rules)
	t.Setenv("HELMFILE_ENV", "prod")
	t.Setenv("CONTROL_KUBECONFIG", filepath.Join(dir, "absent"))
	t.Setenv("OLD_CONTROL_STACK", "older")
	t.Setenv("CLUSTER_NAME", "")
	t.Setenv("COMPUTE_KUBECONFIG", "")
	t.Setenv("PATH", dir)
	envFlag := selfHostedCmd.PersistentFlags().Lookup("env")
	changed := envFlag.Changed
	envFlag.Changed = false
	defer func() { envFlag.Changed = changed }()
	saved := selfHostedNonInter
	selfHostedNonInter = true
	defer func() { selfHostedNonInter = saved }()
	opts := preflightOptions{dir: dir, phase: "prepare", reportPath: filepath.Join(dir, "report.json")}
	e, _, err := opts.inputs(nil)
	if err != nil {
		t.Fatal(err)
	}
	if e.EnvName != "prod" || e.OldControlStack != "older" {
		t.Fatal("missing environment defaults")
	}
	c := newUpgradePreflight()
	c.SetContext(context.Background())
	var output bytes.Buffer
	c.SetErr(&output)
	write("report.json", "old")
	if code := ExitCodeFromError(opts.run(c, nil)); code != 4 {
		t.Fatalf("exit %d: %s", code, output.String())
	}
	data, err := os.ReadFile(opts.reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var rep report.Report
	if err = json.Unmarshal(data, &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Results) != 3 || rep.RulesOverride || !strings.HasPrefix(rep.RulesDigest, "sha256:") || rep.ExitCode() != 4 {
		t.Fatalf("%s", data)
	}
	if info, err := os.Stat(opts.reportPath); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal(info, err)
	}
	output.Reset()
	if err = preflightEvents(context.Background(), &output, &rep, nil); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 5 || lines[0] != `{"event":"schemaVersion","version":1}` {
		t.Fatalf("%s", output.String())
	}
	for i, line := range lines[1:] {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil || event["status"] != "unknown" {
			t.Fatal(line)
		}
		if i < 3 && (event["passed"] != false || event["severity"] != "error") {
			t.Fatal(line)
		}
		if i == 3 && (event["success"] != false || event["verdict"] != "unknown" || event["unknownCount"] != float64(3)) {
			t.Fatal(line)
		}
	}
	t.Run("invalid report destination before prompt", func(t *testing.T) {
		prev := selfHostedJSON
		defer func() { selfHostedJSON = prev }()
		for _, useJSON := range []bool{false, true} {
			selfHostedJSON = useJSON
			o := opts
			o.passwordStdin = true
			o.reportPath = filepath.Join(dir, "absent-dir", "report.json")
			input := strings.NewReader("marker\n")
			cmd := newUpgradePreflight()
			cmd.SetContext(t.Context())
			cmd.SetIn(input)
			var b bytes.Buffer
			cmd.SetErr(&b)
			err := o.run(cmd, nil)
			if !os.IsNotExist(err) || input.Len() == 0 {
				t.Fatalf("got %v with %d unread bytes", err, input.Len())
			}
			if !strings.Contains(err.Error(), "--report "+o.reportPath) || strings.Contains(err.Error(), ".preflight-") {
				t.Fatal(err)
			}
			if useJSON && (!strings.Contains(b.String(), "\"success\":false") || strings.Contains(b.String(), "check_completed") ||
				!strings.Contains(b.String(), "report.json") || strings.Contains(b.String(), ".preflight-")) {
				t.Fatal(b.String())
			}
		}
		if _, err := reservePreflightReport(dir); err == nil {
			t.Error("directory accepted")
		}
	})
	t.Run("only suggest --rules when the default file is missing", func(t *testing.T) {
		o := opts
		if err := os.Remove(filepath.Join(dir, "upgrade-preflight.yaml")); err != nil {
			t.Fatal(err)
		}
		defer write("upgrade-preflight.yaml", rules)
		for _, missing := range []bool{true, false} {
			if !missing {
				write("upgrade-preflight.yaml", "schema_version: 2\n")
			}
			for _, override := range []string{"", filepath.Join(dir, "upgrade-preflight.yaml")} {
				o.rulesPath = override
				_, _, err := o.inputs(nil)
				if err == nil || strings.Contains(err.Error(), "use --rules") != (missing && override == "") {
					t.Errorf("missing=%t, override=%q: %v", missing, override, err)
				}
			}
		}
	})
	opts.rulesPath = filepath.Join(dir, "upgrade-preflight.yaml")
	_, repPtr, err := opts.inputs(nil)
	if err != nil || !repPtr.RulesOverride {
		t.Fatal("override", err)
	}
	for _, bad := range []string{rules + "typo: 1\n", strings.Replace(rules, "schema_version: 1", "schema_version: 2", 1), rules + "---\n{}\n", strings.Replace(rules, "2.0.0", "3.0.0", 1)} {
		write("upgrade-preflight.yaml", bad)
		if _, _, err := opts.inputs(nil); err == nil {
			t.Fatal("bad rules accepted")
		}
	}
}

func TestUpgradePreflightRuleSelection(t *testing.T) {
	dir := t.TempDir()
	write := func(name, contents string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write("manifest.json", `{"version":"3","stacks":{"control-plane":{"version":"3"},"compute-plane":{"version":"3"},"observability":{"version":"3"}}}`)
	index := write("upgrade-preflight.yaml", "schema_version: 2\ntarget: '3'\npaths: [upgrade-preflight/from-1.yaml, upgrade-preflight/from-2.yaml]\n")
	for _, src := range []string{"1", "2"} {
		write("upgrade-preflight/from-"+src+".yaml", fmt.Sprintf(`schema_version: 1
rule_version: rule-%[1]s
target: "3"
guide: guide-%[1]s.md
sources: [{umbrella: "%[1]s", control_plane: "stack-%[1]s", nvca_operator_chart: "1"}]
default_advice: Check your starting version.
checks:
  installed-version: {guide: receipt}
  migration-ledger-clean: {guide: ledger}
`, src))
	}
	t.Setenv("HELMFILE_ENV", "prod")
	t.Setenv("OLD_CONTROL_STACK", "")
	t.Setenv("CLUSTER_NAME", "")
	t.Setenv("COMPUTE_KUBECONFIG", "")
	prev := selfHostedJSON
	defer func() { selfHostedJSON = prev }()
	for _, tc := range []struct {
		name, receipt, selected string
		code                    int
	}{
		{"first", "stack-1", "1", 4},
		{"second", "stack-2", "2", 4},
		{"unknown source", "stack-9", "", 2},
		{"unreadable", "forbidden", "", 4},
		{"empty receipt", "", "", 4},
		{"missing receipt", "absent", "", 4},
		{"explicit file", "stack-1", "2", 2},
		{"explicit index", "stack-1", "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != "GET" || req.URL.Path != "/api/v1/namespaces/nvcf/configmaps/nvcf-upgrade-receipt" {
					t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
				}
				switch tc.receipt {
				case "forbidden":
					w.WriteHeader(http.StatusForbidden)
				case "absent":
					w.WriteHeader(http.StatusNotFound)
				default:
					_, _ = fmt.Fprintf(w, `{"data":{"installed_stack_version":%q}}`, tc.receipt)
				}
			}))
			defer srv.Close()
			t.Setenv("CONTROL_KUBECONFIG", write("test.conf", fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: fixture, cluster: {server: "%s"}}]
contexts: [{name: fixture, context: {cluster: fixture, user: fixture}}]
current-context: fixture
users: [{name: fixture, user: {}}]
`, srv.URL)))
			selfHostedJSON = tc.name != "empty receipt"
			o := preflightOptions{dir: dir, phase: "window", passwordStdin: true, reportPath: filepath.Join(t.TempDir(), "report.json")}
			wantIndex := index
			switch tc.name {
			case "explicit file":
				o.rulesPath = filepath.Join(dir, "upgrade-preflight", "from-2.yaml")
				wantIndex = ""
			case "explicit index":
				// The override omits stack-1, which the default index supports.
				o.rulesPath = write("other.yaml", "schema_version: 2\ntarget: '3'\npaths: [upgrade-preflight/from-2.yaml]\n")
				wantIndex = o.rulesPath
			}
			c := newUpgradePreflight()
			c.SetContext(t.Context())
			input := strings.NewReader("\n")
			c.SetIn(input)
			var b bytes.Buffer
			c.SetErr(&b)
			err := o.run(c, nil)
			if ExitCodeFromError(err) != tc.code {
				t.Fatalf("%v: %s", err, b.String())
			}
			raw, err := os.ReadFile(o.reportPath)
			if err != nil {
				t.Fatal(err)
			}
			var rep report.Report
			if err := json.Unmarshal(raw, &rep); err != nil || rep.ExitCode() != tc.code {
				t.Fatal(err, string(raw))
			}
			if rep.RulesOverride != (o.rulesPath != "") || rep.IndexPath != wantIndex ||
				strings.HasPrefix(rep.IndexDigest, "sha256:") != (wantIndex != "") {
				t.Fatal("incorrect rules provenance", rep)
			}
			if tc.selected != "" {
				if filepath.Base(rep.RulesPath) != "from-"+tc.selected+".yaml" || rep.RuleVersion != "rule-"+tc.selected ||
					rep.RulesDigest == "" || rep.RulesDigest == rep.IndexDigest || len(rep.Results) != 2 || input.Len() != 0 {
					t.Fatal("wrong file or skipped checks", rep)
				}
				return
			}
			if input.Len() == 0 || rep.RulesPath != "" || rep.RuleVersion != "" || rep.GuidePage != "" ||
				len(rep.Results) != 1 || rep.Results[0].ID != "installed-version" || len(rep.Skipped) != 18 {
				t.Fatal("unsafe fallback or missing report", rep)
			}
			if !strings.Contains(b.String(), "installed-version") || selfHostedJSON && !strings.Contains(b.String(), `"success":false`) {
				t.Fatal(b.String())
			}
		})
	}
}

func TestUpgradePreflightPassword(t *testing.T) {
	saved := selfHostedNonInter
	t.Cleanup(func() { selfHostedNonInter = saved })
	terminal, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = terminal.Close() }()
	const note = "no Cassandra password supplied; use --cassandra-password-stdin"
	for _, tc := range []struct {
		name           string
		in             io.Reader
		passwordStdin  bool
		nonInteractive bool
		wantPrompt     bool
		wantPassword   string
		wantNote       string
		wantError      string
	}{
		{name: "first stdin line", in: strings.NewReader("first line\nsecond\n"), passwordStdin: true, nonInteractive: true, wantPassword: "first line"},
		{name: "empty stdin", in: strings.NewReader("\n"), passwordStdin: true, wantNote: note},
		{name: "terminal stdin", in: terminal, passwordStdin: true, wantError: "--cassandra-password-stdin requires non-terminal input"},
		{name: "non-interactive", in: terminal, nonInteractive: true, wantNote: note},
		{name: "no controlling terminal", in: strings.NewReader("ignored\n"), wantPrompt: true, wantNote: note},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selfHostedNonInter = tc.nonInteractive
			o := preflightOptions{passwordStdin: tc.passwordStdin}
			prompted := false
			p, gotNote, err := o.password(tc.in, func(f *os.File) bool { return f == terminal }, func(string) ([]byte, error) {
				prompted = true
				return nil, secretinput.ErrNoTerminal
			})
			if (err != nil) != (tc.wantError != "") || (err != nil && err.Error() != tc.wantError) {
				t.Fatalf("password error = %v, want %q", err, tc.wantError)
			}
			if prompted != tc.wantPrompt || string(p) != tc.wantPassword || gotNote != tc.wantNote {
				t.Errorf("unexpected password result: prompted=%t, note=%q", prompted, gotNote)
			}
		})
	}
}

func TestPreflightRenderDiagnosticsAndLateReportError(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.json", "{\"version\":\"2\",\"stacks\":{\"control-plane\":{\"version\":\"2\"},\"compute-plane\":{\"version\":\"2\"},\"observability\":{\"version\":\"1\"}}}")
	write("upgrade-preflight.yaml", "schema_version: 1\nrule_version: test\ntarget: '2'\nguide: docs/overview/release-notes/1.0.4-to-1.1.1-upgrade.md\nsources: [{umbrella: '1', control_plane: '1', nvca_operator_chart: '1'}]\ndefault_advice: check\nchecks: {render: {guide: render-and-review-the-changes}}\n")
	write("deploy/stacks/self-managed/environments/base.yaml", "{}\n")
	write("deploy/stacks/self-managed/environments/prod.yaml", "{}\n")
	write("helm", "#!/bin/sh\nexit 0\n")
	write("helmfile", `#!/bin/sh
if [ -n "$LATE" ]; then /bin/mkdir "$LATE"; fi
echo "execution error at (autoscaler/templates/sizing.yaml:17:6): marker-427 $VALIDATION password=marker-427" >&2
exit 1
`)
	t.Setenv("HELMFILE_ENV", "prod")
	t.Setenv("TMPDIR", dir)
	t.Setenv("PATH", dir)
	t.Setenv("CLUSTER_NAME", "")
	t.Setenv("COMPUTE_KUBECONFIG", "")
	t.Setenv("CONTROL_KUBECONFIG", filepath.Join(dir, "absent"))
	old, stack, env := selfHostedJSON, selfHostedControlPlaneStack, selfHostedEnv
	selfHostedControlPlaneStack, selfHostedEnv = filepath.Join(dir, "deploy/stacks/self-managed"), "prod"
	defer func() { selfHostedJSON, selfHostedControlPlaneStack, selfHostedEnv = old, stack, env }()
	for _, tc := range []struct {
		name             string
		late, keep, json bool
		code             int
	}{
		{"private", false, true, false, 2}, {"cleanup", false, false, false, 2}, {"late text", true, false, false, 1}, {"late JSON", true, false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selfHostedJSON = tc.json
			want := "overrides the highAvailability sizing"
			if tc.keep || tc.json {
				want = ".Values.timeout is required"
			}
			t.Setenv("VALIDATION", want)
			path := filepath.Join(dir, tc.name+".json")
			t.Setenv("LATE", "")
			if tc.late {
				t.Setenv("LATE", path)
			}
			o := preflightOptions{dir: dir, phase: "prepare", reportPath: path, keep: tc.keep}
			c := newUpgradePreflight()
			c.SetContext(t.Context())
			var terminal, files bytes.Buffer
			c.SetErr(&terminal)
			c.SetOut(&files)
			code := ExitCodeFromError(o.run(c, nil))
			text := terminal.String()
			if code != tc.code || strings.Contains(text, "sizing.yaml") || strings.Contains(text, "marker-427") || !strings.Contains(text, want) {
				t.Fatalf("exit %d: %s", code, text)
			}
			if tc.json {
				if !strings.Contains(text, "\"severity\":\"error\"") || strings.Count(text, "\"event\":\"final\"") != 1 || !strings.Contains(text, "\"success\":false") || !strings.Contains(text, "https://docs.nvidia.com/nvcf/dev/release-notes/1-0-4-to-1-1-1-upgrade#render-and-review-the-changes") {
					t.Fatal(text)
				}
				for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
					if !json.Valid([]byte(line)) {
						t.Errorf("bad JSONL %s", line)
					}
				}
			}
			if tc.keep {
				private := strings.TrimSpace(strings.TrimPrefix(files.String(), "Private render files:"))
				if filepath.Dir(private) != dir || !strings.HasPrefix(filepath.Base(private), "nvcf-upgrade-preflight-") {
					t.Fatal("unexpected work directory")
				}
				diag := filepath.Join(private, "render-diagnostics.txt")
				for file, mode := range map[string]os.FileMode{private: 0700, diag: 0600, path: 0600} {
					info, err := os.Stat(file)
					if err != nil || info.Mode().Perm() != mode {
						t.Fatal(file, err)
					}
					if !info.IsDir() {
						raw, err := os.ReadFile(file)
						if bytes.Contains(raw, []byte("autoscaler/templates/sizing.yaml:17:6")) != (file == diag) {
							t.Fatal("expected template location only in the private diagnostic file", file)
						}
						if err != nil || bytes.Contains(raw, []byte("marker-427")) || !bytes.Contains(raw, []byte(want)) {
							t.Fatal(file, err)
						}
					}
				}
				if _, err := os.Stat(filepath.Join(private, "helm")); !os.IsNotExist(err) {
					t.Fatal("Helm credentials retained")
				}
				if err := os.RemoveAll(private); err != nil {
					t.Fatal(err)
				}
			}
			for _, glob := range []string{"nvcf-upgrade-preflight-*", ".preflight-*"} {
				left, _ := filepath.Glob(filepath.Join(dir, glob))
				if len(left) > 0 {
					t.Fatal("private files left behind", left)
				}
			}
		})
	}
}

func TestPreflightReportFailureOverridesSuccess(t *testing.T) {
	rep := &report.Report{Results: []report.Result{{ID: "tools", Status: report.Satisfied}}}
	var b bytes.Buffer
	if err := preflightEvents(t.Context(), &b, rep, os.ErrPermission); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "\"success\":false") || !strings.Contains(b.String(), "\"passed\":true") || !strings.Contains(b.String(), "\"severity\":\"info\"") {
		t.Fatal(b.String())
	}
}
