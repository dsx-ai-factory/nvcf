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

package upgradepreflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/release"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/rules"
)

const ruleFixture = "../../../../../../docs/overview/samples/scripts/upgrade-preflight-1.0.4-to-1.1.1.yaml"
const patchRuleFixture = "../../../../../../docs/overview/samples/scripts/upgrade-preflight-1.1.0-to-1.1.1.yaml"

// fake stands in for the Kubernetes reader, Helm and Helmfile. A command is answered by
// the longest key its command line contains.
type fake struct {
	mu         sync.Mutex
	answers    map[string]string
	errors     map[string]error
	render     string // manifest written by the control-plane render
	noHelmfile bool
	seen       []Command
	password   string
}

func (f *fake) run(_ context.Context, c Command) ([]byte, error) {
	f.mu.Lock()
	f.seen = append(f.seen, c)
	f.mu.Unlock()
	line := c.Name + " " + strings.Join(c.Args, " ")
	if c.Name == "helmfile" && c.OutputDir != "" {
		if f.noHelmfile {
			return nil, fmt.Errorf("helmfile: %w", exec.ErrNotFound)
		}
		out := c.OutputDir
		manifest := f.render
		if strings.Contains(out, "compute-") {
			manifest = computeManifest
		}
		if err := os.MkdirAll(out, 0o700); err != nil {
			return nil, err
		}
		return nil, os.WriteFile(filepath.Join(out, "rendered.yaml"), []byte(manifest), 0o600)
	}
	best := ""
	for k := range f.errors {
		if strings.Contains(line, k) && len(k) > len(best) {
			best = k
		}
	}
	if best != "" {
		return nil, f.errors[best]
	}
	for k := range f.answers {
		if strings.Contains(line, k) && len(k) > len(best) {
			best = k
		}
	}
	if best == "" {
		return nil, errors.New("unexpected command: " + line)
	}
	return []byte(f.answers[best]), nil
}

const controlManifest = `apiVersion: apps/v1
kind: Deployment
metadata: {name: nvcf-api, namespace: nvcf}
spec:
  template:
    spec:
      initContainers:
        - {name: init, image: "nvcr.io/nvidia/nvcf/nvcf-openbao:2.6.3-nv-1.3.9"}
      containers:
        - {name: api, image: "nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.4"}
---
apiVersion: v1
kind: ConfigMap
metadata: {name: remote-config}
data:
  config: |
    worker-init-image: nvcr.io/nvidia/nvcf/nvcf-worker-init-oss:1.3.2
    sidecar-image: ${nvcf.sidecars.hostname}/${nvcf.sidecars.repository}/pylon:0.15.1
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: cassandra, namespace: cassandra-system}
spec: {replicas: 1}
`

const computeManifest = `apiVersion: apps/v1
kind: Deployment
metadata: {name: nvca-operator}
spec:
  template:
    spec:
      containers:
        - {name: operator, image: "nvcr.io/nvidia/nvcf/nvca-operator:3.16.1"}
`

func pod(name, container string) string {
	return `{"metadata":{"name":"` + name + `"},"spec":{"containers":[{"name":"` + container + `"}]},` +
		`"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}`
}

func list(items ...string) string { return `{"items":[` + strings.Join(items, ",") + `]}` }

func nodeJSON(name, zone string) string {
	labels := "{}"
	if zone != "" {
		labels = `{"topology.kubernetes.io/zone":"` + zone + `"}`
	}
	return `{"metadata":{"name":"` + name + `","labels":` + labels + `},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}`
}

func bao(active bool) string {
	return fmt.Sprintf(`{"initialized":true,"sealed":false,"cluster_id":"c1","version":"2.6.3","is_self":%v}`, active)
}

// healthy answers every read as an umbrella 1.0.4 installation that is ready
// for the upgrade.
func healthy() *fake {
	return &fake{render: controlManifest, errors: map[string]error{}, answers: map[string]string{
		"helm version --short": "v3.21.4+g813176c",
		"helmfile --version":   "helmfile version 1.1.9",
		"helm plugin list":     "NAME\tVERSION\tDESCRIPTION\ndiff\t3.11.0\tPreview helm upgrade changes as a diff",

		"get configmap nvcf-upgrade-receipt": `{"data":{"installed_stack_version":"1.0.10"}}`,
		"get secrets -A -l owner=helm": list(
			`{"metadata":{"namespace":"nvcf","labels":{"name":"api","version":"1","status":"deployed"}}}`,
			`{"metadata":{"namespace":"sis","labels":{"name":"sis","version":"1","status":"deployed"}}}`),
		"get configmaps -A -l owner=helm": list(),

		"get pods -n":                  list(pod("app-1", "app")),
		"get pods -n cassandra-system": list(pod("cassandra-0", "cassandra")),
		"get pods -n vault-system":     list(pod("openbao-server-0", "openbao"), pod("openbao-server-1", "openbao"), pod("openbao-server-2", "openbao")),
		"get pods -n nats-system":      list(pod("nats-0", "nats")),
		"exec -n cassandra-system cassandra-0 -c cassandra -- nodetool status": "--  Address  Load  Tokens  Owns  Host ID  Rack\n" +
			"UN  10.42.5.16  339.91 KiB  8  100.0%  886bc9df-8178-4670-a3cf-0123456789ab  rack1\n",
		"SELECT table_name":           " table_name\n------------\n   nvcf_api\n    sis_api\n\n(2 rows)\n",
		"SELECT version, dirty":       " version | dirty\n---------+-------\n      10 | False\n\n(1 rows)\n",
		"openbao-server-0 -c openbao": bao(true),
		"openbao-server-1 -c openbao": bao(false),
		"openbao-server-2 -c openbao": bao(false),

		"get nodes":                              list(nodeJSON("n1", ""), nodeJSON("n2", ""), nodeJSON("n3", "")),
		"get nvcfbackends":                       list(`{"metadata":{"name":"poc-gpu"},"status":{"agentStatus":"healthy","version":"3.10.3"}}`),
		"get deployments -n nvca-operator":       list(`{"metadata":{"name":"nvca-operator","labels":{"helm.sh/chart":"helm-nvca-operator-1.28.0"}}}`),
		"get configmap nvcfbackend-self-managed": `{"data":{"cluster-dto.yaml":"clusterId: id-1\nclusterGroupId: group-1\nclusterName: poc-gpu\nncaID: nca-1\n"}}`,
		"get deployments,statefulsets,daemonsets -A": list(
			`{"metadata":{"name":"nvcf-api","namespace":"nvcf"},"spec":{"template":{"spec":{"containers":[{"name":"api","image":"nvcr.io/nvidia/nvcf/nvcf-service-oss:1.18.2"}],"initContainers":[{"name":"init","image":"nvcr.io/nvidia/nvcf/nvcf-openbao:2.6.3-nv-1.3.9"}]}}}}`),
		"get statefulset cassandra": `{"spec":{"replicas":1}}`,

		"nodetool listsnapshots": "Snapshot name  Keyspace name  Column family name\npre-1-1-9  nvcf_api  functions\npre-1-1-9  sis_api  requests\n",
		"get --raw":              `{"account_details":[{"name":"APP","stream_detail":[{"name":"rq","config":{"storage":"memory"},"state":{"messages":0}}]}]}`,
	}}
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// testPassword is the Cassandra administrator password of the tests. It
// occurs in no command, file name or fixture, so a test can search for it.
const testPassword = "s3cr3t-pw-91"

// newEnv builds a release package, an old stack and a work directory on
// disk, and an Env that reads them through the fake.
func newEnv(t *testing.T, f *fake) *Env {
	t.Helper()
	root := t.TempDir()
	rel := filepath.Join(root, "release")
	cp := filepath.Join(rel, "deploy/stacks/self-managed")
	compute := filepath.Join(rel, "deploy/stacks/nvcf-compute-plane")
	old := filepath.Join(root, "old/self-managed")
	write(t, filepath.Join(rel, "manifest.json"), `{"version":"1.1.1","stacks":{"control-plane":{"version":"1.1.9"},"compute-plane":{"version":"1.1.1"},"observability":{"version":"1.1.0"}}}`)
	write(t, filepath.Join(rel, "inventories/self-managed.json"), `{"artifacts":[
	  {"type":"container-image","repository":"nvcr.io/nvidia/nvcf/nvcf-service-oss","version":"1.28.4"},
	  {"type":"container-image","repository":"nvcr.io/nvidia/nvcf/nvcf-openbao","version":"2.6.3-nv-1.3.9"},
	  {"type":"container-image","repository":"nvcr.io/nvidia/nvcf/nvca-operator","version":"3.16.1"},
	  {"type":"helm-chart","repository":"https://helm.ngc.nvidia.com/nvidia/nvcf/helm-nvcf-api","version":"1.35.0"},
	  {"type":"helm-chart","name":"helm-nvca-operator","repository":"https://helm.ngc.nvidia.com/nvidia/nvcf","version":"1.37.1"}]}`)
	write(t, filepath.Join(cp, "VERSION"), "1.1.9\n")
	write(t, filepath.Join(compute, "VERSION"), "1.1.1\n")
	write(t, filepath.Join(cp, "environments/base.yaml"), "highAvailability: {mode: preferred}\nobservability: {profile: control}\nglobal: {storageSize: 10Gi}\n")
	write(t, filepath.Join(cp, "environments/poc.yaml"), "highAvailability: {mode: none}\nobservability: {profile: disabled}\nglobal: {storageSize: 4Gi}\n")
	write(t, filepath.Join(cp, "secrets/poc-secrets.yaml"), "cassandra:\n  serviceRolePassword: x\n")
	write(t, filepath.Join(compute, "environments/poc.yaml"), "observability: {profile: disabled}\n")
	write(t, filepath.Join(old, "VERSION"), "1.0.10\n")
	write(t, filepath.Join(old, "environments/base.yaml"), "global: {storageSize: 10Gi, domain: localhost}\nobservability: {profile: control}\n")
	write(t, filepath.Join(old, "environments/poc.yaml"), "global: {storageSize: 4Gi}\nobservability: {profile: disabled}\ncassandra: {migrations: {image: {tag: 0.17.8}}}\n")
	reg := filepath.Join(root, "registration")
	write(t, filepath.Join(reg, "poc-gpu-register-values.yaml"), "clusterName: poc-gpu\nclusterID: id-1\nclusterGroupID: group-1\nncaID: nca-1\n")
	backup := filepath.Join(root, "backup")

	r, err := rules.FromFile(ruleFixture)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range r.Backup.Files {
		write(t, filepath.Join(backup, name), "data")
	}
	pkg, err := release.Load(rel)
	if err != nil {
		t.Fatal(err)
	}
	client := f
	return &Env{
		Rules: r, Release: pkg, Run: f.run, Control: client, Loc: DefaultLocations(),
		Compute: []Compute{{Name: "poc-gpu", Kube: client}},
		Resolve: func(context.Context, string) (selfhosted.ManifestStatus, string) { return selfhosted.Present, "" },
		EnvName: "poc", OldControlStack: old, ControlStack: cp, ComputeStack: compute,
		RegistrationDir: reg, BackupDir: backup, CassandraPassword: []byte(testPassword),
		WorkDir: filepath.Join(root, "work"), Phase: "window",
	}
}

func runAll(t *testing.T, e *Env) *report.Report {
	t.Helper()
	rep := &report.Report{}
	RunAll(context.Background(), e, rep)
	return rep
}

func find(t *testing.T, rep *report.Report, id string) report.Result {
	t.Helper()
	for _, r := range rep.Results {
		if r.ID == id {
			return r
		}
	}
	for _, s := range rep.Skipped {
		if s.ID == id {
			t.Fatalf("%s did not run: %s", id, s.Reason)
		}
	}
	t.Fatalf("no result for %s", id)
	return report.Result{}
}

func expect(t *testing.T, rep *report.Report, id string, want report.Status, contains string) {
	t.Helper()
	r := find(t, rep, id)
	text := r.Summary + " " + strings.Join(r.Observations, " ")
	if r.Status != want || !strings.Contains(text, contains) {
		t.Errorf("%s: got %s %q, want %s containing %q", id, r.Status, text, want, contains)
	}
}

func TestHealthyInstallationIsSatisfiedAndOnlyReads(t *testing.T) {
	f := healthy()
	e := newEnv(t, f)
	setMode(t, e, "preferred")
	rep := runAll(t, e)
	if len(rep.Results) != len(All()) || len(rep.Skipped) != 0 {
		t.Fatalf("got %d results, skipped %v", len(rep.Results), rep.Skipped)
	}
	for _, r := range rep.Results {
		if len(r.Observations) == 0 || r.Guide == "" || r.Remedy == "" {
			t.Errorf("%s lacks evidence or advice", r.ID)
		}
		if r.Status != report.Satisfied {
			t.Errorf("%s: %s %s %v", r.ID, r.Status, r.Summary, r.Observations)
		}
	}
	if rep.ExitCode() != 0 {
		t.Errorf("exit code %d", rep.ExitCode())
	}
	if e.Installed["umbrella"] != "NVCF 1.0.4" {
		t.Errorf("installed: %v", e.Installed)
	}
	// The 1.0.4 guide saves this as the baseline for the post-expansion diff.
	if got := strings.Join(find(t, rep, "migration-ledger-clean").Observations, "\n"); got != "nvcf_api: 10|False\nsis_api: 10|False" {
		t.Errorf("unexpected ledger format: %q", got)
	}
}

func TestEveryCheckHasAGuideSection(t *testing.T) {
	for _, path := range []string{ruleFixture, patchRuleFixture} {
		t.Run(filepath.Base(path), func(t *testing.T) { checkGuide(t, path) })
	}
}

func checkGuide(t *testing.T, path string) {
	t.Helper()
	r, err := rules.FromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("../../../../../..", r.Guide))
	if err != nil {
		t.Fatal(err)
	}
	headings := map[string]bool{}
	if !strings.Contains(string(raw), `filename="`+filepath.Base(path)+`"`) {
		t.Errorf("%s has no download for %s", r.Guide, filepath.Base(path))
	}
	punctuation := regexp.MustCompile("[^a-z0-9 -]")
	for _, m := range regexp.MustCompile("(?m)^#+ +(.+)$").FindAllStringSubmatch(string(raw), -1) {
		slug := punctuation.ReplaceAllString(strings.ToLower(strings.TrimSpace(m[1])), "")
		headings[strings.ReplaceAll(slug, " ", "-")] = true
	}
	check := func(anchor string) {
		t.Helper()
		if !headings[anchor] {
			t.Errorf("missing heading %q in %s", anchor, r.Guide)
		}
	}
	for _, section := range r.ConditionalSections {
		check(section.Guide)
	}
	for _, doc := range r.Checks {
		check(doc.Guide)
	}
	for _, note := range r.NotChecked {
		for _, link := range regexp.MustCompile("#([a-z0-9-]+)").FindAllStringSubmatch(note, -1) {
			check(link[1])
		}
	}
	for _, c := range All() {
		if r.Doc(c.ID).Guide == "" || r.Doc(c.ID).Remedy == "" {
			t.Errorf("rules need a guide section and remedy for check %s", c.ID)
		}
	}
}

func TestPreflightRendersAsUpgradeOffline(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for name, script := range map[string]string{
		"helm":     "exit 1",
		"helmfile": `printf '%s\n' "$@" > "$CAPTURE"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	args := filepath.Join(bin, "args")
	t.Setenv("CAPTURE", args)
	stack, out := t.TempDir(), t.TempDir()
	if _, err := RunLocal(t.Context(), Command{Name: "helmfile", Dir: stack, EnvName: "local", OutputDir: out}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(args)
	want := "-f\n" + stack + "/helmfile.d/\ntemplate\n--args=--is-upgrade\n--output-dir\n" + out + "\n"
	if err != nil || string(got) != want {
		t.Fatalf("offline upgrade template args: %q, %v", got, err)
	}
}

func TestBundleIndexSelectsPublishedRules(t *testing.T) {
	dir := t.TempDir()
	index := filepath.Join(dir, "upgrade-preflight.yaml")
	copyFile := func(src, dest string) {
		t.Helper()
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		write(t, dest, string(data))
	}
	copyFile(filepath.Join(filepath.Dir(ruleFixture), "upgrade-preflight-index-1.1.1.yaml"), index)
	expected := map[string]*rules.File{}
	for _, src := range []string{ruleFixture, patchRuleFixture} {
		file, err := rules.FromFile(src)
		if err != nil {
			t.Fatal(err)
		}
		source := file.Sources[0]
		expected[source.ControlPlane] = file
		copyFile(src, filepath.Join(dir, "upgrade-preflight", "from-"+source.Umbrella+".yaml"))
	}
	set, err := rules.Load(index)
	if err != nil {
		t.Fatal(err)
	}
	for receipt, want := range expected {
		t.Run(receipt, func(t *testing.T) {
			f := healthy()
			f.answers["get configmap nvcf-upgrade-receipt"] = fmt.Sprintf(`{"data":{"installed_stack_version":%q}}`, receipt)
			e := &Env{Control: f, Installed: map[string]string{}}
			rep := &report.Report{}
			if err := e.ConfigureRules(set, rep); err != nil {
				t.Fatal(err)
			}
			if !e.SelectRules(t.Context(), rep) || rep.RulesDigest != want.Digest || rep.GuidePage != want.Guide {
				t.Fatal("wrong rules", rep)
			}
			f.errors["get configmap nvcf-upgrade-receipt"] = errors.New("receipt must be read once")
			if result := installedVersion(t.Context(), e); result.Status != report.Satisfied || len(f.seen) != 1 {
				t.Fatal(result, f.seen)
			}
		})
	}
	set.Files[1].Locations = map[string]any{"receipt": map[string]any{"namespace": "other"}}
	if err := (&Env{}).ConfigureRules(set, &report.Report{}); err == nil {
		t.Fatal("accepted conflicting receipt locations")
	}
}

func TestPatchUpgrade(t *testing.T) {
	patch, err := rules.FromFile(patchRuleFixture)
	if err != nil {
		t.Fatal(err)
	}
	setup := func(t *testing.T) (*Env, *fake) {
		t.Helper()
		f := healthy()
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		e.Rules = patch
		f.answers["get configmap nvcf-upgrade-receipt"] = `{"data":{"installed_stack_version":"1.1.5"}}`
		f.answers["get nvcfbackends"] = list(`{"metadata":{"name":"poc-gpu"},"status":{"agentStatus":"healthy","version":"3.18.6"}}`)
		f.answers["get deployments -n nvca-operator"] = list(`{"metadata":{"labels":{"helm.sh/chart":"helm-nvca-operator-1.37.1"}}}`)
		write(t, filepath.Join(e.OldControlStack, "VERSION"), "1.1.5\n")
		e.BackupDir = t.TempDir()
		write(t, filepath.Join(e.BackupDir, "openbao-pre-1-1-9.snap"), "snapshot")
		return e, f
	}
	for _, phase := range []string{"prepare", "window"} {
		t.Run(phase, func(t *testing.T) {
			e, _ := setup(t)
			e.Phase = phase
			rep := runAll(t, e)
			want := len(All())
			if phase == "prepare" {
				want -= 2
			}
			if rep.ExitCode() != 0 || len(rep.Results) != want || len(rep.Applies) != 0 || e.Installed["umbrella"] != "NVCF 1.1.0" {
				t.Fatal(report.Text(rep))
			}
		})
	}
	t.Run("shared chart does not identify agent", func(t *testing.T) {
		e, f := setup(t)
		f.answers["get nvcfbackends"] = list(`{"status":{"agentStatus":"healthy","version":"3.18.10"}}`)
		expect(t, runAll(t, e), "compute-ready", report.Failed, "expected 3.18.6")
	})
	t.Run("wrong agent with incomplete status and chart", func(t *testing.T) {
		e, f := setup(t)
		f.answers["get nvcfbackends"] = list(`{"status":{"version":"3.18.10"}}`)
		f.answers["get deployments -n nvca-operator"] = list()
		rep := runAll(t, e)
		for _, reason := range []string{"expected 3.18.6", "cannot read backend status", "no NVCA operator chart"} {
			expect(t, rep, "compute-ready", report.Failed, reason)
		}
	})
	t.Run("three OpenBao members required", func(t *testing.T) {
		e, f := setup(t)
		f.answers["get pods -n vault-system"] = list(pod("openbao-server-0", "openbao"), pod("openbao-server-1", "openbao"))
		expect(t, runAll(t, e), "openbao-healthy", report.Failed, "fewer than 3")
	})
	t.Run("other guide", func(t *testing.T) {
		e, _ := setup(t)
		original := newEnv(t, healthy())
		e.Rules, original.Rules = original.Rules, e.Rules
		for env, file := range map[*Env]string{e: patchRuleFixture, original: ruleFixture} {
			result := find(t, runAll(t, env), "installed-version")
			if result.Status != report.Failed || !strings.Contains(result.Remedy, filepath.Base(file)) {
				t.Errorf("wrong guidance for %s: %+v", file, result)
			}
		}
	})
}

func TestInputs(t *testing.T) {
	t.Run("permission errors do not prove a file is missing", func(t *testing.T) {
		if fileStatus(&os.PathError{Op: "open", Path: "settings", Err: os.ErrPermission}) != report.Unknown || fileStatus(&os.PathError{Op: "open", Path: "settings", Err: os.ErrNotExist}) != report.Failed {
			t.Fatal("incorrect evidence classification")
		}
	})
	t.Run("helmfile 1.8 and helm 4 are rejected", func(t *testing.T) {
		f := healthy()
		f.answers["helmfile --version"] = "helmfile version v1.8.1"
		f.answers["helm version --short"] = "v4.3.0"
		expect(t, runAll(t, newEnv(t, f)), "tools", report.Failed, "helmfile 1.8.1 is outside")
	})
	t.Run("a wrong package stamp fails", func(t *testing.T) {
		e := newEnv(t, healthy())
		write(t, filepath.Join(e.ControlStack, "VERSION"), "1.1.5\n")
		expect(t, runAll(t, e), "package-versions", report.Failed, "must report 1.1.9; found 1.1.5")
	})
	t.Run("an enabled observability profile needs its package", func(t *testing.T) {
		e := newEnv(t, healthy())
		write(t, filepath.Join(e.ControlStack, "environments/poc.yaml"), "highAvailability: {mode: none}\n")
		expect(t, runAll(t, e), "package-versions", report.Failed, "no package is next to the Self-Managed stack")
	})
	t.Run("a missing environment file fails and dependents are unknown", func(t *testing.T) {
		e := newEnv(t, healthy())
		if err := os.Remove(filepath.Join(e.ControlStack, "environments/poc.yaml")); err != nil {
			t.Fatal(err)
		}
		rep := runAll(t, e)
		expect(t, rep, "environment-files", report.Failed, "could not be read")
		expect(t, rep, "render", report.Unknown, "incomplete")
		expect(t, rep, "ha-capacity", report.Unknown, "could not be read")
	})
}

func TestRenderChecks(t *testing.T) {
	t.Run("without helmfile the render checks are unknown", func(t *testing.T) {
		f := healthy()
		f.noHelmfile = true
		rep := runAll(t, newEnv(t, f))
		for _, id := range []string{"render", "images-reachable", "images-match-release", "no-image-moves-back"} {
			expect(t, rep, id, report.Unknown, "helmfile is not installed")
		}
		if rep.ExitCode() != 4 {
			t.Errorf("exit code %d, want 4", rep.ExitCode())
		}
	})
	t.Run("pod images are separated from images handed to workloads", func(t *testing.T) {
		e := newEnv(t, healthy())
		var asked []string
		var mu sync.Mutex
		e.Resolve = func(_ context.Context, ref string) (selfhosted.ManifestStatus, string) {
			mu.Lock()
			asked = append(asked, ref)
			mu.Unlock()
			if strings.Contains(ref, "worker-init") {
				return selfhosted.Missing, "not in the registry"
			}
			return selfhosted.Present, ""
		}
		rep := runAll(t, e)
		// A missing worker image is reported but does not fail the check.
		expect(t, rep, "images-reachable", report.Satisfied, "handed to workloads but nvcr.io/nvidia/nvcf/nvcf-worker-init-oss:1.3.2")
		for _, ref := range asked {
			if strings.Contains(ref, "${") {
				t.Errorf("a template placeholder was sent to the registry: %s", ref)
			}
		}
	})
	t.Run("a missing pod image fails and an unreachable registry is unknown", func(t *testing.T) {
		e := newEnv(t, healthy())
		e.Resolve = func(_ context.Context, ref string) (selfhosted.ManifestStatus, string) {
			if strings.Contains(ref, "nvcf-service-oss") {
				return selfhosted.Missing, "not in the registry"
			}
			return selfhosted.Present, ""
		}
		expect(t, runAll(t, e), "images-reachable", report.Failed, "nvcf-service-oss:1.28.4: not in the registry")
		e = newEnv(t, healthy())
		e.Resolve = func(context.Context, string) (selfhosted.ManifestStatus, string) {
			return selfhosted.Unreachable, "the registry could not be reached"
		}
		expect(t, runAll(t, e), "images-reachable", report.Unknown, "could not be checked")
	})
	t.Run("a stale pin is reported with both versions", func(t *testing.T) {
		f := healthy()
		f.render = strings.Replace(controlManifest, "nvcf-service-oss:1.28.4", "nvcf-service-oss:1.18.2", 1)
		expect(t, runAll(t, newEnv(t, f)), "images-match-release", report.Failed, "the render pulls 1.18.2, NVCF 1.1.1 ships 1.28.4")
	})
	t.Run("an image that would move back fails", func(t *testing.T) {
		f := healthy()
		f.render = strings.Replace(controlManifest, "nvcf-service-oss:1.28.4", "nvcf-service-oss:1.9.0", 1)
		expect(t, runAll(t, newEnv(t, f)), "no-image-moves-back", report.Failed, "running 1.18.2, the render pulls 1.9.0")
	})
}

func TestRepositoryPairs(t *testing.T) {
	current := byRepository([]string{"busybox:1.1", "one.example/api:1", "two.example/api:1", "team/worker:2", "one.example/db:3", "two.example/db:4"})
	target := byRepository([]string{"docker.io/library/busybox:2", "mirror.example/api:2", "mirror.example/worker:3", "one.example/db:5", "mirror.example/db:6"})
	pairs, notes := pairRepositories(current, target)
	if len(notes) != 1 || !strings.Contains(notes[0], "api") || len(pairs) != 4 || pairs["two.example/db"] != "mirror.example/db" || pairs["one.example/db"] != "one.example/db" {
		t.Fatal(pairs, notes)
	}
	e := newEnv(t, healthy())
	e.renders = &renderResult{images: []string{"other.example/xyz:1"}}
	if imagesMatchRelease(context.Background(), e).Status != report.Unknown {
		t.Fatal("no comparable inventory")
	}
}

func TestVersionKeyMatchesTheGuideScript(t *testing.T) {
	if !lessKey(versionKey("2.6.3-nv-1.3.9"), versionKey("2.6.3-nv-1.3.10")) {
		t.Error("flavoured tags must compare numerically")
	}
	if !lessKey(versionKey("1.9.0"), versionKey("1.18.2")) || lessKey(versionKey("1.2.0"), versionKey("1.2")) {
		t.Error("numeric comparison")
	}
	if _, _, ok := release.SplitImage("nvcr.io/nvidia/nvcf/x@sha256:abc"); ok {
		t.Error("a digest-only reference has no comparable tag")
	}
}

func TestNumericImageTags(t *testing.T) {
	const key = "get deployments,statefulsets,daemonsets -A"
	for _, tc := range []struct {
		running, rendered string
		want              report.Status
	}{
		{"20261221000000000002", "20261221000000000001", report.Failed},
		{"20261221000000000001", "20261221000000000002", report.Satisfied},
		{"3", "2", report.Failed},
		{"v02.000", "v2.0", report.Satisfied},
		{"v2.0", "v2.00.1", report.Satisfied},
		{"v2.0", "v2", report.Failed},
	} {
		f := healthy()
		f.answers[key] = strings.Replace(f.answers[key], "1.18.2", tc.running, 1)
		f.render = strings.Replace(controlManifest, "1.28.4", tc.rendered, 1)
		e := newEnv(t, f)
		e.Compute = nil
		if r := noImageMovesBack(t.Context(), e); r.Status != tc.want {
			t.Errorf("%s -> %s: want %s, got %+v", tc.running, tc.rendered, tc.want, r)
		}
	}
}

func TestInstalledVersion(t *testing.T) {
	cases := map[string]struct {
		receipt string
		want    report.Status
		text    string
	}{
		"the supported start":   {`{"data":{"installed_stack_version":"1.0.10"}}`, report.Satisfied, "NVCF 1.0.4"},
		"already at the target": {`{"data":{"installed_stack_version":"1.1.9"}}`, report.Failed, "cannot start"},
		"an earlier release":    {`{"data":{"installed_stack_version":"1.0.8"}}`, report.Failed, "cannot start"},
		"no receipt":            {``, report.Unknown, "cannot be identified"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := healthy()
			f.answers["get configmap nvcf-upgrade-receipt"] = c.receipt
			rep := runAll(t, newEnv(t, f))
			expect(t, rep, "installed-version", c.want, c.text)
			if name == "no receipt" && !strings.Contains(find(t, rep, "installed-version").Remedy, "receipt") {
				t.Error("missing receipt advice")
			}
			if name == "already at the target" && !strings.Contains(find(t, rep, "installed-version").Remedy, "already records") {
				t.Errorf("remedy: %q", find(t, rep, "installed-version").Remedy)
			}
		})
	}
	t.Run("the wrong old stack directory is caught", func(t *testing.T) {
		e := newEnv(t, healthy())
		write(t, filepath.Join(e.OldControlStack, "VERSION"), "1.0.8\n")
		expect(t, runAll(t, e), "installed-version", report.Failed, "--old-control-plane-stack is the 1.0.8 package")
	})
}

func TestStateChecks(t *testing.T) {
	t.Run("a failed release", func(t *testing.T) {
		f := healthy()
		f.answers["get secrets -A -l owner=helm"] = list(`{"metadata":{"namespace":"nvcf","labels":{"name":"api","version":"2","status":"failed"}}}`)
		expect(t, runAll(t, newEnv(t, f)), "releases-deployed", report.Failed, "nvcf/api is failed")
	})
	t.Run("a Cassandra member down", func(t *testing.T) {
		f := healthy()
		f.answers["exec -n cassandra-system cassandra-0 -c cassandra -- nodetool status"] =
			"DN  10.42.5.16  1 KiB  8  100.0%  886bc9df-8178-4670-a3cf-0123456789ab  rack1\n"
		expect(t, runAll(t, newEnv(t, f)), "cassandra-members-up", report.Failed, "1 of 1 Cassandra members are not UN")
	})
	t.Run("a dirty ledger", func(t *testing.T) {
		f := healthy()
		f.answers["SELECT version, dirty"] = "      10 | True\n"
		expect(t, runAll(t, newEnv(t, f)), "migration-ledger-clean", report.Failed, "dirty")
	})
	t.Run("no password is unknown, not satisfied", func(t *testing.T) {
		e := newEnv(t, healthy())
		e.CassandraPassword, e.CassandraPasswordNote = nil, "no Cassandra administrator password was entered"
		rep := runAll(t, e)
		expect(t, rep, "migration-ledger-clean", report.Unknown, "no Cassandra administrator password was entered; the ledger was not read")
		if rep.ExitCode() != 4 {
			t.Errorf("exit code %d, want 4", rep.ExitCode())
		}
	})
	t.Run("a refused login is unknown and says so", func(t *testing.T) {
		f := healthy()
		f.errors["SELECT table_name"] = errors.New(`kubectl exec: exit status 1: Connection error: ('Unable to connect to any servers', ` +
			`{'127.0.0.1:9042': AuthenticationFailed('Failed to authenticate to 127.0.0.1:9042: Error from server: code=0100 ` +
			`[Bad credentials] message="Provided username cassandra and/or password are incorrect"')})`)
		rep := runAll(t, newEnv(t, f))
		expect(t, rep, "migration-ledger-clean", report.Unknown, "Cassandra refused the administrator login")
		if rep.ExitCode() != 4 {
			t.Errorf("exit code %d, want 4", rep.ExitCode())
		}
	})
	t.Run("the password reaches the cluster on standard input only", func(t *testing.T) {
		f := healthy()
		rep := runAll(t, newEnv(t, f))
		expect(t, rep, "migration-ledger-clean", report.Satisfied, "")
		if f.password != testPassword {
			t.Fatal("password not delivered to ledger reader")
		}
		js, err := report.JSON(rep)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(js), testPassword) || strings.Contains(report.Text(rep), testPassword) {
			t.Error("the report holds the password")
		}
	})
	t.Run("standby members omit is_self", func(t *testing.T) {
		f := healthy()
		f.answers["openbao-server-2 -c openbao"] = `{"initialized":true,"sealed":false,"cluster_id":"c1","leader_address":"https://leader.example"}`
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Satisfied, "one active")
		f.answers["openbao-server-2 -c openbao"] = `{"initialized":true,"sealed":false,"cluster_id":"c1"}`
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Unknown, "leadership")
	})
	t.Run("a sealed OpenBao member and a single member", func(t *testing.T) {
		f := healthy()
		f.answers["openbao-server-2 -c openbao"] = `{"initialized":true,"sealed":true,"cluster_id":"c1","is_self":false}`
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Failed, "openbao-server-2 is sealed")
		f = healthy()
		f.answers["get pods -n vault-system"] = list(pod("openbao-server-0", "openbao"))
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Failed, "does not cover fewer than 2")
	})
	t.Run("an API error is unknown", func(t *testing.T) {
		f := healthy()
		f.errors["get pods -n vault-system"] = errors.New("forbidden")
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Unknown, "could not be listed")
	})
}

func setMode(t *testing.T, e *Env, mode string) {
	t.Helper()
	write(t, filepath.Join(e.ControlStack, "environments/poc.yaml"), "highAvailability: {mode: "+mode+"}\nobservability: {profile: disabled}\n")
}

func TestHAChecks(t *testing.T) {
	t.Run("mode none skips the HA checks", func(t *testing.T) {
		rep := runAll(t, newEnv(t, healthy()))
		var skipped []string
		for _, s := range rep.Skipped {
			skipped = append(skipped, s.ID)
		}
		if got := strings.Join(skipped, ","); !strings.Contains(got, "ha-sizing-overrides") || !strings.Contains(got, "ha-capacity") {
			t.Errorf("skipped: %s", got)
		}
	})
	t.Run("preferred needs three nodes and no replica overrides", func(t *testing.T) {
		f := healthy()
		f.answers["get nodes"] = list(nodeJSON("n1", ""), nodeJSON("n2", ""))
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		write(t, e.secretsFile(), "cassandra:\n  replicaCount: 1\n")
		rep := runAll(t, e)
		expect(t, rep, "ha-capacity", report.Failed, "2 of 2 nodes are Ready and schedulable; preferred needs at least 3")
		expect(t, rep, "ha-sizing-overrides", report.Failed, "line 2: replicaCount")
	})
	t.Run("enforced needs zones and WaitForFirstConsumer", func(t *testing.T) {
		f := healthy()
		f.answers["get nodes"] = list(nodeJSON("n1", "a"), nodeJSON("n2", "b"), nodeJSON("n3", ""))
		f.answers["get persistentvolumeclaims -n"] = list(`{"spec":{"storageClassName":"fast"}}`)
		f.answers["get storageclasses"] = `{"items":[{"metadata":{"name":"fast"},"volumeBindingMode":"Immediate"}]}`
		e := newEnv(t, f)
		setMode(t, e, "enforced")
		rep := runAll(t, e)
		r := find(t, rep, "ha-capacity")
		text := strings.Join(r.Observations, " | ")
		for _, want := range []string{"cover 2 zones", "1 schedulable nodes have no", "StorageClass fast does not use WaitForFirstConsumer"} {
			if r.Status != report.Failed || !strings.Contains(text, want) {
				t.Errorf("ha-capacity: %s %q lacks %q", r.Status, text, want)
			}
		}
	})
}

func TestComputeChecks(t *testing.T) {
	t.Run("an agent hotfix requires an approved source even with the same chart", func(t *testing.T) {
		f := healthy()
		e := newEnv(t, f)
		source := e.Rules.Sources[0]
		hotfix := source.NVCAVersion + "-hotfix.1"
		f.answers["get nvcfbackends"] = list(`{"metadata":{"name":"poc-gpu"},"status":{"agentStatus":"healthy","version":"` + hotfix + `"}}`)
		rep := runAll(t, e)
		expect(t, rep, "compute-ready", report.Failed, "expected "+source.NVCAVersion)
		if rep.ExitCode() != 2 || !strings.Contains(find(t, rep, "compute-ready").Remedy, "hotfix") {
			t.Fatal("expected a blocking failure with hotfix guidance")
		}
		e = newEnv(t, f)
		source.NVCAVersion = hotfix
		e.Rules.Sources = append(e.Rules.Sources, source)
		expect(t, runAll(t, e), "compute-ready", report.Satisfied, hotfix)
	})
	t.Run("an upgraded compute plane is not a starting point", func(t *testing.T) {
		f := healthy()
		f.answers["get deployments -n nvca-operator"] = list(`{"metadata":{"name":"nvca-operator","labels":{"helm.sh/chart":"helm-nvca-operator-1.37.1"}}}`)
		rep := runAll(t, newEnv(t, f))
		expect(t, rep, "compute-ready", report.Failed, "chart 1.37.1 is not a starting point")
		// The test inventory ships chart 1.37.1, so the advice says the
		// cluster is already there instead of sending it to an older release.
		if r := find(t, rep, "compute-ready"); !strings.Contains(r.Remedy, "already runs the NVCA operator chart NVCF 1.1.1 ships") {
			t.Errorf("remedy: %q", r.Remedy)
		}
		f.answers["get deployments -n nvca-operator"] = list(`{"metadata":{"name":"nvca-operator","labels":{"helm.sh/chart":"helm-nvca-operator-1.20.0"}}}`)
		if r := find(t, runAll(t, newEnv(t, f)), "compute-ready"); !strings.Contains(r.Remedy, "Upgrade to NVCF 1.0.4 first") {
			t.Errorf("remedy for an older chart: %q", r.Remedy)
		}
	})
	t.Run("an unhealthy backend", func(t *testing.T) {
		f := healthy()
		f.answers["get nvcfbackends"] = list(`{"metadata":{"name":"poc-gpu"},"status":{"agentStatus":"unhealthy"}}`)
		expect(t, runAll(t, newEnv(t, f)), "compute-ready", report.Failed, "backend poc-gpu is not healthy")
	})
	t.Run("a missing or mismatched registration file", func(t *testing.T) {
		e := newEnv(t, healthy())
		e.RegistrationDir = t.TempDir()
		expect(t, runAll(t, e), "registration-file", report.Failed, "no registration file poc-gpu-register-values.yaml")
		e = newEnv(t, healthy())
		write(t, e.registrationPath("poc-gpu"), "clusterID: another\nclusterGroupID: group-1\n")
		expect(t, runAll(t, e), "registration-file", report.Failed, "clusterID differs")
	})
}

func TestIncompleteEvidence(t *testing.T) {
	for _, tc := range []struct{ check, key, data string }{
		{"tools", "helm plugin list", "diff unreadable"},
		{"openbao-healthy", "openbao-server-2 -c openbao", `{"initialized":true}`},
		{"pods-ready", "get pods -n vault-system", list()},
		{"compute-ready", "get nodes", list()},
		{"compute-ready", "get nvcfbackends", list(`{"status":{}}`)},
		{"registration-file", "get configmap nvcfbackend-self-managed", `{"data":{"cluster-dto.yaml":"clusterId: id-1"}}`},
		{"releases-deployed", "get secrets -A -l owner=helm", list(`{"metadata":{"labels":{}}}`)},
		{"cassandra-members-up", "exec -n cassandra-system cassandra-0 -c cassandra -- nodetool status", "unrecognized"},
		{"backups-present", "nodetool listsnapshots", "unrecognized"},
		{"migration-ledger-clean", "SELECT version, dirty", "no version"},
		{"nats-drained", "get --raw", `{"account_details":[{"stream_detail":[{}]}]}`},
	} {
		t.Run(tc.check, func(t *testing.T) {
			f := healthy()
			f.answers[tc.key] = tc.data
			expect(t, runAll(t, newEnv(t, f)), tc.check, report.Unknown, "")
		})
	}
}

func TestWindowChecks(t *testing.T) {
	t.Run("the window checks do not run in the prepare phase", func(t *testing.T) {
		e := newEnv(t, healthy())
		e.Phase = "prepare"
		rep := runAll(t, e)
		for _, r := range rep.Results {
			if r.Group == GroupWindow {
				t.Errorf("%s ran in the prepare phase", r.ID)
			}
		}
	})
	t.Run("no snapshot and a missing backup file fail", func(t *testing.T) {
		f := healthy()
		f.answers["nodetool listsnapshots"] = "Snapshot name  Keyspace name\nother-tag  nvcf_api\n"
		e := newEnv(t, f)
		if err := os.Remove(filepath.Join(e.BackupDir, "openbao-pre-1-1-9.snap")); err != nil {
			t.Fatal(err)
		}
		rep := runAll(t, e)
		expect(t, rep, "backups-present", report.Failed, "cassandra-0 has no Cassandra snapshot pre-1-1-9")
		expect(t, rep, "backups-present", report.Failed, "missing in the backup directory: openbao-pre-1-1-9.snap")
	})
	t.Run("pending messages fail and no memory stream is unknown", func(t *testing.T) {
		f := healthy()
		f.answers["get --raw"] = `{"account_details":[{"name":"APP","stream_detail":[{"name":"rq","config":{"storage":"memory"},"state":{"messages":3}}]}]}`
		expect(t, runAll(t, newEnv(t, f)), "nats-drained", report.Failed, "rq on nats-0: 3 messages")
		f = healthy()
		f.answers["get --raw"] = `{"account_details":[]}`
		expect(t, runAll(t, newEnv(t, f)), "nats-drained", report.Unknown, "no memory streams found")
	})
}

func TestApplicableSectionsAndSettingsReview(t *testing.T) {
	answers := func(rep *report.Report) map[string]string {
		out := map[string]string{}
		for _, a := range rep.Applies {
			out[a.ID] = a.Answer
		}
		return out
	}
	got := answers(runAll(t, newEnv(t, healthy())))
	if got["cassandra-expansion"] != "no" || got["ha-replication"] != "no" || got["openbao-member-replacement"] != "later" {
		t.Errorf("mode none: %v", got)
	}
	grows := healthy()
	grows.render = strings.Replace(controlManifest, "spec: {replicas: 1}", "spec: {replicas: 3}", 1)
	e := newEnv(t, grows)
	setMode(t, e, "preferred")
	rep := runAll(t, e)
	got = answers(rep)
	if got["cassandra-expansion"] != "yes" || got["ha-replication"] != "yes" || got["enforced-preparation"] != "no" {
		t.Errorf("mode preferred with one Cassandra member: %v", got)
	}

	// The old environment file overrode three settings; the new one carries
	// one, drops the migration image pin and changes nothing else.
	states := map[string]string{}
	for _, it := range runAll(t, newEnv(t, healthy())).Review {
		states[it.Path] = it.State
		if it.Path == "cassandra.migrations.image.tag" && !it.Pin {
			t.Error("the migrations image tag is a version pin")
		}
	}
	want := map[string]string{"global.storageSize": "carried", "observability.profile": "carried", "cassandra.migrations.image.tag": "not-carried"}
	for path, state := range want {
		if states[path] != state {
			t.Errorf("%s: %s, want %s (all: %v)", path, states[path], state, states)
		}
	}
}

func TestCassandraExpansionFollowsTheRender(t *testing.T) {
	answer := func(t *testing.T, e *Env) report.Applies {
		t.Helper()
		for _, a := range runAll(t, e).Applies {
			if a.ID == "cassandra-expansion" {
				return a
			}
		}
		t.Fatal("no answer for cassandra-expansion")
		return report.Applies{}
	}
	grown := strings.Replace(controlManifest, "spec: {replicas: 1}", "spec: {replicas: 3}", 1)

	t.Run("the render grows a single member", func(t *testing.T) {
		f := healthy()
		f.render = grown
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		if a := answer(t, e); a.Answer != "yes" || !strings.Contains(a.Reason, "the render sets 3") {
			t.Errorf("%+v", a)
		}
	})
	t.Run("the render keeps one member", func(t *testing.T) {
		e := newEnv(t, healthy())
		setMode(t, e, "preferred")
		if a := answer(t, e); a.Answer != "no" || !strings.Contains(a.Reason, "the render sets 1") {
			t.Errorf("%+v", a)
		}
	})
	t.Run("three members already", func(t *testing.T) {
		f := healthy()
		f.render = grown
		f.answers["get statefulset cassandra"] = `{"spec":{"replicas":3}}`
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		if a := answer(t, e); a.Answer != "no" {
			t.Errorf("%+v", a)
		}
	})
	t.Run("without a render target size is unknown", func(t *testing.T) {
		f := healthy()
		f.noHelmfile = true
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		if a := answer(t, e); a.Answer != "unknown" || !strings.Contains(a.Reason, "no render confirmed") {
			t.Errorf("%+v", a)
		}
	})
	t.Run("an unreadable member count is unknown", func(t *testing.T) {
		f := healthy()
		f.errors["get statefulset cassandra"] = errors.New("forbidden")
		if a := answer(t, newEnv(t, f)); a.Answer != "unknown" {
			t.Errorf("%+v", a)
		}
	})
}

func TestReplicaValuesInTheEnvironmentFileAreReported(t *testing.T) {
	e := newEnv(t, healthy())
	write(t, filepath.Join(e.ControlStack, "environments/poc.yaml"),
		"highAvailability: {mode: preferred}\nobservability: {profile: disabled}\ncassandra: {replicaCount: 1}\nopenbao: {injector: {replicas: 1}}\n")
	// They do not fail the check, but the operator is told.
	expect(t, runAll(t, e), "ha-sizing-overrides", report.Satisfied, "cassandra.replicaCount=1, openbao.injector.replicas=1")
}

func (f *fake) query(s string) ([]byte, error) { return f.run(context.Background(), Command{Name: s}) }
func (f *fake) Read(_ context.Context, dest any, kind, ns, name, selector string) error {
	key := "get " + kind
	if name != "" {
		key = strings.TrimSuffix(key, "s") + " " + name
	}
	if kind == "deployments" && ns == "" {
		key = "get deployments,statefulsets,daemonsets -A"
	} else if kind == "daemonsets" || kind == "statefulsets" && name == "" {
		return nil
	}
	if ns != "" {
		key += " -n " + ns
	}
	if selector != "" {
		key += " -A -l " + selector
	}
	data, err := f.query(key)
	if err != nil || len(data) == 0 {
		return err
	}
	return json.Unmarshal(data, dest)
}
func (f *fake) Members(p kube.Pod) ([]byte, error) {
	return f.query("exec -n " + p.Namespace + " " + p.Name + " -c " + p.Container + " -- nodetool status")
}
func (f *fake) Snapshots(p kube.Pod) ([]byte, error) { return f.query("nodetool listsnapshots") }
func (f *fake) Ledger(p kube.Pod, table, user string, password []byte) ([]byte, error) {
	f.password = string(password)
	if table == "" {
		return f.query("SELECT table_name")
	}
	return f.query("SELECT version, dirty FROM schema_migrations." + table)
}
func (f *fake) Bao(p kube.Pod, addr string) ([]byte, error) {
	return f.query(p.Name + " -c " + p.Container)
}
func (f *fake) Streams(p kube.Pod, port int) ([]byte, error) { return f.query("get --raw") }

func TestSelectionAndEvidence(t *testing.T) {
	e := newEnv(t, healthy())
	e.Compute = nil
	delete(e.Rules.Checks, "tools")
	e.Rules.Checks["future"] = rules.CheckDoc{Guide: "before-starting"}
	rep := runAll(t, e)
	for _, id := range []string{"compute-ready", "registration-file", "future"} {
		expect(t, rep, id, report.Unknown, "")
	}
	if rep.ExitCode() != 4 || len(rep.Skipped) == 0 || rep.Skipped[0].ID != "tools" {
		t.Fatalf("selection: %+v", rep)
	}
	e = newEnv(t, healthy())
	e.Compute = append(e.Compute, Compute{Name: "second", Kube: healthy()})
	rep = runAll(t, e)
	if rep.ExitCode() != 2 {
		t.Fatal("missing registration must fail")
	}
	expect(t, rep, "render", report.Unknown, "second")
	expect(t, rep, "images-match-release", report.Unknown, "")
}

func TestPartialEvidence(t *testing.T) {
	t.Run("cqlsh startup warning before both results", func(t *testing.T) {
		f := healthy()
		for _, query := range []string{"SELECT table_name", "SELECT version, dirty"} {
			f.answers[query] = "Warning: Cannot create directory for history\n" + f.answers[query]
		}
		r := runAll(t, newEnv(t, f))
		expect(t, r, "migration-ledger-clean", report.Satisfied, "2 migration ledgers")
	})
	const good = `{"name":"one","config":{"storage":"memory"},"state":{"messages":0}}`
	const pending = `{"name":"two","config":{"storage":"memory"},"state":{"messages":6}}`
	const stream = "get --raw"
	const ledger = "SELECT version, dirty FROM schema_migrations."
	cases := []struct {
		name, id, key, answer, evidence string
	}{
		{"truncated table list", "migration-ledger-clean", "SELECT table_name", "table_name\n---\nnvcf_api\n(2 rows)\n", "table list is incomplete"},
		{"malformed table row", "migration-ledger-clean", ledger + "sis_api", "1 | False\n2 | null\n(2 rows)\n", "sis_api"},
		{"missing row count", "migration-ledger-clean", ledger + "sis_api", "1 | False\n", "expected one complete row"},
		{"warning in rows", "migration-ledger-clean", ledger + "sis_api", "1 | False\nWarning: truncated\n(1 rows)\n", "expected one complete row"},
		{"duplicate table", "migration-ledger-clean", "SELECT table_name", "nvcf_api\nnvcf_api\n(2 rows)\n", "duplicate ledger"},
		{"server total", "nats-drained", stream, `{"streams":2,"account_details":[{"stream_detail":[` + good + `]}]}`, "1 of 2"},
		{"account total", "nats-drained", stream, `{"account_details":[{"streams":2,"stream_detail":[` + good + `]}]}`, "1 of 2"},
		{"missing account details", "nats-drained", stream, `{"account_details":[{},{"stream_detail":[` + good + `]}]}`, "missing stream details"},
		{"missing NVCA version", "compute-ready", "get nvcfbackends", list(`{"metadata":{"name":"gpu"},"status":{"agentStatus":"healthy"}}`), "no NVCA version"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := healthy()
			f.answers[tc.key] = tc.answer
			r := runAll(t, newEnv(t, f))
			expect(t, r, tc.id, report.Unknown, tc.evidence)
			if r.ExitCode() != 4 {
				t.Fatalf("exit %d, want 4", r.ExitCode())
			}
		})
	}
	for _, tc := range []struct {
		name, id, failure, missing string
		arrange                    func(*fake)
	}{
		{"dirty then unreadable", "migration-ledger-clean", "nvcf_api is dirty", "sis_api could not be read", func(f *fake) {
			f.answers[ledger+"nvcf_api"] = "1 | True\n(1 rows)"
			f.errors[ledger+"sis_api"] = errors.New("read error")
		}},
		{"unreadable then dirty", "migration-ledger-clean", "sis_api is dirty", "nvcf_api could not be read", func(f *fake) {
			f.answers[ledger+"sis_api"] = "1 | True\n(1 rows)"
			f.errors[ledger+"nvcf_api"] = errors.New("read error")
		}},
		{"unhealthy without label", "compute-ready", "not healthy", "no NVCA operator chart", func(f *fake) {
			f.answers["get nvcfbackends"] = list(`{"metadata":{"name":"gpu"},"status":{"agentStatus":"unhealthy","version":"1"}}`)
			f.answers["get deployments -n nvca-operator"] = list()
		}},
		{"pending then incomplete", "nats-drained", "6 messages", "message count", func(f *fake) {
			f.answers[stream] = `{"account_details":[{"stream_detail":[` + pending + `,{}]}]}`
		}},
		{"incomplete then pending", "nats-drained", "6 messages", "message count", func(f *fake) {
			f.answers[stream] = `{"account_details":[{"stream_detail":[{},` + pending + `]}]}`
		}},
		{"sealed and unreadable", "openbao-healthy", "sealed", "could not be read", func(f *fake) {
			f.answers["openbao-server-0 -c openbao"] = `{"initialized":true,"sealed":true}`
			f.errors["openbao-server-1 -c openbao"] = errors.New("read error")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := healthy()
			tc.arrange(f)
			r := runAll(t, newEnv(t, f))
			expect(t, r, tc.id, report.Failed, tc.failure)
			expect(t, r, tc.id, report.Failed, tc.missing)
			if r.ExitCode() != 2 {
				t.Fatalf("exit %d, want 2", r.ExitCode())
			}
		})
	}
}

func TestReleaseEvidence(t *testing.T) {
	t.Run("missing inventory entry", func(t *testing.T) {
		e := newEnv(t, healthy())
		var keep []release.Artifact
		for _, a := range e.Release.Artifacts {
			if a.Type != "container-image" || !strings.HasSuffix(a.Repository, "/nvca-operator") {
				keep = append(keep, a)
			}
		}
		e.Release.Artifacts = keep
		r := runAll(t, e)
		expect(t, r, "images-match-release", report.Unknown, "nvca-operator")
		if r.ExitCode() != 4 {
			t.Errorf("exit %d, want 4", r.ExitCode())
		}
	})
	for _, ref := range []string{"busybox", "other.example/busybox", "busybox:latest"} {
		t.Run(ref, func(t *testing.T) {
			f := healthy()
			f.render = strings.Replace(controlManifest, "      containers:", "      containers:\n        - {name: helper, image: "+ref+"}", 1)
			e := newEnv(t, f)
			e.Rules.ExternalImages = []string{"busybox"}
			want := report.Unknown
			if ref == "busybox" {
				want = report.Satisfied
			}
			expect(t, runAll(t, e), "images-match-release", want, ref)
		})
	}
}

func TestReportHidesFreeFormSettings(t *testing.T) {
	e := newEnv(t, healthy())
	const marker = "synthetic-review-value"
	for i, dir := range []string{e.OldControlStack, e.ControlStack} {
		file := filepath.Join(dir, "environments", "poc.yaml")
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		write(t, file, string(data)+"functionAutoscaler:\n  env:\n    OTEL_EXPORTER_OTLP_HEADERS: 'Authorization=Bearer "+marker+fmt.Sprint(i)+"'\ncustom: ["+marker+"]\n")
	}
	r := runAll(t, e)
	var changed, carried bool
	for _, item := range r.Review {
		switch item.Path {
		case "custom":
			carried = item.State == "carried" && item.Old == "[hidden]" && item.New == "[hidden]"
		case "functionAutoscaler.env.OTEL_EXPORTER_OTLP_HEADERS":
			changed = item.State == "changed" && item.Old == "[hidden]" && item.New == "[hidden]"
		}
	}
	if !changed || !carried {
		t.Fatal("compare before redaction, hide both old and new values")
	}
	raw, err := report.JSON(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, out := range []string{report.Text(r), string(raw)} {
		if strings.Contains(out, marker) || !strings.Contains(out, "OTEL_EXPORTER_OTLP_HEADERS") || !strings.Contains(out, "[hidden]") {
			t.Error("expected sanitized settings with the path preserved")
		}
	}
}

func TestRenderAndPodFailures(t *testing.T) {
	f := healthy()
	e := newEnv(t, f)
	e.Run = func(ctx context.Context, c Command) ([]byte, error) {
		if c.OutputDir != "" {
			return nil, errors.New("invalid chart values")
		}
		return f.run(ctx, c)
	}
	f.answers["get pods -n api-keys"] = list(`{"metadata":{"name":"bad-pod"},"status":{"phase":"Pending"}}`)
	r := runAll(t, e)
	expect(t, r, "pods-ready", report.Failed, "bad-pod")
	expect(t, r, "render", report.Failed, "invalid chart values")
	expect(t, r, "images-match-release", report.Unknown, "did not render")
	if r.ExitCode() != 2 {
		t.Fatal("expected failure")
	}
}

func TestIndependentChecksKeepBothFindings(t *testing.T) {
	t.Run("unreadable environment", func(t *testing.T) {
		e := newEnv(t, healthy())
		path := filepath.Join(e.ControlStack, "environments", "poc.yaml")
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		rep := runAll(t, e)
		expect(t, rep, "render", report.Unknown, "poc.yaml")
		for _, id := range []string{"package-versions", "environment-files", "ha-sizing-overrides", "ha-capacity"} {
			expect(t, rep, id, report.Unknown, "could not")
		}
		if rep.ExitCode() != 4 {
			t.Errorf("exit %d, want 4", rep.ExitCode())
		}
	})
	t.Run("missing file and unreadable snapshots", func(t *testing.T) {
		f := healthy()
		f.errors["nodetool listsnapshots"] = errors.New("forbidden")
		e := newEnv(t, f)
		e.BackupDir = t.TempDir()
		rep := runAll(t, e)
		expect(t, rep, "backups-present", report.Failed, "missing in the backup directory")
		expect(t, rep, "backups-present", report.Failed, "snapshots could not be listed")
	})
	t.Run("identity mismatch and missing cluster group", func(t *testing.T) {
		f := healthy()
		f.answers["get configmap nvcfbackend-self-managed"] = `{"data":{"cluster-dto.yaml":"clusterId: another"}}`
		rep := runAll(t, newEnv(t, f))
		expect(t, rep, "registration-file", report.Failed, "clusterID differs")
		expect(t, rep, "registration-file", report.Failed, "cannot compare clusterGroupID")
	})
	t.Run("image downgrade and inaccessible compute plane", func(t *testing.T) {
		f := healthy()
		f.render = strings.Replace(controlManifest, "nvcf-service-oss:1.28.4", "nvcf-service-oss:1.9.0", 1)
		e := newEnv(t, f)
		compute := healthy()
		compute.errors["get deployments,statefulsets,daemonsets -A"] = errors.New("forbidden")
		e.Compute[0].Kube = compute
		rep := runAll(t, e)
		expect(t, rep, "no-image-moves-back", report.Failed, "running 1.18.2")
		expect(t, rep, "no-image-moves-back", report.Failed, "poc-gpu could not be listed")
	})
}

func TestRepeatedManifestFields(t *testing.T) {
	f := healthy()
	f.render = strings.Replace(f.render, "name: api,", `name: dns-logger, name: "dns-logger",`, 1)
	f.render += `---
kind: Pod
metadata:
  annotations: {helm.sh/hook: test}
  annotations: {helm.sh/hook: test}
spec:
  containers: [{image: busybox}]
`
	e := newEnv(t, f)
	rep := runAll(t, e)
	for _, id := range []string{"render", "images-reachable", "images-match-release"} {
		expect(t, rep, id, report.Satisfied, "")
	}
	if !slices.Contains(e.renders.images, "nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.4") ||
		slices.Contains(e.renders.images, "busybox") || e.renders.statefulSets["cassandra"] != 1 {
		t.Fatal("unexpected render evidence", e.renders)
	}
}

func TestConflictingManifestFieldsPreserveIndependentEvidence(t *testing.T) {
	for _, bad := range []bool{false, true} {
		f := healthy()
		f.render = "kind: Pod\nspec: {containers: [{image: one, image: two}]}\n---\n" + f.render
		want, code := report.Unknown, 4
		if bad {
			f.render = strings.Replace(f.render, "1.28.4", "1.9.0", 1)
			want, code = report.Failed, 2
		}
		e := newEnv(t, f)
		rep := runAll(t, e)
		expect(t, rep, "render", report.Unknown, "conflicting duplicate keys")
		expect(t, rep, "images-match-release", want, "")
		expect(t, rep, "no-image-moves-back", want, "")
		if rep.ExitCode() != code || slices.Contains(e.renders.images, "one") || slices.Contains(e.renders.images, "two") {
			t.Fatalf("exit %d, images %v", rep.ExitCode(), e.renders.images)
		}
		if !strings.Contains(find(t, rep, "render").Remedy, "--keep-render") {
			t.Fatal("missing diagnostic instructions")
		}
	}
}

func TestTestHooksDoNotReachRegistry(t *testing.T) {
	for _, hooks := range []string{"test", "test-success, test-failure", "test, pre-upgrade"} {
		t.Run(hooks, func(t *testing.T) {
			f := healthy()
			f.render += fmt.Sprintf("---\nkind: Pod\nmetadata:\n  annotations: {helm.sh/hook: %q}\nspec:\n  containers: [{image: busybox}, {image: outside.example/test:42}]\n", hooks)
			e := newEnv(t, f)
			e.Resolve = func(_ context.Context, ref string) (selfhosted.ManifestStatus, string) {
				if ref == "busybox" || strings.Contains(ref, "outside.example") {
					if !strings.Contains(hooks, "pre-upgrade") {
						t.Errorf("probed test image %q", ref)
					}
					return selfhosted.Unreachable, "offline"
				}
				return selfhosted.Present, ""
			}
			rep := runAll(t, e)
			want := report.Satisfied
			if strings.Contains(hooks, "pre-upgrade") {
				want = report.Unknown
			}
			for _, id := range []string{"images-reachable", "images-match-release"} {
				expect(t, rep, id, want, "")
			}
		})
	}
	f := healthy()
	f.render += "---\nkind: List\nitems:\n- kind: Pod\n  metadata: {annotations: {helm.sh/hook: test}}\n  spec: {containers: [{image: busybox}]}\n- kind: Pod\n  spec: {containers: [{image: busybox}]}\n"
	e := newEnv(t, f)
	e.Resolve = func(_ context.Context, ref string) (selfhosted.ManifestStatus, string) {
		if ref == "busybox" {
			return selfhosted.Missing, "missing"
		}
		return selfhosted.Present, ""
	}
	expect(t, runAll(t, e), "images-reachable", report.Failed, "busybox")
}

func TestIncompleteComputeKeepsControlEvidence(t *testing.T) {
	for _, bad := range []bool{true, false} {
		f := healthy()
		e := newEnv(t, f)
		e.RegistrationDir = ""
		if bad {
			f.render = strings.Replace(f.render, "1.28.4", "1.9.0", 1)
			e.Resolve = func(context.Context, string) (selfhosted.ManifestStatus, string) { return selfhosted.Missing, "absent" }
		}
		rep := runAll(t, e)
		want, code := report.Unknown, 4
		if bad {
			want, code = report.Failed, 2
		}
		expect(t, rep, "render", report.Unknown, "--registration-dir")
		for _, id := range []string{"images-reachable", "images-match-release", "no-image-moves-back"} {
			expect(t, rep, id, want, "")
		}
		if rep.ExitCode() != code {
			t.Errorf("got %d want %d", rep.ExitCode(), code)
		}
	}
}

func TestContinueAfterComputeRenderError(t *testing.T) {
	f := healthy()
	e := newEnv(t, f)
	e.Compute = append(e.Compute, Compute{Name: "next", Kube: f})
	write(t, e.registrationPath("next"), "clusterID: id-2\nncaID: nca-2\n")
	e.Run = func(ctx context.Context, c Command) ([]byte, error) {
		if filepath.Base(c.OutputDir) == "compute-poc-gpu" {
			return nil, errUnavailable
		}
		return f.run(ctx, c)
	}
	e.Resolve = func(_ context.Context, ref string) (selfhosted.ManifestStatus, string) {
		if strings.Contains(ref, "nvca-operator") {
			return selfhosted.Missing, "missing"
		}
		return selfhosted.Present, ""
	}
	rep := runAll(t, e)
	expect(t, rep, "render", report.Unknown, "compute poc-gpu")
	expect(t, rep, "images-reachable", report.Failed, "nvca-operator")
}

func TestPodReadinessEvidence(t *testing.T) {
	ready := pod("api-pod", "app")
	for _, tc := range []struct {
		status string
		want   report.Status
	}{
		{"Unknown", report.Unknown}, {"", report.Unknown},
		{"False", report.Failed}, {"NotReady", report.Failed},
	} {
		f := healthy()
		f.answers["get pods -n api-keys"] = list(strings.Replace(ready, "True", tc.status, 1))
		if r := podsReady(t.Context(), newEnv(t, f)); r.Status != tc.want {
			t.Errorf("Ready=%q: got %s, want %s", tc.status, r.Status, tc.want)
		}
	}
}

func TestControlNodeEvidence(t *testing.T) {
	ready := nodeJSON("control", "a")
	bad := strings.Replace(ready, "True", "False", 1)
	unknown := strings.Replace(ready, "True", "Unknown", 1)
	for _, mode := range []string{"none", "preferred", "enforced"} {
		for _, tc := range []struct {
			label, data string
			want        report.Status
			code        int
		}{
			{"not ready", list(bad, unknown), report.Failed, 2},
			{"explicit NotReady", list(strings.Replace(ready, "True", "NotReady", 1)), report.Failed, 2},
			{"unknown", list(unknown), report.Unknown, 4},
			{"no nodes", list(), report.Unknown, 4},
			{"no ready condition", list(strings.Replace(ready, "Ready", "Pressure", 1)), report.Unknown, 4},
			{"cordoned", list(strings.Replace(ready, "\"spec\":{}", "\"spec\":{\"unschedulable\":true}", 1)), report.Satisfied, 0},
		} {
			t.Run(mode+"/"+tc.label, func(t *testing.T) {
				f := healthy()
				e := newEnv(t, f)
				f.answers["get nodes"] = tc.data
				e.Rules.Checks = map[string]rules.CheckDoc{"pods-ready": e.Rules.Checks["pods-ready"]}
				write(t, filepath.Join(e.ControlStack, "environments/poc.yaml"), "highAvailability: {mode: "+mode+"}\n")
				rep := runAll(t, e)
				expect(t, rep, "pods-ready", tc.want, "")
				if rep.ExitCode() != tc.code {
					t.Errorf("exit %d, want %d", rep.ExitCode(), tc.code)
				}
			})
		}
	}
	e := newEnv(t, healthy())
	e.CassandraPassword = nil
	res := find(t, runAll(t, e), "migration-ledger-clean")
	if res.Status != report.Unknown || !strings.Contains(res.Remedy, "--cassandra-password-stdin") || strings.Contains(res.Remedy, "dirty") {
		t.Fatal(res)
	}
}

func TestRenderCauseIsSanitized(t *testing.T) {
	for _, tc := range []struct {
		raw, match string
		gap        bool
	}{
		{"overrides the highAvailability sizing", "overrides the highAvailability sizing", false},
		{"execution error at (autoscaler/templates/deployment.yaml:59:18): A valid image repository (.Values.functionautoscaler.image.repository) is required!", ".Values.functionautoscaler.image.repository is required", false},
		{"execution error at (test/templates/test.yaml:1:1): .Values.timeout is required!", ".Values.timeout is required", false},
		{"execution error at (test/templates/test.yaml:1:1): forbidden value", "rejected the supplied values", false},
		{"execution error at (test/templates/test.yaml:1:1): invalid input\n.Values.untrusted is required", "rejected the supplied values", false},
		{"failed to download chart: i/o timeout", "chart access failed", true},
		{"no such host", "no such host", true}, {"forbidden", "forbidden", true},
		{"YAML parse error", "invalid YAML", false}, {"unknown error", "stack directory", false},
	} {
		err := renderError([]byte("password: "+testPassword+" "+tc.raw+" "+testPassword), errors.New(testPassword))
		if errors.Is(err, errUnavailable) != tc.gap || strings.Contains(err.Error(), testPassword) || !strings.Contains(err.Error(), tc.match) {
			t.Error(err)
		}
	}
}

func TestToolPrereleases(t *testing.T) {
	for command, output := range map[string]string{
		"helm version --short": "v3.12.0-rc.1+build",
		"helmfile --version":   "helmfile version 1.1.0-rc.1",
		"helm plugin list":     "diff\t3.11.0-rc.1\tPreview",
	} {
		f := healthy()
		f.answers[command] = output
		expect(t, runAll(t, newEnv(t, f)), "tools", report.Failed, "-rc.1")
	}
}

func TestRegistrationAccountEvidence(t *testing.T) {
	for _, side := range []string{"file", "cluster", "mismatch"} {
		f := healthy()
		e := newEnv(t, f)
		key := "get configmap nvcfbackend-self-managed"
		if side == "file" {
			write(t, e.registrationPath("poc-gpu"), "clusterID: id-1\nclusterGroupID: group-1\n")
		} else {
			f.answers[key] = strings.Replace(f.answers[key], "ncaID: nca-1", "", 1)
		}
		if side == "mismatch" {
			f.answers[key] = strings.Replace(f.answers[key], "id-1", "id-2", 1)
		}
		r := runAll(t, e)
		want := report.Unknown
		if side == "mismatch" {
			want = report.Failed
		}
		expect(t, r, "registration-file", want, "cannot compare ncaID")
		if side == "file" {
			expect(t, r, "render", report.Unknown, "no usable registration file")
			for _, cmd := range f.seen {
				if strings.Contains(cmd.OutputDir, "compute-") {
					t.Error("rendered without an account ID")
				}
			}
		}
	}
}

func TestOldSettingsRequireVersionEvidence(t *testing.T) {
	for _, stamp := range []string{"missing", "", "1.0.8"} {
		e := newEnv(t, healthy())
		path := filepath.Join(e.OldControlStack, "VERSION")
		if stamp == "missing" {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		} else {
			write(t, path, stamp)
		}
		want := report.Unknown
		if stamp == "1.0.8" {
			want = report.Failed
		}
		rep := runAll(t, e)
		expect(t, rep, "installed-version", want, "")
		if len(rep.Review) != 0 || !slices.ContainsFunc(rep.Skipped, func(s report.Skipped) bool { return s.ID == "settings-review" }) {
			t.Fatal("used unverified settings")
		}
	}
}

func TestPartialStateEvidence(t *testing.T) {
	t.Run("sequential leadership reports", func(t *testing.T) {
		f := healthy()
		f.answers["openbao-server-1 -c openbao"] = bao(true)
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Unknown, "at different times")
		f.answers["openbao-server-2 -c openbao"] = `{"initialized":true,"sealed":true}`
		expect(t, runAll(t, newEnv(t, f)), "openbao-healthy", report.Failed, "sealed")
	})
	t.Run("unknown and immediate storage classes", func(t *testing.T) {
		f := healthy()
		f.answers["get nodes"] = list(nodeJSON("a", "1"), nodeJSON("b", "2"), nodeJSON("c", "3"))
		f.answers["get persistentvolumeclaims -n"] = list(`{"spec":{"storageClassName":"lost"}}`, `{"spec":{"storageClassName":"fast"}}`)
		for _, mode := range []string{"Immediate", "WaitForFirstConsumer"} {
			f.answers["get storageclasses"] = list(`{"metadata":{"name":"fast"},"volumeBindingMode":"` + mode + `"}`)
			e := newEnv(t, f)
			setMode(t, e, "enforced")
			r := runAll(t, e)
			want := report.Unknown
			if mode == "Immediate" {
				want = report.Failed
				expect(t, r, "ha-capacity", want, "StorageClass fast")
			}
			expect(t, r, "ha-capacity", want, "unknown StorageClass")
		}
	})
}

func TestSnapshotMembers(t *testing.T) {
	for _, tc := range []struct {
		spec, pod string
		want      report.Status
	}{
		{`{}`, "cassandra-0", report.Satisfied},
		{`{"replicas":3}`, "cassandra-0", report.Unknown},
		{`{"replicas":1}`, "cassandra-1", report.Unknown},
		{`{"replicas":1,"ordinals":{"start":2}}`, "cassandra-2", report.Satisfied},
		{`{"replicas":"1"}`, "cassandra-0", report.Unknown},
	} {
		f := healthy()
		f.answers["get statefulset cassandra"] = `{"spec":` + tc.spec + `}`
		f.answers["get pods -n cassandra-system"] = list(pod(tc.pod, "cassandra"))
		e := newEnv(t, f)
		if r := backupsPresent(t.Context(), e); r.Status != tc.want {
			t.Errorf("%s: %+v", tc.spec, r)
		}
		f.answers["nodetool listsnapshots"] = "There are no snapshots"
		if r := backupsPresent(t.Context(), e); r.Status != report.Failed {
			t.Error("lost missing snapshot", r)
		}
	}
}

func TestReplicaEvidence(t *testing.T) {
	for _, tc := range []struct{ live, planned, want string }{
		{`{}`, "{replicas: 3}", "yes"},
		{`{"replicas":"1"}`, "{replicas: 3}", "unknown"},
		{`null`, "{replicas: 3}", "unknown"},
		{`{"replicas":1}`, "{}", "no"},
		{`{"replicas":1}`, `{replicas: "3"}`, "unknown"},
		{`{"replicas":1}`, "null", "unknown"},
	} {
		f := healthy()
		f.answers["get statefulset cassandra"] = `{"spec":` + tc.live + `}`
		f.render = strings.Replace(controlManifest, "{replicas: 1}", tc.planned, 1)
		e := newEnv(t, f)
		setMode(t, e, "preferred")
		answers := applicableSections(t.Context(), e)
		if !slices.ContainsFunc(answers, func(a report.Applies) bool { return a.ID == "cassandra-expansion" && a.Answer == tc.want }) {
			t.Errorf("%+v: %+v", tc, answers)
		}
	}
}

func TestWorkloadImageComparison(t *testing.T) {
	f := healthy()
	// The old repository is mirrored. Its maximum tag increases, but the
	// second deployment moves backwards. A second namespace uses the same name.
	f.answers["get deployments,statefulsets,daemonsets -A"] = list(
		`{"metadata":{"namespace":"nvcf","name":"first"},"spec":{"template":{"spec":{"containers":[{"name":"api","image":"old.example/api:8"}]}}}}`,
		`{"metadata":{"namespace":"nvcf","name":"second"},"spec":{"template":{"spec":{"containers":[{"name":"api","image":"old.example/api:5"}],"initContainers":[{"name":"init","image":"old.example/api:4"}]}}}}`,
		`{"metadata":{"namespace":"other","name":"second"},"spec":{"template":{"spec":{"containers":[{"name":"api","image":"old.example/api:1"}]}}}}`)
	f.render = `kind: Deployment
metadata: {name: first, namespace: nvcf}
spec: {template: {spec: {containers: [{name: api, image: "mirror.example/api:9"}]}}}
---
kind: Deployment
metadata: {name: second, namespace: nvcf}
spec:
  template:
    spec:
      containers: [{name: api, image: "mirror.example/api:3"}]
      initContainers: [{name: init, image: "mirror.example/api:6"}]
---
kind: Deployment
metadata: {name: first, namespace: new}
spec: {template: {spec: {containers: [{name: api, image: "mirror.example/api:1"}]}}}
`
	e := newEnv(t, f)
	e.Compute = nil
	r := noImageMovesBack(t.Context(), e)
	if r.Status != report.Failed || len(r.Observations) != 1 || !strings.Contains(r.Observations[0], "nvcf/second") || !strings.Contains(r.Observations[0], "running 5, the render pulls 3") {
		t.Fatalf("missed downgrade: %+v", r)
	}
	f.render = strings.Replace(f.render, "api:3", "api:5", 1)
	e = newEnv(t, f)
	e.Compute = nil
	if r := noImageMovesBack(t.Context(), e); r.Status != report.Satisfied {
		t.Fatal(r)
	}
	f.render = strings.Replace(f.render, "name: second, namespace: nvcf", "name: second", 1)
	e = newEnv(t, f)
	e.Compute = nil
	if r := noImageMovesBack(t.Context(), e); r.Status != report.Unknown {
		t.Fatal("ambiguous namespace", r)
	}
}

func TestDigestCannotProveTag(t *testing.T) {
	const tag = "nvcf-service-oss:1.28.4"
	digest := "@sha256:" + strings.Repeat("a", 64)
	for _, ref := range []string{tag + digest, "nvcf-service-oss" + digest} {
		f := healthy()
		f.render = strings.Replace(controlManifest, tag, ref, 1)
		r := runAll(t, newEnv(t, f))
		for _, id := range []string{"images-match-release", "no-image-moves-back"} {
			expect(t, r, id, report.Unknown, "no comparable tag")
		}
	}
	f := healthy()
	key := "get deployments,statefulsets,daemonsets -A"
	f.answers[key] = strings.Replace(f.answers[key], "1.18.2", "1.18.2"+digest, 1)
	expect(t, runAll(t, newEnv(t, f)), "no-image-moves-back", report.Unknown, "running tag")
}

func TestWorkloadMirrorPairs(t *testing.T) {
	use := func(name, ref string) imageUse {
		return imageUse{workload{"Deployment", "ns", name}, "containers/main", ref}
	}
	running := []imageUse{
		use("a", "a.example/team/app:3"),
		use("b", "b.example/team/app:1"),
		use("c", "common.example/team/other:1"),
	}
	target := []imageUse{
		use("a", "b.example/team/app:2"),
		use("b", "c.example/team/app:2"),
		running[2],
	}
	moves, notes, compared := compareImages(running, target)
	if compared != 3 || len(notes) != 0 || len(moves) != 1 || !strings.Contains(moves[0], "ns/a") || !strings.Contains(moves[0], "running 3, the render pulls 2") {
		t.Fatalf("compared %d, moves %v, notes %v", compared, moves, notes)
	}
	// Keep exact matches ahead of inferred mirrors in the same group.
	running[1] = use("a", "b.example/team/app:1")
	target[1] = use("a", "c.example/team/app:4")
	moves, notes, compared = compareImages(running, target)
	if compared != 3 || len(notes) != 0 || len(moves) != 0 {
		t.Fatalf("exact repository should take precedence: compared %d, moves %v, notes %v", compared, moves, notes)
	}
}

func TestUnpairedWorkloadImage(t *testing.T) {
	f := healthy()
	f.answers["get deployments,statefulsets,daemonsets -A"] = list(
		`{"metadata":{"namespace":"ns","name":"api"},"spec":{"template":{"spec":{"containers":[{"name":"main","image":"example.org/api:3"},{"name":"proxy","image":"example.org/proxy:1"}]}}}}`)
	e := newEnv(t, f)
	owner := workload{"Deployment", "ns", "api"}
	images := []imageUse{
		{owner, "containers/main", "example.org/api:3"},
		{owner, "containers/proxy", "example.org/proxy:2"},
		{owner, "containers/new", "example.org/new:1"},
		{ref: "example.org/operator-managed:1"},
	}
	e.renders = &renderResult{
		images: []string{images[0].ref},
		planes: []renderPlane{{cluster: e.Control, images: images}},
	}
	if r := noImageMovesBack(t.Context(), e); r.Status != report.Satisfied {
		t.Fatalf("new and anonymous images do not need a running counterpart: %+v", r)
	}
	images[0].ref = "example.org/replacement:2"
	r := noImageMovesBack(t.Context(), e)
	if r.Status != report.Unknown || len(r.Observations) != 1 || !strings.Contains(r.Observations[0], "ns/api containers/main") {
		t.Fatalf("lost unpaired container: %+v", r)
	}
	images[1].ref = "example.org/proxy:0"
	if r := noImageMovesBack(t.Context(), e); r.Status != report.Failed {
		t.Fatalf("lost confirmed downgrade: %+v", r)
	}
}

func TestNamespaceLessMirrorEvidence(t *testing.T) {
	use := func(ns, ref string) imageUse {
		return imageUse{workload{"Deployment", ns, "api"}, "containers/main", ref}
	}
	running := []imageUse{use("ns-a", "a.example/app:1"), use("ns-b", "b.example/app:3")}
	target := use("", "a.example/app:2")
	for _, tc := range []struct {
		namespace              string
		moves, notes, compared int
	}{
		{"", 0, 1, 0},
		{"ns-a", 0, 0, 1},
		{"ns-b", 1, 0, 1},
	} {
		target.namespace = tc.namespace
		moves, notes, compared := compareImages(running, []imageUse{target})
		if len(moves) != tc.moves || len(notes) != tc.notes || compared != tc.compared {
			t.Errorf("namespace %q: moves %v, notes %v, compared %d", tc.namespace, moves, notes, compared)
		}
	}
	// Both namespaces now agree on the running repository and tag.
	running[1].ref = running[0].ref
	target.namespace = ""
	moves, notes, compared := compareImages(running, []imageUse{target})
	if len(moves) != 0 || len(notes) != 0 || compared != 1 {
		t.Fatalf("identical running references: moves %v, notes %v, compared %d", moves, notes, compared)
	}
}
