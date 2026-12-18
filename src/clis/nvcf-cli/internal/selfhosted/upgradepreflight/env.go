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

// Package upgradepreflight implements the preflight checks. Every check reads; none
// writes to a cluster. A check returns satisfied, failed or unknown, and
// reports unknown for missing evidence unless a failure is confirmed.
package upgradepreflight

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/release"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/rules"
	"nvcf-cli/internal/selfhosted/upgradepreflight/values"
)

// Compute is one compute cluster.
type Compute struct {
	Name string
	Kube kube.Reader
}

// Env is everything the checks read.
type Env struct {
	Rules   *rules.File
	Release *release.Package
	Run     Runner
	Control kube.Reader
	Compute []Compute
	Loc     Locations
	// Resolve asks a registry whether an image exists.
	Resolve func(ctx context.Context, image string) (selfhosted.ManifestStatus, string)

	EnvName         string
	OldControlStack string
	ControlStack    string
	ComputeStack    string
	RegistrationDir string
	BackupDir       string
	WorkDir         string
	Phase           string

	// CassandraPassword is the administrator password the operator gave for
	// this run. It is held in memory and reaches the cluster on standard
	// input only. When it is empty, CassandraPasswordNote says why.
	CassandraPassword     []byte
	CassandraPasswordNote string

	// Filled by checks for later checks and for the report.
	Installed        map[string]string
	config           *targetConfig
	renders          *renderResult
	helm             *helmReleases
	controlNodes     *nodeList
	receiptVersion   string
	oldStackVerified bool
	ruleIndex        map[string]ruleChoice
}

type ruleChoice struct {
	file *rules.File
	loc  Locations
}

func (e *Env) useRules(choice ruleChoice, rep *report.Report) {
	e.Rules, e.Loc = choice.file, choice.loc
	rep.RulesPath, rep.RulesDigest = choice.file.Path, choice.file.Digest
	rep.RuleVersion, rep.GuidePage = choice.file.RuleVersion, choice.file.Guide
}

// ConfigureRules validates the receipt location before contacting the cluster.
// All paths must agree on where to read it, even if other locations differ.
func (e *Env) ConfigureRules(set *rules.Set, rep *report.Report) error {
	for _, file := range set.Files {
		loc, err := LocationsFrom(file.Locations)
		if err != nil {
			return fmt.Errorf("%s: %w", file.Path, err)
		}
		choice := ruleChoice{file: file, loc: loc}
		if set.IndexDigest == "" {
			e.useRules(choice, rep)
			return nil
		}
		if e.ruleIndex == nil {
			e.ruleIndex = make(map[string]ruleChoice)
			e.Loc.Receipt = loc.Receipt
		} else if e.Loc.Receipt != loc.Receipt {
			return fmt.Errorf("%s: indexed rules must use the same receipt location", file.Path)
		}
		for _, source := range file.Sources {
			e.ruleIndex[source.ControlPlane] = choice
		}
	}
	return nil
}

// Locations names the product objects the checks read. Defaults match
// Self-Managed 1.0.10 to 1.1.9; a rules file overrides a field in its
// `locations` block when a release renames something.
type Locations struct {
	Cassandra struct {
		Namespace   string `yaml:"namespace"`
		Selector    string `yaml:"selector"`
		Container   string `yaml:"container"`
		StatefulSet string `yaml:"statefulset"`
		AdminUser   string `yaml:"admin_user"`
	} `yaml:"cassandra"`
	OpenBao struct {
		Namespace   string `yaml:"namespace"`
		Selector    string `yaml:"selector"`
		Container   string `yaml:"container"`
		StatefulSet string `yaml:"statefulset"`
		Address     string `yaml:"address"`
	} `yaml:"openbao"`
	NATS struct {
		Namespace   string `yaml:"namespace"`
		Container   string `yaml:"container"`
		MonitorPort int    `yaml:"monitor_port"`
	} `yaml:"nats"`
	Receipt struct {
		Namespace string `yaml:"namespace"`
		ConfigMap string `yaml:"configmap"`
		Key       string `yaml:"key"`
	} `yaml:"receipt"`
	ComputePlane struct {
		Namespace   string `yaml:"namespace"`
		IdentityMap string `yaml:"identity_configmap"`
		IdentityKey string `yaml:"identity_key"`
		ChartPrefix string `yaml:"operator_chart_prefix"`
	} `yaml:"compute_plane"`
}

// DefaultLocations returns the defaults.
func DefaultLocations() Locations {
	var l Locations
	l.Cassandra.Namespace, l.Cassandra.Selector = "cassandra-system", "app.kubernetes.io/name=cassandra"
	l.Cassandra.Container, l.Cassandra.StatefulSet, l.Cassandra.AdminUser = "cassandra", "cassandra", "cassandra"
	l.OpenBao.Namespace, l.OpenBao.Selector = "vault-system", "app.kubernetes.io/name=openbao,component=server"
	l.OpenBao.Container, l.OpenBao.StatefulSet, l.OpenBao.Address = "openbao", "openbao-server", "http://127.0.0.1:8200"
	l.NATS.Namespace, l.NATS.Container, l.NATS.MonitorPort = "nats-system", "nats", 8222
	l.Receipt.Namespace, l.Receipt.ConfigMap, l.Receipt.Key = "nvcf", "nvcf-upgrade-receipt", "installed_stack_version"
	l.ComputePlane.Namespace, l.ComputePlane.IdentityMap, l.ComputePlane.IdentityKey = "nvca-operator", "nvcfbackend-self-managed", "cluster-dto.yaml"
	l.ComputePlane.ChartPrefix = "helm-nvca-operator-"
	return l
}

// LocationsFrom applies a rules file's overrides to the defaults. Unknown
// keys are an error, so a misspelled override is not silently ignored.
func LocationsFrom(overrides map[string]any) (Locations, error) {
	l := DefaultLocations()
	if len(overrides) == 0 {
		return l, nil
	}
	raw, err := yaml.Marshal(overrides)
	if err != nil {
		return l, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&l); err != nil {
		return l, fmt.Errorf("locations: %w", err)
	}
	return l, nil
}

// Group names, in report order.
const (
	GroupInputs  = "inputs"
	GroupConfig  = "configuration"
	GroupState   = "installation"
	GroupCompute = "compute clusters"
	GroupWindow  = "maintenance window"
)

const receiptRemedy = "Stop. Restore receipt access or ask NVCF support to recover the missing receipt. Rerun preflight."

func (e *Env) res(id, group string, st report.Status, format string, a ...any) report.Result {
	doc := e.Rules.Doc(id)
	if st == report.Unknown {
		switch id {
		case "installed-version":
			doc.Remedy = receiptRemedy
		case "migration-ledger-clean":
			doc.Remedy = "Check Cassandra access and permissions for pods/exec, then rerun preflight."
			if len(e.CassandraPassword) == 0 {
				doc.Remedy = "Supply the Cassandra administrator password at the prompt or with --cassandra-password-stdin."
			}
		case "compute-ready", "registration-file":
			doc.Remedy = "Supply --compute-cluster and --registration-dir. Check the cluster context and read permissions."
		case "render":
			doc.Remedy = "Check the stack inputs and chart access. Rerun with --keep-render for private diagnostics."
		case "images-reachable", "images-match-release", "no-image-moves-back":
			doc.Remedy = "Check the render and the missing image evidence above. Verify chart and registry access, then rerun preflight."
		default:
			doc.Remedy = "Restore the missing evidence described above and rerun preflight before continuing."
		}
	}
	if doc.Remedy == "" {
		doc.Remedy = "Review #" + doc.Guide + " in the upgrade guide before continuing."
	}
	return report.Result{ID: id, Group: group, Status: st, Summary: fmt.Sprintf(format, a...), Guide: doc.Guide, Remedy: doc.Remedy}
}

func with(r report.Result, observations ...string) report.Result {
	r.Observations = append(r.Observations, observations...)
	return r
}

// findings accumulates independent evidence. Read errors cannot erase
// confirmed failures or stop the remaining reads.
type findings struct {
	failures, gaps, observations []string
}

func (f *findings) failed(format string, args ...any) {
	f.failures = append(f.failures, fmt.Sprintf(format, args...))
}

func (f *findings) missing(format string, args ...any) {
	f.gaps = append(f.gaps, fmt.Sprintf(format, args...))
}

func (f *findings) observed(format string, args ...any) {
	f.observations = append(f.observations, fmt.Sprintf(format, args...))
}

func (f *findings) result(e *Env, id, group, success string, args ...any) report.Result {
	status := report.Satisfied
	if len(f.gaps) > 0 {
		status = report.Unknown
	}
	if len(f.failures) > 0 {
		status = report.Failed
	}
	if status == report.Satisfied {
		return with(e.res(id, group, status, success, args...), f.observations...)
	}
	problems := append(f.failures, f.gaps...)
	return with(e.res(id, group, status, "%s", problems[0]), append(problems, f.observations...)...)
}

// Check is one registered check. It returns its results, or a reason why it
// did not run.
type Check struct {
	ID     string
	Group  string
	Window bool // runs only with --phase window
	Run    func(context.Context, *Env) ([]report.Result, string)
}

// All lists the checks in report order.
func All() []Check {
	return []Check{
		{ID: "tools", Group: GroupInputs, Run: one(tools)},
		{ID: "package-versions", Group: GroupInputs, Run: one(packageVersions)},
		{ID: "environment-files", Group: GroupConfig, Run: one(environmentFiles)},
		{ID: "render", Group: GroupConfig, Run: one(render)},
		{ID: "images-reachable", Group: GroupConfig, Run: one(imagesReachable)},
		{ID: "images-match-release", Group: GroupConfig, Run: one(imagesMatchRelease)},
		{ID: "no-image-moves-back", Group: GroupConfig, Run: one(noImageMovesBack)},
		{ID: "ha-sizing-overrides", Group: GroupConfig, Run: haSizingOverrides},
		{ID: "ha-capacity", Group: GroupConfig, Run: haCapacity},
		{ID: "installed-version", Group: GroupState, Run: one(installedVersion)},
		{ID: "releases-deployed", Group: GroupState, Run: one(releasesDeployed)},
		{ID: "pods-ready", Group: GroupState, Run: one(podsReady)},
		{ID: "cassandra-members-up", Group: GroupState, Run: one(cassandraMembersUp)},
		{ID: "migration-ledger-clean", Group: GroupState, Run: one(migrationLedgerClean)},
		{ID: "openbao-healthy", Group: GroupState, Run: one(openbaoHealthy)},
		{ID: "compute-ready", Group: GroupCompute, Run: perCompute("compute-ready", computeReady)},
		{ID: "registration-file", Group: GroupCompute, Run: perCompute("registration-file", registrationFile)},
		{ID: "backups-present", Group: GroupWindow, Window: true, Run: one(backupsPresent)},
		{ID: "nats-drained", Group: GroupWindow, Window: true, Run: one(natsDrained)},
	}
}

func one(f func(context.Context, *Env) report.Result) func(context.Context, *Env) ([]report.Result, string) {
	return func(ctx context.Context, e *Env) ([]report.Result, string) {
		return []report.Result{f(ctx, e)}, ""
	}
}

func perCompute(id string, f func(context.Context, *Env, Compute) report.Result) func(context.Context, *Env) ([]report.Result, string) {
	return func(ctx context.Context, e *Env) ([]report.Result, string) {
		if len(e.Compute) == 0 {
			return []report.Result{e.res(id, GroupCompute, report.Unknown, "no compute cluster given (--compute-cluster NAME=FILE)")}, ""
		}
		var out []report.Result
		for _, c := range e.Compute {
			r := f(ctx, e, c)
			r.Cluster = c.Name
			out = append(out, r)
		}
		return out, ""
	}
}

// RunAll runs every check of the phase and fills the report.
func RunAll(ctx context.Context, e *Env, rep *report.Report) {
	e.oldStackVerified = false
	if e.Installed == nil {
		e.Installed = map[string]string{}
	}
	known := map[string]bool{}
	for _, c := range All() {
		if ctx.Err() != nil {
			return
		}
		known[c.ID] = true
		if _, ok := e.Rules.Checks[c.ID]; !ok {
			rep.Skipped = append(rep.Skipped, report.Skipped{ID: c.ID, Reason: "not selected by these rules"})
			continue
		}
		if c.Window && e.Phase != "window" {
			rep.Skipped = append(rep.Skipped, report.Skipped{ID: c.ID, Reason: "runs with --phase window, after the backup and the drain"})
			continue
		}
		start := time.Now()
		results, skipped := c.Run(ctx, e)
		if skipped != "" {
			rep.Skipped = append(rep.Skipped, report.Skipped{ID: c.ID, Reason: skipped})
			continue
		}
		for i := range results {
			if len(results[i].Observations) == 0 {
				results[i].Observations = []string{results[i].Summary}
			}
			results[i].Seconds = float64(time.Since(start).Milliseconds()) / 1000
		}
		rep.Results = append(rep.Results, results...)
	}
	var extra []string
	for id := range e.Rules.Checks {
		if !known[id] {
			extra = append(extra, id)
		}
	}
	sort.Strings(extra)
	for _, id := range extra {
		res := e.res(id, GroupInputs, report.Unknown, "this CLI does not implement this check")
		res.Remedy = "Use a CLI that implements this check and rerun preflight."
		rep.Results = append(rep.Results, with(res, res.Summary))
	}
	rep.Installed = e.Installed
	rep.Sources = map[string]string{}
	for k := range rep.Installed {
		src := e.Loc.Receipt.Namespace + "/" + e.Loc.Receipt.ConfigMap + "." + e.Loc.Receipt.Key
		if strings.HasPrefix(k, "compute/") {
			src = "NVCFBackend and NVCA Deployment helm.sh/chart"
		}
		if k == "umbrella" {
			src += " and source rules"
		}
		rep.Sources[k] = src
	}
	rep.Applies = applicableSections(ctx, e)
	review, skipped := settingsReview(e)
	rep.Review = review
	if skipped != "" {
		rep.Skipped = append(rep.Skipped, report.Skipped{ID: "settings-review", Reason: skipped})
	}
	rep.NotChecked = e.Rules.NotChecked
}

// --- target configuration, shared by several checks ---

type targetConfig struct {
	err       error
	base, env map[string]any
	effective map[string]any
}

// configuration loads the target base and environment files once.
func (e *Env) configuration() *targetConfig {
	if e.config != nil {
		return e.config
	}
	c := &targetConfig{}
	e.config = c
	if e.EnvName == "" {
		c.err = fmt.Errorf("no environment name given (--env or HELMFILE_ENV)")
		return c
	}
	c.base, c.err = values.Load(filepath.Join(e.ControlStack, "environments", "base.yaml"))
	if c.err != nil {
		return c
	}
	c.env, c.err = values.Load(filepath.Join(e.ControlStack, "environments", e.EnvName+".yaml"))
	if c.err != nil {
		return c
	}
	c.effective = values.Merge(c.base, c.env)
	return c
}

// haMode returns the effective highAvailability.mode.
func (e *Env) haMode() (string, error) {
	c := e.configuration()
	if c.err != nil {
		return "", fmt.Errorf("the target configuration could not be read: %w", c.err)
	}
	mode := values.String(c.effective, "highAvailability.mode")
	switch mode {
	case "none", "preferred", "enforced":
		return mode, nil
	}
	return "", fmt.Errorf("highAvailability.mode must be none, preferred or enforced")
}

var secretText = regexp.MustCompile(`(?i)nvapi-[A-Za-z0-9_-]+|((password|token|secret|credential)\S*\s*[=:]\s*)\S+`)

// tail returns the end of command output for a report, with credentials removed.
func tail(text string, max int) string {
	text = strings.TrimSpace(secretText.ReplaceAllString(text, "${1}[hidden]"))
	if len(text) > max {
		text = "..." + text[len(text)-max:]
	}
	return strings.Join(strings.Fields(text), " ")
}
