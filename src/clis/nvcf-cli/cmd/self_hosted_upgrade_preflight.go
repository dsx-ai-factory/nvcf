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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/progress"
	"nvcf-cli/internal/selfhosted/severity"
	pf "nvcf-cli/internal/selfhosted/upgradepreflight"
	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/release"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
	"nvcf-cli/internal/selfhosted/upgradepreflight/rules"
	"nvcf-cli/internal/selfhosted/upgradepreflight/secretinput"
)

func init() {
	upgrade := &cobra.Command{Use: "upgrade", Short: "Inspect a self-hosted NVCF upgrade"}
	selfHostedCmd.AddCommand(upgrade)
	upgrade.AddCommand(newUpgradePreflight())
}

type preflightOptions struct {
	dir, old, registration, backup, phase, reportPath, rulesPath string
	clusters                                                     []string
	passwordStdin, keep                                          bool
}

func newUpgradePreflight() *cobra.Command {
	var o preflightOptions
	c := &cobra.Command{
		Use: "preflight", Short: "Check a prepared upgrade without changing the installation",
		Long:    "Read the extracted release, target configuration and clusters. Run prepare before maintenance and window after backups and drain. Only local stack directories are supported.",
		Example: "  nvcf-cli self-hosted upgrade preflight --release-dir ./nvcf-1.1.1 --env prd --rules ./upgrade-preflight-1.0.4-to-1.1.1.yaml",
		Args:    cobra.NoArgs, SilenceUsage: true,
		// Unlike install, preflight accepts an independent kubeconfig for each
		// compute cluster. The paired-context validator does not apply here.
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE:              o.run,
	}
	f := c.Flags()
	f.StringVar(&o.dir, "release-dir", "", "Extracted target release directory (required)")
	f.StringVar(&o.old, "old-control-plane-stack", "", "Installed stack directory for settings review (OLD_CONTROL_STACK)")
	f.StringArrayVar(&o.clusters, "compute-cluster", nil, "NAME=FILE[:CONTEXT], repeat per compute cluster (CLUSTER_NAME and COMPUTE_KUBECONFIG)")
	f.StringVar(&o.registration, "registration-dir", "", "Existing registration values (REGISTRATION_VALUES_DIR)")
	f.StringVar(&o.backup, "backup-dir", "", "Window backup directory (BACKUP_DIR)")
	f.StringVar(&o.phase, "phase", "prepare", "prepare or window")
	f.StringVar(&o.reportPath, "report", "", "Write a private JSON report to FILE")
	f.StringVar(&o.rulesPath, "rules", "", "Use a rules file or index instead of the release's upgrade-preflight.yaml")
	f.BoolVar(&o.passwordStdin, "cassandra-password-stdin", false, "Read the Cassandra administrator password from a pipe")
	f.BoolVar(&o.keep, "keep-render", false, "Keep private render files, which can contain secrets")
	return c
}

func preflightSegment(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, "/\\:\x00\n\r")
}
func preflightDefault(value, key string) string {
	if value != "" {
		return value
	}
	return os.Getenv(key)
}

type computeTarget struct{ name, file, context string }

func computeTargets(args []string, controlFile, computeContext string) ([]computeTarget, error) {
	if len(args) == 0 {
		name := os.Getenv("CLUSTER_NAME")
		if computeContext != "" {
			if name == "" {
				name = computeContext
			}
			if !preflightSegment(name) {
				return nil, errors.New("specify CLUSTER_NAME for this compute context")
			}
			return []computeTarget{{name, controlFile, computeContext}}, nil
		}
		if file := os.Getenv("COMPUTE_KUBECONFIG"); file != "" && name != "" {
			args = []string{name + "=" + file}
		}
	}
	var targets []computeTarget
	seen := map[string]bool{}
	for _, arg := range args {
		name, src, ok := strings.Cut(arg, "=")
		// Keep a Windows drive prefix separate from the optional context.
		prefix := 0
		if len(src) >= 3 && src[1] == ':' && (src[2] == '\\' || src[2] == '/') &&
			(src[0] >= 'A' && src[0] <= 'Z' || src[0] >= 'a' && src[0] <= 'z') {
			prefix = 2
		}
		file, ctx, hasCtx := strings.Cut(src[prefix:], ":")
		file = src[:prefix] + file
		if !ok || !preflightSegment(name) || file == "" || hasCtx && ctx == "" {
			return nil, errors.New("--compute-cluster must be NAME=FILE[:CONTEXT]")
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate compute cluster %q", name)
		}
		seen[name] = true
		targets = append(targets, computeTarget{name, file, ctx})
	}
	return targets, nil
}

func (o preflightOptions) inputs(debug func(string, ...any)) (*pf.Env, *report.Report, error) {
	env, ok := explicitStackEnv()
	if !ok || !preflightSegment(env) {
		return nil, nil, errors.New("specify --env or HELMFILE_ENV with an environment name")
	}
	if o.dir == "" {
		return nil, nil, errors.New("--release-dir is required")
	}
	if o.phase != "prepare" && o.phase != "window" {
		return nil, nil, errors.New("--phase must be prepare or window")
	}
	if selfHostedOutput != "text" && selfHostedOutput != "json" {
		return nil, nil, errors.New("invalid --output")
	}
	if selfHostedPlain && (selfHostedJSON || selfHostedOutput == "json") {
		return nil, nil, errors.New("--json and --plain are mutually exclusive")
	}
	pkg, err := release.Load(o.dir)
	if err != nil {
		return nil, nil, err
	}
	path := o.rulesPath
	if path == "" {
		path = filepath.Join(o.dir, "upgrade-preflight.yaml")
	}
	set, err := rules.Load(path)
	if err != nil {
		var pathErr *os.PathError
		if o.rulesPath == "" && errors.Is(err, os.ErrNotExist) && errors.As(err, &pathErr) && pathErr.Path == path {
			return nil, nil, fmt.Errorf("preflight rules (use --rules for bundles without rules): %w", err)
		}
		return nil, nil, fmt.Errorf("preflight rules: %w", err)
	}
	if pkg.Version != set.Target {
		return nil, nil, fmt.Errorf("rules target %s differs from manifest version %s", set.Target, pkg.Version)
	}
	cp, compute := selfHostedControlPlaneStack, selfHostedComputePlaneStack
	if cp == "" {
		cp = pkg.StackDir("control-plane")
	}
	if compute == "" {
		compute = pkg.StackDir("compute-plane")
	}
	old := preflightDefault(o.old, "OLD_CONTROL_STACK")
	for _, stack := range []string{cp, compute, old} {
		if strings.Contains(stack, "://") || strings.HasPrefix(stack, "git@") {
			return nil, nil, errors.New("upgrade preflight requires local stack directories")
		}
	}
	controlFile := os.Getenv("CONTROL_KUBECONFIG")
	clusters, err := computeTargets(o.clusters, controlFile, selfHostedComputePlaneContext)
	if err != nil {
		return nil, nil, err
	}
	e := &pf.Env{
		Release: pkg, Phase: o.phase,
		Run: pf.RunLocal, Resolve: selfhosted.ProbeManifest,
		EnvName: env, OldControlStack: old, ControlStack: cp, ComputeStack: compute,
		RegistrationDir: preflightDefault(o.registration, "REGISTRATION_VALUES_DIR"),
		BackupDir:       preflightDefault(o.backup, "BACKUP_DIR"),
		Control:         kube.New(controlFile, selfHostedControlPlaneContext, debug),
	}
	for _, t := range clusters {
		e.Compute = append(e.Compute, pf.Compute{Name: t.name, Kube: kube.New(t.file, t.context, debug)})
	}
	rep := &report.Report{
		SchemaVersion: 1, Tool: "nvcf-cli self-hosted upgrade preflight",
		RulesOverride: o.rulesPath != "", Target: set.Target, Phase: o.phase,
	}
	if set.IndexDigest != "" {
		rep.IndexPath, rep.IndexDigest = path, set.IndexDigest
	}
	if err := e.ConfigureRules(set, rep); err != nil {
		return nil, nil, err
	}
	return e, rep, nil
}

func (o preflightOptions) password(in io.Reader, isTerminal func(*os.File) bool, prompt func(string) ([]byte, error)) ([]byte, string, error) {
	const note = "no Cassandra password supplied; use --cassandra-password-stdin"
	var p []byte
	var err error
	switch {
	case o.passwordStdin:
		if f, ok := in.(*os.File); ok && isTerminal(f) {
			return nil, "", errors.New("--cassandra-password-stdin requires non-terminal input")
		}
		p, err = secretinput.Line(in)
	case selfHostedNonInter:
		return nil, note, nil
	default:
		p, err = prompt("Cassandra administrator password (Enter skips ledger check): ")
		if errors.Is(err, secretinput.ErrNoTerminal) {
			return nil, note, nil
		}
	}
	if err != nil {
		return nil, "", err
	}
	if len(p) == 0 {
		return nil, note, nil
	}
	return p, "", nil
}

func (o *preflightOptions) run(c *cobra.Command, _ []string) error {
	out := c.ErrOrStderr()
	jsonMode := selfHostedJSON || selfHostedOutput == "json"
	var debug func(string, ...any)
	if viper.GetBool("debug") && !jsonMode {
		debug = func(s string, a ...any) { _, _ = fmt.Fprintf(out, "[debug] "+s+"\n", a...) }
	}
	e, rep, err := o.inputs(debug)
	if err != nil {
		return err
	}
	// A terminal interrupt can exit directly. Leave no open file while prompting.
	if o.reportPath != "" {
		if err := checkReportPath(o.reportPath); err != nil {
			if jsonMode {
				c.SilenceErrors = true
				if emitErr := preflightEvents(c.Context(), out, nil, err); emitErr != nil {
					return emitErr
				}
			}
			return err
		}
	}
	ctx := c.Context()
	rep.StartedAt = time.Now().UTC()
	if e.SelectRules(ctx, rep) && ctx.Err() == nil {
		if _, ok := e.Rules.Checks["migration-ledger-clean"]; ok {
			e.CassandraPassword, e.CassandraPasswordNote, err = o.password(c.InOrStdin(), secretinput.IsTerminal, secretinput.Prompt)
			if err != nil {
				return err
			}
			defer clear(e.CassandraPassword)
		}
		// A blocked stdin read cannot observe context cancellation. Leave
		// interrupts to the terminal or process until password input ends.
		if signals := notIgnored(os.Interrupt, syscall.SIGTERM, syscall.SIGHUP); len(signals) != 0 {
			var stop context.CancelFunc
			ctx, stop = signal.NotifyContext(ctx, signals...)
			defer stop()
		}
		ctx = selfhosted.WithRegistryCredentials(ctx, selfhosted.NewRegistryCredentials(false))
		e.WorkDir, err = os.MkdirTemp("", "nvcf-upgrade-preflight-")
		if err != nil {
			return err
		}
		defer o.cleanWorkDir(c.OutOrStdout(), e.WorkDir)
		pf.RunAll(ctx, e, rep)
	}
	rep.FinishedAt = time.Now().UTC()
	if ctx.Err() != nil {
		c.SilenceErrors = true
		if jsonMode {
			sink := progress.NewJSONLRenderer(out)
			_ = sink.Emit(context.Background(), progress.Final{Cancelled: true})
			_ = sink.Close()
		}
		return &ExitCodeError{Code: 130, Msg: "interrupted"}
	}
	if o.keep && e.WorkDir != "" {
		if err := e.SaveRenderDiagnostics(); err != nil {
			_, _ = fmt.Fprintln(c.OutOrStdout(), "Cannot save private render diagnostics:", err)
		}
	}
	var reportErr error
	if o.reportPath != "" {
		reportErr = writePreflightReport(o.reportPath, rep)
	}
	if jsonMode {
		err = preflightEvents(ctx, out, rep, reportErr)
	} else {
		_, err = io.WriteString(out, report.Text(rep))
	}
	if err != nil {
		return err
	}
	if reportErr != nil {
		c.SilenceErrors = jsonMode
		return reportErr
	}
	if code := rep.ExitCode(); code != 0 {
		c.SilenceErrors = true
		return &ExitCodeError{Code: code, Msg: "upgrade checks did not pass"}
	}
	return nil
}

func (o *preflightOptions) cleanWorkDir(out io.Writer, dir string) {
	if o.keep {
		if err := os.RemoveAll(filepath.Join(dir, "helm")); err != nil {
			_, _ = fmt.Fprintln(out, "Remove private Helm configuration:", filepath.Join(dir, "helm"))
		}
		_, _ = fmt.Fprintln(out, "Private render files:", dir)
	} else if err := os.RemoveAll(dir); err != nil {
		_, _ = fmt.Fprintln(out, "Remove private render files:", dir)
	}
}

// Name the requested report, not the random file used for atomic replacement.
func reportPathError(path string, err error) error {
	switch e := err.(type) {
	case nil:
		return nil
	case *os.PathError:
		err = e.Err
	case *os.LinkError:
		err = e.Err
	}
	return &os.PathError{Op: "cannot write --report", Path: path, Err: err}
}

func reservePreflightReport(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("--report must name a regular file: %s", path)
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, reportPathError(path, err)
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".preflight-*")
	return f, reportPathError(path, err)
}

func checkReportPath(path string) error {
	f, err := reservePreflightReport(path)
	if err != nil {
		return err
	}
	return errors.Join(reportPathError(path, f.Close()), reportPathError(path, os.Remove(f.Name())))
}

// Replacing an existing file atomically also replaces permissive old modes.
func writePreflightReport(path string, r *report.Report) error {
	raw, err := report.JSON(r)
	if err != nil {
		return reportPathError(path, err)
	}
	f, err := reservePreflightReport(path)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write(raw)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return reportPathError(path, err)
	}
	return reportPathError(path, os.Rename(f.Name(), path))
}

func preflightHint(guide, section string) string {
	const prefix = "docs/overview/release-notes/"
	if section == "" || !strings.HasPrefix(guide, prefix) || !strings.HasSuffix(guide, "-upgrade.md") {
		return ""
	}
	name := strings.TrimSuffix(strings.TrimPrefix(guide, prefix), ".md")
	if strings.ContainsAny(name, "/\\?#") {
		return ""
	}
	return "https://docs.nvidia.com/nvcf/dev/release-notes/" + strings.ReplaceAll(name, ".", "-") + "#" + section
}

func preflightEvents(ctx context.Context, w io.Writer, r *report.Report, reportErr error) error {
	sink := progress.NewJSONLRenderer(w)
	defer func() { _ = sink.Close() }()
	if r == nil {
		r = &report.Report{}
	}
	for _, res := range r.Results {
		level := severity.Error
		if res.Status == report.Satisfied {
			level = severity.Info
		}
		ev := progress.CheckCompleted{
			Category: res.Group, ID: res.ID, Cluster: res.Cluster,
			Status: string(res.Status), Passed: res.Status == report.Satisfied, Severity: level,
			Message: res.Summary, Detail: strings.Join(res.Observations, "; "),
			HintURL: preflightHint(r.GuidePage, res.Guide), Remedy: res.Remedy,
		}
		if err := sink.Emit(ctx, ev); err != nil {
			return err
		}
	}
	s, f, u := r.Counts()
	status, verdict := "satisfied", "ok"
	switch r.ExitCode() {
	case 2:
		status, verdict = "failed", "failed"
	case 4:
		status, verdict = "unknown", "unknown"
	}
	if reportErr != nil {
		if err := sink.Emit(ctx, progress.LogLine{Stream: "stderr", Source: "preflight", Line: reportErr.Error()}); err != nil {
			return err
		}
		verdict = "failed"
		if len(r.Results) == 0 {
			status = ""
		}
	}
	return sink.Emit(ctx, progress.Final{
		Success: reportErr == nil && r.ExitCode() == 0, Status: status, Verdict: verdict,
		TotalChecks: len(r.Results), PassedCount: s, FailedCount: f, UnknownCount: u,
		Duration: r.FinishedAt.Sub(r.StartedAt),
	})
}
