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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"nvcf-cli/internal/selfhosted"
)

// Command describes a local version query or a template render.
type Command struct {
	Name                    string
	Args, Env               []string
	Dir, EnvName, OutputDir string
}
type Runner func(context.Context, Command) ([]byte, error)

var errUnavailable = errors.New("render evidence unavailable")

func RunLocal(ctx context.Context, c Command) ([]byte, error) {
	if _, err := exec.LookPath(c.Name); err != nil {
		return nil, exec.ErrNotFound
	}
	if c.Dir == "" {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return exec.CommandContext(ctx, c.Name, c.Args...).Output()
	}
	if _, err := exec.LookPath("helm"); err != nil {
		return nil, fmt.Errorf("%w: helm is not installed", errUnavailable)
	}
	var diag bytes.Buffer
	// OpenBao's bridge hook rejects a fresh install. Model the existing
	// release without asking Helm to contact the cluster or apply changes.
	err := selfhosted.Render(selfhosted.RenderOptions{
		Ctx: ctx, StackPath: c.Dir, Env: c.EnvName, ExtraEnv: c.Env,
		OutputDir: c.OutputDir, TemplateAsUpgrade: true, Stdout: io.Discard, Stderr: &diag,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %w", errUnavailable, ctx.Err())
		}
		return nil, &renderFailure{error: renderError(diag.Bytes(), err), detail: renderDetail(diag.Bytes(), err)}
	}
	return nil, nil
}

// Keep template locations out of the report. Only the private diagnostic
// file includes them. Reports can identify a required values key.
type renderFailure struct {
	error
	detail string
}

func (f *renderFailure) Unwrap() error { return f.error }

var templateLocation = regexp.MustCompile(`(?:^|[ (])([a-zA-Z0-9_.-]{1,128}/templates/[a-zA-Z0-9_./-]{1,200}:[0-9]{1,8}(?::[0-9]{1,8})?)\b`)

func renderDetail(diag []byte, cause error) string {
	detail := "helmfile template"
	var exit *exec.ExitError
	if errors.As(cause, &exit) {
		detail += fmt.Sprintf(" exited with code %d", exit.ExitCode())
	}
	if loc := templateLocation.FindSubmatch(diag); loc != nil {
		detail += " at " + string(loc[1])
	}
	return detail
}

// Extract a field name only from a chart's validation message. Do not copy
// the surrounding text, which may include interpolated credentials.
var requiredValue = regexp.MustCompile(`(?:^|[ (])(\.Values(?:\.[a-zA-Z_][a-zA-Z0-9_-]*)+)\)? (?:is )?required\b`)

// Helmfile can print credentials and complete manifests. Check explicit
// template failures before network terms such as a value named "timeout".
func renderError(diag []byte, cause error) error {
	text := strings.ToLower(string(diag))
	const prefix = "helmfile template failed: "
	switch {
	case strings.Contains(text, "overrides the highavailability sizing"):
		return errors.New(prefix + "a replica override in the secrets file overrides the highAvailability sizing")
	case strings.Contains(text, "execution error at"):
		_, message, _ := strings.Cut(string(diag), "execution error at")
		line, _, _ := strings.Cut(message, "\n")
		if field := requiredValue.FindStringSubmatch(line); field != nil && len(field[1]) <= 160 {
			return errors.New(prefix + field[1] + " is required")
		}
		return errors.New(prefix + "chart template rejected the supplied values")
	case strings.Contains(text, "yaml parse error"):
		return errors.New(prefix + "invalid YAML in chart output")
	case strings.Contains(text, "did not find expected"):
		return errors.New(prefix + "invalid YAML in the stack configuration")
	case strings.Contains(text, "template:"):
		return errors.New(prefix + "chart template evaluation failed")
	}
	for _, reason := range []string{"timeout", "deadline exceeded", "connection refused", "no such host", "unauthorized", "forbidden", "connection reset", "tls handshake", "network is unreachable", "x509:", "401 unauthorized", "403 forbidden"} {
		if strings.Contains(text, reason) {
			return fmt.Errorf("%w: chart access failed (%s)", errUnavailable, reason)
		}
	}
	for _, failure := range []struct{ match, message string }{
		{"failed to download", "chart download failed; check repository access and version"},
		{"chart not found", "chart not found in the configured repository"},
		{"no such file or directory", "a required values or chart file was not found"},
	} {
		if strings.Contains(text, failure.match) {
			return errors.New(prefix + failure.message)
		}
	}
	var exit *exec.ExitError
	if errors.As(cause, &exit) {
		return fmt.Errorf("helmfile template exited with code %d; check chart access and stack values", exit.ExitCode())
	}
	return errors.New("cannot run helmfile template; check executable and stack directory")
}
