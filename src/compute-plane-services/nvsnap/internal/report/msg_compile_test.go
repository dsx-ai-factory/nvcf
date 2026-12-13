// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package report_test

// A string variable, an error's text or a struct literal cannot become a
// report.Safe: the compiler refuses them. Each snippet is built with the
// go tool in a package inside this module (internal/ is importable only
// from within it); each must fail for the reason named, and the control,
// constants only, must build.

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildSnippet(t *testing.T, body string) (string, error) {
	t.Helper()
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool (a sandboxed run): the compile checks need it")
	}
	dir, err := os.MkdirTemp(".", "snippet")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	src := `package snippet

import (
	"errors"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

var _ = errors.New

func F() report.Safe {
` + body + `
}
`
	if err := os.WriteFile(filepath.Join(dir, "snippet.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(gobin, "build", "./"+filepath.Base(dir)) //nolint:gosec // the go tool on a snippet the test wrote
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestMsg_RefusesAnythingButAConstant(t *testing.T) {
	for _, c := range []struct{ name, body, why string }{
		{"string variable", `s := "x"
	return report.Msg(s)`, "cannot use s"},
		{"error text", `return report.Msg(errors.New("x").Error())`, "cannot use"},
		{"string typed constant", `const s string = "x"
	return report.Msg(s)`, "cannot use s"},
		{"struct literal", `return report.Safe{s: "x"}`, "unexported field s"},
		{"conversion", `return report.Safe(struct{ s string }{"x"})`, "cannot convert"},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, err := buildSnippet(t, c.body)
			if err == nil {
				t.Fatalf("it built: a %s became a report.Safe", c.name)
			}
			if !strings.Contains(out, c.why) {
				t.Errorf("it failed, but not for %q:\n%s", c.why, out)
			}
		})
	}
}

func TestMsg_TakesConstants(t *testing.T) {
	out, err := buildSnippet(t, `const fixed = "the agent's own words"
	return report.Join(report.Msg(fixed), report.Msg("a literal"), report.Int(3))`)
	if err != nil {
		t.Fatalf("constants did not build:\n%s", out)
	}
}
