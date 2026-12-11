// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A guard, not a reminder: every sink of a failure's text is written
// through internal/redact, and this test fails the build when code writes
// one around it. The sinks and their only writers:
//
//   - evidence on a group record: putEvidence (it takes a redact.Record);
//   - a group record's failure text (reason, failure, stall, ...):
//     recordText, the only bound by groupReasonMax;
//   - Kubernetes events: Agent.event;
//   - the agent's log: newAgentLogger, which New must use.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// recordTextKeys are the group record's free-text keys written as string
// literals.
var recordTextKeys = map[string]bool{"reason": true, "previousReason": true, "lastStall": true}

// redactGuardViolations lists where files write a sink around its writer.
func redactGuardViolations(fset *token.FileSet, files []*ast.File) []string {
	var out []string
	bad := func(n ast.Node, what string) {
		out = append(out, fset.Position(n.Pos()).String()+": "+what)
	}
	for _, f := range files {
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					for i, lhs := range x.Lhs {
						ix, ok := lhs.(*ast.IndexExpr)
						if !ok {
							continue
						}
						if id, ok := ix.Index.(*ast.Ident); ok && strings.HasSuffix(id.Name, "EvidenceKey") && name != "putEvidence" {
							bad(x, "evidence written outside putEvidence: "+id.Name)
						}
						lit, ok := ix.Index.(*ast.BasicLit)
						if !ok || lit.Kind != token.STRING {
							continue
						}
						key, _ := strconv.Unquote(lit.Value)
						if m, ok := ix.X.(*ast.Ident); !recordTextKeys[key] || (ok && m.Name == "fields") {
							continue // fields: logrus.Fields, redacted by the logger
						}
						rhs := x.Rhs[0]
						if len(x.Rhs) == len(x.Lhs) {
							rhs = x.Rhs[i]
						}
						if !isCallTo(rhs, "recordText") {
							if _, lit := rhs.(*ast.BasicLit); !lit {
								bad(x, "record text "+key+" written without recordText")
							}
						}
					}
				case *ast.CallExpr:
					if isCallTo(x, "truncate") && len(x.Args) == 2 && isIdent(x.Args[1], "groupReasonMax") && name != "recordText" {
						bad(x, "record text bounded without recordText")
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && strings.Contains(sel.Sel.Name, "Event") {
						if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "events" && name != "event" {
							bad(x, "Kubernetes event recorded outside Agent.event")
						}
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && isIdent(sel.X, "logrus") && sel.Sel.Name == "New" && name == "New" {
						bad(x, "New builds its logger without newAgentLogger")
					}
				}
				return true
			})
			if name == "New" && fn.Recv == nil && !calls(fn.Body, "newAgentLogger") {
				bad(fn, "New does not build its logger with newAgentLogger")
			}
			if name == "newAgentLogger" && !callsSelector(fn.Body, "redact", "NewLogger") {
				bad(fn, "newAgentLogger does not use redact.NewLogger")
			}
		}
	}
	return out
}

func isIdent(e ast.Expr, name string) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == name
}

func isCallTo(e ast.Expr, name string) bool {
	c, ok := e.(*ast.CallExpr)
	return ok && isIdent(c.Fun, name)
}

func calls(body ast.Node, name string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok && isIdent(c.Fun, name) {
			found = true
		}
		return !found
	})
	return found
}

func callsSelector(body ast.Node, pkg, name string) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok {
			if sel, ok := c.Fun.(*ast.SelectorExpr); ok && isIdent(sel.X, pkg) && sel.Sel.Name == name {
				found = true
			}
		}
		return !found
	})
	return found
}

// The agent's own code writes every sink through its writer.
func TestRedactGuard_AgentWritesSinksThroughRedact(t *testing.T) {
	fset := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var files []*ast.File
	sawNew := false
	for _, p := range paths {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		src, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, p, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
		sawNew = sawNew || strings.Contains(string(src), "func newAgentLogger(")
	}
	if !sawNew {
		t.Fatal("newAgentLogger is gone: the agent's logger must redact")
	}
	for _, v := range redactGuardViolations(fset, files) {
		t.Error(v)
	}
}

// The guard catches each way around a writer.
func TestRedactGuard_CatchesEachBypass(t *testing.T) {
	src := `package agent
func bypass(d map[string]string, fields map[string]any, a *Agent, s string) {
	d[groupCaptureEvidenceKey] = s
	d["reason"] = s
	d["state"], d["lastStall"] = "x", truncate(s, groupReasonMax)
	a.events.Eventf(nil, "", "", "%s", s)
	fields["reason"] = s
	d["reason"] = "a literal"
	d["reason"] = recordText(s)
}
func New() { _ = logrus.New() }
func newAgentLogger() { _ = logrus.New() }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "bypass.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(redactGuardViolations(fset, []*ast.File{f}), "\n")
	for _, want := range []string{
		"bypass.go:3:2: evidence written outside putEvidence",
		"bypass.go:4:2: record text reason written without recordText",
		"bypass.go:5:2: record text lastStall written without recordText",
		"bypass.go:5:36: record text bounded without recordText",
		"bypass.go:6:2: Kubernetes event recorded outside Agent.event",
		"New builds its logger without newAgentLogger",
		"New does not build its logger with newAgentLogger",
		"newAgentLogger does not use redact.NewLogger",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("guard missed %q; got:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "\n") + 1; n != 8 {
		t.Errorf("guard reported %d violations, want 8 (fields and literals and recordText are allowed):\n%s", n, got)
	}
}
