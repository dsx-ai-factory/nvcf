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
	"maps"
	"os"
	"path/filepath"
	"slices"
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
			recordLiterals := recordMapLiterals(fn.Body)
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
				case *ast.CompositeLit:
					// A record's Data built at once, as a map literal: its
					// free-text keys and evidence keys.
					if !recordLiterals[x] {
						return true
					}
					for _, el := range x.Elts {
						kv, ok := el.(*ast.KeyValueExpr)
						if !ok {
							continue
						}
						if id, ok := kv.Key.(*ast.Ident); ok && strings.HasSuffix(id.Name, "EvidenceKey") {
							bad(kv, "evidence written outside putEvidence: "+id.Name)
						}
						lit, ok := kv.Key.(*ast.BasicLit)
						if !ok || lit.Kind != token.STRING {
							continue
						}
						if key, _ := strconv.Unquote(lit.Value); recordTextKeys[key] && !isCallTo(kv.Value, "recordText") {
							if _, lit := kv.Value.(*ast.BasicLit); !lit {
								bad(kv, "record text "+key+" initialized without recordText")
							}
						}
					}
				case *ast.CallExpr:
					if isCallTo(x, "truncate") && len(x.Args) == 2 && isIdent(x.Args[1], "groupReasonMax") && name != "recordText" {
						bad(x, "record text bounded without recordText")
					}
					if isCallTo(x, "truncate") && len(x.Args) == 2 && !isIdent(x.Args[1], "groupReasonMax") && !redactingHeads[name] {
						bad(x, "text cut before it is redacted: truncate outside "+strings.Join(slices.Sorted(maps.Keys(redactingHeads)), ", "))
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
			if name == "New" && fn.Recv == nil && !agentLogFromFactory(fn.Body) {
				bad(fn, "New does not give the Agent (its log field) the logger newAgentLogger built")
			}
			if name == "newAgentLogger" && !callsSelector(fn.Body, "redact", "NewLogger") {
				bad(fn, "newAgentLogger does not use redact.NewLogger")
			}
			if name == "newAgentLogger" && !(callsSelector(fn.Body, "redact", "Install") && callsSelector(fn.Body, "logrus", "StandardLogger")) {
				bad(fn, "newAgentLogger does not make the standard logger redact (redact.Install(logrus.StandardLogger()))")
			}
			if tailCutters[name] && fn.Recv == nil && !callsSelector(fn.Body, "redact", "String") && !callsRedactingHelper(fn.Body, name) {
				bad(fn, name+" cuts text without redacting it first")
			}
			if byteCutters[name] && !calls(fn.Body, "fromLineStart") {
				bad(fn, name+" keeps the partial line it cut: it does not call fromLineStart")
			}
		}
	}
	return out
}

// tailCutters cut text that reaches a sink (a tool's or CRIU's output
// tail, a record's middle. Each redacts before it cuts, since a cut (or the
// join of the lines it keeps) can hide a secret from the redactor.
var tailCutters = map[string]bool{"lastLines": true, "tailOfText": true, "toolFailures": true, "redactLines": true, "redactHead": true, "boundLogTail": true, "lastBytes": true, "truncateMiddle": true}

// redactingHeads may cut text with truncate: each redacts first, or cuts
// text already redacted (recordText, truncateMiddle), or redacts a window
// past the cut first (redactHead). Anywhere else a cut can split a secret
// past recognition before it is redacted.
var redactingHeads = map[string]bool{"recordText": true, "redactHead": true, "truncateMiddle": true}

// byteCutters keep a log's or a tool's output's last bytes, so their first
// line can be the end of one whose start (a secret's key) they cut off:
// each drops that line (fromLineStart), so that the redactor sees whole
// lines only.
var byteCutters = map[string]bool{"readTail": true, "boundOutput": true, "lastBytes": true}

// callsRedactingHelper reports whether body (of function name) calls a
// helper that redacts what it keeps, itself held to that by the guard.
func callsRedactingHelper(body ast.Node, name string) bool {
	for _, h := range []string{"redactLines", "redactHead", "lastBytes"} {
		if h != name && calls(body, h) {
			return true
		}
	}
	return false
}

func isIdent(e ast.Expr, name string) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == name
}

func isCallTo(e ast.Expr, name string) bool {
	c, ok := e.(*ast.CallExpr)
	return ok && isIdent(c.Fun, name)
}

// recordMapLiterals are body's map literals that are a group record's
// data: a ConfigMap's Data field, a value assigned to x.Data, or a map
// bound to d or data, the names record code gives it. (Other maps, such
// as an HTTP reply's or logrus.Fields, are not records.)
func recordMapLiterals(body ast.Node) map[*ast.CompositeLit]bool {
	out := map[*ast.CompositeLit]bool{}
	mapLit := func(e ast.Expr) {
		if cl, ok := e.(*ast.CompositeLit); ok {
			if _, ok := cl.Type.(*ast.MapType); ok {
				out[cl] = true
			}
		}
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.KeyValueExpr:
			if isIdent(x.Key, "Data") {
				mapLit(x.Value)
			}
		case *ast.AssignStmt:
			if len(x.Lhs) != len(x.Rhs) {
				return true
			}
			for i, l := range x.Lhs {
				switch lv := l.(type) {
				case *ast.SelectorExpr:
					if lv.Sel.Name == "Data" {
						mapLit(x.Rhs[i])
					}
				case *ast.Ident:
					if lv.Name == "d" || lv.Name == "data" {
						mapLit(x.Rhs[i])
					}
				}
			}
		}
		return true
	})
	return out
}

// agentLogFromFactory is whether body builds an Agent literal whose log
// field is newAgentLogger's logger: the call itself, or a variable only
// ever assigned from it.
func agentLogFromFactory(body ast.Node) bool {
	fromFactory, other := map[string]bool{}, map[string]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == len(as.Rhs) {
			for i, l := range as.Lhs {
				if id, ok := l.(*ast.Ident); ok {
					if isCallTo(as.Rhs[i], "newAgentLogger") {
						fromFactory[id.Name] = true
					} else {
						other[id.Name] = true
					}
				}
			}
		}
		return true
	})
	found, ok := false, true
	ast.Inspect(body, func(n ast.Node) bool {
		cl, isLit := n.(*ast.CompositeLit)
		if !isLit || !isIdent(cl.Type, "Agent") {
			return true
		}
		for _, el := range cl.Elts {
			if kv, isKV := el.(*ast.KeyValueExpr); isKV && isIdent(kv.Key, "log") {
				found = true
				id, isID := kv.Value.(*ast.Ident)
				ok = ok && (isCallTo(kv.Value, "newAgentLogger") || (isID && fromFactory[id.Name] && !other[id.Name]))
			}
		}
		return true
	})
	return found && ok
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
func New() { _ = logrus.New(); _ = newAgentLogger(); _ = &Agent{log: other} }
func newAgentLogger() { _ = logrus.New() }
func lastLines(s string, n int) string { return s }
func record(cm *ConfigMap, err error) {
	cm.Data = map[string]string{"reason": err.Error(), "state": "failed", groupRestoreEvidenceKey: ""}
}
func fine(cm *ConfigMap, err error) (map[string]string, logrus.Fields) {
	data := map[string]string{"reason": recordText(err.Error()), "lastStall": "x"}
	_ = &ConfigMap{Data: data}
	return map[string]string{"reason": err.Error()}, logrus.Fields{"reason": err.Error()}
}
func boundOutput(s string) string { return s }
func readTail(r io.Reader, max int) ([]byte, error) { return nil, nil }
func marker(s string) string { return truncate(s, 64) }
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
		"New does not give the Agent (its log field) the logger newAgentLogger built",
		"bypass.go:15:30: record text reason initialized without recordText",
		"bypass.go:15:72: evidence written outside putEvidence",
		"newAgentLogger does not use redact.NewLogger",
		"lastLines cuts text without redacting it first",
		"boundOutput keeps the partial line it cut: it does not call fromLineStart",
		"readTail keeps the partial line it cut: it does not call fromLineStart",
		"text cut before it is redacted: truncate outside recordText, redactHead, truncateMiddle",
		"newAgentLogger does not make the standard logger redact (redact.Install(logrus.StandardLogger()))",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("guard missed %q; got:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "\n") + 1; n != 15 {
		t.Errorf("guard reported %d violations, want 15 (fields and literals and recordText are allowed):\n%s", n, got)
	}
}
