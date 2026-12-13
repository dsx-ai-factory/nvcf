// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	_ "embed"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"
)

// A tool's output that an error or a log quotes is bounded where it is
// collected (toolOutput, runBounded) and quoted as its redacted head
// (quoteOutput, redactHead): whole, it costs the redactor seconds a MiB
// on every sink the error reaches. This fails on a source file of the
// package that collects a tool's whole output (CombinedOutput) or quotes
// one unbounded, but for the uses listed, which quote nothing.
func TestGuardToolOutputIsBounded(t *testing.T) {
	allowed := map[string]string{
		"bundle_tools.go:CombinedOutput":      "CRIU's --help, parsed for its flags, never quoted",
		"restored_stacks.go:CombinedOutput":   "py-spy's stacks, written to the restore's stacks file, never quoted",
		"checkpoint.go:a tool's whole output": "nvidia-smi's GPU list, split into lines and parsed, never quoted",
	}
	bad := []struct {
		name string
		re   *regexp.Regexp
	}{
		{"CombinedOutput", regexp.MustCompile(`\.CombinedOutput\(\)`)},
		{"an unbounded quote of a tool's output", regexp.MustCompile(`\b(Errorf|WithField|WithFields|Warn|Info|Error)\(.*(TrimSpace\(string\((out|output|b|log|stderr)\)\)|stderr\.String\(\)|string\((out|output)\)\))`)},
		// An error's arguments can wrap onto the next lines.
		{"a tool's whole output", regexp.MustCompile(`TrimSpace\(string\((out|output|stderr)\)\)`)},
		{"a whole file read into a log's tail", regexp.MustCompile(`tailOfText\(string\(\w+\)`)},
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range guardToolOutput(f, b) {
			if _, ok := allowed[f+":"+v.what]; !ok {
				t.Errorf("%s: %s", v.at, v.what)
			}
		}
		for i, line := range strings.Split(string(b), "\n") {
			// What is quoted through quoteOutput or redactHead is bounded
			// and redacted there; the rest of the line is not.
			line = withoutCalls(line, "quoteOutput(", "redactHead(")
			for _, r := range bad {
				if !r.re.MatchString(line) {
					continue
				}
				if _, ok := allowed[f+":"+r.name]; ok {
					continue
				}
				if r.name == "a whole file read into a log's tail" && (f == "restore_v2.go" && strings.Contains(line, "tailOfText(string(b), 8)") ||
					f == "checkpoint_v2.go" && (strings.Contains(line, "tailOfText(string(b), n)") || strings.Contains(line, "tailOfText(string(head)+string(fromLineStart(tail)), n)"))) {
					continue // bounded: readTail's tail (restoreLogTail), tailOfFile's windows
				}
				t.Errorf("%s:%d: %s: %s", f, i+1, r.name, strings.TrimSpace(line))
			}
		}
	}
}

// guardFinding is a use of a tool's output guardToolOutput reports: at
// is its file:line, what its kind.
type guardFinding struct{ at, what string }

// guardSinks are the calls that put their arguments into an error or a
// log; guardBounds, those that bound and redact what they quote.
var (
	guardSinks = map[string]bool{"Errorf": true, "Sprintf": true, "New": true, "WithField": true, "WithFields": true,
		"Warn": true, "Warnf": true, "Warning": true, "Warningf": true, "Info": true, "Infof": true, "Error": true,
		"Debug": true, "Debugf": true, "Print": true, "Printf": true, "Println": true, "Wrap": true, "Wrapf": true,
		"Errorln": true, "Warnln": true, "Warningln": true, "Infoln": true, "Debugln": true}
	guardBounds = map[string]bool{"quoteOutput": true, "redactHead": true, "quote": true, "len": true, "cap": true}
)

// guardToolOutput reads a source file of the package as Go and reports,
// in each function:
//   - CombinedOutput, called or taken as a method value (run :=
//     cmd.CombinedOutput), and Output taken as one;
//   - a tool's whole output used in an error or a log (guardSinks) other
//     than through quoteOutput or redactHead: what Output or
//     CombinedOutput returned, a bytes.Buffer or strings.Builder set as
//     a command's Stdout or Stderr (also inside a writer that wraps it),
//     and string(x), TrimSpace(x), x.String() and x.Bytes() of one, under
//     any name.
func guardToolOutput(name string, src []byte) []guardFinding {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, 0)
	if err != nil {
		return []guardFinding{{name, "unparsable: " + err.Error()}}
	}
	var found []guardFinding
	at := func(n ast.Node) string { p := fset.Position(n.Pos()); return p.Filename + ":" + itoa(p.Line) }
	selName := func(e ast.Expr) string {
		if s, ok := e.(*ast.SelectorExpr); ok {
			return s.Sel.Name
		}
		if id, ok := e.(*ast.Ident); ok {
			return id.Name
		}
		return ""
	}
	isBufType := func(e ast.Expr) bool {
		s, ok := e.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		x, ok := s.X.(*ast.Ident)
		return ok && (x.Name == "bytes" && s.Sel.Name == "Buffer" || x.Name == "strings" && s.Sel.Name == "Builder")
	}
	newBuf := func(e ast.Expr) bool {
		if u, ok := e.(*ast.UnaryExpr); ok {
			e = u.X
		}
		switch v := e.(type) {
		case *ast.CompositeLit:
			return isBufType(v.Type)
		case *ast.CallExpr:
			return selName(v.Fun) == "new" && len(v.Args) == 1 && isBufType(v.Args[0])
		}
		return false
	}
	// isOutputCall is whether e is a call of a cmd's Output or
	// CombinedOutput.
	isOutputCall := func(e ast.Expr) bool {
		c, ok := e.(*ast.CallExpr)
		return ok && (selName(c.Fun) == "Output" || selName(c.Fun) == "CombinedOutput")
	}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		// bufs and tainted are keyed by binding (guardKey), so that a name
		// declared again in an inner block is another value.
		bufs, tainted, called := map[any]bool{}, map[any]bool{}, map[ast.Expr]bool{}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.CallExpr:
				called[v.Fun] = true
			case *ast.ValueSpec:
				if v.Type != nil && isBufType(v.Type) {
					for _, id := range v.Names {
						bufs[guardKey(id)] = true
					}
				}
			case *ast.AssignStmt:
				for i, r := range v.Rhs {
					if i < len(v.Lhs) && newBuf(r) {
						bufs[guardKey(v.Lhs[i])] = true
					}
				}
			}
			return true
		})
		// refs reports whether e names a tainted value outside a bounding
		// call.
		var refs func(e ast.Node) bool
		refs = func(e ast.Node) bool {
			hit := false
			ast.Inspect(e, func(n ast.Node) bool {
				if hit {
					return false
				}
				if c, ok := n.(*ast.CallExpr); ok && guardBounds[selName(c.Fun)] {
					return false
				}
				if id, ok := n.(*ast.Ident); ok && tainted[guardKey(id)] {
					hit = true
				}
				return true
			})
			return hit
		}
		// direct is whether e is a tainted value as it is, converted, or
		// trimmed.
		var direct func(e ast.Expr) bool
		direct = func(e ast.Expr) bool {
			switch v := e.(type) {
			case *ast.Ident:
				return tainted[guardKey(v)]
			case *ast.ParenExpr:
				return direct(v.X)
			case *ast.CallExpr:
				switch selName(v.Fun) {
				case "string", "TrimSpace", "TrimRight", "TrimLeft", "Trim":
					return len(v.Args) > 0 && direct(v.Args[0])
				case "String", "Bytes":
					if s, ok := v.Fun.(*ast.SelectorExpr); ok {
						return direct(s.X)
					}
				}
			}
			return false
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.SelectorExpr:
				switch v.Sel.Name {
				case "CombinedOutput":
					found = append(found, guardFinding{at(v), "CombinedOutput"})
				case "Output":
					if !called[ast.Expr(v)] {
						found = append(found, guardFinding{at(v), "Output as a method value"})
					}
				}
			case *ast.AssignStmt:
				for i, l := range v.Lhs {
					if s, ok := l.(*ast.SelectorExpr); ok && (s.Sel.Name == "Stdout" || s.Sel.Name == "Stderr") {
						r := v.Rhs[min(i, len(v.Rhs)-1)]
						ast.Inspect(r, func(n ast.Node) bool {
							if id, ok := n.(*ast.Ident); ok && bufs[guardKey(id)] {
								tainted[guardKey(id)] = true
							}
							return true
						})
					}
				}
				if len(v.Rhs) == 1 && len(v.Lhs) > 0 && isOutputCall(v.Rhs[0]) {
					tainted[guardKey(v.Lhs[0])] = true
				}
			case *ast.ValueSpec: // var out, err = cmd.Output()
				if len(v.Values) == 1 && len(v.Names) > 0 && isOutputCall(v.Values[0]) {
					tainted[guardKey(v.Names[0])] = true
				}
			}
			return true
		})
		for range 4 { // what is derived from a tainted value, directly
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch a := n.(type) {
				case *ast.AssignStmt:
					for i, r := range a.Rhs {
						if i < len(a.Lhs) && direct(r) {
							tainted[guardKey(a.Lhs[i])] = true
						}
					}
				case *ast.ValueSpec:
					for i, r := range a.Values {
						if i < len(a.Names) && direct(r) {
							tainted[guardKey(a.Names[i])] = true
						}
					}
				}
				return true
			})
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || !guardSinks[selName(c.Fun)] {
				return true
			}
			for _, a := range c.Args {
				if refs(a) {
					found = append(found, guardFinding{at(a), "a tool's whole output quoted"})
				}
			}
			return true
		})
	}
	sort.Slice(found, func(i, j int) bool { return found[i].at < found[j].at })
	return found
}

// guardKey is what guardToolOutput keys a value by: a variable's binding
// (the parser's resolution of a name declared in the file), else its name
// (a field, x.out, or a name declared elsewhere).
func guardKey(e ast.Expr) any {
	switch v := e.(type) {
	case *ast.Ident:
		if v.Obj != nil {
			return v.Obj
		}
		return v.Name
	case *ast.SelectorExpr:
		return v.Sel.Name
	}
	return ""
}

// withoutCalls is line without the calls to the functions named (with
// their opening parenthesis), arguments and all, as far as the line holds
// them.
func withoutCalls(line string, names ...string) string {
	for _, n := range names {
		for {
			i := strings.Index(line, n)
			if i < 0 {
				break
			}
			depth, j := 1, i+len(n)
			for ; j < len(line) && depth > 0; j++ {
				switch line[j] {
				case '(':
					depth++
				case ')':
					depth--
				}
			}
			line = line[:i] + line[j:]
		}
	}
	return line
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

//go:embed testdata/guard_mutants.go.txt
var guardMutants []byte

// Every unbounded shape in testdata/guard_mutants.go.txt (one function
// each, from review) is caught: by guardToolOutput or by the line rules.
func TestGuardCatchesItsMutants(t *testing.T) {
	hit := map[string]bool{}
	lines := strings.Split(string(guardMutants), "\n")
	fn := func(line int) string {
		for i := line - 1; i >= 0; i-- {
			if strings.HasPrefix(lines[i], "func ") {
				return strings.Fields(lines[i])[1]
			}
		}
		return ""
	}
	for _, v := range guardToolOutput("guard_mutants.go", guardMutants) {
		var n int
		for _, c := range v.at[strings.LastIndex(v.at, ":")+1:] {
			n = n*10 + int(c-'0')
		}
		hit[fn(n)[:4]] = true
	}
	for i := 1; i <= 9; i++ {
		if name := "zzM" + itoa(i); !hit[name] {
			t.Errorf("%s is not caught", name)
		}
	}
	if got := guardToolOutput("ok.go", []byte(`package agent
func ok(cmd *exec.Cmd) error {
	out := toolOutput()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("x: %w (%s)", err, out.quote())
	}
	b, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("x: %w", err)
	}
	var q = quoteOutput(b)
	return parse(b, len(b), q)
}
`)); len(got) != 0 {
		t.Errorf("guardToolOutput reports a bounded use: %v", got)
	}
	// A name declared again in an inner block is another value: its use
	// is not the tool's output, and the output's own use still is.
	got := guardToolOutput("shadow.go", []byte(`package agent
func shadow(cmd *exec.Cmd) error {
	out, err := cmd.Output()
	if err == nil {
		out := "done"
		log.Debug(out)
	}
	log.Debug(out)
	return err
}
`))
	if len(got) != 1 || got[0].at != "shadow.go:8" {
		t.Errorf("guardToolOutput on a shadowed name: %v; want only shadow.go:8", got)
	}
}

// tailOfFile reads only the start and the end of a log: a 32 MiB log
// costs about its windows, not its size.
func TestTailOfFileReadsOnlyItsWindow(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dump.log")
	body := "(00.0) Error (criu/cr-dump.c:9): the first error\n" + strings.Repeat("(00.000001) filler line of a long CRIU log\n", (32<<20)/43) + "(00.1) Error (criu/cr-dump.c:1): the last error\n(00.2) Dumping FAILED.\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	got := tailOfFile(p, 6)
	runtime.ReadMemStats(&after)
	// Its windows (128 KiB) are redacted whole, which allocates a few MiB
	// whatever the log's size; a whole read is at least the log's 32 MiB.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Errorf("tailOfFile of a 32 MiB log allocated %d bytes", alloc)
	}
	if !strings.Contains(got, "Dumping FAILED") || !strings.Contains(got, "the last error") || !strings.Contains(got, "first errors: (00.0) Error (criu/cr-dump.c:9): the first error") {
		t.Errorf("tailOfFile = %q", got)
	}
	if got := tailOfFile(filepath.Join(t.TempDir(), "none.log"), 6); got != "(no none.log)" {
		t.Errorf("tailOfFile of no file = %q", got)
	}
	small := filepath.Join(t.TempDir(), "small.log")
	if err := os.WriteFile(small, []byte("one\ntwo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := tailOfFile(small, 6); !strings.Contains(got, "one") || !strings.Contains(got, "two") {
		t.Errorf("tailOfFile of a short log = %q", got)
	}
}

// A first error that is a YAML block scalar's value line is redacted with
// its key: the content is redacted whole before its lines are chosen.
func TestTailOfTextRedactsWithContext(t *testing.T) {
	log := "(00.0) config:\npassword: |\n  (00.1) Error (criu/x.c:1): QzBlockSecret\n" +
		strings.Repeat("(00.2) filler\n", 20) + "(00.3) Dumping FAILED.\n"
	if got := tailOfText(log, 6); strings.Contains(got, "QzBlockSecret") || !strings.Contains(got, "Dumping FAILED") {
		t.Errorf("tailOfText = %q", got)
	}
}

// A log whose first window holds no whole line drops it: no part of a
// line is joined to the tail.
func TestTailOfFileDropsAHeadWithNoWholeLine(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dump.log")
	body := "(00.0) Error (criu/x.c:1): " + strings.Repeat("x", 3*tailOfFileWindow) + "QzHeadEnd\n" + strings.Repeat("(00.1) filler\n", 10000) + "(00.2) Dumping FAILED.\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := tailOfFile(p, 6); strings.Contains(got, "xxx") || !strings.Contains(got, "Dumping FAILED") {
		t.Errorf("tailOfFile = %q", got[:min(len(got), 200)])
	}
}

// A tool that writes 32 MiB to stderr and fails costs its bound, not its
// output: the GPU probe and the gpushare tool's runner collect a bounded
// tail, and the error still ends with the tool's last line.
func TestToolRunnersBoundTheirOutput(t *testing.T) {
	tool := filepath.Join(t.TempDir(), "tool")
	script := "#!/bin/sh\nhead -c 33554432 /dev/zero | tr '\\0' 'x' | fold -w 100 >&2\necho 'last: QzLastLine' >&2\nexit 3\n"
	if err := os.WriteFile(tool, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	// runTool keeps toolOutputMax (4 MiB) of each stream, which its
	// failure summary reads: about 50 MiB, whatever the output's size.
	measure := func(name string, bound uint64, run func() error) {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		err := run()
		runtime.ReadMemStats(&after)
		if alloc := after.TotalAlloc - before.TotalAlloc; alloc > bound {
			t.Errorf("%s: a 32 MiB stderr allocated %d bytes", name, alloc)
		}
		if err == nil || !strings.Contains(err.Error(), "QzLastLine") {
			t.Errorf("%s: error = %v", name, err)
		}
	}
	measure("runGPUProbe", 8<<20, func() error { _, err := runGPUProbe(context.Background(), tool, "lib", "GPU-0"); return err })
	measure("runTool", 80<<20, func() error {
		_, err := runTool(exec.CommandContext(context.Background(), tool), []string{"x"})
		return err
	})

	w := &tailWriter{max: 8}
	for _, p := range []string{"ab\n", "cdefgh\n", "ijklmnopq\n", "rs"} {
		if n, err := w.Write([]byte(p)); n != len(p) || err != nil {
			t.Fatalf("Write = %d, %v", n, err)
		}
	}
	if got := w.String(); got != "…\nrs" || !w.dropped() {
		t.Errorf("tailWriter = %q, dropped %v", got, w.dropped())
	}
	if w := (&tailWriter{max: 8}); func() bool { _, _ = w.Write([]byte("short\n")); return w.dropped() || w.String() != "short\n" }() {
		t.Errorf("tailWriter of a short output = %q", w.String())
	}
}
