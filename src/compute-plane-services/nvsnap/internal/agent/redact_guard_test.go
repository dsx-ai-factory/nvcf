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
//   - Kubernetes events: Agent.event, the only user of its recorder; an
//     event created directly carries a message redact.String made;
//   - the agent's log: newAgentLogger, which New must use; no logger is
//     built with logrus.New, and cmd/agent's main makes the standard
//     logger redact before it logs;
//   - HTTP error replies: every server's Handler is redactErrors(...);
//   - a ConfigMap patch carries metadata only (its data is a record's);
//   - a ConfigMap's data is written by its writers only (configMapWriters);
//   - no output of the process but the agent's logger: no logrus.Logger
//     literal, no standard library log, no fmt print to stdout or stderr
//     unless through redact.Writer;
//   - a span is named by a literal or a constant.
//
// And tenant text (tenant_text.go) reaches no sink: a pod's log is read by
// scanTenantLog only, which checks the pod's UID before and after the read
// and hands each line to countSignatures only; a termination's or an
// event's Message is read in tenant_text.go only (or as scanText's
// argument), save by the readers of nvsnap's own containers' and
// services' messages (ownMessageReaders); and the derived types that hold
// what is kept of it are made by their constructors only.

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
// literals; recordTextConsts, those written by a constant's name.
var (
	recordTextKeys   = map[string]bool{"reason": true, "previousReason": true, "lastStall": true}
	recordTextConsts = map[string]string{"groupGPUShareFailureKey": "gpushareFailure", "groupLastRestoreFailureKey": "lastRestoreFailure",
		"groupLastNodeRefusalKey": "lastNodeRefusal", "groupLastGPUFaultKey": "lastGPUFault"}
	// configMapWriters write a ConfigMap's data (cm.Data[k] = v) directly:
	// each writes a digest, a time, a count, nvsnap's own constants, or
	// recordText. Group records are written through their data map (d).
	configMapWriters = map[string]bool{"recordBundleDigest": true, "claimCompanionSlot": true, "markFailed": true,
		"markReconfigured": true, "endCachedirRank": true, "recordLearnedSpan": true}
	// ownMessageReaders read a Message that is nvsnap's own, or its
	// services': the etcd gateway's errors, a Job's or pod's condition set
	// by a controller, and the termination messages of nvsnap's own
	// containers (the model volume populator, the model cache's init, the
	// rails fetch).
	ownMessageReaders = map[string]bool{
		"identity_etcd_client.go:Error": true, "identity_etcd_client.go:postFrom": true, "identity_etcd_client.go:Grant": true,
		"identity_etcd_client.go:KeepAlive": true, "identity_etcd_client.go:Revoke": true,
		"modelvolume_controller.go:handleJob": true, "modelvolume_controller.go:failJob": true,
		"modelvolume_controller.go:jobPodLastWords": true, "modelvolume_controller.go:recordJobBytes": true,
		"node_model_cache.go:handlePod": true, "node_model_cache.go:countInit": true,
		"rails_fetch.go:podUnschedulable": true, "rails_fetch.go:terminationSummary": true,
	}
	// derivedMakers are the only makers of the derived types of
	// tenant_text.go from a value that is not a constant ("" for none).
	derivedMakers = map[string]string{"kubeName": "kubeNameOf", "kubeReason": "kubeReasonOf", "sigID": "", "word": ""}
)

// recordKey is a record key's name, when it is one of the free-text keys
// (a literal or a constant); and whether it is an evidence key.
func recordKey(e ast.Expr) (text string, evidence string) {
	switch k := e.(type) {
	case *ast.Ident:
		if strings.HasSuffix(k.Name, "EvidenceKey") {
			return "", k.Name
		}
		return recordTextConsts[k.Name], ""
	case *ast.BasicLit:
		if k.Kind != token.STRING {
			return "", ""
		}
		key, _ := strconv.Unquote(k.Value)
		if strings.HasSuffix(key, "Evidence") {
			return "", k.Value
		}
		if recordTextKeys[key] || slices.Contains(slices.Collect(maps.Values(recordTextConsts)), key) {
			return key, ""
		}
	}
	return "", ""
}

// redactGuardViolations lists where files write a sink around its writer.
func redactGuardViolations(fset *token.FileSet, files []*ast.File) []string {
	var out []string
	bad := func(n ast.Node, what string) {
		out = append(out, fset.Position(n.Pos()).String()+": "+what)
	}
	consts := map[string]bool{}
	for _, f := range files {
		for _, decl := range f.Decls {
			if gd, ok := decl.(*ast.GenDecl); ok && gd.Tok == token.CONST {
				for _, sp := range gd.Specs {
					for _, n := range sp.(*ast.ValueSpec).Names {
						consts[n.Name] = true
					}
				}
			}
		}
	}
	for _, f := range files {
		file := filepath.Base(fset.Position(f.Pos()).Filename)
		for _, im := range f.Imports {
			if im.Path.Value == `"log"` {
				bad(im.Path, "the standard library's log package, whose output nothing redacts")
			}
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			parents := parentsOf(fn.Body)
			recordLiterals := recordMapLiterals(fn.Body)
			configMapClients := assignedFrom(fn.Body, func(e ast.Expr) bool { return isSelectorCall(e, "ConfigMaps") })
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					for i, lhs := range x.Lhs {
						ix, ok := lhs.(*ast.IndexExpr)
						if !ok {
							continue
						}
						if sel, ok := ix.X.(*ast.SelectorExpr); ok && sel.Sel.Name == "Data" && !configMapWriters[name] {
							bad(x, "ConfigMap data written outside its writers (configMapWriters)")
						}
						key, evidence := recordKey(ix.Index)
						if evidence != "" && name != "putEvidence" {
							bad(x, "evidence written outside putEvidence: "+evidence)
						}
						if m, ok := ix.X.(*ast.Ident); key == "" || (ok && m.Name == "fields") {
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
					if sel, ok := x.Type.(*ast.SelectorExpr); ok && isIdent(sel.X, "logrus") && sel.Sel.Name == "Logger" {
						bad(x, "logger built without redact: a logrus.Logger literal (use redact.NewLogger)")
					}
					if isIdent(x.Type, "ourError") && name != "ourErr" {
						bad(x, "ourError made outside its constructor ourErr")
					}
					// An evidence UID is a pod's own (pod.UID): any other
					// value, a conversion from text above all, can be tenant
					// text under a derived type.
					if isIdent(x.Type, "logPointer") || isIdent(x.Type, "gpushareEvidence") {
						for _, el := range x.Elts {
							if kv, ok := el.(*ast.KeyValueExpr); ok && isIdent(kv.Key, "UID") {
								if sel, ok := ast.Unparen(kv.Value).(*ast.SelectorExpr); !ok || sel.Sel.Name != "UID" {
									bad(kv.Value, "evidence UID taken from other than a pod's own UID")
								}
							}
						}
					}
					if sel, ok := x.Type.(*ast.SelectorExpr); ok && isIdent(sel.X, "http") && sel.Sel.Name == "Server" && !handlerRedacts(x) {
						bad(x, "HTTP server whose error replies are not redacted (Handler: redactErrors(...))")
					}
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
						key, evidence := recordKey(kv.Key)
						if evidence != "" {
							bad(kv, "evidence written outside putEvidence: "+evidence)
						}
						if key != "" && !isCallTo(kv.Value, "recordText") {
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
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "GetLogs" && name != "scanTenantLog" {
						bad(x, "pod log read outside scanTenantLog")
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && isIdent(sel.X, "fmt") {
						to := ""
						if len(x.Args) > 0 {
							if s, ok := x.Args[0].(*ast.SelectorExpr); ok && isIdent(s.X, "os") {
								to = s.Sel.Name
							}
						}
						if strings.HasPrefix(sel.Sel.Name, "Print") || (strings.HasPrefix(sel.Sel.Name, "Fprint") && (to == "Stderr" || to == "Stdout")) {
							bad(x, "printed to the process's output without redact: fmt."+sel.Sel.Name)
						}
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Start" && isSelectorCall(sel.X, "Tracer") && len(x.Args) > 1 {
						_, lit := x.Args[1].(*ast.BasicLit)
						if id, isID := x.Args[1].(*ast.Ident); !lit && !(isID && consts[id.Name]) {
							bad(x, "span named at run time (its name must be a literal or a constant)")
						}
					}
					if id, ok := ast.Unparen(x.Fun).(*ast.Ident); ok && len(x.Args) == 1 {
						maker, derived := derivedMakers[id.Name]
						_, lit := x.Args[0].(*ast.BasicLit)
						if derived && !lit && (maker == "" || name != maker) {
							switch {
							case id.Name == "sigID":
								bad(x, "sigID made outside the catalogue")
							case maker == "":
								bad(x, id.Name+" made outside a constant")
							default:
								bad(x, id.Name+" made outside its constructor "+maker)
							}
						}
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && isIdent(sel.X, "logrus") && sel.Sel.Name == "New" {
						bad(x, "logger built without redact: logrus.New (use redact.NewLogger)")
					}
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "Create" || sel.Sel.Name == "Update" || sel.Sel.Name == "Patch") {
						if inner, ok := sel.X.(*ast.CallExpr); ok && isSelectorCall(inner, "Events") && !eventMessagesRedacted(fn.Body) {
							bad(x, "Kubernetes event created without redacting its message (redact.String)")
						}
						if sel.Sel.Name == "Patch" && len(x.Args) > 3 && (isSelectorCall(sel.X, "ConfigMaps") || configMapClients[identName(sel.X)]) && !metadataOnly(fn.Body, x.Args[3]) {
							bad(x, "ConfigMap patched with more than its metadata")
						}
					}
				case *ast.SelectorExpr:
					if x.Sel.Name == "events" && name != "event" {
						bad(x, "Kubernetes event recorder used outside Agent.event")
					}
					if x.Sel.Name == "Message" && file != "tenant_text.go" && !ownMessageReaders[file+":"+name] && !written(parents, x) && !isArgOf(parents, x, "scanText") {
						bad(x, "tenant text (a termination's or an event's Message) read outside tenant_text.go")
					}
				}
				return true
			})
			if name == "New" && fn.Recv == nil && !agentLogFromFactory(fn.Body) {
				bad(fn, "New does not give the Agent (its log field) the logger newAgentLogger built")
			}
			if name == "scanTenantLog" && !uidChecksBracketRead(fn.Body) {
				bad(fn, "scanTenantLog does not check the pod's UID before and after its read (samePod)")
			}
			if name == "scanTenantLog" {
				for _, v := range tenantBytesEscape(fn.Body, parents) {
					bad(v.n, v.what)
				}
			}
			if name == "main" && fn.Recv == nil && !(callsSelector(fn.Body, "redact", "Install") && callsSelector(fn.Body, "logrus", "StandardLogger")) {
				bad(fn, "main does not make the standard logger redact (redact.Install(logrus.StandardLogger()))")
			}
			if name == "main" && fn.Recv == nil && !(callsSelector(fn.Body, "redact", "Writer") && countCalls(fn.Body, "SetOutput") > 0) {
				bad(fn, "main does not redact the flag parser's output (flag.CommandLine.SetOutput(redact.Writer(...)))")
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
var tailCutters = map[string]bool{"lastLines": true, "tailOfText": true, "toolFailures": true, "redactLines": true, "redactHead": true, "truncateMiddle": true}

// redactingHeads may cut text with truncate: each redacts first, or cuts
// text already redacted (recordText, truncateMiddle), or redacts a window
// past the cut first (redactHead). Anywhere else a cut can split a secret
// past recognition before it is redacted.
var redactingHeads = map[string]bool{"recordText": true, "redactHead": true, "truncateMiddle": true}

// byteCutters keep a log's or a tool's output's last bytes, so their first
// line can be the end of one whose start (a secret's key) they cut off:
// each drops that line (fromLineStart), so that the redactor sees whole
// lines only.
var byteCutters = map[string]bool{"readTail": true, "boundOutput": true}

// callsRedactingHelper reports whether body (of function name) calls a
// helper that redacts what it keeps, itself held to that by the guard.
func callsRedactingHelper(body ast.Node, name string) bool {
	for _, h := range []string{"redactLines", "redactHead"} {
		if h != name && calls(body, h) {
			return true
		}
	}
	return false
}

// isSelectorCall is whether e calls a method named name: x.Name(...).
func isSelectorCall(e ast.Expr, name string) bool {
	c, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := c.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == name
}

func identName(e ast.Expr) string {
	if id, ok := e.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

// assignedFrom is the variables of body assigned only from expressions
// from accepts.
func assignedFrom(body ast.Node, from func(ast.Expr) bool) map[string]bool {
	ok, other := map[string]bool{}, map[string]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		as, isAs := n.(*ast.AssignStmt)
		if !isAs {
			return true
		}
		for i, l := range as.Lhs {
			id, isID := l.(*ast.Ident)
			if !isID {
				continue
			}
			switch {
			case len(as.Rhs) == len(as.Lhs) && from(as.Rhs[i]):
				ok[id.Name] = true
			case len(as.Rhs) == 1 && i == 0 && from(as.Rhs[0]):
				ok[id.Name] = true // v, err := f()
			default:
				other[id.Name] = true
			}
		}
		return true
	})
	for k := range other {
		delete(ok, k)
	}
	return ok
}

// eventMessagesRedacted is whether every Message: of body's literals is
// redact.String(...), or a variable only ever assigned that or a cut of
// itself; and there is one.
func eventMessagesRedacted(body ast.Node) bool {
	var redacted func(ast.Expr) bool
	vars := map[string]bool{}
	redacted = func(e ast.Expr) bool {
		if c, ok := e.(*ast.CallExpr); ok {
			if sel, ok := c.Fun.(*ast.SelectorExpr); ok && isIdent(sel.X, "redact") && sel.Sel.Name == "String" {
				return true
			}
		}
		if sl, ok := e.(*ast.SliceExpr); ok {
			return vars[identName(sl.X)]
		}
		return false
	}
	// From every variable assigned redact.String(...) at all, drop those
	// also assigned anything else, until none is: a cut of a variable is
	// redacted when the variable is.
	ast.Inspect(body, func(n ast.Node) bool {
		if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == len(as.Rhs) {
			for i, l := range as.Lhs {
				if name := identName(l); name != "" && redacted(as.Rhs[i]) {
					vars[name] = true
				}
			}
		}
		return true
	})
	for {
		next := assignedFrom(body, redacted)
		if len(next) == len(vars) {
			break
		}
		vars = next
	}
	found, all := false, true
	ok := func(e ast.Expr) bool { return redacted(e) || vars[identName(e)] }
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.KeyValueExpr:
			if isIdent(x.Key, "Message") {
				found = true
				all = all && ok(x.Value)
			}
		case *ast.AssignStmt:
			// ev.Message = …: a message set after the literal.
			for i, l := range x.Lhs {
				if sel, isSel := l.(*ast.SelectorExpr); isSel && sel.Sel.Name == "Message" && len(x.Rhs) == len(x.Lhs) {
					all = all && ok(x.Rhs[i])
				}
			}
		}
		return true
	})
	return found && all
}

// metadataOnly is whether payload is a variable body assigns only from
// json.Marshal of a map literal whose one key is "metadata".
func metadataOnly(body ast.Node, payload ast.Expr) bool {
	name := identName(payload)
	return name != "" && assignedFrom(body, func(e ast.Expr) bool {
		c, ok := e.(*ast.CallExpr)
		if !ok || len(c.Args) != 1 {
			return false
		}
		if sel, ok := c.Fun.(*ast.SelectorExpr); !ok || !isIdent(sel.X, "json") || sel.Sel.Name != "Marshal" {
			return false
		}
		m, ok := c.Args[0].(*ast.CompositeLit)
		if !ok || len(m.Elts) == 0 {
			return false
		}
		for _, el := range m.Elts {
			kv, ok := el.(*ast.KeyValueExpr)
			lit, isLit := kv.Key.(*ast.BasicLit)
			if !ok || !isLit || lit.Value != `"metadata"` {
				return false
			}
		}
		return true
	})[name]
}

// handlerRedacts is whether an http.Server literal's Handler is
// redactErrors(...).
func handlerRedacts(cl *ast.CompositeLit) bool {
	for _, el := range cl.Elts {
		if kv, ok := el.(*ast.KeyValueExpr); ok && isIdent(kv.Key, "Handler") {
			return isCallTo(kv.Value, "redactErrors")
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

// uidChecksBracketRead is whether body's statements check the pod's UID
// (samePod) before the statement that reads the log and after it: the read
// is a GetLogs call, or a call to a closure that makes one.
func uidChecksBracketRead(body *ast.BlockStmt) bool {
	readers := map[string]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == len(as.Rhs) {
			for i, l := range as.Lhs {
				if lit, isLit := as.Rhs[i].(*ast.FuncLit); isLit && countCalls(lit, "GetLogs") > 0 {
					readers[identName(l)] = true
				}
			}
		}
		return true
	})
	reads := func(st ast.Stmt) bool {
		found := false
		ast.Inspect(st, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncLit:
				return false // a closure defined here reads only when called
			case *ast.CallExpr:
				if sel, ok := x.Fun.(*ast.SelectorExpr); (ok && sel.Sel.Name == "GetLogs") || readers[identName(x.Fun)] {
					found = true
				}
			}
			return !found
		})
		return found
	}
	before, read, after := false, false, false
	for _, st := range body.List {
		switch {
		case reads(st):
			read = read || before
		case countCalls(st, "samePod") > 0 && !read:
			before = true
		case countCalls(st, "samePod") > 0 && read:
			after = true
		}
	}
	return before && read && after
}

// parentsOf maps each node of body to its parent.
func parentsOf(body ast.Node) map[ast.Node]ast.Node {
	parents := map[ast.Node]ast.Node{}
	var stack []ast.Node
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if len(stack) > 0 {
			parents[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	return parents
}

// written is whether e is assigned to, not read.
func written(parents map[ast.Node]ast.Node, e ast.Expr) bool {
	switch p := parents[e].(type) {
	case *ast.AssignStmt:
		return slices.Contains(p.Lhs, e)
	case *ast.ValueSpec: // declared: var x []byte
		return slices.ContainsFunc(p.Names, func(n *ast.Ident) bool { return n == e })
	}
	return false
}

// isArgOf is whether e is an argument of a call to fn.
func isArgOf(parents map[ast.Node]ast.Node, e ast.Expr, fn string) bool {
	c, ok := parents[e].(*ast.CallExpr)
	return ok && isIdent(c.Fun, fn) && slices.Contains(c.Args, e)
}

// lineReaders are the bufio.Reader methods scanTenantLog may read a log
// with: each returns the line, which tenantBytesEscape then tracks.
var lineReaders = map[string]bool{"ReadSlice": true, "ReadBytes": true, "ReadString": true, "ReadLine": true}

// tenantBytesEscape lists where scanTenantLog's body uses a log's bytes
// (a line read from it) other than by counting its signatures, or its
// stream or reader other than to read it.
func tenantBytesEscape(body ast.Node, parents map[ast.Node]ast.Node) []struct {
	n    ast.Node
	what string
} {
	kinds := map[string]string{} // variable: "bytes", "stream" or "reader"
	ast.Inspect(body, func(n ast.Node) bool {
		as, ok := n.(*ast.AssignStmt)
		if !ok || len(as.Rhs) != 1 {
			return true
		}
		kind := ""
		switch {
		case isSelectorCall(as.Rhs[0], "ReadSlice"), isSelectorCall(as.Rhs[0], "ReadBytes"), isSelectorCall(as.Rhs[0], "ReadString"),
			isSelectorCall(as.Rhs[0], "ReadLine"), isSelectorCall(as.Rhs[0], "ReadAll"), isSelectorCall(as.Rhs[0], "DoRaw"):
			kind = "bytes"
		case isSelectorCall(as.Rhs[0], "Stream"):
			kind = "stream"
		case isSelectorCall(as.Rhs[0], "NewReaderSize"), isSelectorCall(as.Rhs[0], "NewReader"), isSelectorCall(as.Rhs[0], "NewScanner"):
			kind = "reader"
		}
		if kind != "" {
			if id, ok := as.Lhs[0].(*ast.Ident); ok && id.Name != "_" {
				kinds[id.Name] = kind
			}
		}
		return true
	})
	var out []struct {
		n    ast.Node
		what string
	}
	ast.Inspect(body, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok || kinds[id.Name] == "" || written(parents, id) {
			return true
		}
		p := parents[id]
		switch kinds[id.Name] {
		case "bytes":
			if c, ok := p.(*ast.CallExpr); ok && (isIdent(c.Fun, "countSignatures") || isIdent(c.Fun, "len")) {
				return true
			}
			out = append(out, struct {
				n    ast.Node
				what string
			}{id, "a tenant log's bytes used other than by countSignatures"})
		case "stream":
			if c, ok := p.(*ast.CallExpr); ok && (isSelectorCall(c, "NewReaderSize") || isSelectorCall(c, "NewReader")) {
				return true
			}
			if sel, ok := p.(*ast.SelectorExpr); ok && sel.Sel.Name == "Close" {
				return true
			}
			out = append(out, struct {
				n    ast.Node
				what string
			}{id, "a tenant log's stream used other than by bufio and Close"})
		case "reader":
			// Only the line readers, whose result is tracked as bytes above:
			// Read, Peek and the like fill a buffer nothing tracks.
			if sel, ok := p.(*ast.SelectorExpr); ok && lineReaders[sel.Sel.Name] {
				return true
			}
			out = append(out, struct {
				n    ast.Node
				what string
			}{id, "a tenant log's reader used other than to read it by line"})
		}
		return true
	})
	return out
}

// countCalls is how many calls body makes to name, as f(...) or x.f(...).
func countCalls(body ast.Node, name string) int {
	n := 0
	ast.Inspect(body, func(node ast.Node) bool {
		if c, ok := node.(*ast.CallExpr); ok {
			if isIdent(c.Fun, name) {
				n++
			} else if sel, ok := c.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == name {
				n++
			}
		}
		return true
	})
	return n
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
	// The agent's binary: its own loggers, before the Agent exists.
	cmd, err := filepath.Glob("../../cmd/agent/*.go")
	if err != nil || len(cmd) == 0 {
		t.Fatalf("cmd/agent's sources are not here (%v): the guard must scan them", err)
	}
	paths = append(paths, cmd...)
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
func more(d map[string]string, a *Agent, s string, kc kubernetes.Interface) {
	d[groupGPUShareFailureKey] = s
	d["gpushareEvidence"] = s
	r := a.events
	_ = logrus.NewEntry(logrus.New())
	ev := &corev1.Event{Message: s}
	_, _ = kc.CoreV1().Events("default").Create(ctx, ev, metav1.CreateOptions{})
	cms := kc.CoreV1().ConfigMaps("ns")
	patch, _ := json.Marshal(map[string]any{"data": map[string]string{"reason": s}})
	_, _ = cms.Patch(ctx, "n", types.MergePatchType, patch, metav1.PatchOptions{})
	_ = &http.Server{Handler: mux}
	data := map[string]string{groupLastRestoreFailureKey: s}
}
func fineToo(kc kubernetes.Interface, s string, data map[string]string) {
	m := redact.String(s)
	if len(m) > 10 {
		m = m[:10]
	}
	_, _ = kc.CoreV1().Events("default").Create(ctx, &corev1.Event{Message: m}, metav1.CreateOptions{})
	patch, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": nil}})
	_, _ = kc.CoreV1().ConfigMaps("ns").Patch(ctx, "n", types.MergePatchType, patch, metav1.PatchOptions{})
	_ = &http.Server{Handler: redactErrors(mux)}
	data[groupGPUShareFailureKey] = recordText(s)
}
func main() {}
func readPodLogs(kc kubernetes.Interface) { _ = kc.CoreV1().Pods("n").GetLogs("p", nil) }
func tail(kc kubernetes.Interface) { _ = kc.CoreV1().Pods("n").GetLogs("p", nil) }
func lastBytes(s string, n int) string { return fromLineStart(s) }
func literals(d map[string]string, s string) {
	d["gpushareFailure"] = s
	data := map[string]string{"lastRestoreFailure": s}
}
func overwrite(kc kubernetes.Interface, s string) {
	ev := &corev1.Event{Message: redact.String(s)}
	ev.Message = s
	_, _ = kc.CoreV1().Events("default").Create(ctx, ev, metav1.CreateOptions{})
}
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
		"bypass.go:6:2: Kubernetes event recorder used outside Agent.event",
		"bypass.go:11:18: logger built without redact: logrus.New (use redact.NewLogger)",
		"bypass.go:12:29: logger built without redact: logrus.New (use redact.NewLogger)",
		"New does not give the Agent (its log field) the logger newAgentLogger built",
		"bypass.go:15:30: record text reason initialized without recordText",
		"bypass.go:15:72: evidence written outside putEvidence",
		"newAgentLogger does not use redact.NewLogger",
		"lastLines cuts text without redacting it first",
		"boundOutput keeps the partial line it cut: it does not call fromLineStart",
		"readTail keeps the partial line it cut: it does not call fromLineStart",
		"text cut before it is redacted: truncate outside recordText, redactHead, truncateMiddle",
		"newAgentLogger does not make the standard logger redact (redact.Install(logrus.StandardLogger()))",
		"bypass.go:26:2: record text gpushareFailure written without recordText",
		"bypass.go:27:2: evidence written outside putEvidence: \"gpushareEvidence\"",
		"bypass.go:28:7: Kubernetes event recorder used outside Agent.event",
		"bypass.go:29:22: logger built without redact: logrus.New (use redact.NewLogger)",
		"bypass.go:31:9: Kubernetes event created without redacting its message (redact.String)",
		"bypass.go:34:9: ConfigMap patched with more than its metadata",
		"bypass.go:35:7: HTTP server whose error replies are not redacted (Handler: redactErrors(...))",
		"bypass.go:36:28: record text lastRestoreFailure initialized without recordText",
		"main does not make the standard logger redact (redact.Install(logrus.StandardLogger()))",
		"bypass.go:50:49: pod log read outside scanTenantLog",
		"bypass.go:51:42: pod log read outside scanTenantLog",
		"main does not redact the flag parser's output (flag.CommandLine.SetOutput(redact.Writer(...)))",
		"bypass.go:54:2: record text gpushareFailure written without recordText",
		"bypass.go:55:28: record text lastRestoreFailure initialized without recordText",
		"bypass.go:60:9: Kubernetes event created without redacting its message (redact.String)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("guard missed %q; got:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "\n") + 1; n != 31 {
		t.Errorf("guard reported %d violations, want 31 (fields, literals, recordText and fineToo are allowed):\n%s", n, got)
	}
}

// scanTenantLog's UID checks bracket its read: two checks both before it,
// or both after it, leave a replacement during the read unseen.
func TestRedactGuard_UIDChecksBracketTheRead(t *testing.T) {
	for name, body := range map[string]string{
		"both before":   `samePod(); samePod(); _ = kc.CoreV1().Pods("n").GetLogs("p", nil)`,
		"both after":    `_ = kc.CoreV1().Pods("n").GetLogs("p", nil); samePod(); samePod()`,
		"bracketed":     `samePod(); _ = kc.CoreV1().Pods("n").GetLogs("p", nil); samePod()`,
		"closure":       `read := func() { _ = kc.CoreV1().Pods("n").GetLogs("p", nil) }; samePod(); read(); samePod()`,
		"closure early": `read := func() { _ = kc.CoreV1().Pods("n").GetLogs("p", nil) }; samePod(); samePod(); read()`,
	} {
		src := "package agent\nfunc scanTenantLog(kc kubernetes.Interface) { " + body + " }\n"
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, "r.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(redactGuardViolations(fset, []*ast.File{f}), "\n")
		want := name == "bracketed" || name == "closure"
		if ok := !strings.Contains(got, "scanTenantLog does not check"); ok != want {
			t.Errorf("%s: guard accepted %v, want %v: %s", name, ok, want, got)
		}
	}
}

// The guard catches each way tenant text, or a sink, gets around the
// tenant-text design (#3975 round 17): another logger or print to the
// process's output, a ConfigMap written outside its writers, a free-text
// record key, a span named at run time, a derived type forged from text,
// tenant text read outside tenant_text.go, and a log line kept.
func TestRedactGuard_CatchesTenantBypasses(t *testing.T) {
	src := `package agent
import "log"
func loggers(s string) {
	_ = &logrus.Logger{Out: os.Stderr}
	l := logrus.Logger{}
	log.Printf("x %s", s)
	fmt.Println(s)
	fmt.Fprintln(os.Stderr, s)
	fmt.Fprintf(os.Stdout, "%s", s)
	fmt.Fprintln(redact.Writer(os.Stderr), s)
}
func writeData(cm *ConfigMap, s string) {
	cm.Data["anything"] = s
}
func refusal(d map[string]string, s string) {
	d[groupLastNodeRefusalKey] = s
	d[groupLastGPUFaultKey] = s
}
func spans(ctx context.Context, s string) {
	_, _ = tracing.Tracer().Start(ctx, s)
	_, _ = tracing.Tracer().Start(ctx, "fine")
	_, _ = tracing.Tracer().Start(ctx, fineSpan)
}
const fineSpan = "fine"
func forge(s string, ev *corev1.Event) {
	_ = kubeName(s)
	_ = (kubeName)(s)
	_ = sigID(s)
	_ = word(s)
	_ = ourError{}
	_ = kubeName("literal-ok")
	_ = ev.Message
	_ = scanText(ev.Message)
}
func readLogs(kc kubernetes.Interface) { _, _ = kc.CoreV1().Pods("n").GetLogs("p", nil).Stream(ctx) }
func scanTenantLog(a *Agent, pod *corev1.Pod) logScan {
	var kept string
	r, _ := a.kubeClient.CoreV1().Pods("n").GetLogs("p", nil).Stream(ctx)
	br := bufio.NewReaderSize(r, 10)
	line, _ := br.ReadSlice('\n')
	countSignatures(line, nil)
	kept = string(line)
	_ = r
	var buf [8]byte
	_, _ = br.Read(buf[:])
	return logScan{}
}
func forgeUID(s string, pod *corev1.Pod) {
	_ = logPointer{UID: types.UID(s)}
	_ = gpushareEvidence{Pod: kubeNameOf(s), UID: types.UID("u")}
	_ = logPointer{UID: pod.UID}
}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "tenant.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(redactGuardViolations(fset, []*ast.File{f}), "\n")
	for _, want := range []string{
		"tenant.go:2:8: the standard library's log package, whose output nothing redacts",
		"tenant.go:4:7: logger built without redact: a logrus.Logger literal (use redact.NewLogger)",
		"tenant.go:5:7: logger built without redact: a logrus.Logger literal (use redact.NewLogger)",
		"tenant.go:7:2: printed to the process's output without redact: fmt.Println",
		"tenant.go:8:2: printed to the process's output without redact: fmt.Fprintln",
		"tenant.go:9:2: printed to the process's output without redact: fmt.Fprintf",
		"tenant.go:13:2: ConfigMap data written outside its writers (configMapWriters)",
		"tenant.go:16:2: record text lastNodeRefusal written without recordText",
		"tenant.go:17:2: record text lastGPUFault written without recordText",
		"tenant.go:20:9: span named at run time (its name must be a literal or a constant)",
		"tenant.go:26:6: kubeName made outside its constructor kubeNameOf",
		"tenant.go:27:6: kubeName made outside its constructor kubeNameOf",
		"tenant.go:28:6: sigID made outside the catalogue",
		"tenant.go:29:6: word made outside a constant",
		"tenant.go:30:6: ourError made outside its constructor ourErr",
		"tenant.go:32:6: tenant text (a termination's or an event's Message) read outside tenant_text.go",
		"tenant.go:35:49: pod log read outside scanTenantLog",
		"tenant.go:42:16: a tenant log's bytes used other than by countSignatures",
		"tenant.go:43:6: a tenant log's stream used other than by bufio and Close",
		"tenant.go:45:9: a tenant log's reader used other than to read it by line",
		"tenant.go:49:22: evidence UID taken from other than a pod's own UID",
		"tenant.go:50:48: evidence UID taken from other than a pod's own UID",
		"scanTenantLog does not check the pod's UID before and after its read (samePod)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("guard missed %q; got:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "\n") + 1; n != 23 {
		t.Errorf("guard reported %d violations, want 23 (redact.Writer, literals, constants and scanText are allowed):\n%s", n, got)
	}
}
