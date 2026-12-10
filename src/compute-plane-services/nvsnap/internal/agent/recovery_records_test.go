// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"os"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// notRecoveryRecords are the fixed directories the agent keeps under its
// checkpoint directory that startup recovery does not read, and why a data
// root change cannot leave a pod frozen or stopped through them. Anything
// else fixed under the checkpoint directory fails
// TestRecoveryRecordsOutliveARootChange: a record recovery reads belongs
// in recoveryRecords.
var notRecoveryRecords = map[string]string{
	".group-freeze":    "the post-dump barrier of a dump running in this agent run; criu and its hook end with the run",
	".restore-work":    "criu's work directory of a restore running in this agent run",
	".rails-jobs":      "rails fetch job files; startup deletes them with the rails pods of the earlier run",
	".catalog-pending": "retries of catalog deletes for checkpoints in this directory; a root change orphans both together (restores start cold once)",
	".diagnostics":     "logs of restored process stacks, read by people only",
	".disk-wanted":     "the free space a capture on this directory's filesystem needs; meaningless for another filesystem",
	".cachedir-ready":  "readiness of cachedir captures stored in this directory, data that moves with it",
	"gpushare-pods":    "per-pod gpushare stores in this directory; the gpushare-store preflight refuses a pod whose store is elsewhere",
}

// rootChangeTests drive each kind of recovery record across a checkpoint
// root change, forward and back. A kind without one fails.
var rootChangeTests = map[recordKind]func(*testing.T){
	podHoldRecords: TestRollbackToTheOldRootThawsEveryHold,
	captureMarkers: TestRecoverInterruptedSourcesAfterTheRootChanged,
	restoreRecords: TestRestoreRecordsAfterTheRootChanged,
}

func TestRecoveryRecordsOutliveARootChange(t *testing.T) {
	// 1. Every fixed directory under the checkpoint directory is a known
	// kind: a recovery record, or listed as not one.
	known := map[string]bool{}
	for _, k := range recoveryRecords {
		known[k.legacy] = true
	}
	consts := map[string]string{"webhook.FallbackReadySubdir": ".cachedir-ready"}
	fset := token.NewFileSet()
	var files []*ast.File
	srcs, _ := filepath.Glob("*.go")
	for _, f := range srcs {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, af)
		for _, d := range af.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.CONST {
				for _, sp := range g.Specs {
					vs := sp.(*ast.ValueSpec)
					for i, n := range vs.Names {
						if i < len(vs.Values) {
							if bl, ok := vs.Values[i].(*ast.BasicLit); ok && bl.Kind == token.STRING {
								consts[n.Name], _ = strconv.Unquote(bl.Value)
							}
						}
					}
				}
			}
		}
	}
	var unknown []string
	for _, af := range files {
		ast.Inspect(af, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 {
				return true
			}
			if fn, ok := call.Fun.(*ast.SelectorExpr); !ok || fn.Sel.Name != "Join" {
				return true
			}
			if sel, ok := call.Args[0].(*ast.SelectorExpr); !ok || sel.Sel.Name != "CheckpointDir" {
				return true
			}
			var name string
			switch e := call.Args[1].(type) {
			case *ast.BasicLit:
				name, _ = strconv.Unquote(e.Value)
			case *ast.Ident:
				name = consts[e.Name]
			case *ast.SelectorExpr:
				if x, ok := e.X.(*ast.Ident); ok {
					name = consts[x.Name+"."+e.Sel.Name]
				}
			}
			if name == "" {
				return true // a checkpoint id, or a recordKind's directory
			}
			if !known[name] && notRecoveryRecords[name] == "" {
				unknown = append(unknown, fset.Position(call.Pos()).String()+" "+name)
			}
			return true
		})
	}
	sort.Strings(unknown)
	for _, u := range unknown {
		t.Errorf("%s: a fixed directory under the checkpoint directory that is neither a recovery record (recoveryRecords) nor listed in notRecoveryRecords", u)
	}

	// 2. Every recovery record is written outside the data root and under
	// each checkpoint directory an agent may run with, and read from all.
	state, r1, r2 := t.TempDir(), t.TempDir(), t.TempDir()
	cur := &Agent{config: Config{CheckpointDir: r2, RecordDir: state, PreviousCheckpointDirs: []string{r1}}}
	for _, k := range recoveryRecords {
		got := cur.recordPaths(k, "x")
		want := []string{filepath.Join(state, k.name, "x"), filepath.Join(r2, k.legacy, "x"), filepath.Join(r1, k.legacy, "x")}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("%s: records at %v, want %v", k.name, got, want)
		}
		for _, other := range []Config{{CheckpointDir: r1}, {CheckpointDir: t.TempDir(), RecordDir: state}} {
			reads := (&Agent{config: other}).recordDirs(k)
			found := false
			for _, d := range reads {
				for _, w := range want {
					found = found || filepath.Join(d, "x") == w
				}
			}
			if !found {
				t.Errorf("%s: an agent with %+v reads none of the record's copies", k.name, other)
			}
		}
		if _, ok := rootChangeTests[k]; !ok {
			t.Errorf("%s: no root change test in rootChangeTests", k.name)
		}
	}
	if len(rootChangeTests) != len(recoveryRecords) {
		t.Errorf("rootChangeTests lists %d kinds, recoveryRecords %d", len(rootChangeTests), len(recoveryRecords))
	}
	for k, test := range rootChangeTests {
		t.Run(k.name, test)
	}
}

// Recovery runs while new captures and restores do: a record being
// written (its temp file, before the rename) is not taken for an
// unreadable record and removed.
func TestRecoveryLeavesRecordsBeingWritten(t *testing.T) {
	a := &Agent{config: Config{CheckpointDir: t.TempDir(), RecordDir: t.TempDir()}}
	var temps []string
	for _, k := range recoveryRecords {
		d := a.recordDirs(k)[0]
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.CreateTemp(d, ".rec-*")
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
		temps = append(temps, f.Name())
	}
	log := logrus.NewEntry(logrus.New())
	a.recoverPodHolds(log)
	a.kubeClient = fake.NewClientset()
	a.recoverInterruptedSourcesOnce(t.Context(), log)
	(&criuAutoRestorer{a: a}).sweepRestoreRecords(map[types.UID]bool{})
	for _, p := range temps {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("a record being written was removed: %s", p)
		}
	}
}
