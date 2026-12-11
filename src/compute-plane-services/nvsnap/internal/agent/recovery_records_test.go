// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"os"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// Twelfth pass: recovery deletes a pod only on proof of an interrupted
// capture of that pod. A capture that starts while recovery runs (its
// marker written into a mirror recovery has not read yet) is in flight,
// not interrupted: its pod survives.
func TestRecoverySparesACaptureStartedDuringIt(t *testing.T) {
	state, r1, r2 := t.TempDir(), t.TempDir(), t.TempDir()
	a := &Agent{config: Config{CheckpointDir: r2, RecordDir: state, PreviousCheckpointDirs: []string{r1}}}
	live := captureMarker{Namespace: "ns", Pod: "live", UID: markerUID}
	cs := fake.NewClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "live", UID: types.UID(markerUID)}})
	a.kubeClient = cs
	first := a.recordDirs(captureMarkers)[0]
	prev := markersScanned
	t.Cleanup(func() { markersScanned = prev })
	markersScanned = func(dir string) {
		if dir == first {
			if _, err := a.markCapturing(live); err != nil { // a capture starts now
				t.Error(err)
			}
		}
	}
	a.recoverInterruptedSourcesOnce(t.Context(), logrus.NewEntry(logrus.New()))
	if _, err := cs.CoreV1().Pods("ns").Get(t.Context(), "live", metav1.GetOptions{}); err != nil {
		t.Errorf("recovery deleted the pod of a capture in flight: %v", err)
	}
}

// Twelfth pass: a leave-running capture ends well, but one copy of its
// marker cannot be unlinked. After write access returns and the agent
// restarts, the healthy pod survives: the marker says the capture is done.
func TestRecoverySparesAPodWhoseMarkerUnlinkFailed(t *testing.T) {
	state, r1, r2 := t.TempDir(), t.TempDir(), t.TempDir()
	cfg := Config{CheckpointDir: r2, RecordDir: state, PreviousCheckpointDirs: []string{r1}}
	a := &Agent{config: cfg}
	healthy := captureMarker{Namespace: "ns", Pod: "healthy", UID: markerUID}
	done, err := a.markCapturing(healthy)
	if err != nil {
		t.Fatal(err)
	}
	stuck := a.recordPaths(captureMarkers, markerUID+".json")[1]
	prev := removeRecordFile
	t.Cleanup(func() { removeRecordFile = prev })
	removeRecordFile = func(p string) error {
		if p == stuck {
			return os.ErrPermission // this copy's unlink fails
		}
		return prev(p)
	}
	done() // the capture succeeded; the pod keeps running
	removeRecordFile = prev
	if _, err := os.Stat(stuck); err != nil {
		t.Fatalf("the failed unlink left no copy, so the test proves nothing: %v", err)
	}
	cs := fake.NewClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "healthy", UID: types.UID(markerUID)}})
	restarted := &Agent{config: cfg, kubeClient: cs}
	restarted.recoverInterruptedSourcesOnce(t.Context(), logrus.NewEntry(logrus.New()))
	if _, err := cs.CoreV1().Pods("ns").Get(t.Context(), "healthy", metav1.GetOptions{}); err != nil {
		t.Errorf("recovery deleted a healthy pod whose capture had ended: %v", err)
	}
}

// No proof, no delete: a marker from another boot (the node restarted;
// its pods restarted with it), or one without a state (an older agent's,
// which cannot tell an unlink that failed after a good capture), leaves
// the pod and goes.
func TestRecoveryLeavesThePodWithoutProof(t *testing.T) {
	for name, m := range map[string]captureMarker{
		"another boot":     {Namespace: "ns", Pod: "p", UID: markerUID, State: markerCapturing, Boot: "an-earlier-boot", Epoch: "old"},
		"an older agent's": {Namespace: "ns", Pod: "p", UID: markerUID},
	} {
		t.Run(name, func(t *testing.T) {
			a := &Agent{config: Config{CheckpointDir: t.TempDir(), RecordDir: t.TempDir()}}
			b, _ := json.Marshal(m)
			for _, p := range a.recordPaths(captureMarkers, markerUID+".json") {
				if err := writeRecordFile(p, b); err != nil {
					t.Fatal(err)
				}
			}
			cs := fake.NewClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "p", UID: types.UID(markerUID)}})
			a.kubeClient = cs
			if !a.recoverInterruptedSourcesOnce(t.Context(), logrus.NewEntry(logrus.New())) {
				t.Error("recovery did not settle the marker")
			}
			if _, err := cs.CoreV1().Pods("ns").Get(t.Context(), "p", metav1.GetOptions{}); err != nil {
				t.Errorf("deleted without proof: %v", err)
			}
			for _, p := range a.recordPaths(captureMarkers, markerUID+".json") {
				if _, err := os.Stat(p); err == nil {
					t.Errorf("marker left: %s", p)
				}
			}
		})
	}
}
