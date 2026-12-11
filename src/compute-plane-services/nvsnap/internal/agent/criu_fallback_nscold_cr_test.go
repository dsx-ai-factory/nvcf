// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// CodeRabbit (#4140): a reaper delete that hits a conflict leaves the
// record in place, so its ranks stay named and the sweep keeps their
// captures.
func TestReaperConflictKeepsTheRanksNamed(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	if _, err := cs.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, cachedirRecord("v1-orphan", map[string]string{"rank.0": "complete"}), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	id := webhook.FallbackCaptureID("v1-orphan", 0)
	dir := filepath.Join(a.config.CheckpointDir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * checkpointRetireAge)
	if err := os.Chtimes(dir, old, old); err != nil {
		t.Fatal(err)
	}
	cs.PrependReactor("delete", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, act.(k8stesting.DeleteActionImpl).Name, nil)
	})
	out, err := a.retirableCachedirCaptures(ctx, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range out {
		if o == id {
			t.Fatal("the capture of a record whose delete conflicted is retired")
		}
	}
}

// CodeRabbit (#4140): freeing a cold namespace capture detaches its
// directory before the rank is released, so a pod that claims the rank
// the moment it is released writes a tree the freeing does not remove.
func TestRetireForDiskDetachesBeforeReleasingTheRank(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	started := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	id := webhook.FallbackCaptureID("cold", 0)
	tree := filepath.Join(dir, id, webhook.FallbackCaptureTree)
	writeFiles(t, tree, map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1", "startedAt.0": started}))
	released := false
	kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		cm := act.(k8stesting.UpdateActionImpl).Object.(*corev1.ConfigMap)
		if cm.Name == cachedirRecordName("cold") && cm.Data["rank.0"] == "" && !released {
			released = true
			// A pod of the rank claims it at once and writes its capture.
			writeFiles(t, tree, map[string]string{"cache/torchinductor/fresh.bin": "fresh"})
		}
		return false, nil, nil
	})
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	a.retireForDisk(context.Background(), listRecords(t, a), nil, now)
	if !released {
		t.Fatal("the rank was not released")
	}
	if _, err := os.Stat(filepath.Join(tree, "cache", "torchinductor", "fresh.bin")); err != nil {
		t.Fatalf("the new claimer's capture was removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tree, "cache", "torchinductor", "k.bin")); err == nil {
		t.Fatal("the freed capture is still there")
	}
}

// CodeRabbit (#4140), invariant 4, the bad order: a pod admitted for a
// capture after the freeing listed the pods, before the rank is released.
// The pod is not seeded (no ready marker comes) and starts cold once its
// seed deadline passes, as with no capture; the rank is released, so the
// next pod's admission is not given the gone capture and its rank is
// captured again. Nothing is left naming files that are not there.
func TestRetireForDiskAdmissionAfterThePodList(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	started := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	id := webhook.FallbackCaptureID("cold", 0)
	writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	ready := filepath.Join(dir, webhook.FallbackReadySubdir, id, webhook.FallbackReadyFile)
	writeFiles(t, filepath.Dir(ready), map[string]string{webhook.FallbackReadyFile: ""})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1", "startedAt.0": started}))
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	// The pod list is taken before the late pod is admitted: it is empty.
	a.retireForDisk(context.Background(), listRecords(t, a), nil, now)
	// The late pod's seed: no marker, so it waits out its deadline and
	// starts cold.
	if _, err := os.Stat(ready); err == nil {
		t.Fatal("a pod admitted after the list would be seeded from a removed capture")
	}
	// The record no longer offers the capture, and the rank is open for
	// the next pod to capture.
	d := getRecord(t, a, cachedirRecordName("cold"))
	if d["rank.0"] != "" || d["owner.0"] != "" {
		t.Fatalf("record %v: the freed rank still names a capture", d)
	}
	ok, err := (&criuAutoRestorer{a: a}).claimCachedirRank(context.Background(), "cold", 0, now, cachedirOwnerNSCold)
	if err != nil || !ok {
		t.Fatalf("the next pod cannot capture the rank again: %v %v", ok, err)
	}
}
