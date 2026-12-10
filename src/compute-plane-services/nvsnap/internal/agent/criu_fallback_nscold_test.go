// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// writeFiles writes files (path: body) under dir.
func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for p, body := range files {
		if err := os.MkdirAll(filepath.Join(dir, filepath.Dir(p)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, p), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// coldTree is a cold namespace pod's cachedir: compile caches (14 bytes),
// the model, and the Hugging Face cache under HOME.
var coldTree = map[string]string{
	"cache/.triton/cache/k.so":               "kernel",
	"cache/.cache/vllm/plan":                 "plan",
	"cache/torchinductor/a.py":               "code",
	"model/blobs/b1":                         "weights-weights-weights",
	"cache/.cache/huggingface/hub/m/weights": "hf-weights-hf-weights",
	"cache/.cache/huggingface/modules/x.py":  "mod",
}

const coldTreeCacheBytes = int64(len("kernel") + len("plan") + len("code"))

// fastCapture runs fallback captures without the warm-up and settle
// waits, with the pods' emptyDirs under a temporary directory, and a cap
// of maxBytes for cold namespace captures.
func fastCapture(t *testing.T, maxBytes int64) string {
	t.Helper()
	pods := t.TempDir()
	w, s, r, m := cachedirWarmup, cachedirSettle, cachedirPodsRoot, nsColdMaxBytes
	t.Cleanup(func() { cachedirWarmup, cachedirSettle, cachedirPodsRoot, nsColdMaxBytes = w, s, r, m })
	cachedirWarmup, cachedirSettle, cachedirPodsRoot, nsColdMaxBytes = 0, 0, pods, maxBytes
	return pods
}

// stampedPod is a Ready rank ordinal of cache://cfg stamped with reason,
// its cachedir emptyDir holding files.
func stampedPod(t *testing.T, pods, uid string, ordinal int, reason string, files map[string]string) (*corev1.Pod, string) {
	t.Helper()
	pod := ready(enginePod(ordinal))
	pod.UID = types.UID(uid)
	pod.Annotations[webhook.FallbackReasonAnnotation] = reason
	pod.Spec.Volumes = []corev1.Volume{{Name: webhook.CacheDirVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	vol := filepath.Join(pods, uid, "volumes", "kubernetes.io~empty-dir", webhook.CacheDirVolumeName)
	writeFiles(t, vol, files)
	return pod, vol
}

// cachedirRankCapture returns only a complete rank, with its bytes.
func TestCachedirRankCapture(t *testing.T) {
	a, _ := fallbackAgent(t, record(cachedirRecordName("k"), map[string]string{
		"rank.0": "complete", "bytes.0": "42", "rank.1": "capturing", "rank.2": "oversize", "bytes.2": "99", "rank.3": "complete"}))
	ctx := context.Background()
	for ord, want := range map[int]struct {
		id    string
		bytes int64
	}{0: {webhook.FallbackCaptureID("k", 0), 42}, 1: {}, 2: {}, 3: {webhook.FallbackCaptureID("k", 3), 0}, 4: {}} {
		id, b, err := a.cachedirRankCapture(ctx, "k", ord)
		if err != nil || id != want.id || b != want.bytes {
			t.Errorf("rank %d: %q %d %v, want %q %d", ord, id, b, err, want.id, want.bytes)
		}
	}
	if _, _, err := a.cachedirRankCapture(ctx, "none", 0); !apierrors.IsNotFound(err) {
		t.Errorf("no record: %v", err)
	}
}

// R2: the seed lookup resolves the scope and key itself. An unreadable
// scope says no (the pod stays plain); a missing or unreadable record
// says yes with no capture (the pod is stamped, not seeded).
func TestCachedirSeedFor(t *testing.T) {
	a, cs := fallbackAgent(t)
	key := fnKey(t, a)
	ctx := context.Background()
	if id, b, ok := seedTriple(a, ctx, "fn", "cache://cfg", 0); !ok || id != "" || b != 0 {
		t.Fatalf("no record: %q %d %v", id, b, ok)
	}
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "bytes.0": "7", "owner.0": "ns-cold", "gen.0": testCachedirGen})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if id, b, ok := seedTriple(a, ctx, "fn", "cache://cfg", 0); !ok || id != webhook.FallbackCaptureID(key, 0) || b != 7 {
		t.Fatalf("complete: %q %d %v", id, b, ok)
	}
	if _, _, ok := seedTriple(a, ctx, "no-such-namespace", "cache://cfg", 0); ok {
		t.Fatal("an unreadable scope said yes")
	}
	cs.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "x", nil)
	})
	if id, _, ok := seedTriple(a, ctx, "fn", "cache://cfg", 0); !ok || id != "" {
		t.Fatalf("unreadable record: %q %v", id, ok)
	}
}

// The agent's webhook asks cachedirSeedFor for cold namespace pods.
func TestWireCRIUAdmissionSetsTheSeed(t *testing.T) {
	t.Setenv("NVSNAP_DEFAULT_CAPTURE_PATH", "criu")
	a, _ := fallbackAgent(t)
	mut := &webhook.Mutator{}
	a.wireCRIUAdmission(mut)
	if mut.CRIUFallback == nil || mut.CachedirSeed == nil {
		t.Fatal("the webhook has no cachedir seed lookup")
	}
	if _, ok := mut.CachedirSeed(context.Background(), "no-such-namespace", "cache://cfg", 0); ok {
		t.Fatal("the wired lookup is not cachedirSeedFor")
	}
}

// R3: a cold namespace claim writes its owner; a v1 claim does not.
func TestClaimCachedirRankOwner(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	if ok, err := c.claimCachedirRank(ctx, "cold", 0, time.Now(), cachedirOwnerNSCold); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if d := getRecord(t, a, cachedirRecordName("cold")); d["owner.0"] != "ns-cold" || d["rank.0"] != "capturing" {
		t.Fatalf("record %v", d)
	}
	if ok, err := c.claimCachedirRank(ctx, "v1", 0, time.Now(), ""); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if d := getRecord(t, a, cachedirRecordName("v1")); d["owner.0"] != "" {
		t.Fatalf("a v1 claim wrote an owner: %v", d)
	}
}

// R4: an oversize end keeps the rank's node and start, and an oversize
// rank is never claimed again, stale or not.
func TestOversizeIsTerminal(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	now := time.Now()
	if ok, _ := c.claimCachedirRank(ctx, "k", 0, now, cachedirOwnerNSCold); !ok {
		t.Fatal("claim")
	}
	if err := c.endCachedirRank(ctx, "k", 0, 99, cachedirOversize); err != nil {
		t.Fatal(err)
	}
	d := getRecord(t, a, cachedirRecordName("k"))
	if d["rank.0"] != "oversize" || d["bytes.0"] != "99" || d["node.0"] != "n0" || d["startedAt.0"] == "" {
		t.Fatalf("record %v", d)
	}
	for _, at := range []time.Time{now, now.Add(cachedirCaptureStale + time.Minute), now.Add(6 * 24 * time.Hour)} {
		if ok, _ := c.claimCachedirRank(ctx, "k", 0, at, cachedirOwnerNSCold); ok {
			t.Fatalf("an oversize rank was claimed at %v", at)
		}
	}
}

// R4: a cold namespace capture leaves out the model and the Hugging Face
// cache; a v1 capture keeps them.
func TestNSColdCaptureExcludesTheModel(t *testing.T) {
	a := bundleAgent(t)
	src := t.TempDir()
	writeFiles(t, src, coldTree)
	man, err := a.writeCachedirCapture(src, webhook.FallbackCaptureID("cold", 0), cachedirLimits{nsCold: true, maxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if man.Bytes != coldTreeCacheBytes {
		t.Errorf("captured %d bytes, want %d", man.Bytes, coldTreeCacheBytes)
	}
	tree := filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID("cold", 0), webhook.FallbackCaptureTree)
	for _, p := range []string{"model", "cache/.cache/huggingface"} {
		if _, err := os.Lstat(filepath.Join(tree, p)); err == nil {
			t.Errorf("%s captured", p)
		}
	}
	for _, f := range man.Files {
		if strings.HasPrefix(f.Path, "model") || strings.Contains(f.Path, "huggingface") {
			t.Errorf("manifest lists %s", f.Path)
		}
	}
	for _, d := range man.Dirs {
		if strings.HasPrefix(d, "model") || strings.Contains(d, "huggingface") {
			t.Errorf("manifest lists directory %s", d)
		}
	}
	_, cold, err := treeSignatureOf(src, cachedirLimits{nsCold: true})
	if err != nil || cold != coldTreeCacheBytes {
		t.Errorf("signature of the cold tree: %d bytes %v", cold, err)
	}
	v1, err := a.writeCachedirCapture(src, webhook.FallbackCaptureID("v1", 0), cachedirLimits{})
	if err != nil {
		t.Fatal(err)
	}
	var all int64
	for _, body := range coldTree {
		all += int64(len(body))
	}
	if v1.Bytes != all {
		t.Errorf("v1 captured %d bytes, want the whole cachedir, %d", v1.Bytes, all)
	}
	if _, whole, _ := treeSignatureOf(src, cachedirLimits{}); whole != all {
		t.Errorf("v1 signature %d bytes, want %d", whole, all)
	}
	t.Run("credentials stay out of a second namespace", checkColdSeedCarriesNoCredentials)
}

// R3, R4 wiring: a cold namespace pod's rank is captured without the
// model, under the cap, and recorded with its owner.
func TestCaptureFallbackRankNSCold(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 1<<20)
	pod, _ := stampedPod(t, pods, "uid-cold", 0, webhook.FallbackNSCold, coldTree)
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	key := fnKey(t, a)
	d := getRecord(t, a, cachedirRecordName(key))
	if d["rank.0"] != "complete" || d["owner.0"] != "ns-cold" || d["bytes.0"] != strconv.FormatInt(coldTreeCacheBytes, 10) {
		t.Fatalf("record %v", d)
	}
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0), webhook.FallbackCaptureTree, "model")); err == nil {
		t.Fatal("the model was captured")
	}
}

// R4: a tree over the cap at its settle check ends the rank oversize, and
// nothing is copied.
func TestNSColdOversizeBeforeTheClaim(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, coldTreeCacheBytes-1)
	pod, _ := stampedPod(t, pods, "uid-big", 0, webhook.FallbackNSCold, coldTree)
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	key := fnKey(t, a)
	d := getRecord(t, a, cachedirRecordName(key))
	if d["rank.0"] != "oversize" || d["bytes.0"] != strconv.FormatInt(coldTreeCacheBytes, 10) || d["owner.0"] != "ns-cold" || d["startedAt.0"] == "" {
		t.Fatalf("record %v", d)
	}
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0))); err == nil {
		t.Fatal("an oversize rank was copied")
	}
}

// R4: a tree that grows past the cap after its settle check (here, while
// the rank is claimed) ends oversize, and its partial copy is removed.
func TestNSColdOversizeDuringTheCopy(t *testing.T) {
	a, cs := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 64)
	pod, vol := stampedPod(t, pods, "uid-grow", 0, webhook.FallbackNSCold, coldTree)
	cs.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		writeFiles(t, vol, map[string]string{"cache/torchinductor/zz/late.bin": strings.Repeat("x", 100)})
		return false, nil, nil
	})
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	key := fnKey(t, a)
	if d := getRecord(t, a, cachedirRecordName(key)); d["rank.0"] != "oversize" || d["startedAt.0"] == "" {
		t.Fatalf("record %v", d)
	}
	id := webhook.FallbackCaptureID(key, 0)
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree)); err == nil {
		t.Fatal("the partial copy was left")
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyFile)); err == nil {
		t.Fatal("an oversize capture was marked ready")
	}
	// Review finding 9: nothing of it is left on the node.
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, id)); err == nil {
		t.Fatal("the oversize capture's directory was left")
	}
}

// R4 (review 4 P2-1): claim, then a reaper pass, then a claim again: an
// oversize rank stays oversize and nothing is copied until the reaper
// retires the record, 7 days after its newest start.
func TestNSColdOversizeClaimReaperClaim(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pods := fastCapture(t, coldTreeCacheBytes-1)
	pod, _ := stampedPod(t, pods, "uid-1", 0, webhook.FallbackNSCold, coldTree)
	if _, err := c.captureFallbackRank(ctx, pod); err != nil {
		t.Fatal(err)
	}
	key := fnKey(t, a)
	if ok, _ := c.claimCachedirRank(ctx, key, 0, time.Now(), cachedirOwnerNSCold); ok {
		t.Fatal("claimed an oversize rank")
	}
	if _, err := a.retirableCachedirCaptures(ctx, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	if d := getRecord(t, a, cachedirRecordName(key)); d["rank.0"] != "oversize" {
		t.Fatalf("after a reaper pass: %v", d)
	}
	nsColdMaxBytes = 1 << 20 // even a later, larger cap does not reopen the rank
	second, _ := stampedPod(t, pods, "uid-2", 0, webhook.FallbackNSCold, coldTree)
	if _, err := c.captureFallbackRank(ctx, second); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0))); err == nil {
		t.Fatal("an oversize rank was copied after a reaper pass")
	}
	if _, err := a.retirableCachedirCaptures(ctx, nil, time.Now().Add(idleRecordAge+time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, cachedirRecordName(key), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("a week later the record is kept: %v", err)
	}
	if ok, err := c.claimCachedirRank(ctx, key, 0, time.Now(), cachedirOwnerNSCold); err != nil || !ok {
		t.Fatalf("after the record is retired the rank is claimed again: %v %v", ok, err)
	}
}

// R4: a v1 fallback capture has no cap and keeps the model.
func TestV1CaptureHasNoCap(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 1)
	pod, _ := stampedPod(t, pods, "uid-v1", 0, "failed", coldTree)
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	key := fnKey(t, a)
	d := getRecord(t, a, cachedirRecordName(key))
	if d["rank.0"] != "complete" || d["owner.0"] != "" {
		t.Fatalf("record %v", d)
	}
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0), webhook.FallbackCaptureTree, "model", "blobs", "b1")); err != nil {
		t.Fatal("a v1 capture lost the model")
	}
}

// R6: rewriting a capture removes its ready marker before its tree, so a
// seed on the node waits instead of copying a torn tree: even when the
// tree cannot be removed, or the cachedir cannot be read.
func TestCachedirRewriteRemovesTheMarkerFirst(t *testing.T) {
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("k", 0)
	marker := filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyFile)
	write := func() {
		t.Helper()
		src := t.TempDir()
		writeFiles(t, src, map[string]string{"cache/a/b": "x"})
		if _, err := a.writeCachedirCapture(src, id, cachedirLimits{}); err != nil {
			t.Fatal(err)
		}
		if err := a.markCachedirReady(id); err != nil {
			t.Fatal(err)
		}
	}
	write()
	if _, err := a.writeCachedirCapture(filepath.Join(t.TempDir(), "gone"), id, cachedirLimits{}); err == nil {
		t.Fatal("a missing cachedir was captured")
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the marker outlived its tree")
	}
	if os.Geteuid() == 0 {
		t.Skip("root removes a read-only tree")
	}
	write()
	locked := filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache")
	if err := os.Chmod(locked, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	if _, err := a.writeCachedirCapture(t.TempDir(), id, cachedirLimits{}); err == nil {
		t.Fatal("a tree that cannot be removed was rewritten")
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the marker stayed while the tree could not be removed")
	}
}

// R6: namespace capture refuses, as transient, a plan with a member
// stamped for the cachedir fallback.
func TestNSPreflightRefusesAStampedMember(t *testing.T) {
	a, _ := fallbackAgent(t)
	e := &nsEngine{n: &nsCapture{a: a}, log: quietEntry(), containers: map[string]string{}}
	pod := enginePod(0)
	pod.Annotations[webhook.FallbackReasonAnnotation] = webhook.FallbackNSCold
	r := e.Preflight(context.Background(), &nscapture.Plan{Members: []nscapture.Member{{Pod: pod, GPU: true}}})
	if r == nil || r.Class() != nscapture.Transient || !strings.Contains(r.Detail, webhook.FallbackReasonAnnotation) {
		t.Fatalf("refusal %+v", r)
	}
}

// cachedirRecord is a cachedir record of key in the agents' namespace.
func cachedirRecord(key string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: cachedirRecordName(key), Namespace: "nvsnap-system",
		Labels: map[string]string{"app.kubernetes.io/managed-by": "nvsnap"}}, Data: data}
}

// R3: with no group record, a cold namespace record is kept for a week
// after its newest capture start, and its captures stay named; an older
// one, and a v1 record with no group record, are deleted.
func TestReaperKeepsNSColdRecordsForAWeek(t *testing.T) {
	now := time.Now()
	ago := func(d time.Duration) string { return now.Add(-d).UTC().Format(time.RFC3339) }
	a, _ := fallbackAgent(t)
	ctx := context.Background()
	for _, r := range []*corev1.ConfigMap{
		cachedirRecord("young", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "startedAt.0": ago(6 * 24 * time.Hour)}),
		cachedirRecord("mixed", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "startedAt.0": ago(30 * 24 * time.Hour),
			"owner.1": "ns-cold", "rank.1": "oversize", "startedAt.1": ago(time.Hour)}),
		cachedirRecord("old", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "startedAt.0": ago(8 * 24 * time.Hour)}),
		cachedirRecord("undated", map[string]string{"owner.0": "ns-cold", "rank.0": "complete"}),
		cachedirRecord("v1-orphan", map[string]string{"rank.0": "complete", "startedAt.0": ago(time.Hour)}),
	} {
		if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, r, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	old := now.Add(-2 * checkpointRetireAge)
	for _, key := range []string{"young", "old"} {
		dir := filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatal(err)
		}
	}
	retire, err := a.retirableCachedirCaptures(ctx, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(retire, ",") != webhook.FallbackCaptureID("old", 0) {
		t.Errorf("retired %v, want only the old record's capture", retire)
	}
	for key, kept := range map[string]bool{"young": true, "mixed": true, "old": false, "undated": false, "v1-orphan": false} {
		_, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, cachedirRecordName(key), metav1.GetOptions{})
		if (err == nil) != kept {
			t.Errorf("record %s kept=%v, want %v", key, err == nil, kept)
		}
	}
}

// R3: the reaper deletes a record only as it read it: a record changed
// since the list (a new claim, a rank completed) waits for the next pass.
// This holds for v1 records too.
func TestReaperDeleteNamesTheResourceVersion(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	r := cachedirRecord("v1-orphan", map[string]string{"rank.0": "complete"})
	r.ResourceVersion = "1"
	if _, err := cs.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// The record moved to version 2 after the reaper listed version 1.
	cs.PrependReactor("delete", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		d := act.(k8stesting.DeleteActionImpl)
		if p := d.DeleteOptions.Preconditions; p != nil && p.ResourceVersion != nil && *p.ResourceVersion != "2" {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, d.Name, nil)
		}
		return false, nil, nil
	})
	if _, err := a.retirableCachedirCaptures(ctx, nil, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CoreV1().ConfigMaps(a.criuFailedNamespace()).Get(ctx, cachedirRecordName("v1-orphan"), metav1.GetOptions{}); err != nil {
		t.Fatalf("a record changed since the list was deleted: %v", err)
	}
}

// R4: short on disk, the node first frees its cold namespace captures no
// pod here is seeded from, with their ready markers, and clears the ranks
// it captured itself; a group record is retired only if that is not
// enough.
func TestRetireForDiskFreesNSColdCapturesFirst(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	ago := func(d time.Duration) string { return now.Add(-d).UTC().Format(time.RFC3339) }
	fillCheckpoint(t, dir, "ck-oldest", now.Add(-48*time.Hour), 1<<20)
	ids := map[string]string{}
	for _, r := range []int{0, 1, 2} {
		id := webhook.FallbackCaptureID("cold", r)
		ids[strconv.Itoa(r)] = id
		writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/k.bin": strings.Repeat("x", 1<<20)})
		if err := os.MkdirAll(filepath.Join(dir, webhook.FallbackReadySubdir, id), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, webhook.FallbackReadySubdir, id, webhook.FallbackReadyFile), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	kc := fake.NewSimpleClientset(
		diskTestRecord("oldest", map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "ck-oldest", "startedAt": ago(72 * time.Hour)}),
		cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "owner.1": "ns-cold", "owner.2": "ns-cold",
			"rank.0": "complete", "node.0": "n1", "startedAt.0": ago(time.Hour),
			"rank.1": "complete", "node.1": "other", "startedAt.1": ago(time.Hour),
			"rank.2": "complete", "node.2": "n1", "startedAt.2": ago(time.Hour)}),
	)
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	// Short by 1.5 MiB: the two cold captures no pod here names cover it.
	a.noteDiskWanted(int64(h.avail)+3<<19, now) //nolint:gosec // test sizes
	seeding := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "seeding", Annotations: map[string]string{webhook.FallbackCaptureAnnotation: ids["2"]}}}
	if !a.retireForDisk(context.Background(), listRecords(t, a), []corev1.Pod{seeding}, now) {
		t.Fatal("nothing freed")
	}
	for r, kept := range map[string]bool{"0": false, "1": false, "2": true} {
		if exists(dir, ids[r]) != kept {
			t.Errorf("capture %s kept=%v, want %v", ids[r], exists(dir, ids[r]), kept)
		}
		if _, err := os.Stat(filepath.Join(dir, webhook.FallbackReadySubdir, ids[r], webhook.FallbackReadyFile)); (err == nil) != kept {
			t.Errorf("ready marker of %s kept=%v, want %v", ids[r], err == nil, kept)
		}
	}
	d := getRecord(t, a, cachedirRecordName("cold"))
	if d["rank.0"] != "" || d["rank.1"] != "complete" || d["rank.2"] != "complete" {
		t.Errorf("record %v: want rank 0 cleared (captured here), rank 1 (captured elsewhere) and rank 2 (seeding a pod) kept", d)
	}
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("oldest"), metav1.GetOptions{}); err != nil {
		t.Errorf("a group record was retired although the cold captures covered the need: %v", err)
	}
}

// Review finding 2: a cold namespace pod is seeded only from a capture
// made under the cold namespace rules, never from a v1 capture of the
// same key (whole cachedir, model included) nor one past the cap.
func TestCachedirSeedForSkipsV1AndOversizeCaptures(t *testing.T) {
	a, cs := fallbackAgent(t)
	key := fnKey(t, a)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		data map[string]string
		seed bool
	}{
		{"v1 capture", map[string]string{"rank.0": "complete", "bytes.0": "7"}, false},
		{"past the cap", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "bytes.0": strconv.FormatInt(nsColdMaxBytes+1, 10), "gen.0": testCachedirGen}, false},
		{"cold namespace capture", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "bytes.0": "7", "gen.0": testCachedirGen}, true},
		{"cold namespace capture with no generation", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "bytes.0": "7"}, false},
	} {
		r := record(cachedirRecordName(key), tc.data)
		r.Namespace = a.criuFailedNamespace()
		_ = cs.CoreV1().ConfigMaps(r.Namespace).Delete(ctx, r.Name, metav1.DeleteOptions{})
		if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		id, _, ok := seedTriple(a, ctx, "fn", "cache://cfg", 0)
		if !ok || (id != "") != tc.seed {
			t.Errorf("%s: seeded from %q (ok %v), want seeded %v", tc.name, id, ok, tc.seed)
		}
	}
	t.Run("mixed ranks", checkMixedRanksSeedOnlyTheColdRank)
}

// Review finding 6: a capture whose rank changed since the records were
// listed (taken over and being written again on this node) is not freed.
func TestRetireForDiskKeepsARankChangedSinceTheList(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	started := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	id := webhook.FallbackCaptureID("cold", 0)
	writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/k.bin": strings.Repeat("x", 1<<20)})
	listed := *cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1", "startedAt.0": started})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "capturing", "node.0": "n1",
		"startedAt.0": now.UTC().Format(time.RFC3339)}))
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	a.retireForDisk(context.Background(), []corev1.ConfigMap{listed}, nil, now)
	if !exists(dir, id) {
		t.Fatal("freed a capture being written again since the list")
	}
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != "capturing" {
		t.Fatalf("record %v", d)
	}
}

// Review finding 10: a file that grows past the limit while it is copied
// stops the copy at limit+1 bytes.
func TestCopyConfinedFileStopsPastTheLimit(t *testing.T) {
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"f": strings.Repeat("x", 100)})
	root, err := os.OpenRoot(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	_, err = root.Lstat("f")
	if err != nil {
		t.Fatal(err)
	}
	n, _, err := copyConfinedFile(root, "f", filepath.Join(t.TempDir(), "f"), 10, false)
	if !errors.Is(err, errCachedirOversize) || n != 11 {
		t.Fatalf("copied %d: %v", n, err)
	}
	if n, _, err := copyConfinedFile(root, "f", filepath.Join(t.TempDir(), "f"), -1, false); err != nil || n != 100 {
		t.Fatalf("no limit: copied %d: %v", n, err)
	}
}
