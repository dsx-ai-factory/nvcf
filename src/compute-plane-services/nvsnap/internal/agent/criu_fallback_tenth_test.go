// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// testCachedirGen is a valid capture generation for record fixtures.
const testCachedirGen = "0123456789abcdef0123456789abcdef"

// waitFetched waits for a stubbed cachedirFetch to have run.
func waitFetched(t *testing.T, fetched <-chan struct{}) {
	t.Helper()
	select {
	case <-fetched:
	case <-time.After(10 * time.Second):
		t.Fatal("the capture was never fetched")
	}
}

// helperBin is the real nvsnap-helper: the one bazel builds for the test
// (NVSNAP_HELPER_BIN), or one built here.
func helperBin(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("NVSNAP_HELPER_BIN"); p != "" {
		if abs, err := filepath.Abs(p); err == nil {
			if _, err := os.Stat(abs); err == nil { //nolint:gosec // path from the test env
				return abs
			}
		}
		if rf := os.Getenv("TEST_SRCDIR"); rf != "" {
			for _, base := range []string{filepath.Join(rf, os.Getenv("TEST_WORKSPACE")), filepath.Join(rf, "_main")} {
				if _, err := os.Stat(filepath.Join(base, p)); err == nil { //nolint:gosec // path from the test env
					return filepath.Join(base, p)
				}
			}
		}
		t.Fatalf("NVSNAP_HELPER_BIN=%s not found", p)
	}
	_, self, _, _ := runtime.Caller(0)
	pkg := filepath.Join(filepath.Dir(self), "..", "..", "cmd", "nvsnap-helper")
	bin := filepath.Join(t.TempDir(), "nvsnap-helper")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".") //nolint:gosec // builds the helper under test
	cmd.Dir = pkg
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the seed helper: %v\n%s", err, out)
	}
	return bin
}

// checkStaleGenerationNeverSeeds (tenth pass, missing test): node A holds
// a v1 capture of a rank with $HOME/.netrc, ready. The rank is captured
// again on node B, sanitized. A pod of the rank scheduled on A, with A's
// old marker present, is seeded by the real helper with B's files only.
func checkStaleGenerationNeverSeeds(t *testing.T) {
	aA, cs := fallbackAgent(t)
	aB := bundleAgent(t)
	aB.kubeClient, aB.config.NodeName, aB.log = cs, "nB", aA.log
	ctx := context.Background()
	key := fnKey(t, aA)
	id := webhook.FallbackCaptureID(key, 0)

	// A: the old generation, a v1 capture of the whole cachedir, ready.
	oldTree := filepath.Join(aA.config.CheckpointDir, id, webhook.FallbackCaptureTree)
	writeFiles(t, oldTree, map[string]string{"cache/.netrc": netrcBody, "cache/torchinductor/old.py": "old"})
	writeManifest(t, filepath.Join(aA.config.CheckpointDir, id), cachedirManifest{
		Files: []cachedirFile{{Path: "cache/.netrc", Size: int64(len(netrcBody))}, {Path: "cache/torchinductor/old.py", Size: 3}}})
	if err := aA.markCachedirReady(id); err != nil {
		t.Fatal(err)
	}

	// B: the rank captured again from a cold namespace pod.
	pods := fastCapture(t, 1<<20)
	podB, _ := stampedPod(t, pods, "uid-b", webhook.FallbackNSCold, map[string]string{
		"cache/torchinductor/new.py": "new", "cache/.netrc": netrcBody})
	if again, err := (&criuAutoRestorer{a: aB}).captureFallbackRank(ctx, podB); err != nil || again {
		t.Fatalf("capture on B: %v again %v", err, again)
	}

	// Admission of a pod of the rank, scheduled on A.
	seed, ok := aA.cachedirSeedFor(ctx, "fn", "cache://cfg", 0)
	if !ok || seed.Capture != id {
		t.Fatalf("admission: %+v %v", seed, ok)
	}
	pod := enginePod(0)
	pod.UID = "uid-a"
	pod.Annotations[webhook.FallbackReasonAnnotation] = webhook.FallbackNSCold
	pod.Annotations[webhook.FallbackCaptureAnnotation] = seed.Capture
	pod.Annotations[webhook.FallbackGenerationAnnotation] = seed.Gen
	// A's fetch: B's capture, as a peer serves it.
	fetch := cachedirFetch
	t.Cleanup(func() { cachedirFetch = fetch })
	fetched := make(chan struct{})
	cachedirFetch = func(ctx context.Context, a *Agent, id string) error {
		defer close(fetched)
		return exec.CommandContext(ctx, "cp", "-a", filepath.Join(aB.config.CheckpointDir, id), a.config.CheckpointDir+"/").Run() //nolint:gosec // test stub copying its own temp tree
	}
	// The stub is restored only once the fetch goroutine has called it.
	t.Cleanup(func() { waitFetched(t, fetched) })
	// The seed's hostPath mount of the capture, made before the fetch.
	mounted, err := os.Stat(filepath.Join(aA.config.CheckpointDir, id))
	if err != nil {
		t.Fatal(err)
	}
	(&criuAutoRestorer{a: aA}).considerFallbackFetch(ctx, pod)

	// The seed exactly as the webhook writes it for this pod.
	dst := t.TempDir()
	ready := aA.cachedirReadyDir(id)
	marker := filepath.Join(ready, webhook.FallbackReadyFile)
	if webhook.ValidFallbackGen(seed.Gen) {
		marker = filepath.Join(ready, webhook.FallbackReadyGenFile(seed.Gen))
	}
	out, err := exec.CommandContext(ctx, helperBin(t), "seed", "--from", filepath.Join(aA.config.CheckpointDir, id, webhook.FallbackCaptureTree), //nolint:gosec // runs the helper under test
		"--to", dst, "--label", "test", "--index", ".nvsnap-seeded", "--marker", marker, "--deadline", "5",
		"--links", filepath.Join(aA.config.CheckpointDir, id, webhook.FallbackManifestFile), "--keep-owners").CombinedOutput()
	if err != nil {
		t.Fatalf("seed: %v\n%s", err, out)
	}
	if _, err := os.Lstat(filepath.Join(dst, "cache", ".netrc")); err == nil {
		t.Error("the pod was seeded with the previous generation's $HOME/.netrc")
	}
	if _, err := os.Lstat(filepath.Join(dst, "cache", "torchinductor", "old.py")); err == nil {
		t.Error("the pod was seeded with the previous generation")
	}
	if b, err := os.ReadFile(filepath.Join(dst, "cache", "torchinductor", "new.py")); err != nil || string(b) != "new" {
		t.Errorf("B's capture did not arrive: %q %v\n%s", b, err, out)
	}
	// A seed already mounted sees the new generation: the directory is
	// emptied and refilled, not replaced.
	if now, err := os.Stat(filepath.Join(aA.config.CheckpointDir, id)); err != nil || !os.SameFile(mounted, now) {
		t.Errorf("the capture directory was replaced under the seed's mount: %v", err)
	}
}

// A capture without the per-entry manifest (v1's format) never seeds a
// cold namespace pod, whatever marker the node has for it.
func TestNSColdPodNeverSeededFromAV1Capture(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 0)
	writeFiles(t, filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/a.py": "a"})
	writeManifest(t, filepath.Join(a.config.CheckpointDir, id), cachedirManifest{Files: []cachedirFile{{Path: "cache/torchinductor/a.py", Size: 1}}, Gen: "0123456789abcdef"})
	if err := a.markCachedirReady(id); err != nil {
		t.Fatal(err)
	}
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "owner.0": "ns-cold", "gen.0": "0123456789abcdef", "node.0": "n0"})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	fetch := cachedirFetch
	t.Cleanup(func() { cachedirFetch = fetch })
	fetches := 0
	cachedirFetch = func(context.Context, *Agent, string) error {
		fetches++
		return os.ErrNotExist
	}
	// Synchronously: the refetch is tried, fails, and nothing is marked.
	if err := a.readyCachedirGen(ctx, key, 0, id, "0123456789abcdef"); err == nil || fetches != 1 {
		t.Fatalf("readyCachedirGen: %v after %d fetches; want the refetch's error", err, fetches)
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyGenFile("0123456789abcdef"))); err == nil {
		t.Fatal("a v1-format capture was marked ready for a cold namespace pod")
	}
}

// CodeRabbit on 392159f8b: a request for a generation the record no
// longer names (a pod admitted before the rank was captured again)
// leaves the current generation's copy and marker alone, and fetches
// nothing.
func TestReadyCachedirGenIgnoresAnObsoleteGeneration(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 0)
	const g1, g2 = "11111111111111111111111111111111", "22222222222222222222222222222222"
	dir := filepath.Join(a.config.CheckpointDir, id)
	writeFiles(t, filepath.Join(dir, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/a.py": "g2"})
	writeManifest(t, dir, cachedirManifest{Files: []cachedirFile{{Path: "cache/torchinductor/a.py", Size: 2}}, Gen: g2,
		Modes: coldModes(".", "cache", "cache/torchinductor", "cache/torchinductor/a.py")})
	if err := a.markCachedirReadyGen(id, g2); err != nil {
		t.Fatal(err)
	}
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "owner.0": "ns-cold", "gen.0": g2, "node.0": "n0"})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	fetch := cachedirFetch
	t.Cleanup(func() { cachedirFetch = fetch })
	cachedirFetch = func(context.Context, *Agent, string) error {
		t.Error("an obsolete generation's request fetched")
		return nil
	}
	if err := a.readyCachedirGen(ctx, key, 0, id, g1); !errors.Is(err, errCachedirGenObsolete) {
		t.Fatalf("readyCachedirGen(g1): %v, want errCachedirGenObsolete", err)
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyGenFile(g2))); err != nil {
		t.Errorf("the current generation's marker went: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", "torchinductor", "a.py")); err != nil || string(b) != "g2" {
		t.Errorf("the current generation's copy changed: %q %v", b, err)
	}
}

// checkCrashAfterDetach (tenth pass, missing test): disk freeing stops
// just after it detached a cold namespace capture, as a crash would. The
// next admission does not select the removed capture, and once the agent
// is back the rank may be captured again.
func checkCrashAfterDetach(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	now := time.Now()
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 0)
	writeFiles(t, filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "owner.0": "ns-cold", "gen.0": "0123456789abcdef",
		"node.0": "n0", "startedAt.0": now.Add(-time.Hour).UTC().Format(time.RFC3339), "bytes.0": "1048576"})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	crash := nsColdFreeingCrash
	t.Cleanup(func() { nsColdFreeingCrash = crash })
	nsColdFreeingCrash = func(step string) bool { return step == "detached" }
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a.config.CaptureDiskKeepPercent = 20
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	a.retireForDisk(ctx, listRecords(t, a), nil, now)
	nsColdFreeingCrash = nil
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, id)); err == nil {
		t.Fatal("the freeing did not get as far as the detach")
	}
	if s, ok := a.cachedirSeedFor(ctx, "fn", "cache://cfg", 0); !ok || s.Capture != "" {
		t.Errorf("the next admission selects the removed capture: %+v", s)
	}
	// The agent comes back.
	a.recoverNSColdFreeing(ctx, listRecords(t, a))
	if ok, err := (&criuAutoRestorer{a: a}).claimCachedirRank(ctx, key, 0, time.Now(), cachedirOwnerNSCold); err != nil || !ok {
		t.Errorf("the rank cannot be captured again: %v %v", ok, err)
	}
	if left, _ := filepath.Glob(filepath.Join(a.config.CheckpointDir, nsColdFreeingPrefix+"*")); len(left) != 0 {
		t.Errorf("detached copies left: %v", left)
	}
	_ = corev1.Pod{}
	_ = json.Marshal
}
