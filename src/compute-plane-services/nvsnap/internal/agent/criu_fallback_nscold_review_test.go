// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const netrcBody = "machine hub login u password p"

// Review (ninth-pass fix): a hardlink of a credential under an
// allowlisted name is not captured; a v1 capture still copies it.
func TestNSColdCaptureSkipsHardlinks(t *testing.T) {
	a := bundleAgent(t)
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/.netrc": netrcBody, "cache/.cache/vllm/plan": "plan"})
	if err := os.Link(filepath.Join(src, "cache", ".netrc"), filepath.Join(src, "cache", ".cache", "vllm", "x")); err != nil {
		t.Fatal(err)
	}
	id := webhook.FallbackCaptureID("cold", 0)
	man, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, maxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range man.Files {
		if f.Path == "cache/.cache/vllm/x" {
			t.Error("a hardlink of $HOME/.netrc was captured")
		}
	}
	if _, err := os.Lstat(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", ".cache", "vllm", "x")); err == nil {
		t.Error("the hardlink is in the tree")
	}
	if _, err := os.Lstat(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", ".cache", "vllm", "plan")); err != nil {
		t.Errorf("the plan was not captured: %v", err)
	}
}

// Review: a cold namespace copy never follows a link, whatever the walk
// saw: an allowlisted file swapped for a link to $HOME/.netrc after the
// walk read it is not copied. v1's copy is unchanged.
func TestNSColdCopyFollowsNoLinks(t *testing.T) {
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/.netrc": netrcBody, "cache/.cache/vllm/real": "plan"})
	if _, err := os.Lstat(filepath.Join(src, "cache", ".cache", "vllm", "real")); err != nil {
		t.Fatal(err)
	}
	// The swap: the walk saw a regular file here.
	if err := os.Symlink("../../.netrc", filepath.Join(src, "cache", ".cache", "vllm", "plan")); err != nil {
		t.Fatal(err)
	}
	// And a directory swapped for a link to HOME.
	if err := os.Symlink("..", filepath.Join(src, "cache", ".cache", "flashinfer")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	for _, rel := range []string{"cache/.cache/vllm/plan", "cache/.cache/flashinfer/../.netrc", "cache/.cache/flashinfer/.netrc"} {
		dst := filepath.Join(t.TempDir(), "out")
		if _, _, err := copyConfinedFile(root, rel, dst, -1, true); err == nil {
			b, _ := os.ReadFile(dst)
			if strings.Contains(string(b), "password") {
				t.Errorf("%s: copied the credential through a link", rel)
			}
		}
	}
	dst := filepath.Join(t.TempDir(), "out")
	if n, _, err := copyConfinedFile(root, "cache/.cache/vllm/real", dst, -1, true); err != nil || n != 4 {
		t.Errorf("a plain file: %d %v", n, err)
	}
	if n, _, err := copyConfinedFile(root, "cache/.cache/vllm/plan", filepath.Join(t.TempDir(), "v1"), -1, false); err != nil || n != int64(len(netrcBody)) {
		t.Errorf("v1 copy changed: %d %v", n, err)
	}
}

// Review: a capture whose manifest records modes is a cold namespace
// capture, whichever pod fetches it: a v1 pod's fetch checks it against
// the allowlist and applies its modes too, so a later cold pod on the
// node, seeded from the copy already there, gets them.
func TestFetchOfAColdCaptureIsCheckedForAnyPod(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, filepath.Join(dir, webhook.FallbackCaptureTree), map[string]string{"cache/.cache/vllm/plan": "plan", "cache/.netrc": "cred"})
	man := cachedirManifest{Files: []cachedirFile{{Path: "cache/.cache/vllm/plan", Size: 4, Sha256: sha256Of("plan")}, {Path: "cache/.netrc", Size: 4}},
		Modes: map[string]cachedirMode{".": {Mode: 0o777, UID: os.Getuid(), GID: os.Getgid()}}}
	writeManifest(t, dir, man)
	if err := completeCachedirCapture(dir, cachedirLimits{}); err == nil {
		t.Error("a v1 pod's fetch accepted a cold namespace capture holding a credential")
	}
	man.Files = man.Files[:1]
	man.Modes = coldModes(".", "cache", "cache/.cache", "cache/.cache/vllm")
	man.Modes["cache/.cache/vllm/plan"] = cachedirMode{Mode: 0o600, UID: os.Getuid(), GID: os.Getgid()}
	writeManifest(t, dir, man)
	// The credential, unlisted, still in the tree the seed copies.
	if err := completeCachedirCapture(dir, cachedirLimits{}); err == nil {
		t.Error("a fetch accepted a cold namespace tree holding a file its manifest does not list")
	}
	if err := os.Remove(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", ".netrc")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", ".cache", "vllm", "plan"), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := completeCachedirCapture(dir, cachedirLimits{}); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", ".cache", "vllm", "plan")); fi.Mode().Perm() != 0o600 {
		t.Errorf("mode %v, want the recorded 0600", fi.Mode().Perm())
	}
	t.Run("a stale generation never seeds", checkStaleGenerationNeverSeeds)
}

// Review: the capturing node's own tree keeps setgid and sticky, as the
// manifest records them (fsGroup directories are setgid).
func TestNSColdCaptureKeepsSpecialBits(t *testing.T) {
	a := bundleAgent(t)
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/.cache/vllm/plan": "plan"})
	vllm := filepath.Join(src, "cache", ".cache", "vllm")
	if err := os.Chmod(vllm, 0o2775|os.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(vllm)
	if fi.Mode()&os.ModeSetgid == 0 {
		t.Skip("the test filesystem does not keep setgid")
	}
	id := webhook.FallbackCaptureID("cold", 0)
	if _, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, maxBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	got, err := os.Stat(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", ".cache", "vllm"))
	if err != nil || got.Mode()&os.ModeSetgid == 0 {
		t.Errorf("the captured directory lost setgid: %v %v", got.Mode(), err)
	}
}

// Review: a freeing interrupted between the detach and the removal leaves
// a detached copy; the next freeing removes it.
func TestRetireForDiskRemovesDetachedLeftovers(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	left := filepath.Join(dir, ".freeing-"+webhook.FallbackCaptureID("gone", 0))
	writeFiles(t, left, map[string]string{"tree/cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: fake.NewSimpleClientset(), log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	a.retireForDisk(context.Background(), nil, nil, now)
	if _, err := os.Stat(left); err == nil {
		t.Fatal("the detached copy of an interrupted freeing is left")
	}
	t.Run("a crash just after the detach", checkCrashAfterDetach)
}

// Review (CodeRabbit on 392159f8b): the freeing is recorded, then the
// capture goes; when the release that follows fails, the rank stays
// freeing (admission offers only complete ranks) with no capture and no
// marker, and the next reaper pass releases it.
func TestRetireForDiskLeavesTheRankFreeingWhenTheReleaseFails(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	started := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	id := webhook.FallbackCaptureID("cold", 0)
	tree := filepath.Join(dir, id, webhook.FallbackCaptureTree)
	writeFiles(t, tree, map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	ready := filepath.Join(dir, webhook.FallbackReadySubdir, id, webhook.FallbackReadyGenFile(testCachedirGen))
	writeFiles(t, filepath.Dir(ready), map[string]string{filepath.Base(ready): ""})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1",
		"startedAt.0": started, "gen.0": testCachedirGen}))
	failRelease := true
	kc.PrependReactor("update", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		cm := act.(k8stesting.UpdateActionImpl).Object.(*corev1.ConfigMap)
		// Only the release (the rank cleared) fails; marking it freeing
		// succeeds.
		if failRelease && cm.Name == cachedirRecordName("cold") && cm.Data["rank.0"] == "" {
			return true, nil, errors.New("the API server is unavailable")
		}
		return false, nil, nil
	})
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	a.retireForDisk(context.Background(), listRecords(t, a), nil, now)
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != cachedirFreeing || d["freeingAt.0"] == "" {
		t.Fatalf("record %v: want the rank freeing", d)
	}
	if _, err := os.Stat(filepath.Join(dir, id)); err == nil {
		t.Error("the capture of a freeing rank is still there")
	}
	if _, err := os.Stat(ready); err == nil {
		t.Error("the marker of a freed capture is still there")
	}
	failRelease = false
	a.recoverNSColdFreeing(context.Background(), listRecords(t, a))
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != "" || d["gen.0"] != "" || d["owner.0"] != "" {
		t.Fatalf("record %v: the next pass did not release the rank", d)
	}
}
