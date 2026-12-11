// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// seedFromCapture copies capture dir into a seeded pod's cachedir dst as
// the helper's seed does: the tree's contents, then the manifest's links.
func seedFromCapture(t *testing.T, dir, dst string) {
	t.Helper()
	tree := filepath.Join(dir, webhook.FallbackCaptureTree)
	err := filepath.Walk(tree, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(tree, p)
		out := filepath.Join(dst, rel)
		switch {
		case info.IsDir():
			return os.MkdirAll(out, 0o755)
		case info.Mode().IsRegular():
			in, err := os.Open(p) //nolint:gosec // reads the test's own temp tree
			if err != nil {
				return err
			}
			defer func() { _ = in.Close() }()
			o, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, info.Mode().Perm())
			if err != nil {
				return err
			}
			_, err = io.Copy(o, in)
			_ = o.Close()
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, cachedirManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Links map[string]string `json:"links"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for rel, target := range m.Links {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(dst, rel)), 0o755)
		_ = os.Symlink(target, filepath.Join(dst, rel))
	}
}

// checkColdSeedCarriesNoCredentials (ninth pass, missing test 1): a cold
// namespace pod's capture of a compiled kernel beside a 0600 $HOME/.netrc
// seeds a second namespace of the same function version with the kernel,
// and the credential is in neither the capture nor the destination.
func checkColdSeedCarriesNoCredentials(t *testing.T) {
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	for _, ns := range []string{"sr-a", "sr-b"} {
		if _, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns,
			Labels: map[string]string{criuScopeLabels[0]: "fv-ninth"}}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	pods := fastCapture(t, 1<<20)
	c := &criuAutoRestorer{a: a}
	pod, vol := stampedPod(t, pods, "uid-sr-a", webhook.FallbackNSCold, map[string]string{
		"cache/.triton/cache/k.so": "kernel",
		"cache/.netrc":             "machine hub login u password p",
	})
	pod.Namespace = "sr-a"
	if err := os.Chmod(filepath.Join(vol, "cache", ".netrc"), 0o600); err != nil {
		t.Fatal(err)
	}
	if again, err := c.captureFallbackRank(ctx, pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	id, _, ok := seedTriple(ctx, a, "sr-b", 0)
	if !ok || id == "" {
		t.Fatalf("the second namespace is not seeded: %q %v", id, ok)
	}
	dir := filepath.Join(a.config.CheckpointDir, id)
	dst := t.TempDir()
	seedFromCapture(t, dir, dst)
	if b, err := os.ReadFile(filepath.Join(dst, "cache", ".triton", "cache", "k.so")); err != nil || string(b) != "kernel" {
		t.Errorf("the kernel did not arrive: %q %v", b, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", ".netrc")); err == nil {
		t.Error("the capture holds $HOME/.netrc")
	}
	if b, err := os.ReadFile(filepath.Join(dir, cachedirManifestFile)); err == nil && strings.Contains(string(b), ".netrc") {
		t.Error("the capture's manifest names $HOME/.netrc")
	}
	if _, err := os.Lstat(filepath.Join(dst, "cache", ".netrc")); err == nil {
		t.Error("the seeded namespace holds $HOME/.netrc")
	}
}

// checkMixedRanksSeedOnlyTheColdRank (ninth pass, missing test 9): rank 0
// of a key completes a v1 capture (model included), then rank 1 a cold
// namespace capture; only rank 1 qualifies for a compile-cache seed.
func checkMixedRanksSeedOnlyTheColdRank(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	key := fnKey(t, a)
	ctx := context.Background()
	for _, r := range []struct {
		ordinal int
		owner   string
		bytes   int64
	}{{0, "", 7}, {1, cachedirOwnerNSCold, 5}} {
		if ok, err := c.claimCachedirRank(ctx, key, r.ordinal, time.Now(), r.owner); err != nil || !ok {
			t.Fatalf("claim rank %d: %v %v", r.ordinal, ok, err)
		}
		if err := c.endCachedirRankGen(ctx, key, r.ordinal, r.bytes, cachedirComplete, testCachedirGen); err != nil {
			t.Fatal(err)
		}
	}
	if id, _, ok := seedTriple(ctx, a, "fn", 0); !ok || id != "" {
		t.Errorf("rank 0's v1 capture qualifies as a compile-cache seed: %q", id)
	}
	if id, b, ok := seedTriple(ctx, a, "fn", 1); !ok || id != webhook.FallbackCaptureID(key, 1) || b != 5 {
		t.Errorf("rank 1's cold namespace capture: %q %d %v", id, b, ok)
	}
}

// seedTriple is cachedirSeedFor's capture, bytes and ok.
func seedTriple(ctx context.Context, a *Agent, ns string, ordinal int) (id string, bytes int64, ok bool) {
	s, ok := a.cachedirSeedFor(ctx, ns, "cache://cfg", ordinal)
	return s.Capture, s.Bytes, ok
}
