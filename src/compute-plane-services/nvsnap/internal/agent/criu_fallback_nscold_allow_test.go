// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// homeTree is a cold namespace pod's cachedir with HOME at cache/: the
// compile caches the template and the engines write, and what else a
// HOME holds (credentials, config, the Hugging Face cache and token).
var homeTree = map[string]string{
	"cache/torchinductor/a.py":         "code",
	"cache/.triton/cache/k.so":         "kernel",
	"cache/.cache/vllm/plan":           "plan",
	"cache/.nv/ComputeCache/index":     "ptx",
	"cache/.cache/flashinfer/jit.so":   "fi",
	"cache/.netrc":                     "machine hub login u password p",
	"cache/.ssh/id_ed25519":            "key",
	"cache/.config/gcloud/creds.json":  "{}",
	"cache/.cache/huggingface/token":   "hf_x",
	"cache/.cache/huggingface/hub/m/w": "weights",
	"cache/.bash_history":              "export TOKEN=x",
	"cache/notes.txt":                  "notes",
	"model/blobs/b1":                   "weights-weights",
}

// homeTreeAllowed are the files of homeTree a cold namespace capture
// holds.
var homeTreeAllowed = []string{
	"cache/.cache/vllm/plan",
	"cache/.nv/ComputeCache/index",
	"cache/.triton/cache/k.so",
	"cache/torchinductor/a.py",
}

// P1 (ninth pass): a cold namespace capture holds the known compile-cache
// subtrees only, never HOME's dotfiles or credentials: a capture seeds
// pods of other namespaces running the same function version. A 0600 file
// is recorded 0600. A v1 capture is unchanged: the whole cachedir.
func TestNSColdCaptureCopiesOnlyCompileCaches(t *testing.T) {
	a := bundleAgent(t)
	src := t.TempDir()
	writeFiles(t, src, homeTree)
	if err := os.Chmod(filepath.Join(src, "cache", ".cache", "vllm", "plan"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../.netrc", filepath.Join(src, "cache", ".git-credentials")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("plan", filepath.Join(src, "cache", ".cache", "vllm", "latest")); err != nil {
		t.Fatal(err)
	}
	id := webhook.FallbackCaptureID("cold", 0)
	man, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, maxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	files := make([]string, 0, len(man.Files))
	var want int64
	for _, f := range man.Files {
		files = append(files, f.Path)
	}
	for _, p := range homeTreeAllowed {
		want += int64(len(homeTree[p]))
	}
	sort.Strings(files)
	if len(files) != len(homeTreeAllowed) {
		t.Fatalf("captured %v, want %v", files, homeTreeAllowed)
	}
	for i := range files {
		if files[i] != homeTreeAllowed[i] {
			t.Fatalf("captured %v, want %v", files, homeTreeAllowed)
		}
	}
	if man.Bytes != want {
		t.Errorf("captured %d bytes, want %d", man.Bytes, want)
	}
	if len(man.Links) != 1 || man.Links["cache/.cache/vllm/latest"] != "plan" {
		t.Errorf("links %v, want the vLLM one only", man.Links)
	}
	tree := filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree)
	for _, p := range []string{"cache/.netrc", "cache/.ssh", "cache/.config", "cache/.cache/huggingface", "cache/.bash_history", "cache/notes.txt", "model"} {
		if _, lerr := os.Lstat(filepath.Join(tree, p)); lerr == nil {
			t.Errorf("%s captured", p)
		}
	}
	for _, d := range man.Dirs {
		if !nsColdAllows(d, true) {
			t.Errorf("manifest lists directory %s", d)
		}
	}
	if m, ok := man.Modes["cache/.cache/vllm/plan"]; !ok || m.Mode&0o777 != 0o600 {
		t.Errorf("mode of the plan %+v, want 0600 recorded", man.Modes["cache/.cache/vllm/plan"])
	}
	if _, ok := man.Modes["."]; !ok {
		t.Error("the cachedir's own mode is not recorded")
	}
	if _, size, serr := treeSignatureOf(src, cachedirLimits{nsCold: true}); serr != nil || size != want {
		t.Errorf("signature %d bytes %v, want %d", size, serr, want)
	}
	v1, err := a.writeCachedirCapture(src, webhook.FallbackCaptureID("v1", 0), cachedirLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if len(v1.Files) != len(homeTree) || v1.Modes != nil {
		t.Errorf("v1 captured %d files (modes %v), want all %d and no modes", len(v1.Files), v1.Modes, len(homeTree))
	}
}

// coldModes records the test user as owner of each of rels, mode 0755.
func coldModes(rels ...string) map[string]cachedirMode {
	m := make(map[string]cachedirMode, len(rels))
	for _, r := range rels {
		m[r] = cachedirMode{Mode: 0o755, UID: os.Getuid(), GID: os.Getgid()}
	}
	return m
}

// writeManifest writes man as capture dir's manifest.
func writeManifest(t *testing.T, dir string, man cachedirManifest) {
	t.Helper()
	b, err := json.Marshal(man)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, cachedirManifestFile), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// P1: a fetched capture a cold namespace pod is seeded from is refused
// when it holds anything outside the allowlist, links included, or lacks
// the entries' modes. A v1 pod's fetch of a v1 capture is unchanged.
func TestNSColdFetchRefusesOutsideTheAllowlist(t *testing.T) {
	ok := func() cachedirManifest {
		return cachedirManifest{Files: []cachedirFile{{Path: "cache/.cache/vllm/plan", Size: 4, Sha256: sha256Of("plan")}},
			Dirs:  []string{"cache", "cache/.cache", "cache/.cache/vllm"},
			Modes: coldModes(".", "cache", "cache/.cache", "cache/.cache/vllm", "cache/.cache/vllm/plan")}
	}
	for name, tc := range map[string]struct {
		edit   func(m *cachedirManifest)
		refuse bool
		// tree are the capture's files on disk besides the plan.
		tree map[string]string
	}{
		"compile caches": {edit: func(*cachedirManifest) {}},
		// The seed copies the whole tree: a file the manifest does not
		// list is refused, though every listed entry is allowed.
		"an unlisted file in the tree":   {edit: func(*cachedirManifest) {}, refuse: true, tree: map[string]string{"cache/.netrc": "cred"}},
		"a listed file without its mode": {edit: func(m *cachedirManifest) { delete(m.Modes, "cache/.cache/vllm/plan") }, refuse: true},
		"a credential": {edit: func(m *cachedirManifest) {
			m.Files = append(m.Files, cachedirFile{Path: "cache/.netrc", Size: 4})
		}, refuse: true, tree: map[string]string{"cache/.netrc": "cred"}},
		"a directory outside": {edit: func(m *cachedirManifest) { m.Dirs = append(m.Dirs, "cache/.ssh") }, refuse: true},
		"a link outside": {edit: func(m *cachedirManifest) {
			m.Links = map[string]string{"cache/.git-credentials": ".netrc"}
		}, refuse: true},
		"a mode outside": {edit: func(m *cachedirManifest) { m.Modes["cache/.netrc"] = cachedirMode{Mode: 0o600} }, refuse: true},
		"no modes":       {edit: func(m *cachedirManifest) { m.Modes = nil }, refuse: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string]string{"cache/.cache/vllm/plan": "plan"}
			for p, b := range tc.tree {
				files[p] = b
			}
			writeFiles(t, filepath.Join(dir, webhook.FallbackCaptureTree), files)
			man := ok()
			tc.edit(&man)
			writeManifest(t, dir, man)
			err := completeCachedirCapture(dir, cachedirLimits{nsCold: true})
			if (err != nil) != tc.refuse {
				t.Fatalf("cold namespace: %v, refuse %v", err, tc.refuse)
			}
			// A v1 pod's fetch of a manifest with modes (a cold namespace
			// capture) is checked the same; one without is v1's, accepted.
			err = completeCachedirCapture(dir, cachedirLimits{})
			if want := tc.refuse && man.Modes != nil; (err != nil) != want {
				t.Fatalf("v1 pod: %v, refuse %v", err, want)
			}
		})
	}
}

// P1: a fetch gives a cold namespace capture's entries the modes the
// manifest records, so the seed (--keep-owners) copies them as the engine
// left them, never wider, whatever modes the fetch left.
func TestNSColdFetchAppliesTheModes(t *testing.T) {
	a := bundleAgent(t)
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/.cache/vllm/plan": "plan"})
	for p, m := range map[string]os.FileMode{"cache/.cache/vllm/plan": 0o600, "cache/.cache/vllm": 0o700} {
		if err := os.Chmod(filepath.Join(src, p), m); err != nil {
			t.Fatal(err)
		}
	}
	id := webhook.FallbackCaptureID("cold", 0)
	if _, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, maxBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(a.config.CheckpointDir, id)
	tree := filepath.Join(dir, webhook.FallbackCaptureTree)
	// A fetch that left everything open.
	_ = filepath.Walk(tree, func(p string, info os.FileInfo, err error) error {
		if err == nil {
			_ = os.Chmod(p, 0o777) //nolint:gosec // test cleanup of its own temp tree
		}
		return nil
	})
	if err := completeCachedirCapture(dir, cachedirLimits{nsCold: true}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]os.FileMode{"cache/.cache/vllm/plan": 0o600, "cache/.cache/vllm": 0o700} {
		fi, err := os.Stat(filepath.Join(tree, p))
		if err != nil || fi.Mode().Perm() != want {
			t.Errorf("%s: %v %v, want %v", p, fi.Mode().Perm(), err, want)
		}
	}
	srcRoot, _ := os.Stat(src)
	if fi, err := os.Stat(tree); err != nil || fi.Mode().Perm() != srcRoot.Mode().Perm() {
		t.Errorf("tree root %v, want the cachedir's %v", fi.Mode().Perm(), srcRoot.Mode().Perm())
	}
}

// P2 (ninth pass): the owner is per rank. Rank 1's cold namespace claim
// does not make rank 0's earlier v1 capture, which holds the model, a
// cold namespace seed; rank 1's own complete capture is one.
func TestNSColdOwnerIsPerRank(t *testing.T) {
	a, cs := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	key := fnKey(t, a)
	ctx := context.Background()
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "bytes.0": "7", "node.0": "n0",
		"startedAt.0": time.Now().UTC().Format(time.RFC3339)})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.claimCachedirRank(ctx, key, 1, time.Now(), cachedirOwnerNSCold); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := c.endCachedirRankGen(ctx, key, 1, 5, cachedirComplete, testCachedirGen); err != nil {
		t.Fatal(err)
	}
	if id, _, ok := seedTriple(ctx, a, "fn", 0); !ok || id != "" {
		t.Errorf("rank 0's v1 capture seeds a cold namespace pod: %q", id)
	}
	if id, b, ok := seedTriple(ctx, a, "fn", 1); !ok || id != webhook.FallbackCaptureID(key, 1) || b != 5 {
		t.Errorf("rank 1's own capture: %q %d %v", id, b, ok)
	}
	d := getRecord(t, a, cachedirRecordName(key))
	if d["owner.1"] != cachedirOwnerNSCold || d["owner.0"] != "" {
		t.Errorf("record %v: want owner.1 only", d)
	}
	// Released, the rank loses its owner with its claim.
	if ok, err := c.claimCachedirRank(ctx, key, 2, time.Now(), cachedirOwnerNSCold); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := c.endCachedirRank(ctx, key, 2, 0, ""); err != nil {
		t.Fatal(err)
	}
	if d := getRecord(t, a, cachedirRecordName(key)); d["owner.2"] != "" {
		t.Errorf("a released rank kept its owner: %v", d)
	}
	// The reaper's keep rule reads the cold rank's start only.
	now := time.Now()
	old := now.Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	if nsColdRecordKept(map[string]string{"owner.1": "ns-cold", "startedAt.1": old, "startedAt.0": now.UTC().Format(time.RFC3339)}, now) {
		t.Error("a v1 rank's recent start kept an old cold namespace rank")
	}
	if !nsColdRecordKept(map[string]string{"owner.1": "ns-cold", "startedAt.1": now.UTC().Format(time.RFC3339)}, now) {
		t.Error("a young cold namespace rank was not kept")
	}
}
