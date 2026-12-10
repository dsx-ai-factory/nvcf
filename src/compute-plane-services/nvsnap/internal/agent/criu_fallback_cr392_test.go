package agent

// Findings CodeRabbit raised on 392159f8b (#4140), each with a test that
// fails on that head unless stated.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// A file of several hard links, which a cold namespace capture skips,
// counts nothing toward the cap: the rank captures its other caches.
func TestNSColdCapSkipsHardlinkedFiles(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 64)
	pod, vol := stampedPod(t, pods, "uid-links", webhook.FallbackNSCold, map[string]string{
		"cache/torchinductor/a.py": "code", "cache/torchinductor/big": strings.Repeat("x", 100)})
	// Two allowlisted names for one inode, past the cap together.
	if err := os.MkdirAll(filepath.Join(vol, "cache", ".triton", "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(vol, "cache", "torchinductor", "big"), filepath.Join(vol, "cache", ".triton", "cache", "big")); err != nil {
		t.Fatal(err)
	}
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	if d := getRecord(t, a, cachedirRecordName(fnKey(t, a))); d["rank.0"] != cachedirComplete || d["bytes.0"] != "4" {
		t.Fatalf("record %v: want complete with the 4 bytes of a.py", d)
	}
}

// A cold namespace cachedir with no compile cache yet (the engine
// compiles on its first request) is not published as the rank's capture:
// the rank stays open for a later pod.
func TestNSColdEmptyCaptureLeavesTheRankOpen(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 1<<20)
	pod, _ := stampedPod(t, pods, "uid-empty", webhook.FallbackNSCold, map[string]string{"model/blobs/b1": "weights"})
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	key := fnKey(t, a)
	if d := getRecord(t, a, cachedirRecordName(key)); d["rank.0"] != "" || d["gen.0"] != "" || d["owner.0"] != "" {
		t.Fatalf("record %v: want the rank open", d)
	}
	if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 0))); err == nil {
		t.Error("the empty capture's directory was left")
	}
}

// A missing cachedir is an error for the settle check, cold or not: it
// is not an empty tree to claim the rank for.
func TestTreeSignatureOfAMissingRoot(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "gone")
	for _, lim := range []cachedirLimits{{}, {nsCold: true}} {
		if _, _, err := treeSignatureOf(missing, lim); err == nil {
			t.Errorf("nsCold %v: no error for a missing root", lim.nsCold)
		}
	}
}

// The copy reports the owner and mode of the file it read, not of the one
// the walk saw: a file replaced in between (here a 0644 file by a 0600
// one) is recorded with the replacement's mode. (copyConfinedFile no
// longer takes the walk's info, so this has no failing run on 392159f8b.)
func TestCopyReportsTheOpenedFilesMode(t *testing.T) {
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/torchinductor/f": "old", "cache/torchinductor/g": "secret"})
	if err := os.Chmod(filepath.Join(src, "cache", "torchinductor", "f"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(src, "cache", "torchinductor", "g"), 0o600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if err = os.Rename(filepath.Join(src, "cache", "torchinductor", "g"), filepath.Join(src, "cache", "torchinductor", "f")); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "f")
	_, opened, err := copyConfinedFile(root, "cache/torchinductor/f", dst, -1, true)
	if err != nil || opened == nil || opened.Mode().Perm() != 0o600 {
		t.Fatalf("copy: %v, opened %v; want the replacement's 0600", err, opened)
	}
	if fi, err := os.Stat(dst); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the copy's mode %v %v, want 0600", fi, err)
	}
}

// A rewrite that cannot remove a ready marker does not touch the tree: a
// seed may accept that marker while the tree changes.
func TestRewriteStopsWhenAMarkerCannotBeRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes the marker whatever the directory's mode")
	}
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("cold", 0)
	tree := filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree)
	writeFiles(t, tree, map[string]string{"cache/torchinductor/old.py": "old"})
	if err := a.markCachedirReady(id); err != nil {
		t.Fatal(err)
	}
	ready := a.cachedirReadyDir(id)
	if err := os.Chmod(ready, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(ready, 0o755) })
	src := t.TempDir()
	writeFiles(t, src, map[string]string{"cache/torchinductor/new.py": "new"})
	if _, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, gen: testCachedirGen}); err == nil {
		t.Error("the rewrite went on with a marker it could not remove")
	}
	if _, err := os.Stat(filepath.Join(tree, "cache", "torchinductor", "old.py")); err != nil {
		t.Errorf("the tree under the surviving marker changed: %v", err)
	}
}

// Disk freeing removes a capture's markers and directory under the
// capture's lock, the one readyCachedirGen takes: a pod cannot mark the
// copy in between. (lockCachedirCapture is new here: no run on
// 392159f8b.)
func TestDiskFreeingTakesTheCaptureLock(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	id := webhook.FallbackCaptureID("cold", 0)
	writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1",
		"startedAt.0": now.Add(-time.Hour).UTC().Format(time.RFC3339), "gen.0": testCachedirGen}))
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, now) //nolint:gosec // test sizes
	records := listRecords(t, a)
	unlock := lockCachedirCapture(id)
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.retireForDisk(context.Background(), records, nil, now)
	}()
	time.Sleep(200 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(dir, id)); err != nil {
		t.Errorf("the capture went while its lock was held: %v", err)
	}
	unlock()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the freeing never finished")
	}
	if _, err := os.Stat(filepath.Join(dir, id)); err == nil {
		t.Error("the capture was not freed once the lock was released")
	}
}

// Recovery of an interrupted freeing does not remove a capture whose rank
// another claim took since the list: the freeing is renewed in a
// compare-and-swap first, which a claimed rank fails.
func TestRecoveryKeepsAReplacementCapture(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	id := webhook.FallbackCaptureID("cold", 0)
	kc := fake.NewSimpleClientset(cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": cachedirFreeing, "node.0": "n1",
		"freeingAt.0": now.Add(-time.Hour).UTC().Format(time.RFC3339)}))
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir}}
	listed := listRecords(t, a)
	// Since the list: the stale freeing was claimed, here by this node
	// again, and the replacement is being written.
	cms := kc.CoreV1().ConfigMaps("nvsnap-system")
	rec, err := cms.Get(context.Background(), cachedirRecordName("cold"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rec.Data = map[string]string{"owner.0": "ns-cold", "rank.0": cachedirCapturing, "node.0": "n1", "startedAt.0": now.UTC().Format(time.RFC3339)}
	if _, err := cms.Update(context.Background(), rec, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/new.py": "new"})
	a.recoverNSColdFreeing(context.Background(), listed)
	if _, err := os.Stat(filepath.Join(dir, id, webhook.FallbackCaptureTree, "cache", "torchinductor", "new.py")); err != nil {
		t.Errorf("recovery removed the replacement capture: %v", err)
	}
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != cachedirCapturing {
		t.Errorf("record %v: the replacement's claim changed", d)
	}
}
