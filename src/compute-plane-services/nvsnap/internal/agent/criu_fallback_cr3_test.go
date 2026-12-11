package agent

// Findings CodeRabbit raised on a4ced9b26 (#4140). The hooks these tests
// use (cachedirBeforeCopy, the "locking" step) are new here, so they have
// no run on a4ced9b26; each states the line whose removal fails it.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// A file replaced between the walk's lstat and its copy is published, and
// recorded in the manifest, with the mode of the file the bytes came
// from. Fails without writeCachedirCapture's `info = opened`.
func TestNSColdCapturePublishesTheCopiedFilesMode(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 1<<20)
	pod, vol := stampedPod(t, pods, "uid-swap", webhook.FallbackNSCold, map[string]string{
		"cache/torchinductor/f": "old", "g": "secret"})
	f := filepath.Join(vol, "cache", "torchinductor", "f")
	if err := os.Chmod(f, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(vol, "g"), 0o600); err != nil {
		t.Fatal(err)
	}
	hook := cachedirBeforeCopy
	t.Cleanup(func() { cachedirBeforeCopy = hook })
	cachedirBeforeCopy = func(rel string) {
		if rel == "cache/torchinductor/f" {
			if err := os.Rename(filepath.Join(vol, "g"), f); err != nil {
				t.Error(err)
			}
		}
	}
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again {
		t.Fatalf("capture: %v again %v", err, again)
	}
	dir := filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(fnKey(t, a), 0))
	if fi, err := os.Stat(filepath.Join(dir, webhook.FallbackCaptureTree, "cache", "torchinductor", "f")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("published file %v %v, want mode 0600", fi, err)
	}
	man, err := readCachedirManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if m := man.Modes["cache/torchinductor/f"]; m.Mode&0o777 != 0o600 {
		t.Errorf("manifest mode %o, want 0600", m.Mode)
	}
}

// A cold manifest that records every entry's mode but the root's does
// not pass the tree check: the seed would keep the staging root's owner.
func TestNSColdTreeNeedsTheRootsMode(t *testing.T) {
	tree := t.TempDir()
	writeFiles(t, tree, map[string]string{"cache/torchinductor/a.py": "a"})
	man := cachedirManifest{Files: []cachedirFile{{Path: "cache/torchinductor/a.py", Size: 1}},
		Modes: coldModes("cache", "cache/torchinductor", "cache/torchinductor/a.py")}
	if err := nsColdTreeMatches(tree, man); err == nil {
		t.Error("a tree without its root's mode matched")
	}
	man.Modes = coldModes(".", "cache", "cache/torchinductor", "cache/torchinductor/a.py")
	if err := nsColdTreeMatches(tree, man); err != nil {
		t.Errorf("a complete manifest: %v", err)
	}
}

// The capture holds its lock from the claim through the copy: a pod's
// readyCachedirGen or a disk freeing cannot interleave with a new
// generation's write. Fails without captureFallbackRank's lock.
func TestNSColdCaptureHoldsTheCaptureLock(t *testing.T) {
	a, _ := fallbackAgent(t)
	c := &criuAutoRestorer{a: a}
	pods := fastCapture(t, 1<<20)
	pod, _ := stampedPod(t, pods, "uid-lock", webhook.FallbackNSCold, map[string]string{"cache/torchinductor/a.py": "a"})
	id := webhook.FallbackCaptureID(fnKey(t, a), 0)
	hook := cachedirBeforeCopy
	t.Cleanup(func() { cachedirBeforeCopy = hook })
	copies := 0
	cachedirBeforeCopy = func(string) {
		copies++
		mu, _ := cachedirGenLocks.LoadOrStore(id, &sync.Mutex{})
		if mu.(*sync.Mutex).TryLock() {
			mu.(*sync.Mutex).Unlock()
			t.Error("the capture copies without holding the capture's lock")
		}
	}
	if again, err := c.captureFallbackRank(context.Background(), pod); err != nil || again || copies == 0 {
		t.Fatalf("capture: %v again %v after %d copies", err, again, copies)
	}
}

// diskFreeingAgent is an agent on node n1 short of disk, with a 1 MiB
// cold capture of rank 0 of key "cold" recorded as data says.
func diskFreeingAgent(t *testing.T, data map[string]string) (a *Agent, capture string) {
	t.Helper()
	dir := t.TempDir()
	id := webhook.FallbackCaptureID("cold", 0)
	writeFiles(t, filepath.Join(dir, id, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/k.bin": strings.Repeat("x", 1<<20)})
	kc := fake.NewSimpleClientset(cachedirRecord("cold", data))
	h := &diskHost{avail: uint64(3 * tib), total: uint64(4 * tib)}
	h.install(t)
	a = &Agent{kubeClient: kc, log: quietLog(), config: Config{NodeName: "n1", CheckpointDir: dir, CaptureDiskKeepPercent: 20}}
	a.noteDiskWanted(int64(h.avail)+1<<19, time.Now()) //nolint:gosec // test sizes
	return a, filepath.Join(dir, id)
}

// atLock holds capture id's lock and runs disk freeing until it reaches
// that lock, then calls at with the release (which may be called more
// than once). It returns once the lock is released and the freeing has
// finished, whatever at did.
func atLock(t *testing.T, a *Agent, id string, at func(unlock func())) {
	t.Helper()
	records := listRecords(t, a)
	unlock := sync.OnceFunc(lockCachedirCapture(id))
	reached := make(chan struct{})
	crash := nsColdFreeingCrash
	nsColdFreeingCrash = func(step string) bool {
		if step == "locking" {
			close(reached)
		}
		return false
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.retireForDisk(context.Background(), records, nil, time.Now())
	}()
	defer func() {
		unlock()
		<-done
		nsColdFreeingCrash = crash
	}()
	select {
	case <-reached:
		at(unlock)
	case <-time.After(10 * time.Second):
		t.Error("the freeing never reached the capture's lock")
	}
}

// Disk freeing that has reached the capture's lock waits for it: the
// capture stays while a pod's readyCachedirGen holds it. Fails without
// detachNSColdCapture's lock.
func TestDiskFreeingWaitsAtTheCaptureLock(t *testing.T) {
	a, dir := diskFreeingAgent(t, map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1",
		"startedAt.0": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "gen.0": testCachedirGen})
	atLock(t, a, webhook.FallbackCaptureID("cold", 0), func(unlock func()) {
		time.Sleep(200 * time.Millisecond)
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("the capture went while its lock was held: %v", err)
		}
		unlock()
	})
	if _, err := os.Stat(dir); err == nil {
		t.Error("the capture was not freed once the lock was released")
	}
}

// A fetched copy whose rank another generation took after the list (the
// owner retired it, a pod here captured again) is kept: the rank is read
// again under the capture's lock. Fails without detachNSColdCapture's
// still check.
func TestDiskFreeingKeepsAFetchedCopyRecapturedSinceTheList(t *testing.T) {
	const g2 = "22222222222222222222222222222222"
	a, dir := diskFreeingAgent(t, map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n2",
		"startedAt.0": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "gen.0": testCachedirGen})
	// The recapture holds the capture's lock while it takes the rank.
	atLock(t, a, webhook.FallbackCaptureID("cold", 0), func(func()) {
		cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
		rec, err := cms.Get(context.Background(), cachedirRecordName("cold"), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		rec.Data["gen.0"], rec.Data["node.0"] = g2, "n1"
		if _, err := cms.Update(context.Background(), rec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("the recaptured copy was freed: %v", err)
	}
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != cachedirComplete || d["gen.0"] != g2 {
		t.Errorf("record %v changed", d)
	}
}

// A copy a cancelled rails fetch may still write is left as it is: the
// cold rewrite neither removes its markers nor empties it. Fails without
// readyCachedirGen's railsFetchStillRunning check.
func TestReadyCachedirGenLeavesARunningRailsFetchAlone(t *testing.T) {
	defer func(p time.Duration) { railsJobPoll = p }(railsJobPoll)
	railsJobPoll = 5 * time.Millisecond
	a, cs := fallbackAgent(t)
	ctx := context.Background()
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 0)
	dir := filepath.Join(a.config.CheckpointDir, id)
	part := filepath.Join(dir, webhook.FallbackCaptureTree, "cache", "torchinductor", "part")
	writeFiles(t, filepath.Join(dir, webhook.FallbackCaptureTree), map[string]string{"cache/torchinductor/part": "x"})
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "owner.0": "ns-cold", "gen.0": testCachedirGen, "node.0": "n9"})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rails := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "rails", Namespace: a.config.Rails.Namespace}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if _, err := cs.CoreV1().Pods(rails.Namespace).Create(ctx, rails, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	a.railsRunning.Store(id, railsRunningJob{pod: "rails", job: railsJob{dir: filepath.Join(a.config.CheckpointDir, railsJobsDir), id: id + "-x"}})
	fetch := cachedirFetch
	t.Cleanup(func() { cachedirFetch = fetch })
	cachedirFetch = func(context.Context, *Agent, string) error {
		t.Error("fetched while a rails fetch may still write")
		return nil
	}
	if err := a.readyCachedirGen(ctx, key, 0, id, testCachedirGen); !errors.Is(err, errRailsFetchRunning) {
		t.Fatalf("readyCachedirGen: %v, want errRailsFetchRunning", err)
	}
	if _, err := os.Stat(part); err != nil {
		t.Errorf("the running fetch's file was removed: %v", err)
	}
}

// CodeRabbit (#4140): this node's own rank is marked freeing under the
// capture's lock, not before it: a capture of a new generation that took
// the rank (its record recreated) while the freeing waited for the lock
// keeps its copy and its record. Fails with the mark taken before the
// lock.
func TestDiskFreeingMarksItsOwnRankUnderTheLock(t *testing.T) {
	const g2 = "22222222222222222222222222222222"
	a, dir := diskFreeingAgent(t, map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1",
		"startedAt.0": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "gen.0": testCachedirGen})
	atLock(t, a, webhook.FallbackCaptureID("cold", 0), func(func()) {
		cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
		if err := cms.Delete(context.Background(), cachedirRecordName("cold"), metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
		rec := cachedirRecord("cold", map[string]string{"owner.0": "ns-cold", "rank.0": "complete", "node.0": "n1",
			"startedAt.0": time.Now().UTC().Format(time.RFC3339), "gen.0": g2})
		if _, err := cms.Create(context.Background(), rec, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
	})
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("the new generation's copy was freed: %v", err)
	}
	if d := getRecord(t, a, cachedirRecordName("cold")); d["rank.0"] != cachedirComplete || d["gen.0"] != g2 {
		t.Errorf("record %v: want the new generation complete", d)
	}
}
