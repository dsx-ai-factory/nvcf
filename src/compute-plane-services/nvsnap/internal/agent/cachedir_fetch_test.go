// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// cachedirPeer serves capture id, written from cacheTree on an agent of
// its own, as a peer agent does; it returns the peer's URL.
func cachedirPeer(t *testing.T, id string) string {
	t.Helper()
	return cachedirPeerVia(t, id, nil)
}

// cachedirPeerVia is cachedirPeer with each request passed through mw.
func cachedirPeerVia(t *testing.T, id string, mw func(http.Handler) http.Handler) string {
	t.Helper()
	src := newTestAgent(t, t.TempDir())
	if _, err := src.captureCachedir(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/manifest", src.checkpointManifestHandler).Methods("GET")
	router.HandleFunc("/v1/checkpoints/{id}/file", src.readCheckpointFileHandler).Methods("GET")
	var h http.Handler = router
	if mw != nil {
		h = mw(router)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

// stagingEntries lists what the cachedir fetches staged under a's
// checkpoint directory.
func stagingEntries(t *testing.T, a *Agent) []string {
	t.Helper()
	ents, err := os.ReadDir(filepath.Join(a.config.CheckpointDir, cachedirStagingDirName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	return out
}

// A fetch lands in its own staging directory and is moved into the
// capture's directory whole: what an earlier, failed actor left there
// (no manifest, a file of its own) is replaced, the capture is marked
// ready, and the staging directory is gone.
func TestCachedirFetchInstallsTheStagedCaptureWhole(t *testing.T) {
	id := webhook.FallbackCaptureID("k", 0)
	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{{"node_name": "node-A", "agent_url": cachedirPeer(t, id)}})
	a, dir := receiverAgent(t, catalogURL)
	plant(t, filepath.Join(dir, id, webhook.FallbackCaptureTree, "cache", "torchinductor", "stale.py"), "left")
	if err := a.fetchCachedirCapture(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	assertPublishedWhole(t, a, id)
	if _, err := os.Stat(filepath.Join(dir, id, webhook.FallbackCaptureTree, "cache", "torchinductor", "stale.py")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a file the manifest does not list is in the published capture: %v", err)
	}
	if got := stagingEntries(t, a); len(got) != 0 {
		t.Errorf("staging left behind: %v", got)
	}
	if *peerAdds == 0 {
		t.Error("the node did not register as a source of the capture")
	}
	// A second fetch finds it whole here and fetches nothing.
	if err := a.EnsureLocal(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	assertPublishedWhole(t, a, id)
}

// A capture this node holds whole, unmarked (its writer stopped between
// the manifest and the marker), is marked by the next fetch, from what
// is here: no source is asked.
func TestCachedirFetchPublishesAWholeUnmarkedCapture(t *testing.T) {
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.writeCachedirCapture(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.fetchCachedirCapture(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	assertPublishedWhole(t, a, id)
}

// A ready marker of a capture that is not whole is withdrawn by a fetch,
// even one that fails; the directory's files are left for the installer
// or the reaper.
func TestCachedirFetchWithdrawsTheMarkerOfABrokenCapture(t *testing.T) {
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.writeCachedirCapture(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.markCachedirReady(id); err != nil {
		t.Fatal(err)
	}
	kept := filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", ".triton", "cache", "k.so")
	if err := os.Remove(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "cache", "torchinductor", "a.py")); err != nil {
		t.Fatal(err)
	}
	if err := a.fetchCachedirCapture(context.Background(), id); err == nil {
		t.Fatal("a fetch with no source succeeded")
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a broken capture keeps its ready marker: %v", err)
	}
	if _, err := os.Stat(kept); err != nil {
		t.Errorf("the failed fetch removed a file of the directory: %v", err)
	}
}

// The generic fetch never writes a cachedir capture into the checkpoint
// directory: only through staging.
func TestEnsureLocalInRefusesACachedirCaptureInPlace(t *testing.T) {
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("k", 0)
	plant(t, filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "x"), "theirs")
	if err := a.ensureLocalIn(context.Background(), a.config.CheckpointDir, id, true); err == nil {
		t.Fatal("fetched a cachedir capture into the checkpoint directory")
	}
	if b, err := os.ReadFile(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, "x")); err != nil || string(b) != "theirs" {
		t.Errorf("the refused fetch changed the directory: %q %v", b, err)
	}
}

// A staging directory a fetch of this agent owns stays; one no fetch
// owns goes once older than cachedirStagingStale.
func TestCachedirStagingSweep(t *testing.T) {
	a := bundleAgent(t)
	root := filepath.Join(a.config.CheckpointDir, cachedirStagingDirName)
	owned, abandoned, young := filepath.Join(root, "a.1"), filepath.Join(root, "a.2"), filepath.Join(root, "a.3")
	for _, d := range []string{owned, abandoned, young} {
		plant(t, filepath.Join(d, "f"), "x")
	}
	old := time.Now().Add(-2 * cachedirStagingStale)
	for _, d := range []string{owned, abandoned} {
		if err := os.Chtimes(d, old, old); err != nil {
			t.Fatal(err)
		}
	}
	cachedirStagingOwned.Store(owned, struct{}{})
	defer cachedirStagingOwned.Delete(owned)
	a.sweepCachedirStaging(time.Now())
	for d, want := range map[string]bool{owned: true, abandoned: false, young: true} {
		if _, err := os.Stat(d); (err == nil) != want {
			t.Errorf("%s: present %v, want %v", filepath.Base(d), err == nil, want)
		}
	}
}

// Retirement takes the marker first and is judged again under the lock:
// a capture that is no longer retirable stays, marker and all.
func TestRetireCachedirCaptureUnderItsLock(t *testing.T) {
	a := bundleAgent(t)
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.captureCachedir(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	if retired, err := a.retireCachedirCapture(id, func() bool { return false }); err != nil || retired {
		t.Fatalf("retired %v, %v; want kept", retired, err)
	}
	assertPublishedWhole(t, a, id)
	if retired, err := a.retireCachedirCapture(id, nil); err != nil || !retired {
		t.Fatalf("retired %v, %v", retired, err)
	}
	for _, p := range []string{filepath.Join(a.config.CheckpointDir, id), a.cachedirReadyDir(id)} {
		if _, err := os.Stat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s stays: %v", p, err)
		}
	}
	if _, err := a.retireCachedirCapture("not-a-capture", nil); err == nil {
		t.Error("retired a checkpoint that is not a cachedir capture")
	}
}

// A fetch that succeeds while this node's writer makes its final check
// of the same capture waits for the writer, and keeps what it published:
// the fetched copy is not moved over the writer's files.
func TestConcurrentSafeCachedirSuccessfulFetchDuringRecaptureWaitsForTheWriter(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	defer func(w, s time.Duration) { cachedirWarmup, cachedirSettle = w, s }(cachedirWarmup, cachedirSettle)
	defer func(h func(string)) { onCachedirStateEntry = h }(onCachedirStateEntry)
	cachedirWarmup, cachedirSettle = 0, 0
	pod := hostilePod(t, nil, func(string) {})
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor"})
	a, _ := fallbackAgent(t)
	ctx := context.Background()
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 1)
	// Another node holds a capture of the same ID with other files.
	catalogURL, _ := fakeCatalog(t, []map[string]string{{"node_name": "node-A", "agent_url": cachedirPeer(t, id)}})
	a.config.CatalogURL, a.config.NodeIP, a.config.ListenAddr = catalogURL, "10.0.0.99", ":8081"
	a.peerURLCheck = func(context.Context, string, string) string { return "" }
	r := record(criuGroupConfigMapName(key), map[string]string{"state": "failed", "captures": "1", groupAgentBundleKey: fbBundle})
	if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	servePod(t, a, pod)
	src, err := cachedirSource(pod)
	if err != nil {
		t.Fatal(err)
	}
	passes := 0
	fetched := make(chan error, 1)
	onCachedirStateEntry = func(p string) {
		if p != src {
			return
		}
		if passes++; passes != 2 {
			return
		}
		go func() { fetched <- a.fetchCachedirCapture(ctx, id) }()
		select {
		case err := <-fetched:
			fetched <- err
		case <-time.After(2 * time.Second):
		}
	}
	if again, err := (&criuAutoRestorer{a: a}).captureFallbackRank(ctx, pod); err != nil || again {
		t.Fatalf("capture: %v, again %v", err, again)
	}
	select {
	case err := <-fetched:
		if err != nil {
			t.Errorf("the fetch: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the fetch never ended")
	}
	assertPublishedWhole(t, a, id)
	man, err := readCachedirManifest(filepath.Join(a.config.CheckpointDir, id))
	if err != nil || man.Node != a.config.NodeName {
		t.Errorf("the published capture is not the writer's: %+v, %v", man, err)
	}
}

// An install finding the capture whole in its directory keeps it and
// drops the staged copy.
func TestCachedirInstallKeepsAWholeCapture(t *testing.T) {
	a := bundleAgent(t)
	a.config.NodeName = "writer"
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.captureCachedir(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	other := bundleAgent(t)
	other.config.NodeName = "other"
	src := cacheTree(t)
	plant(t, filepath.Join(src, "cache", "torchinductor", "more.py"), "more")
	if _, err := other.writeCachedirCapture(src, id, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.installStagedCachedir(id, filepath.Join(other.config.CheckpointDir, id)); err != nil {
		t.Fatal(err)
	}
	assertPublishedWhole(t, a, id)
	if man, err := readCachedirManifest(filepath.Join(a.config.CheckpointDir, id)); err != nil || man.Node != "writer" {
		t.Errorf("the whole capture was replaced: %+v, %v", man, err)
	}
}

// A fetched capture that cannot be installed leaves this node
// unregistered: the catalog lists a node as a source only once the
// capture is published here.
func TestCachedirFetchRegistersOnlyAfterInstall(t *testing.T) {
	id := webhook.FallbackCaptureID("k", 0)
	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{{"node_name": "node-A", "agent_url": cachedirPeer(t, id)}})
	a, dir := receiverAgent(t, catalogURL)
	// The capture's directory cannot be made: the install fails.
	plant(t, filepath.Join(dir, id), "not a directory")
	if err := a.fetchCachedirCapture(context.Background(), id); err == nil {
		t.Fatal("installed into a directory that cannot exist")
	}
	if n := atomic.LoadInt32(peerAdds); n != 0 {
		t.Errorf("registered as a source %d times with nothing published", n)
	}
	if got := stagingEntries(t, a); len(got) != 0 {
		t.Errorf("staging left behind: %v", got)
	}
}

// A fetch whose download is under way when this node's writer publishes
// the same capture keeps the writer's: the download completes into
// staging, and the install finds the capture whole and drops its copy.
func TestConcurrentSafeCachedirDownloadFinishingAfterTheWriterKeepsTheWritersCapture(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	defer func(w, s time.Duration) { cachedirWarmup, cachedirSettle = w, s }(cachedirWarmup, cachedirSettle)
	cachedirWarmup, cachedirSettle = 0, 0
	pod := hostilePod(t, nil, func(string) {})
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor"})
	a, _ := fallbackAgent(t)
	ctx, cancel := context.WithCancel(context.Background())
	key := fnKey(t, a)
	id := webhook.FallbackCaptureID(key, 1)
	// The peer holds the first file request until the writer has published.
	reached, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var once sync.Once
	peer := cachedirPeerVia(t, id, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/file") {
				once.Do(func() { close(reached) })
				<-release
			}
			next.ServeHTTP(w, r)
		})
	})
	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{{"node_name": "node-A", "agent_url": peer}})
	a.config.CatalogURL, a.config.NodeIP, a.config.ListenAddr = catalogURL, "10.0.0.99", ":8081"
	a.peerURLCheck = func(context.Context, string, string) string { return "" }
	r := record(criuGroupConfigMapName(key), map[string]string{"state": "failed", "captures": "1", groupAgentBundleKey: fbBundle})
	if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	servePod(t, a, pod)
	fetched, done := make(chan error, 1), make(chan struct{})
	go func() { defer close(done); fetched <- a.fetchCachedirCapture(ctx, id) }()
	// Registered after the servers, so it runs before they close: no
	// request stays blocked and the fetch has ended on every exit.
	t.Cleanup(func() {
		unblock()
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("the fetch did not end after cancel")
		}
	})
	select {
	case <-reached:
	case err := <-fetched:
		t.Fatalf("the fetch ended before its download: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the download never started")
	}
	if again, err := (&criuAutoRestorer{a: a}).captureFallbackRank(ctx, pod); err != nil || again {
		t.Fatalf("capture: %v, again %v", err, again)
	}
	unblock()
	select {
	case err := <-fetched:
		if err != nil {
			t.Errorf("the fetch: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the fetch never ended")
	}
	assertPublishedWhole(t, a, id)
	if man, err := readCachedirManifest(filepath.Join(a.config.CheckpointDir, id)); err != nil || man.Node != a.config.NodeName {
		t.Errorf("the published capture is not the writer's: %+v, %v", man, err)
	}
	if n := atomic.LoadInt32(peerAdds); n == 0 {
		t.Error("the node did not register as a source once the capture was published")
	}
	if got := stagingEntries(t, a); len(got) != 0 {
		t.Errorf("staging left behind: %v", got)
	}
}

// The shared tiers register a fetch only when it lands in place: a
// cachedir capture copied from the FSStore into staging is not this
// node's to serve until it is installed, and here the install fails.
func TestCachedirFetchFromTheSharedStoreRegistersOnlyAfterInstall(t *testing.T) {
	id := webhook.FallbackCaptureID("k", 0)
	catalogURL, peerAdds := fakeCatalog(t, nil)
	a, dir := receiverAgent(t, catalogURL)
	src := newTestAgent(t, t.TempDir())
	if _, err := src.captureCachedir(cacheTree(t), id, nil); err != nil {
		t.Fatal(err)
	}
	store := t.TempDir()
	if err := parallelCopyTree(context.Background(), filepath.Join(src.config.CheckpointDir, id), filepath.Join(store, id), 1); err != nil {
		t.Fatal(err)
	}
	// The FSStore lists a checkpoint by its inventory.
	plant(t, filepath.Join(store, id, "inventory.img"), "x")
	a.fsStore = newFSStore(store, a.log)
	plant(t, filepath.Join(dir, id), "not a directory")
	if err := a.fetchCachedirCapture(context.Background(), id); err == nil {
		t.Fatal("installed into a directory that cannot exist")
	}
	if n := atomic.LoadInt32(peerAdds); n != 0 {
		t.Errorf("registered as a source %d times with nothing published", n)
	}
	if got := stagingEntries(t, a); len(got) != 0 {
		t.Errorf("staging left behind: %v", got)
	}
}
