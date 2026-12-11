package agent

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// A re-capture that fails removes the capture it replaces, and its ready
// marker with it: a marker left behind tells a seeding pod a capture is
// whole when its tree and manifest are gone.
func TestCachedirFailedRecaptureWithdrawsReadyMarker(t *testing.T) {
	a := bundleAgent(t)
	src := cacheTree(t)
	id := webhook.FallbackCaptureID("k", 0)
	if _, err := a.writeCachedirCapture(src, id, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.markCachedirReady(id); err != nil {
		t.Fatal(err)
	}
	refused := errors.New("refused")
	if _, err := a.writeCachedirCapture(src, id, func() error { return refused }); !errors.Is(err, refused) {
		t.Fatalf("re-capture: %v, want %v", err, refused)
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the ready marker of a removed capture stays, or cannot be checked: %v", err)
	}
	if cachedirCaptureComplete(filepath.Join(a.config.CheckpointDir, id)) {
		t.Error("the failed re-capture is servable")
	}
}

// An entry the engine deletes while the tree's state is taken (a compile
// cache's temporary file) is a tree that changed: the capture is tried
// again on a later event, not given up.
func TestCachedirCaptureRetriesWhenAnEntryVanishes(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	defer func(w, s time.Duration) { cachedirWarmup, cachedirSettle = w, s }(cachedirWarmup, cachedirSettle)
	defer func(h func(string)) { onCachedirStateEntry = h }(onCachedirStateEntry)
	cachedirWarmup, cachedirSettle = 0, 0
	var tmp string
	pod := hostilePod(t, nil, func(vol string) {
		tmp = filepath.Join(vol, filepath.FromSlash("cache/torchinductor/tmp123.py"))
		plant(t, tmp, "partial")
	})
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor"})
	onCachedirStateEntry = func(p string) {
		if p == tmp {
			_ = os.Remove(tmp)
		}
	}
	a, _ := fallbackAgent(t)
	ctx := context.Background()
	key := fnKey(t, a)
	r := record(criuGroupConfigMapName(key), map[string]string{"state": "failed", "captures": "1", groupAgentBundleKey: fbBundle})
	if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	servePod(t, a, pod)
	again, err := (&criuAutoRestorer{a: a}).captureFallbackRank(ctx, pod)
	if err == nil || !again || !strings.Contains(err.Error(), "changed") {
		t.Errorf("an entry vanished while the state was taken: err %v, again %v; want a retry", err, again)
	}
	if cachedirCaptureComplete(filepath.Join(a.config.CheckpointDir, webhook.FallbackCaptureID(key, 1))) {
		t.Error("the capture of a changing tree is servable")
	}
}
