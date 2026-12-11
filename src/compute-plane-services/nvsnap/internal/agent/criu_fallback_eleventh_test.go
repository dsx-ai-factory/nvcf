package agent

// Eleventh pass (#4140), missing tests: a cold namespace capture is
// trusted for its bytes, not its sizes or markers. Both fail on a4ced9b26.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const kernelRel = "cache/torchinductor/kernel.so"

// coldCaptureOn writes generation gen of capture id, its kernel body
// repeated to 4 KiB, under checkpointDir, as the capturing node does.
func coldCaptureOn(t *testing.T, checkpointDir, id, gen, body string) {
	t.Helper()
	src := t.TempDir()
	writeFiles(t, src, map[string]string{kernelRel: strings.Repeat(body, 4096/len(body))})
	a := &Agent{log: quietLog(), config: Config{CheckpointDir: checkpointDir, NodeName: "peer"}}
	if _, err := a.writeCachedirCapture(src, id, cachedirLimits{nsCold: true, gen: gen}); err != nil {
		t.Fatal(err)
	}
}

// peerServer serves checkpointDir with the agent's real peer handlers;
// wrap, when set, stands before the file handler.
func peerServer(t *testing.T, checkpointDir string, wrap func(http.HandlerFunc) http.HandlerFunc) string {
	t.Helper()
	p := &Agent{log: quietLog(), config: Config{CheckpointDir: checkpointDir}}
	file := http.HandlerFunc(p.readCheckpointFileHandler)
	if wrap != nil {
		file = wrap(file)
	}
	r := mux.NewRouter()
	r.HandleFunc("/v1/checkpoints/{id}/manifest", p.checkpointManifestHandler).Methods("GET")
	r.HandleFunc("/v1/checkpoints/{id}/file", file).Methods("GET")
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv.URL
}

// coldReceiver is a fetching agent whose record names generation gen of
// rank 0 of capture id.
func coldReceiver(t *testing.T, gen string) (a *Agent, key, id string) {
	t.Helper()
	a, cs := fallbackAgent(t)
	key = fnKey(t, a)
	id = webhook.FallbackCaptureID(key, 0)
	r := record(cachedirRecordName(key), map[string]string{"rank.0": "complete", "owner.0": "ns-cold", "gen.0": gen, "node.0": "peer"})
	r.Namespace = a.criuFailedNamespace()
	if _, err := cs.CoreV1().ConfigMaps(r.Namespace).Create(context.Background(), &r, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	a.log = logrus.New()
	a.log.SetOutput(io.Discard)
	a.config.NodeIP, a.config.ListenAddr = "10.0.0.99", ":8081"
	a.peerURLCheck = func(context.Context, string, string) string { return "" }
	return a, key, id
}

// listPeers points a's catalog at peers, in order; onAdd runs on each
// peer-add a posts.
func listPeers(t *testing.T, a *Agent, id string, peers []string, onAdd func()) {
	t.Helper()
	list := make([]map[string]string, len(peers))
	for i, u := range peers {
		list[i] = map[string]string{"node_name": "peer-" + strconv.Itoa(i), "agent_url": u}
	}
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sources"):
			_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_id": id, "peers": list})
		case strings.HasSuffix(r.URL.Path, "/peer-add"):
			onAdd()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(catalog.Close)
	a.config.CatalogURL = catalog.URL
}

// kernelOf is the receiver's copy of the kernel, "" when it has none.
func kernelOf(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, webhook.FallbackCaptureTree, filepath.FromSlash(kernelRel)))
	return string(b)
}

const genA, genB = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// A peer serves generation A's manifest, captures the rank again, then
// serves B's kernel of the same size. A is never marked ready with B's
// bytes.
func TestNSColdFetchNeverMarksAManifestReadyWithAnotherGenerationsBytes(t *testing.T) {
	pdir, recaptured := t.TempDir(), t.TempDir()
	a, key, id := coldReceiver(t, genA)
	coldCaptureOn(t, pdir, id, genA, "A")
	coldCaptureOn(t, recaptured, id, genB, "B") // the recapture, ready to swap in
	manA, err := os.ReadFile(filepath.Join(pdir, id, cachedirManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	var swapErr error
	var servedB atomic.Bool
	url := peerServer(t, pdir, func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("path") {
			case cachedirManifestFile:
				_, _ = w.Write(manA)
				return
			case webhook.FallbackCaptureTree + "/" + kernelRel:
				once.Do(func() {
					if swapErr = os.RemoveAll(filepath.Join(pdir, id)); swapErr == nil {
						swapErr = os.Rename(filepath.Join(recaptured, id), filepath.Join(pdir, id))
					}
				})
				if swapErr != nil {
					http.Error(w, swapErr.Error(), http.StatusInternalServerError)
					return
				}
				servedB.Store(true)
			}
			next(w, r)
		}
	})
	var adds atomic.Int32
	listPeers(t, a, id, []string{url}, func() { adds.Add(1) })
	err = a.readyCachedirGen(context.Background(), key, 0, id, genA)
	if swapErr != nil || !servedB.Load() {
		t.Fatalf("the peer did not serve B's kernel: %v", swapErr)
	}
	if err == nil {
		t.Error("readyCachedirGen accepted A's manifest with B's kernel")
	}
	if _, serr := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyGenFile(genA))); serr == nil {
		t.Errorf("generation A marked ready (err %v) with kernel %.8q...", err, kernelOf(filepath.Join(a.config.CheckpointDir, id)))
	}
	if n := adds.Load(); n != 0 {
		t.Errorf("the receiver advertised the mixed copy %d times", n)
	}
}

// A stale peer (the previous generation) is listed first, a healthy one
// second. The receiver skips the stale copy, fetches the current one, and
// advertises itself only once that copy is in place.
func TestNSColdFetchSkipsAStalePeerAndAdvertisesOnlyTheCurrentCopy(t *testing.T) {
	stale, healthy := t.TempDir(), t.TempDir()
	a, key, id := coldReceiver(t, genB)
	coldCaptureOn(t, stale, id, genA, "A")
	coldCaptureOn(t, healthy, id, genB, "B")
	var mu sync.Mutex
	var adds []string // the receiver's kernel at each peer-add
	listPeers(t, a, id, []string{peerServer(t, stale, nil), peerServer(t, healthy, nil)}, func() {
		mu.Lock()
		defer mu.Unlock()
		adds = append(adds, kernelOf(filepath.Join(a.config.CheckpointDir, id)))
	})
	if err := a.readyCachedirGen(context.Background(), key, 0, id, genB); err != nil {
		t.Errorf("readyCachedirGen: %v", err)
	}
	if got := kernelOf(filepath.Join(a.config.CheckpointDir, id)); got != strings.Repeat("B", 4096) {
		t.Errorf("the receiver holds %.8q..., want generation B's kernel", got)
	}
	if _, err := os.Stat(filepath.Join(a.cachedirReadyDir(id), webhook.FallbackReadyGenFile(genB))); err != nil {
		t.Errorf("generation B not marked ready: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(adds) == 0 {
		t.Error("the receiver never advertised itself")
	}
	for _, k := range adds {
		if k != strings.Repeat("B", 4096) {
			t.Errorf("the receiver advertised itself holding %.8q...", k)
		}
	}
}

// sha256Of is s's sha256, hex, as a manifest records it.
func sha256Of(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
