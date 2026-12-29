/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
)

// shaHex computes sha256 hex of b — handy in cascade tests for
// constructing matched (sha, body) pairs for fake peers.
func shaHex(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// newPeerAgent stands up a real httptest.Server backed by a fully-
// populated checkpoint dir on disk. Tests use this as the "source of
// truth" peer that EnsureLocal should fetch from.
func newPeerAgent(t *testing.T) (peerURL, checkpointID string, total int64) {
	t.Helper()
	dir := t.TempDir()
	id, totalSize, _ := makeCheckpointDir(t, dir)
	a := newTestAgent(t, dir)
	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/manifest", a.checkpointManifestHandler).Methods("GET")
	router.HandleFunc("/v1/checkpoints/{id}/file", a.readCheckpointFileHandler).Methods("GET")
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	return srv.URL, id, totalSize
}

// fakeCatalog returns a lightweight nvsnap-server stand-in. Its sole
// job is to serve /api/v1/checkpoints/{id}/sources with the supplied
// peer list and absorb /peer-add posts. The peerAdds counter lets
// tests verify the receiver registered itself after a successful
// fetch (the load-bearing 5d.1 invariant: every successful restore
// expands the fanout fan).
func fakeCatalog(t *testing.T, peers []map[string]string) (catalogURL string, peerAdds *int32) {
	t.Helper()
	var added int32
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/checkpoints/", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sources") && r.Method == http.MethodGet:
			parts := strings.Split(r.URL.Path, "/")
			id := parts[len(parts)-2]
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"checkpoint_id": id,
				"peers":         peers,
			})
		case strings.HasSuffix(r.URL.Path, "/peer-add") && r.Method == http.MethodPost:
			atomic.AddInt32(&added, 1)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL, &added
}

// receiverAgent constructs an Agent configured as a fetcher (empty
// CheckpointDir, catalog URL set, NodeIP/NodeName populated so
// peer-add can build a self URL). This is the agent under test in
// every cascade scenario.
func receiverAgent(t *testing.T, catalogURL string) (agent *Agent, dumpDir string) {
	t.Helper()
	dir := t.TempDir()
	log := logrus.New()
	log.SetOutput(io.Discard)
	a := &Agent{log: log}
	a.config.CheckpointDir = dir
	a.config.CatalogURL = catalogURL
	a.config.NodeName = "receiver-node"
	a.config.NodeIP = "10.0.0.99"
	a.config.ListenAddr = ":8081"
	// The catalog's peers here are local test servers, not agents on nodes.
	a.peerURLCheck = func(context.Context, string, string) string { return "" }
	recordWhatPeersHold(a)
	return a, dir
}

// TestEnsureLocal_SameNodeShortCircuit — checkpoint already on disk
// (capture-source node, or a previous restore deposited it). Cascade
// must NOT call /sources (no peer iteration needed). It IS allowed
// to fire peer-add as a self-heal in case the catalog forgot us
// during an agent restart.
func TestEnsureLocal_SameNodeShortCircuit(t *testing.T) {
	var sourcesCalls int32
	tripwire := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/sources"):
			atomic.AddInt32(&sourcesCalls, 1)
			t.Errorf("unexpected /sources call %s — same-node should short-circuit cascade", r.URL.Path)
			http.Error(w, "should not be called", http.StatusInternalServerError)
		case strings.HasSuffix(r.URL.Path, "/peer-add"):
			// Allowed: self-heal registration on every successful
			// EnsureLocal so the catalog converges on truth.
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer tripwire.Close()

	a, dir := receiverAgent(t, tripwire.URL)
	id, _, _ := makeCheckpointDir(t, dir)

	if err := a.EnsureLocal(t.Context(), id); err != nil {
		t.Fatalf("EnsureLocal: %v", err)
	}
	if atomic.LoadInt32(&sourcesCalls) != 0 {
		t.Errorf("/sources called %d times; same-node should short-circuit", sourcesCalls)
	}
	// inventory.img must still exist (we didn't blow it away).
	if _, err := os.Stat(filepath.Join(dir, id, "inventory.img")); err != nil {
		t.Errorf("local file gone after EnsureLocal: %v", err)
	}
}

// TestEnsureLocal_PeerSuccess — cascade's happy path. A single peer is
// alive; we fetch from it, dest dir mirrors the source, peer-add fires.
func TestEnsureLocal_PeerSuccess(t *testing.T) {
	peerURL, id, peerTotal := newPeerAgent(t)

	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{
		{"node_name": "node-A", "agent_url": peerURL},
	})

	a, dir := receiverAgent(t, catalogURL)
	if err := a.EnsureLocal(t.Context(), id); err != nil {
		t.Fatalf("EnsureLocal: %v", err)
	}

	// Walk dest dir and sum bytes; must equal peer's total.
	var got int64
	_ = filepath.Walk(filepath.Join(dir, id), func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			got += info.Size()
		}
		return nil
	})
	if got != peerTotal {
		t.Errorf("dest total = %d, want %d", got, peerTotal)
	}

	if atomic.LoadInt32(peerAdds) != 1 {
		t.Errorf("peer-add fired %d times, want 1 (every successful fetch must register self)", atomic.LoadInt32(peerAdds))
	}

	// Spot-check nested file landed in the right place.
	if _, err := os.Stat(filepath.Join(dir, id, "rootfs-diff", "etc", "hostname")); err != nil {
		t.Errorf("nested file missing: %v", err)
	}
}

// TestEnsureLocal_PeerFallover — first peer is unreachable, second
// peer succeeds. Validates the load-bearing claim that one dead node
// in the catalog doesn't take down restore.
func TestEnsureLocal_PeerFallover(t *testing.T) {
	goodURL, id, _ := newPeerAgent(t)

	// First peer points at a closed listener — connection refused.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close() // immediate close: future GETs get connection refused

	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{
		{"node_name": "dead-node", "agent_url": deadURL},
		{"node_name": "good-node", "agent_url": goodURL},
	})

	a, dir := receiverAgent(t, catalogURL)
	if err := a.EnsureLocal(t.Context(), id); err != nil {
		t.Fatalf("EnsureLocal: %v (expected fallover to good peer)", err)
	}
	if _, err := os.Stat(filepath.Join(dir, id, "inventory.img")); err != nil {
		t.Errorf("inventory.img missing after fallover: %v", err)
	}
	if atomic.LoadInt32(peerAdds) != 1 {
		t.Errorf("peer-add count = %d, want 1", atomic.LoadInt32(peerAdds))
	}
}

// TestEnsureLocal_AllPeersFail — every peer dead. Cascade
// must surface a clear error, NOT silently leave a partial dir behind.
func TestEnsureLocal_AllPeersFail(t *testing.T) {
	deadSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	id := "ckpt-allfail"
	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{
		{"node_name": "dead-A", "agent_url": deadURL},
		{"node_name": "dead-B", "agent_url": deadURL + "0"}, // also unreachable
	})

	a, dir := receiverAgent(t, catalogURL)
	err := a.EnsureLocal(t.Context(), id)
	if err == nil {
		t.Fatal("EnsureLocal: want error, got nil")
	}
	if !strings.Contains(err.Error(), "all 2 peers failed") {
		t.Errorf("error = %q, should mention 'all 2 peers failed'", err.Error())
	}
	if atomic.LoadInt32(peerAdds) != 0 {
		t.Errorf("peer-add fired %d times after total failure; want 0", atomic.LoadInt32(peerAdds))
	}
	// No partial checkpoint is taken for a whole one later. The directory
	// itself stays: a placeholder may hold it bind-mounted.
	if localCheckpointComplete(dir, id) {
		t.Error("a failed fetch reads as a complete checkpoint")
	}
	_ = filepath.WalkDir(filepath.Join(dir, id), func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			t.Errorf("file left behind after total failure: %s", p)
		}
		return nil
	})
}

// TestEnsureLocal_SkipsSelfInPeerList — catalog returns OUR own URL
// among peers (e.g., a stale entry from a prior restore on this node
// that lost its local copy). Cascade must skip and try real peers
// instead of fetching from itself.
func TestEnsureLocal_SkipsSelfInPeerList(t *testing.T) {
	goodURL, id, _ := newPeerAgent(t)

	// Build a catalog where the FIRST peer is "us". The receiver
	// agent's selfAgentURL = http://10.0.0.99:8081 (from receiverAgent
	// helper).
	catalogURL, peerAdds := fakeCatalog(t, []map[string]string{
		{"node_name": "receiver-node", "agent_url": "http://10.0.0.99:8081"},
		{"node_name": "real-peer", "agent_url": goodURL},
	})

	a, dir := receiverAgent(t, catalogURL)
	if err := a.EnsureLocal(t.Context(), id); err != nil {
		t.Fatalf("EnsureLocal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, id, "inventory.img")); err != nil {
		t.Errorf("inventory.img missing — should have fetched from real peer: %v", err)
	}
	if atomic.LoadInt32(peerAdds) != 1 {
		t.Errorf("peer-add count = %d, want 1", atomic.LoadInt32(peerAdds))
	}
}

// TestEnsureLocalHandler_PropagatesCascadeFailure — the HTTP wrapper
// that the restore caller hits. Cascade error → 502 with the error
// in the body so the caller can log it. Same-node hit → 204.
func TestEnsureLocalHandler_PropagatesCascadeFailure(t *testing.T) {
	// No peers: cascade must fail and the handler must
	// translate that into 502.
	id := "ckpt-handler-fail"
	catalogURL, _ := fakeCatalog(t, []map[string]string{})
	a, _ := receiverAgent(t, catalogURL)

	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/ensure-local", a.ensureLocalHandler).Methods("POST")
	srv := httptest.NewServer(router)
	defer srv.Close()

	resp, err := httpPostEmpty(srv.URL + "/v1/checkpoints/" + id + "/ensure-local")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want 502 for cascade failure", resp.StatusCode)
	}
}

// TestEnsureLocalHandler_SameNodeReturns204 — handler is the routing
// surface restore-side test-e2e calls; same-node short-circuit must
// be observable as a fast 204 (no body) so callers can `curl -f`.
func TestEnsureLocalHandler_SameNodeReturns204(t *testing.T) {
	catalogURL, _ := fakeCatalog(t, []map[string]string{})
	a, dir := receiverAgent(t, catalogURL)
	id, _, _ := makeCheckpointDir(t, dir)

	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/ensure-local", a.ensureLocalHandler).Methods("POST")
	srv := httptest.NewServer(router)
	defer srv.Close()

	resp, err := httpPostEmpty(srv.URL + "/v1/checkpoints/" + id + "/ensure-local")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		t.Errorf("status = %d, want 204", resp.StatusCode)
	}
}

// TestSelfAgentURL_DerivesPort — port comes from ListenAddr's :NNNN
// suffix; missing NodeIP yields empty (defensive — peer-add bails).
func TestSelfAgentURL_DerivesPort(t *testing.T) {
	tests := []struct {
		nodeIP, listenAddr, want string
	}{
		{"10.0.0.1", ":8081", "http://10.0.0.1:8081"},
		{"10.0.0.1", ":9090", "http://10.0.0.1:9090"},
		{"", ":8081", ""},
		{"10.0.0.1", "", "http://10.0.0.1:8081"}, // empty addr → default 8081
	}
	for _, tc := range tests {
		a := &Agent{}
		a.config.NodeIP = tc.nodeIP
		a.config.ListenAddr = tc.listenAddr
		got := a.selfAgentURL()
		if got != tc.want {
			t.Errorf("NodeIP=%q ListenAddr=%q → %q, want %q", tc.nodeIP, tc.listenAddr, got, tc.want)
		}
	}
}

// TestCheckpointManifest_LeavesOutNodeLocalRecords: a node's restore span
// (restoreSpanFile) is its own record, not part of the checkpoint, so its
// manifest does not offer it to peers.
func TestCheckpointManifest_LeavesOutNodeLocalRecords(t *testing.T) {
	dir := t.TempDir()
	id, wantTotal, wantCount := makeCheckpointDir(t, dir)
	if err := os.WriteFile(filepath.Join(dir, id, restoreSpanFile), []byte("33039\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	a := newTestAgent(t, dir)
	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/manifest", a.checkpointManifestHandler).Methods("GET")
	srv := httptest.NewServer(router)
	defer srv.Close()

	m, err := getPeerManifest(t.Context(), srv.URL, id)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range m.Files {
		if f.Path == restoreSpanFile {
			t.Fatalf("manifest lists the node's own %s", restoreSpanFile)
		}
	}
	if m.FileCount != wantCount || m.TotalSize != wantTotal {
		t.Errorf("manifest = %d files, %d bytes; want %d, %d (the checkpoint's files only)", m.FileCount, m.TotalSize, wantCount, wantTotal)
	}
}

// TestEnsureLocal_PeerFetchSkipsNodeLocalRecords: a peer on an older
// agent still lists its restore span; the fetching node does not copy it,
// so it is still new to the checkpoint (hasRestoreSpan false): it budgets
// with the learned span, not the peer's, and records a sample of its own.
func TestEnsureLocal_PeerFetchSkipsNodeLocalRecords(t *testing.T) {
	peerDir := t.TempDir()
	id, _, _ := makeCheckpointDir(t, peerDir)
	if err := os.WriteFile(filepath.Join(peerDir, id, restoreSpanFile), []byte("33039\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	peer := newTestAgent(t, peerDir)
	router := mux.NewRouter()
	// The manifest an older agent serves: every regular file, its own
	// restore span included.
	router.HandleFunc("/v1/checkpoints/{id}/manifest", func(w http.ResponseWriter, _ *http.Request) {
		type file struct {
			Path string `json:"path"`
			Size int64  `json:"size"`
		}
		var files []file
		root := filepath.Join(peerDir, id)
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, p)
			files = append(files, file{Path: filepath.ToSlash(rel), Size: info.Size()})
			return nil
		})
		_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_id": id, "file_count": len(files), "files": files})
	}).Methods("GET")
	router.HandleFunc("/v1/checkpoints/{id}/file", peer.readCheckpointFileHandler).Methods("GET")
	srv := httptest.NewServer(router)
	defer srv.Close()

	catalogURL, _ := fakeCatalog(t, []map[string]string{{"node_name": "node-A", "agent_url": srv.URL}})
	a, dir := receiverAgent(t, catalogURL)
	if err := a.EnsureLocal(t.Context(), id); err != nil {
		t.Fatalf("EnsureLocal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, id, "inventory.img")); err != nil {
		t.Fatalf("checkpoint not fetched: %v", err)
	}
	if hasRestoreSpan(filepath.Join(dir, id)) {
		t.Errorf("the fetching node copied the peer's %s: it looks restored before its first restore", restoreSpanFile)
	}
}

func TestNodeLocalCheckpointFile(t *testing.T) {
	for rel, want := range map[string]bool{
		restoreSpanFile:               true,
		"./" + restoreSpanFile:        true,
		"inventory.img":               false,
		"gpushare/" + restoreSpanFile: false,
		"rootfs-diff/etc/hostname":    false,
	} {
		if got := nodeLocalCheckpointFile(rel); got != want {
			t.Errorf("nodeLocalCheckpointFile(%q) = %v, want %v", rel, got, want)
		}
	}
}

const rangeID = "ckpt-range"
const testNonce = "aaaabbbbccccdddd1111222233334444"
const otherNonce = "1111222233334444aaaabbbbccccdddd"
const nonceHeader = "X-Nvsnap-Capture-Nonce"

// Each peer lists the same inventory. A fault can intercept individual
// range requests without changing how the manifest and small file are served.
type rangePeer struct {
	manifest, inventories, ranges atomic.Int64
	nonce, marker                 string
	fault                         func(http.ResponseWriter, *http.Request, int64) bool
}

func taggedPeer() *rangePeer { return &rangePeer{nonce: testNonce} }

func (p *rangePeer) serve(tb testing.TB, data []byte) string {
	tb.Helper()
	marker := p.marker
	if marker == "" {
		marker = p.nonce
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.nonce != "" {
			w.Header().Set(nonceHeader, p.nonce)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/manifest"):
			p.manifest.Add(1)
			files := []map[string]any{{"path": "inventory.img", "size": 3}, {"path": "pages.img", "size": len(data)}}
			if marker != "" {
				files = append(files, map[string]any{"path": "snapshot.nonce", "size": len(marker)})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"checkpoint_id": rangeID, "capture_nonce": p.nonce, "file_count": len(files), "total_size": len(data) + 3 + len(marker), "files": files,
			})
		case r.URL.Query().Get("path") == "snapshot.nonce" && marker != "":
			_, _ = io.WriteString(w, marker)
		case r.URL.Query().Get("path") == "inventory.img":
			p.inventories.Add(1)
			_, _ = io.WriteString(w, "inv")
		case r.URL.Query().Get("path") == "pages.img":
			n := p.ranges.Add(1)
			if p.fault != nil && p.fault(w, r, n) {
				return
			}
			http.ServeContent(w, r, "pages.img", time.Time{}, bytes.NewReader(data))
		default:
			http.NotFound(w, r)
		}
	}))
	tb.Cleanup(srv.Close)
	return srv.URL
}

func (p *rangePeer) catalogPeer(t *testing.T, node string, data []byte) map[string]string {
	return map[string]string{"node_name": node, "agent_url": p.serve(t, data)}
}

func TestEnsureLocal_PeerCaptureCollision(t *testing.T) {
	size := int(rangeFetchThreshold) + 37
	left, right := bytes.Repeat([]byte("a"), size), bytes.Repeat([]byte("b"), size)
	for _, tc := range []struct{ name, a, b string }{
		{"unmarked", "", ""},
		{"distinct", testNonce, otherNonce},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := &rangePeer{nonce: tc.a}, &rangePeer{nonce: tc.b}
			catalog, _ := fakeCatalog(t, []map[string]string{first.catalogPeer(t, "one", left), second.catalogPeer(t, "two", right)})
			a, dir := receiverAgent(t, catalog)
			if err := a.EnsureLocal(t.Context(), rangeID); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(dir, rangeID, "pages.img"))
			if err != nil || (!bytes.Equal(got, left) && !bytes.Equal(got, right)) {
				t.Fatalf("mixed bytes from same-size captures (requests %d + %d): %v", first.ranges.Load(), second.ranges.Load(), err)
			}
			if first.ranges.Load()+second.ranges.Load() != 1 || first.ranges.Load() != first.inventories.Load() || second.ranges.Load() != second.inventories.Load() {
				t.Fatal("mixed files from separate captures")
			}
		})
	}
}

func TestEnsureLocal_PeerCaptureNonceResponse(t *testing.T) {
	for _, tc := range []struct{ name, header, marker string }{
		{"downgrade", "", testNonce},
		{"changed", otherNonce, testNonce},
		{"wrong-marker", testNonce, otherNonce},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := taggedPeer()
			peer.marker = tc.marker
			peer.fault = func(w http.ResponseWriter, r *http.Request, _ int64) bool {
				if r.Header.Get(nonceHeader) != testNonce {
					t.Error("request not pinned to the listed capture")
				}
				w.Header().Del(nonceHeader)
				if tc.header != "" {
					w.Header().Set(nonceHeader, tc.header)
				}
				return false
			}
			catalog, adds := fakeCatalog(t, []map[string]string{peer.catalogPeer(t, "changed", []byte("wrong"))})
			a, dir := receiverAgent(t, catalog)
			if err := a.EnsureLocal(t.Context(), rangeID); err == nil || peer.ranges.Load() == 0 || atomic.LoadInt32(adds) != 0 || localCheckpointComplete(dir, rangeID) {
				t.Fatalf("published an unverified file: %v", err)
			}
		})
	}
}

func TestEnsureLocal_PeerLegacyBackup(t *testing.T) {
	// The extra nonce file must not make a complete older copy a
	// strict subset of the first listing when that source disappears.
	first, old := taggedPeer(), &rangePeer{marker: otherNonce}
	first.fault = func(w http.ResponseWriter, r *http.Request, _ int64) bool {
		http.NotFound(w, r)
		return true
	}
	catalog, adds := fakeCatalog(t, []map[string]string{
		first.catalogPeer(t, "new", []byte("bad")), old.catalogPeer(t, "old", []byte("old")),
	})
	a, dir := receiverAgent(t, catalog)
	if err := a.EnsureLocal(t.Context(), rangeID); err != nil {
		t.Fatal(err)
	}
	if first.ranges.Load() != 1 || old.inventories.Load() != 1 || atomic.LoadInt32(adds) != 1 {
		t.Error("did not retry from scratch with the older copy")
	}
	if b, err := os.ReadFile(filepath.Join(dir, rangeID, "pages.img")); err != nil || string(b) != "old" {
		t.Errorf("wrong payload from older peer: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(dir, rangeID, "snapshot.nonce")); !os.IsNotExist(err) {
		t.Error("kept the nonce of the failed copy")
	}
}

func TestEnsureLocal_FailedCleanupCannotPromoteStaleNonce(t *testing.T) {
	old := new(rangePeer)
	catalog, adds := fakeCatalog(t, []map[string]string{old.catalogPeer(t, "old", []byte("old"))})
	a, dir := receiverAgent(t, catalog)
	a.fsStore = &fsStore{basePath: t.TempDir()}
	mustWrite(t, filepath.Join(a.fsStore.basePath, rangeID, "inventory.img"), "inv")
	mustWrite(t, filepath.Join(a.fsStore.basePath, rangeID, "snapshot.nonce"), testNonce)
	checks := 0
	ctx := withFetchCheck(t.Context(), func(local string) error {
		checks++
		if checks != 1 {
			return nil
		}
		// Stop the cleanup walk before it can remove the first copy's nonce.
		blocked := filepath.Join(local, "blocked")
		if err := os.Mkdir(blocked, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(blocked, 0o700) })
		if _, err := os.ReadDir(blocked); err == nil {
			t.Skip("test requires permission checks on directories")
		}
		return errors.New("reject first copy")
	})
	if err := a.EnsureLocal(ctx, rangeID); err == nil || checks != 1 || old.manifest.Load() != 0 || atomic.LoadInt32(adds) != 0 || localCheckpointComplete(dir, rangeID) {
		t.Fatalf("retried with the first copy's nonce still present: checks=%d err=%v", checks, err)
	}
}

func TestPeerCaptureNonce(t *testing.T) {
	root := t.TempDir()
	const id = "same-id"
	dir := filepath.Join(root, id)
	if err := reserveCaptureDir(dir); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, "inventory.img"), "inv")
	marker := filepath.Join(dir, "snapshot.nonce")
	a := newTestAgent(t, root)
	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/manifest", a.checkpointManifestHandler)
	router.HandleFunc("/v1/checkpoints/{id}/file", a.readCheckpointFileHandler)
	srv := httptest.NewServer(router)
	defer srv.Close()
	read := func(want string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/checkpoints/"+id+"/file?path=inventory.img", http.NoBody)
		r.Header.Set(nonceHeader, want)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w
	}
	if _, err := getPeerManifest(t.Context(), srv.URL, id); err == nil {
		t.Error("listed a partial capture")
	}
	if localCheckpointComplete(root, id) {
		t.Error("an interrupted local dump with an inventory looks complete")
	}
	nonce, err := hex.DecodeString(testNonce)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeCaptureNonce(dir, nonce); err != nil {
		t.Fatal(err)
	}
	if err := reserveCaptureDir(dir); !os.IsExist(err) {
		t.Fatal("same-ID capture reused another capture's directory")
	}
	if !localCheckpointComplete(root, id) {
		t.Error("a validated local dump looks incomplete")
	}
	catalog, _ := fakeCatalog(t, []map[string]string{{"node_name": "peer", "agent_url": srv.URL}})
	dst, out := receiverAgent(t, catalog)
	if err := dst.EnsureLocal(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(out, id, "snapshot.nonce")); err != nil || string(b) != testNonce {
		t.Fatalf("lost capture identity: %q %v", b, err)
	}
	if w := read(testNonce); w.Code != http.StatusOK || w.Header().Get(nonceHeader) != testNonce {
		t.Error("matching file response didn't identify its capture")
	}
	if w := read(""); w.Code != http.StatusOK {
		t.Error("old client cannot read a new capture")
	}
	mustWrite(t, marker, otherNonce)
	if w := read(testNonce); w.Code != http.StatusConflict {
		t.Error("served a different capture after listing")
	}
	for _, bad := range []string{"", "truncated", strings.Repeat("!", len(testNonce)), testNonce + "extra"} {
		mustWrite(t, marker, bad)
		if _, err := getPeerManifest(t.Context(), srv.URL, id); err == nil {
			t.Errorf("served invalid capture nonce %q as a legacy checkpoint", bad)
		}
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if w := read(testNonce); w.Code != http.StatusConflict {
		t.Error("served an older unmarked capture after listing")
	}
}

// A source dies during a range. With enough workers the source also
// holds a sibling request that must be canceled. With one worker the
// partial response must be retried serially. The 404 case loses an
// alternate on every range.
func TestEnsureLocal_PeerRangeRecovery(t *testing.T) {
	data := randomBytes(t, int(rangeFetchThreshold)+37)
	for _, death := range []bool{false, true} {
		t.Run(fmt.Sprintf("death=%v", death), func(t *testing.T) {
			bad, good, fast := taggedPeer(), taggedPeer(), taggedPeer()
			overlap := death && peerFetchConcurrency >= 8
			blocked, canceled := make(chan struct{}), make(chan struct{})
			var failed sync.Map
			var retried atomic.Bool
			good.fault = func(_ http.ResponseWriter, r *http.Request, _ int64) bool {
				if r.Header.Get(nonceHeader) != testNonce || !strings.HasPrefix(r.Header.Get("Range"), "bytes=") || r.Header.Get("Range") == fmt.Sprintf("bytes=0-%d", len(data)-1) {
					t.Error("expected a partial range pinned to the listed capture")
				}
				if _, ok := failed.Load(r.Header.Get("Range")); ok {
					retried.Store(true)
				}
				return false
			}
			fast.fault = good.fault
			a, root := receiverAgent(t, "")
			bad.fault = func(w http.ResponseWriter, r *http.Request, n int64) bool {
				if overlap {
					switch n {
					case 1:
						return false
					case 2:
						select {
						case <-blocked:
						case <-r.Context().Done():
							return true
						}
					default:
						if n == 3 {
							close(blocked)
						}
						<-r.Context().Done()
						if n == 3 {
							close(canceled)
						}
						return true
					}
				}
				// The small file must have landed before the failure.
				for {
					if _, err := os.Stat(filepath.Join(root, rangeID, "inventory.img")); err == nil {
						break
					}
					select {
					case <-r.Context().Done():
						return true
					case <-time.After(time.Millisecond):
					}
				}
				failed.Store(r.Header.Get("Range"), true)
				if !death {
					http.NotFound(w, r)
					return true
				}
				var start, end int64
				_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", fmt.Sprint(end-start+1))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("partial"))
				return true
			}
			peers := []map[string]string{bad.catalogPeer(t, "bad", data), good.catalogPeer(t, "good", data), fast.catalogPeer(t, "fast", data)}
			if !overlap {
				// A serial fetch requests the inventory first, then the
				// first large range from the next peer.
				peers[0], peers[1] = peers[1], peers[0]
			}
			catalog, adds := fakeCatalog(t, peers)
			a.config.CatalogURL = catalog
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var logs bytes.Buffer
			a.log.SetOutput(&logs)
			if err := a.EnsureLocal(ctx, rangeID); err != nil {
				t.Fatal(err)
			}
			for _, p := range []*rangePeer{bad, good, fast} {
				if p.manifest.Load() != 1 || p.ranges.Load() == 0 {
					t.Errorf("manifests=%d ranges=%d, want one manifest and ranges from every peer", p.manifest.Load(), p.ranges.Load())
				}
			}
			if !retried.Load() {
				t.Error("no healthy peer retried the failed range")
			}
			if overlap {
				select {
				case <-canceled:
				case <-ctx.Done():
					t.Error("did not cancel the blocked sibling range")
				}
			}
			if n := bad.inventories.Load() + good.inventories.Load() + fast.inventories.Load(); n != 1 || atomic.LoadInt32(adds) != 1 {
				t.Errorf("inventory fetched %d times, registrations=%d, want one of each", n, atomic.LoadInt32(adds))
			}
			if got, err := os.ReadFile(filepath.Join(root, rangeID, "pages.img")); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("wrong payload after recovery: %v", err)
			}
			if !strings.Contains(logs.String(), "bytes_per_second") {
				t.Error("missing per-source rate")
			}
		})
	}
}

func TestEnsureLocal_InvalidPeerManifests(t *testing.T) {
	const inv = `{"path":"inventory.img","size":3}`
	for _, tc := range []struct {
		name, id, files string
		count, size     int
	}{
		{"wrong id", "another", inv, 1, 3},
		{"empty", rangeID, "", 0, 0},
		{"missing entry", rangeID, inv, 2, 3},
		{"wrong size", rangeID, inv, 1, 4},
		{"duplicate", rangeID, inv + "," + inv, 2, 6},
		{"unsafe alias", rangeID, inv + `,{"path":"../inventory.img","size":3}`, 2, 6},
		{"absent inventory", rangeID, `{"path":"pages.img","size":3}`, 1, 3},
		{"old server partial dump", rangeID, inv + `,{"path":"snapshot.nonce","size":0}`, 2, 3},
		{"reserved nonce directory", rangeID, inv + `,{"path":"snapshot.nonce/data","size":3}`, 2, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/manifest") {
					_, _ = fmt.Fprintf(w, `{"checkpoint_id":%q,"file_count":%d,"total_size":%d,"files":[%s]}`, tc.id, tc.count, tc.size, tc.files)
					return
				}
				reads.Add(1)
				_, _ = io.WriteString(w, "bad")
			}))
			defer srv.Close()
			catalog, adds := fakeCatalog(t, []map[string]string{{"node_name": "bad", "agent_url": srv.URL}})
			a, root := receiverAgent(t, catalog)
			if err := a.EnsureLocal(t.Context(), rangeID); err == nil || reads.Load() != 0 || atomic.LoadInt32(adds) != 0 || localCheckpointComplete(root, rangeID) {
				t.Fatalf("accepted invalid inventory: %v, reads=%d", err, reads.Load())
			}
		})
	}
}

func TestEnsureLocal_PeerRangeFailure(t *testing.T) {
	data := make([]byte, rangeFetchThreshold)
	for _, cancelRequest := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelRequest), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			fault := func(w http.ResponseWriter, r *http.Request, _ int64) bool {
				if cancelRequest {
					cancel()
					<-r.Context().Done()
				} else {
					http.NotFound(w, r)
				}
				return true
			}
			first, second := &rangePeer{nonce: testNonce, fault: fault}, &rangePeer{nonce: testNonce, fault: fault}
			catalog, adds := fakeCatalog(t, []map[string]string{first.catalogPeer(t, "first", data), second.catalogPeer(t, "second", data)})
			a, root := receiverAgent(t, catalog)
			if err := a.EnsureLocal(ctx, rangeID); err == nil || atomic.LoadInt32(adds) != 0 || localCheckpointComplete(root, rangeID) {
				t.Fatalf("published unsuccessful fetch: %v", err)
			}
			if files, err := os.ReadDir(filepath.Join(root, rangeID)); err != nil || len(files) > 0 {
				t.Fatalf("partial files left behind: %v %v", files, err)
			}
		})
	}
}

// A receiver can still be listed as a source after an eviction. The
// inventory file may have landed before any of its siblings.
func TestPeerReadRefusesActiveFetch(t *testing.T) {
	dir := t.TempDir()
	id, _, _ := makeCheckpointDir(t, dir)
	a := newTestAgent(t, dir)
	router := mux.NewRouter()
	router.HandleFunc("/v1/checkpoints/{id}/manifest", a.checkpointManifestHandler)
	router.HandleFunc("/v1/checkpoints/{id}/file", a.readCheckpointFileHandler)
	check := func(available bool) {
		t.Helper()
		for _, endpoint := range []string{"manifest", "file?path=inventory.img"} {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/checkpoints/"+id+"/"+endpoint, http.NoBody)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if (w.Code == http.StatusOK) != available {
				t.Errorf("endpoint %s status %d want available=%v", endpoint, w.Code, available)
			}
		}
	}
	check(true)
	before := peerReadGuard(dir, id)
	if err := beginLocalFetch(dir, id); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, id, "inventory.img"), "partial")
	check(false)
	during := peerReadGuard(dir, id)
	if err := endLocalFetch(dir, id, true); err != nil {
		t.Fatal(err)
	}
	check(true)
	if before() || during() {
		t.Fatal("fetch that finished during a read left a stale guard valid")
	}
}

func TestEnsureLocal_PeerManifestMismatch(t *testing.T) {
	wrong, left, right := taggedPeer(), taggedPeer(), taggedPeer()
	want := []byte("good")
	bad := wrong.catalogPeer(t, "wrong", []byte("other"))
	catalog, _ := fakeCatalog(t, []map[string]string{bad, bad, left.catalogPeer(t, "left", want), right.catalogPeer(t, "right", want)})
	a, dir := receiverAgent(t, catalog)
	if err := a.EnsureLocal(t.Context(), rangeID); err != nil {
		t.Fatal(err)
	}
	if wrong.manifest.Load() != 1 || wrong.inventories.Load() != 0 || wrong.ranges.Load() != 0 {
		t.Error("duplicated or incompatible peer was used")
	}
	if got, err := os.ReadFile(filepath.Join(dir, rangeID, "pages.img")); err != nil || !bytes.Equal(got, want) {
		t.Errorf("pages %q, %v", got, err)
	}
}

// A per-server bandwidth budget shared across all its HTTP connections.
// Pace in MiB increments so sub-millisecond timers don't set the rate.
type peerBandwidth struct {
	mu      sync.Mutex
	pending int
	next    time.Time
}

type pacedResponse struct {
	http.ResponseWriter
	link *peerBandwidth
}

func (w pacedResponse) Write(b []byte) (int, error) {
	l := w.link
	l.mu.Lock()
	l.pending += len(b)
	if l.pending >= 1<<20 {
		if now := time.Now(); l.next.Before(now) {
			l.next = now
		}
		l.next = l.next.Add(time.Second * time.Duration(l.pending) / (256 << 20))
		l.pending = 0
	}
	when := l.next
	l.mu.Unlock()
	if wait := time.Until(when); wait > 0 {
		time.Sleep(wait)
	}
	return w.ResponseWriter.Write(b)
}

// BenchmarkPeerHTTPFetch includes probing, transfer and fsync to disk.
// The cap models independent source bottlenecks on loopback. The control
// measures the same loop without a cap. Neither measures a GPU cluster.
func BenchmarkPeerHTTPFetch(b *testing.B) {
	data := make([]byte, 128<<20)
	for i := range data {
		data[i] = byte((i ^ (i >> 19)) & 0xff)
	}
	want := shaHex(data)
	for _, limit := range []bool{true, false} {
		for _, count := range []int{1, 3} {
			b.Run(fmt.Sprintf("limited=%v/peers=%d", limit, count), func(b *testing.B) {
				dir := b.TempDir()
				a := &Agent{log: quietLog()}
				sources := &catalogSources{CheckpointID: rangeID}
				for i := range count {
					p := taggedPeer()
					if limit {
						link := new(peerBandwidth)
						p.fault = func(w http.ResponseWriter, r *http.Request, _ int64) bool {
							http.ServeContent(pacedResponse{w, link}, r, "pages.img", time.Time{}, bytes.NewReader(data))
							return true
						}
					}
					sources.Peers = append(sources.Peers, peerInfo{NodeName: fmt.Sprintf("source-%d", i), AgentURL: p.serve(b, data)})
				}
				b.SetBytes(int64(len(data)))
				b.ResetTimer()
				for range b.N {
					if err := a.fetchFromPeers(b.Context(), rangeID, dir, sources, false); err != nil {
						b.Fatal(err)
					}
					b.StopTimer()
					got, err := os.ReadFile(filepath.Join(dir, "pages.img"))
					if err != nil || shaHex(got) != want {
						b.Fatalf("checkpoint verification failed: %v", err)
					}
					if err := clearFiles(dir); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
			})
		}
	}
}

// Observe the actual request deadlines at the transport boundary.
// Inject a timeout there without racing a wall-clock timer on busy CI.
type deadlineTransport struct {
	http.RoundTripper
	peer         string
	manifest     bool
	outer        time.Time
	minDeadline  time.Time
	tooEarly     atomic.Bool
	failed, late atomic.Bool
}

func (d *deadlineTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasPrefix(r.URL.String(), d.peer+"/") && strings.HasSuffix(r.URL.Path, "/manifest") == d.manifest {
		if !d.minDeadline.IsZero() {
			if end, ok := r.Context().Deadline(); !ok || end.Before(d.minDeadline) {
				d.tooEarly.Store(true)
				return nil, context.DeadlineExceeded
			}
			return d.RoundTripper.RoundTrip(r)
		}
		d.failed.Store(true)
		if end, ok := r.Context().Deadline(); !ok || end.After(d.outer) || (!d.manifest && !end.Before(d.outer)) {
			d.late.Store(true)
		}
		return nil, context.DeadlineExceeded
	}
	return d.RoundTripper.RoundTrip(r)
}

func TestEnsureLocal_OnlyPeerKeepsManifestBudget(t *testing.T) {
	only := new(rangePeer).catalogPeer(t, "only", []byte("pages"))
	catalog, adds := fakeCatalog(t, []map[string]string{only})
	a, dir := receiverAgent(t, catalog)
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	client := peerHTTPClient
	transport := &deadlineTransport{RoundTripper: client.Transport, peer: only["agent_url"], manifest: true, minDeadline: deadline}
	peerHTTPClient = &http.Client{Transport: transport, CheckRedirect: client.CheckRedirect}
	defer func() { peerHTTPClient = client }()
	if err := a.EnsureLocal(ctx, rangeID); err != nil || transport.tooEarly.Load() || atomic.LoadInt32(adds) != 1 || !localCheckpointComplete(dir, rangeID) {
		t.Fatalf("sole manifest got a speculative probe timeout: %v", err)
	}
}

// A short caller deadline must still leave time for a healthy peer.
func TestEnsureLocal_PeerDeadlineLeavesRoomForRetry(t *testing.T) {
	for _, blocked := range []string{"manifest", "files"} {
		t.Run(blocked, func(t *testing.T) {
			bad, good := taggedPeer(), taggedPeer()
			stalled := bad.catalogPeer(t, "bad", []byte("good"))
			catalog, adds := fakeCatalog(t, []map[string]string{stalled, good.catalogPeer(t, "good", []byte("good"))})
			a, dir := receiverAgent(t, catalog)
			deadline := time.Now().Add(15 * time.Second)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			client := peerHTTPClient
			transport := &deadlineTransport{RoundTripper: client.Transport, peer: stalled["agent_url"], manifest: blocked == "manifest", outer: deadline}
			peerHTTPClient = &http.Client{Transport: transport, CheckRedirect: client.CheckRedirect}
			defer func() { peerHTTPClient = client }()
			err := a.EnsureLocal(ctx, rangeID)
			if err != nil || !transport.failed.Load() || transport.late.Load() || atomic.LoadInt32(adds) != 1 || !localCheckpointComplete(dir, rangeID) {
				t.Fatalf("did not reserve retry time for %s: %v", blocked, err)
			}
		})
	}
}

type peerRoundTrip func(*http.Request) (*http.Response, error)

func (rt peerRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return rt(r) }

// Both file requests start with an alternate and expire together. Only
// one source should retire. The other gets the remaining file budget for
// both retries, even if the peer is still stalled when that budget ends.
func TestPeerFetchConcurrentTimeouts(t *testing.T) {
	for _, stalled := range []bool{false, true} {
		t.Run(fmt.Sprintf("still_stalled=%t", stalled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				workers, client := peerFetchConcurrency, peerHTTPClient
				defer func() { peerFetchConcurrency, peerHTTPClient = workers, client }()
				peerFetchConcurrency = 2
				deadline := time.Now().Add(time.Minute)
				ctx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()
				var mu sync.Mutex
				short, full := map[string]int{}, map[string]int{}
				peerHTTPClient = &http.Client{Transport: peerRoundTrip(func(r *http.Request) (*http.Response, error) {
					body := fmt.Sprintf(`{"checkpoint_id":"ckpt-range","capture_nonce":%q,"file_count":2,"files":[{"path":"inventory.img","size":3},{"path":"snapshot.nonce","size":32}]}`, testNonce)
					if !strings.HasSuffix(r.URL.Path, "/manifest") {
						end, _ := r.Context().Deadline()
						mu.Lock()
						if end.Equal(deadline) {
							full[r.Host]++
						} else {
							short[r.Host]++
						}
						mu.Unlock()
						if !end.Equal(deadline) || stalled {
							<-r.Context().Done()
							return nil, r.Context().Err()
						}
						body = "abc"
						if r.URL.Query().Get("path") == "snapshot.nonce" {
							body = testNonce
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{nonceHeader: {testNonce}}, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				sources := &catalogSources{Peers: []peerInfo{{AgentURL: "http://a"}, {AgentURL: "http://b"}}}
				dst := t.TempDir()
				a := &Agent{log: quietLog()}
				err := a.fetchFromPeers(ctx, rangeID, dst, sources, false)
				if (err != nil) != stalled || short["a"] != 1 || short["b"] != 1 || len(full) != 1 || full["a"]+full["b"] != 2 {
					t.Fatalf("short attempts %v, full attempts %v, err %v", short, full, err)
				}
				if stalled {
					if ctx.Err() != context.DeadlineExceeded {
						t.Fatal("gave up before the caller deadline")
					}
					return
				}
				for name, want := range map[string]string{"inventory.img": "abc", "snapshot.nonce": testNonce} {
					if got, err := os.ReadFile(filepath.Join(dst, name)); err != nil || string(got) != want {
						t.Fatalf("%s = %q, %v", name, got, err)
					}
				}
			})
		})
	}
}

// Eviction can leave a node serving a consistent listing of fewer files.
// An inventory alone must not become a successful, registered checkpoint.
func TestEnsureLocal_PeerPartialInventory(t *testing.T) {
	for _, failComplete := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail_complete=%v", failComplete), func(t *testing.T) {
			var reads atomic.Int64
			stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/manifest") {
					_, _ = io.WriteString(w, `{"checkpoint_id":"ckpt-range","file_count":1,"total_size":3,"files":[{"path":"inventory.img","size":3}]}`)
					return
				}
				reads.Add(1)
				_, _ = io.WriteString(w, "inv")
			}))
			defer stale.Close()
			full := new(rangePeer)
			if failComplete {
				full.fault = func(w http.ResponseWriter, r *http.Request, _ int64) bool { http.NotFound(w, r); return true }
			}
			catalog, adds := fakeCatalog(t, []map[string]string{{"node_name": "stale", "agent_url": stale.URL}, full.catalogPeer(t, "full", []byte("good"))})
			a, dir := receiverAgent(t, catalog)
			err := a.EnsureLocal(t.Context(), rangeID)
			if (err != nil) != failComplete || reads.Load() != 0 || (atomic.LoadInt32(adds) == 1) == failComplete || localCheckpointComplete(dir, rangeID) == failComplete {
				t.Fatalf("accepted incomplete inventory: reads=%d registrations=%d err=%v", reads.Load(), atomic.LoadInt32(adds), err)
			}
			if !failComplete {
				if data, readErr := os.ReadFile(filepath.Join(dir, rangeID, "pages.img")); readErr != nil || string(data) != "good" {
					t.Errorf("pages %q, %v", data, readErr)
				}
			}
		})
	}
}

// Even with three waves of unavailable peers, never retry failed
// requests at the expense of a verified copy.
func TestEnsureLocal_PeerProbeWaves(t *testing.T) {
	peers := make([]map[string]string, 1, 2*peerFetchConcurrency+2)
	peers[0] = new(rangePeer).catalogPeer(t, "good", []byte("good"))
	for i := range 2*peerFetchConcurrency + 1 {
		peers = append(peers, map[string]string{"node_name": "stale", "agent_url": fmt.Sprintf("http://stale.test/%d", i)})
	}
	catalog, adds := fakeCatalog(t, peers)
	a, root := receiverAgent(t, catalog)
	client := peerHTTPClient
	deadline := time.Now().Add(15 * time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	transport := &deadlineTransport{RoundTripper: client.Transport, peer: "http://stale.test", manifest: true, outer: deadline}
	peerHTTPClient = &http.Client{Transport: transport, CheckRedirect: client.CheckRedirect}
	defer func() { peerHTTPClient = client }()
	if err := a.EnsureLocal(ctx, rangeID); err != nil || transport.late.Load() || !transport.failed.Load() || !localCheckpointComplete(root, rangeID) || atomic.LoadInt32(adds) != 1 {
		t.Fatalf("probe waves could exhaust the caller deadline: %v", err)
	}
}

// A stale catalog entry must neither shorten a cold peer's manifest
// budget nor make a healthy fast peer wait for a stalled sibling.
func TestPeerManifestColdMount(t *testing.T) {
	for _, tc := range []struct {
		name             string
		hosts            []string
		workers, calls   int
		budget, wantTime time.Duration
	}{
		{"stale", []string{"stale", "cold"}, 2, 2, 30 * time.Second, 25 * time.Second},
		{"stale queue", []string{"cold", "stale", "stale2", "stale3"}, 2, 4, 30 * time.Second, 25 * time.Second},
		{"cold and stalled", []string{"stalled", "cold"}, 2, 2, 30 * time.Second, 25 * time.Second},
		{"fast and stalled", []string{"fast", "stalled"}, 2, 2, 30 * time.Second, 15 * time.Second},
		{"later wave", []string{"stalled", "stalled2", "fast"}, 2, 3, 30 * time.Second, 15 * time.Second},
		{"one slot retry", []string{"cold", "stale"}, 1, 3, time.Minute, 35 * time.Second},
		{"three waves", []string{"stalled", "stalled2", "fast"}, 1, 3, 30 * time.Second, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				workers, client := peerFetchConcurrency, peerHTTPClient
				defer func() { peerFetchConcurrency, peerHTTPClient = workers, client }()
				peerFetchConcurrency = tc.workers
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				var active, calls atomic.Int32
				peerHTTPClient = &http.Client{Transport: peerRoundTrip(func(r *http.Request) (*http.Response, error) {
					body := "abc"
					status := http.StatusOK
					if strings.HasSuffix(r.URL.Path, "/manifest") {
						calls.Add(1)
						n := active.Add(1)
						defer active.Add(-1)
						if int(n) > tc.workers {
							t.Errorf("%d probes with %d workers", n, tc.workers)
						}
						delay := time.Duration(0)
						switch r.Host {
						case "cold":
							delay = 25 * time.Second
						case "fast":
						case "stalled", "stalled2":
							delay = time.Hour
						default:
							status = http.StatusNotFound
						}
						select {
						case <-time.After(delay):
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
						body = `{"checkpoint_id":"ckpt-range","file_count":1,"files":[{"path":"inventory.img","size":3}]}`
					}
					return &http.Response{StatusCode: status, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				sources := &catalogSources{}
				for _, host := range tc.hosts {
					sources.Peers = append(sources.Peers, peerInfo{AgentURL: "http://" + host})
				}
				dst := t.TempDir()
				a := &Agent{log: quietLog()}
				err := a.fetchFromPeers(ctx, rangeID, dst, sources, false)
				if err != nil || time.Since(start) > tc.wantTime || active.Load() != 0 ||
					int(calls.Load()) != tc.calls {
					t.Fatalf("elapsed=%s active=%d calls=%d err=%v", time.Since(start), active.Load(), calls.Load(), err)
				}
				if got, err := os.ReadFile(filepath.Join(dst, "inventory.img")); err != nil || string(got) != "abc" {
					t.Fatalf("inventory.img = %q, %v", got, err)
				}
			})
		})
	}
}

func TestPeerManifestProbeCancellation(t *testing.T) {
	for _, timeout := range []time.Duration{time.Second, peerFetchTimeoutPerFile} {
		t.Run(timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				workers, client := peerFetchConcurrency, peerHTTPClient
				defer func() { peerFetchConcurrency, peerHTTPClient = workers, client }()
				peerFetchConcurrency = 2
				start := time.Now()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if timeout < peerFetchTimeoutPerFile {
					time.AfterFunc(timeout, cancel)
				}
				var calls atomic.Int32
				peerHTTPClient = &http.Client{Transport: peerRoundTrip(func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					<-r.Context().Done()
					return nil, r.Context().Err()
				})}
				sources := &catalogSources{Peers: []peerInfo{{AgentURL: "http://a"}, {AgentURL: "http://b"}}}
				a := &Agent{log: quietLog()}
				err := a.fetchFromPeers(ctx, rangeID, t.TempDir(), sources, false)
				if err == nil || time.Since(start) != timeout || calls.Load() > 4 || (ctx.Err() != nil && !errors.Is(err, ctx.Err())) {
					t.Fatalf("elapsed=%s calls=%d err=%v", time.Since(start), calls.Load(), err)
				}
			})
		})
	}
}

// A peer can evict the file between listing and transfer. A slow
// alternate remains usable unless its inventory is known to be partial.
func TestPeerManifestRetryAfterEviction(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		workers                 int
		evictedDelay, coldDelay time.Duration
		partial, firstSubset    bool
	}{
		{"evicted", 2, 0, 25 * time.Second, false, false},
		{"known subset", 2, 0, 25 * time.Second, true, false},
		{"both interrupted", 1, 11 * time.Second, 12 * time.Second, false, false},
		{"first subset", 1, 11 * time.Second, 12 * time.Second, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				workers, client := peerFetchConcurrency, peerHTTPClient
				defer func() { peerFetchConcurrency, peerHTTPClient = workers, client }()
				peerFetchConcurrency = tc.workers
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
				defer cancel()
				var manifests, files atomic.Int32
				peerHTTPClient = &http.Client{Transport: peerRoundTrip(func(r *http.Request) (*http.Response, error) {
					body, status := "abc", http.StatusOK
					switch {
					case strings.HasSuffix(r.URL.Path, "/manifest"):
						body = `{"checkpoint_id":"ckpt-range","file_count":2,"files":[{"path":"inventory.img","size":3},{"path":"pages.img","size":3}]}`
						delay := tc.evictedDelay
						partial := tc.firstSubset
						if r.Host == "cold" {
							manifests.Add(1)
							delay = tc.coldDelay
							partial = tc.partial
						}
						if partial {
							body = `{"checkpoint_id":"ckpt-range","file_count":1,"files":[{"path":"inventory.img","size":3}]}`
						}
						select {
						case <-time.After(delay):
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					case r.Host == "evicted":
						if tc.firstSubset {
							t.Error("requested a file from the partial listing")
						} else {
							status = http.StatusNotFound
						}
					default:
						files.Add(1)
					}
					return &http.Response{StatusCode: status, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				sources := &catalogSources{Peers: []peerInfo{{AgentURL: "http://evicted"}, {AgentURL: "http://cold"}}}
				a := &Agent{log: quietLog()}
				err := a.fetchFromPeers(ctx, rangeID, t.TempDir(), sources, false)
				if (err != nil) != tc.partial || manifests.Load() != 2 || (files.Load() == 0) != tc.partial {
					t.Fatalf("cold manifests=%d files=%d err=%v", manifests.Load(), files.Load(), err)
				}
			})
		})
	}
}

// A cold mount can need more than one equal share of the remaining
// probe budget. A transfer can also outlive the first probe window.
func TestPeerManifestRetryWindow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		hosts   []string
		workers int
		budget  time.Duration
	}{
		{"serial cold peers", []string{"cold", "cold2"}, 1, time.Minute},
		{"cold beside stalled", []string{"evicted", "cold", "stalled"}, 3, time.Minute},
		{"expired first window", []string{"slowfile", "cold"}, 2, 10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				workers, client := peerFetchConcurrency, peerHTTPClient
				defer func() { peerFetchConcurrency, peerHTTPClient = workers, client }()
				peerFetchConcurrency = tc.workers
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				sources := &catalogSources{}
				calls := make(map[string]*atomic.Int32)
				for _, host := range tc.hosts {
					calls[host] = new(atomic.Int32)
					sources.Peers = append(sources.Peers, peerInfo{AgentURL: "http://" + host})
				}
				var active, timedOut atomic.Int32
				peerHTTPClient = &http.Client{Transport: peerRoundTrip(func(r *http.Request) (*http.Response, error) {
					body, status := "abc", http.StatusOK
					switch {
					case strings.HasSuffix(r.URL.Path, "/manifest"):
						calls[r.Host].Add(1)
						n := active.Add(1)
						defer active.Add(-1)
						if int(n) > tc.workers {
							t.Errorf("%d concurrent probes for %d workers", n, tc.workers)
						}
						body = `{"checkpoint_id":"ckpt-range","file_count":1,"files":[{"path":"inventory.img","size":3}]}`
						switch r.Host {
						case "cold", "cold2":
							select {
							case <-time.After(25 * time.Second):
							case <-r.Context().Done():
								return nil, r.Context().Err()
							}
						case "stalled":
							<-r.Context().Done()
							return nil, r.Context().Err()
						}
					case r.Host == "stalled":
						t.Error("file requested without a manifest")
						status = http.StatusNotFound
					case r.Host == "evicted":
						status = http.StatusNotFound
					case r.Host == "slowfile":
						<-r.Context().Done()
						timedOut.Add(1)
						return nil, r.Context().Err()
					}
					return &http.Response{StatusCode: status, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				dst := t.TempDir()
				a := &Agent{log: quietLog()}
				err := a.fetchFromPeers(ctx, rangeID, dst, sources, false)
				for host, count := range calls {
					if n := count.Load(); n < 1 || n > 2 {
						t.Errorf("%s had %d manifest probes", host, n)
					}
				}
				if (calls["slowfile"] != nil || calls["evicted"] != nil) && calls["cold"].Load() != 2 {
					t.Error("interrupted cold probe was not retried")
				}
				if calls["slowfile"] != nil && (timedOut.Load() != 1 || time.Since(start) <= peerFetchTimeoutPerFile) {
					t.Errorf("expected a file timeout beyond the first manifest window, elapsed %s", time.Since(start))
				}
				if err != nil || ctx.Err() != nil || active.Load() != 0 {
					t.Fatalf("elapsed=%s active=%d err=%v caller=%v", time.Since(start), active.Load(), err, ctx.Err())
				}
				if got, err := os.ReadFile(filepath.Join(dst, "inventory.img")); err != nil || string(got) != "abc" {
					t.Fatalf("inventory.img = %q, %v", got, err)
				}
			})
		})
	}
}
