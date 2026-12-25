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
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// fetchSource is the metrics label of a cascade tier.
func fetchSource(tier string) string {
	switch tier {
	case "rails":
		return "rails"
	case "L2-peer":
		return "peer"
	case "L2-fsstore":
		return "fsstore"
	case "L2-volume":
		return "volume"
	default:
		return "unknown"
	}
}

// Phase 5d.1 restore-side cascading peer fetch.
//
// EnsureLocal makes a checkpoint locally available on this agent's
// node before the in-namespace restore runs. Priority tiers:
//
//	1. Same-node hostPath — already there, zero transit.
//	   Then, when configured: the rails (nvstor-peer over the nodes'
//	   RDMA NICs, rails_fetch.go), a shared filesystem, the L2 volume.
//	2. Peer agent HTTP — any node in the catalog's peer list serves
//	   it. Matching manifests with the same nonce share the work.
//	   Each successful fetch registers this agent for future fanouts.
//	3. (Stage 5d.2) Blob store — last-resort fallback; not wired in
//	   this stage. EnsureLocal returns an error after all peers fail.
//
// Concurrency: parallel per-file downloads with a fixed worker pool.
// 8 workers saturate ~10 Gbps in-VPC for the typical CRIU dump file
// mix (handful of large pages-*.img + many small core-*.img).

// peerFetchConcurrency caps concurrent requests for the whole checkpoint.
// Per-file range workers share this cap across all peers.
//
// Default 8: vllm-small bench history (30 GiB cross-node):
//
//	conc=8 chunks=8 userspace:  1.00 GB/s  ← Phase 2 baseline (deprecated)
//	conc=8 chunks=1 userspace:  1.20 GB/s  ← current stable
//	conc=1 chunks=4 splice:     0.88 GB/s  ← regressed in cascade
//	(microbench, big-file only, 4-chunk splice: 1.7 GB/s — didn't
//	 translate to cascade due to small-file http.Client contention)
//
// Settable via NVSNAP_PEER_FETCH_CONCURRENCY for in-cluster perf tuning.
var peerFetchConcurrency = func() int {
	if v := os.Getenv("NVSNAP_PEER_FETCH_CONCURRENCY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return 8
}()

// peerFetchTimeoutPerFile bounds how long ONE file download can take
// before we abandon this peer and try the next. Larger pages-*.img
// files at slow links should still finish under this; if they don't,
// the peer is degraded and we'd rather fail fast.
const peerFetchTimeoutPerFile = 5 * time.Minute

// peerFetchFloorRate is the slowest transfer a peer may keep up on a large
// file before it is abandoned: the per-file limit grows with the file, so
// a multi-GB chunk is not cut off at the small-file limit.
const peerFetchFloorRate = 50 << 20 // bytes per second

// peerFetchTimeout is the time one file of size bytes may take.
func peerFetchTimeout(size int64) time.Duration {
	if d := time.Duration(size/peerFetchFloorRate) * time.Second; d > peerFetchTimeoutPerFile {
		return d
	}
	return peerFetchTimeoutPerFile
}

var peerTransport = &http.Transport{
	MaxIdleConns:        peerFetchConcurrency * 2,
	MaxIdleConnsPerHost: peerFetchConcurrency * 2,
	IdleConnTimeout:     90 * time.Second,
	// Disable HTTP/2 forced upgrade; we want plain HTTP/1.1 so we
	// can reason about TCP stream count for the Cilium-multi-stream
	// hypothesis. Re-enable explicitly if/when we switch to h2c.
	ForceAttemptHTTP2: false,
}

// peerHTTPClient is the HTTP client used for peer + blob-store fetches.
// http.DefaultClient's default Transport has MaxIdleConnsPerHost: 2,
// which forces a fresh TCP handshake on most concurrent requests when
// cascade fetches 8 files in parallel from the same peer (each opening
// a new connection, only 2 cached). With many small CRIU files
// (core-*.img) this thrashes connection setup.
//
// We size the idle pool to the worker count so connections get reused
// across all concurrent fetches. MaxConnsPerHost stays at 0 (no limit)
// so bursts during cascade aren't queued behind the cap.
//
// All cascade-fetch call sites go through this client; newRangePool
// receives it as an explicit argument so tests can substitute.
var peerHTTPClient = &http.Client{
	// authTransport wraps the tuned transport rather than replacing it: every
	// agent-to-agent request carries the bearer token (a no-op until one is
	// configured) without any cascade call site knowing about auth. See
	// auth.go and GH #486.
	Transport: &authTransport{base: peerTransport},
	// Do not follow redirects. net/http drops Authorization when a redirect
	// crosses origins, but authTransport runs on the redirected request too
	// and re-adds it -- so a peer that answers a fetch with a 302 to any host
	// would be handed the shared token. No peer endpoint redirects, so
	// surfacing the 3xx to the caller loses nothing.
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// EnsureLocal guarantees that /var/lib/nvsnap/checkpoints/<checkpointID>/
// exists on this agent's filesystem with all CRIU image files plus
// helpers (rootfs-diff/, mounts/, metadata.json). Returns nil on
// success; error if the cascade exhausted all peers without success.
//
// Idempotent: same-node check first means a no-op if the dump is
// already local (e.g., this is the capture node itself).
//
// A cachedir capture (criu_fallback.go) is not fetched into its directory:
// a writer on this node may own it. It is fetched into a staging
// directory of its own and moved in under the capture's directory lock
// (cachedir_fetch.go).
func (a *Agent) EnsureLocal(ctx context.Context, checkpointID string) error {
	if err := validPathSegment("checkpoint id", checkpointID); err != nil {
		return err
	}
	if strings.HasPrefix(checkpointID, webhook.FallbackCapturePrefix) {
		return a.ensureCachedirLocal(ctx, checkpointID)
	}
	// One fetch per checkpoint: the others wait for it and find it local.
	defer lockLocalFetch(checkpointID)()
	return a.ensureLocalIn(ctx, a.config.CheckpointDir, checkpointID, true)
}

// ensureLocalIn is EnsureLocal into root/<checkpointID>, with the fetch
// marker under root; the caller holds lockLocalFetch(checkpointID).
// inPlace is a fetch into the agent's checkpoint directory itself: only
// it may use the rails tier, whose job writes there, and register this
// node in the catalog as a source. A staged fetch registers once its
// caller has published the capture (cachedir_fetch.go).
func (a *Agent) ensureLocalIn(ctx context.Context, root, checkpointID string, inPlace bool) (retErr error) {
	rails := inPlace
	registerAsPeer := func(ctx context.Context, id string) error {
		if !inPlace {
			return nil
		}
		return a.registerAsPeer(ctx, id)
	}
	ctx, span := tracing.Tracer().Start(ctx, "cascade.ensure_local")
	defer span.End()
	// Where the bytes came from, for the fetch metrics; "" until a tier
	// has them.
	var tier string
	setTier := func(t string) {
		tier = t
		span.SetAttributes(attribute.String("nvsnap.cascade.tier", t))
	}
	span.SetAttributes(attribute.String("nvsnap.checkpoint_id", checkpointID))

	// This ID becomes a directory that the cascade below creates, deletes
	// and writes files into. Everything downstream trusts it.
	if err := validPathSegment("checkpoint id", checkpointID); err != nil {
		spanFailed(span, report.SafeOf(err, codeInternal))
		return err
	}

	// A cachedir capture is never fetched into the agent's checkpoint
	// directory: its writer owns it there (cachedir_fetch.go).
	if root == a.config.CheckpointDir && strings.HasPrefix(checkpointID, webhook.FallbackCapturePrefix) {
		err := fmt.Errorf("cachedir capture %s is fetched through its staging directory only", checkpointID)
		spanFailed(span, report.Msg("cachedir capture requires staging"))
		return err
	}
	localDir := filepath.Join(root, checkpointID)
	// Nor while a cancelled rails fetch of it may still write there.
	if rails && a.railsFetchStillRunning(ctx, checkpointID) {
		return fmt.Errorf("checkpoint %s: %w", checkpointID, errRailsFetchRunning)
	}

	// Tier 1: same-node short-circuit: the capture node, or a finished
	// earlier fetch.
	if localCheckpointComplete(root, checkpointID) {
		setTier("L1-local")
		a.log.WithField("checkpoint_id", checkpointID).Info("EnsureLocal: same-node hit, skipping cascade")
		// Still register as peer in case we somehow weren't tracked.
		_ = registerAsPeer(ctx, checkpointID)
		return nil
	}
	// From here on the checkpoint is fetched: its source and time are kept.
	start := time.Now()
	defer func() {
		metrics.ObserveFetch(fetchSource(tier), retErr == nil, time.Since(start))
	}()

	// Tier 2: shared filesystem (FSStore). Phase 2c — when the cluster
	// has a DFS mounted on every node, the agent reads directly from
	// the shared mount and skips the network cascade entirely. Probed
	// before catalog lookup so DFS-equipped clusters don't even hit
	// nvsnap-server for already-published checkpoints.
	if err := beginLocalFetch(root, checkpointID); err != nil {
		return fmt.Errorf("prepare %s for the fetch: %w", localDir, err)
	}
	fetched := false
	// stillWriting: a cancelled rails fetch may still write into the
	// directory; it is left as it is.
	stillWriting := false
	defer func() {
		if stillWriting {
			return
		}
		switch err := endLocalFetch(root, checkpointID, fetched); {
		case errors.Is(err, errSourceSpanKept):
			a.log.WithError(err).WithField("checkpoint_id", checkpointID).Warn("EnsureLocal: fetched, but this node budgets its restore with the source node's span and records no learned span")
		case err != nil:
			a.log.WithError(err).WithField("checkpoint_id", checkpointID).Error("EnsureLocal: cannot mark the fetch done; the next restore fetches again")
		}
	}()

	// Rails tier: copy from nodes that hold the checkpoint over their RDMA
	// NICs (rails_fetch.go). Any failure falls through to the tiers below.
	var sources *catalogSources
	// small: the rails tier found the checkpoint under its minimum. The
	// HTTP peers then come before the L2 volume: they move it in about a
	// second, where a volume takes its attach and mount first. A staged
	// fetch (a cachedir capture: compile caches) skips the rails, is small
	// from the start, and is fetched from the peers only.
	small := !inPlace
	if rails && a.railsEnabled() && a.config.CatalogURL != "" {
		railsStart := time.Now()
		var err error
		if sources, err = a.fetchCheckpointSources(ctx, checkpointID); err != nil {
			a.log.WithError(err).WithField("checkpoint_id", checkpointID).Warn("EnsureLocal: cannot list the sources for the rails tier; trying the next tier")
		} else if err := checkedFetch(ctx, localDir, a.fetchOverRails(ctx, checkpointID, localDir, sources.Peers)); err == nil {
			fetched = true
			setTier("rails")
			a.log.WithFields(map[string]interface{}{"checkpoint_id": checkpointID, "elapsed": time.Since(railsStart).String()}).
				Info("EnsureLocal: fetched over the rails")
			if err := registerAsPeer(ctx, checkpointID); err != nil {
				a.log.WithError(err).Warn("peer-add to catalog failed (non-fatal)")
			}
			return nil
		} else if errors.Is(err, errRailsFetchRunning) {
			stillWriting = true
			a.log.WithError(err).WithField("checkpoint_id", checkpointID).Error("EnsureLocal: the rails fetch was cancelled and may still be writing; not trying another tier into the same directory")
			return err
		} else {
			entry := a.log.WithError(err).WithField("checkpoint_id", checkpointID)
			small = errors.Is(err, errRailsSmall)
			if errors.Is(err, errRailsUnavailable) {
				entry.Info("EnsureLocal: rails tier not available; trying the next tier")
			} else {
				entry.Warn("EnsureLocal: rails fetch failed; trying the next tier")
			}
			if clearErr := clearFiles(localDir); clearErr != nil {
				return clearErr
			}
		}
	}
	if small {
		err := a.fetchFromPeers(ctx, checkpointID, localDir, sources, inPlace)
		if err == nil {
			fetched = true
			setTier("L2-peer")
			return nil
		}
		if errors.Is(err, errClearPartial) {
			// A leftover nonce could identify the next tier's bytes
			// as another copy of the failed capture.
			return err
		}
		if !inPlace {
			// A cachedir capture is fetched of one generation, which only
			// the peers can pin (fetchPeerFiles); the shared tiers never
			// hold one.
			spanFailed(span, report.Join(report.Msg("the peers failed"), report.SafeOf(err, codeInternal)))
			return err
		}
		a.log.WithError(err).WithField("checkpoint_id", checkpointID).Warn("EnsureLocal: the peers could not deliver a small checkpoint; trying the shared tiers")
	}

	if a.fsStore.hasCheckpoint(checkpointID) {
		fsCtx, fsSpan := tracing.Tracer().Start(ctx, "cascade.fsstore_fetch")
		fsSpan.SetAttributes(attribute.String("nvsnap.cascade.tier", "L2-fsstore"))
		a.log.WithField("checkpoint_id", checkpointID).Info("EnsureLocal: FSStore hit, copying from shared mount")
		fsStart := time.Now()
		if err := checkedFetch(ctx, localDir, a.fsStore.fetchToLocal(fsCtx, checkpointID, localDir)); err != nil {
			spanFailed(fsSpan, report.Join(report.Msg("fsstore copy failed"), report.SafeOf(err, codeInternal)))
			fsSpan.End()
			a.log.WithError(err).WithField("checkpoint_id", checkpointID).
				Warn("FSStore copy failed; falling through to peer cascade")
			if clearErr := clearFiles(localDir); clearErr != nil {
				return clearErr
			}
		} else {
			fsSpan.End()
			setTier("L2-fsstore")
			a.log.WithFields(map[string]interface{}{
				"checkpoint_id": checkpointID,
				"elapsed":       time.Since(fsStart).String(),
			}).Info("EnsureLocal: FSStore copy complete")
			fetched = true
			if err := registerAsPeer(ctx, checkpointID); err != nil {
				a.log.WithError(err).Warn("peer-add to catalog failed (non-fatal)")
			}
			return nil
		}
	}

	// Tier 3: the checkpoint's L2 copy, read from durable storage on this
	// node. Unavailable (no ready copy, no L2) falls through to the peers;
	// so does a failed read, which keeps the peers as the last resort.
	l2Start := time.Now()
	if err := checkedFetch(ctx, localDir, a.fetchFromL2(ctx, checkpointID, localDir)); err == nil {
		fetched = true
		setTier("L2-volume")
		a.log.WithFields(map[string]interface{}{"checkpoint_id": checkpointID, "elapsed": time.Since(l2Start).String()}).
			Info("EnsureLocal: fetched from the L2 volume")
		if err := registerAsPeer(ctx, checkpointID); err != nil {
			a.log.WithError(err).Warn("peer-add to catalog failed (non-fatal)")
		}
		return nil
	} else if errors.Is(err, errL2Unavailable) {
		a.log.WithError(err).WithField("checkpoint_id", checkpointID).Info("EnsureLocal: no L2 copy to read; trying the peers")
	} else {
		a.log.WithError(err).WithField("checkpoint_id", checkpointID).Warn("EnsureLocal: L2 read failed; trying the peers")
		if clearErr := clearFiles(localDir); clearErr != nil {
			return clearErr
		}
	}

	if a.config.CatalogURL == "" {
		return fmt.Errorf("checkpoint %s not local and CatalogURL unset; cannot cascade", checkpointID)
	}

	if small {
		// The peers were tried first and failed; the shared tiers too.
		err := fmt.Errorf("checkpoint %s: no tier delivered it", checkpointID)
		spanFailed(span, report.Join(report.Msg("all tiers failed"), report.SafeOf(err, codeInternal)))
		return err
	}
	if err := a.fetchFromPeers(ctx, checkpointID, localDir, sources, inPlace); err != nil {
		spanFailed(span, report.Join(report.Msg("all tiers failed"), report.SafeOf(err, codeInternal)))
		return err
	}
	fetched = true
	setTier("L2-peer")
	return nil
}

var errClearPartial = errors.New("cannot clear partial checkpoint")

// fetchFromPeers copies checkpointID into localDir from the agents that
// hold it (sources, from the catalog), and registers this node as a source
// once it has it (register; a staged fetch's caller registers instead).
func (a *Agent) fetchFromPeers(ctx context.Context, checkpointID, localDir string, sources *catalogSources, register bool) error {
	if sources == nil {
		var err error
		if sources, err = a.fetchCheckpointSources(ctx, checkpointID); err != nil {
			return fmt.Errorf("query catalog sources: %w", err)
		}
	}
	a.log.WithFields(map[string]interface{}{
		"checkpoint_id": checkpointID,
		"peer_count":    len(sources.Peers),
	}).Info("EnsureLocal: cascade starting")

	// The catalog can still list nodes that evicted this checkpoint.
	// Deduplicate verified addresses and use the least loaded first.
	seen := map[string]bool{a.selfAgentURL(): true}
	var candidates []peerInfo
	for _, peer := range sources.Peers {
		if !seen[peer.AgentURL] && peer.AgentURL != "" {
			seen[peer.AgentURL] = true
			candidates = append(candidates, peer)
		}
	}
	sortPeersByLoad(candidates, a.peerLoad)
	queue := newManifestQueue(candidates)
	for pass := 0; pass < 2 && len(queue.pending) > 0; pass++ {
		groups := a.probePeers(ctx, checkpointID, queue, pass == 1)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Only revisit interrupted probes if no verified inventory
		// delivered the checkpoint. Transfers keep their file deadlines.
		if fetched, err := a.fetchPeerGroups(ctx, checkpointID, localDir, groups, register); err != nil || fetched {
			return err
		}
	}
	return fmt.Errorf("all %d peers failed for checkpoint %s", len(sources.Peers), checkpointID)
}

func (a *Agent) fetchPeerGroups(ctx context.Context, checkpointID, localDir string, groups []peerGroup, register bool) (bool, error) {
	for _, group := range groups {
		peer := group.peers[0]
		log := a.log.WithFields(map[string]interface{}{
			"checkpoint_id": checkpointID,
			"peer_node":     peer.NodeName,
			"peer_url":      peer.AgentURL,
			"peer_load":     a.peerLoad.get(peer.AgentURL),
			"alt_count":     len(group.peers) - 1,
		})
		log.Info("EnsureLocal: trying peer")
		peerCtx, peerSpan := tracing.Tracer().Start(ctx, "cascade.peer_fetch")
		peerSpan.SetAttributes(
			attribute.String("nvsnap.cascade.tier", "L2-peer"),
			attribute.String("nvsnap.peer.node", peer.NodeName),
			attribute.String("nvsnap.peer.url", peer.AgentURL),
			attribute.Int("nvsnap.peer.alt_count", len(group.peers)-1),
		)
		start := time.Now()
		for _, p := range group.peers {
			a.peerLoad.inc(p.AgentURL)
		}
		transfer, cancel := context.WithCancel(peerCtx)
		pool := newRangePool(transfer, peerHTTPClient, group.peers)
		peerErr := checkedFetch(ctx, localDir, group.fetchPeerFiles(transfer, pool, localDir))
		elapsed := time.Since(start)
		stats := pool.stats(elapsed)
		cancel()
		for _, p := range group.peers {
			a.peerLoad.dec(p.AgentURL)
		}
		if peerErr != nil {
			spanFailed(peerSpan, report.Join(report.Msg("peer fetch failed"), report.SafeOf(peerErr, codeInternal)))
			peerSpan.End()
			log.WithError(peerErr).Warn("peer fetch failed")
			// Retry a different complete copy only from an empty tree.
			if err := clearFiles(localDir); err != nil {
				return false, fmt.Errorf("%w: %w", errClearPartial, err)
			}
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			continue
		}
		peerSpan.End()
		log.WithField("elapsed", elapsed.String()).WithField("sources", stats).Info("EnsureLocal: peer fetch complete")
		// Register self as a new peer so future fanouts can use us.
		if !register {
			return true, nil
		}
		if regErr := a.registerAsPeer(ctx, checkpointID); regErr != nil {
			a.log.WithError(regErr).Warn("peer-add to catalog failed (non-fatal — restore proceeds)")
		}
		return true, nil
	}

	return false, nil
}

// fetchCheckKey keys the check a fetch's caller has for each copy.
type fetchCheckKey struct{}

// withFetchCheck has EnsureLocal check each tier's or peer's copy with
// check before it takes it and advertises this node as a source; a copy
// that fails is cleared and the next source tried.
func withFetchCheck(ctx context.Context, check func(dir string) error) context.Context {
	return context.WithValue(ctx, fetchCheckKey{}, check)
}

// checkedFetch is err, or ctx's check of dir once the fetch succeeded.
func checkedFetch(ctx context.Context, dir string, err error) error {
	if check, ok := ctx.Value(fetchCheckKey{}).(func(string) error); ok && err == nil {
		if err = check(dir); err != nil {
			return fmt.Errorf("the copy does not verify: %w", err)
		}
	}
	return err
}

// catalogSources mirrors the JSON returned by nvsnap-server's
// GET /api/v1/checkpoints/{id}/sources. Field names are tag-bound so
// future server-side renames are caught by the JSON decoder.
type catalogSources struct {
	CheckpointID string     `json:"checkpoint_id"`
	Peers        []peerInfo `json:"peers"`
}

func (a *Agent) fetchCheckpointSources(ctx context.Context, checkpointID string) (*catalogSources, error) {
	u := fmt.Sprintf("%s/api/v1/checkpoints/%s/sources", a.config.CatalogURL, url.PathEscape(checkpointID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("catalog returned %d: %s", resp.StatusCode, body)
	}
	var s catalogSources
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return nil, fmt.Errorf("decode sources: %w", err)
	}
	s.Peers = a.verifiedPeers(ctx, s.Peers)
	return &s, nil
}

// The ID has second precision. Two independent dumps can have that ID
// and the same file sizes. Only copies of a single validated dump carry
// the same nonce. Empty files denote a capture still being written.
const (
	captureNonceFile   = "snapshot.nonce"
	captureNonceHeader = "X-Nvsnap-Capture-Nonce"
	captureNonceBytes  = 16
)

func validCaptureNonce(nonce string) bool {
	if len(nonce) != 2*captureNonceBytes {
		return false
	}
	_, err := hex.DecodeString(nonce)
	return err == nil
}

func readCaptureNonce(dir string) (string, error) {
	d, err := openConfinedDir(dir)
	if err != nil {
		return "", err
	}
	defer func() { _ = d.Close() }()
	f, err := d.root.OpenFile(captureNonceFile, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil // A legacy checkpoint is usable from one source.
	}
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("cannot read capture nonce")
	}
	data, err := io.ReadAll(io.LimitReader(f, 2*captureNonceBytes+1))
	if err != nil || !validCaptureNonce(string(data)) {
		return "", errors.New("invalid capture nonce")
	}
	return string(data), nil
}

// peerManifest mirrors the agent peer-server's /manifest response.
type peerManifest struct {
	CheckpointID string `json:"checkpoint_id"`
	TotalSize    int64  `json:"total_size"`
	FileCount    int    `json:"file_count"`
	// Generation: of a cachedir capture, the one listed
	// (cachedirGeneration); every file is asked of it.
	Generation   string             `json:"generation,omitempty"`
	CaptureNonce string             `json:"capture_nonce,omitempty"`
	Files        []peerManifestFile `json:"files"`
	nonceListed  bool               // An old agent may list a nonce it cannot pin.
}

type peerManifestFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// validate rejects a stale or ambiguous listing before any file request.
// Normalize by path so traversal order and older peers' local records
// cannot influence which sources can share ranges.
func (m *peerManifest) validate(ctx context.Context, id string) error {
	if m.CheckpointID != id || m.FileCount != len(m.Files) || len(m.Files) == 0 {
		return errors.New("wrong checkpoint ID or file count")
	}
	required := "inventory.img"
	if strings.HasPrefix(id, webhook.FallbackCapturePrefix) {
		required = cachedirManifestFile
		if m.Generation == "" || m.Generation != wantedCachedirGeneration(ctx) || m.CaptureNonce != "" {
			return errors.New("wrong cachedir generation")
		}
	} else if m.Generation != "" {
		return errors.New("unexpected checkpoint generation")
	}
	seen := make(map[string]bool, len(m.Files))
	var total int64
	for _, f := range m.Files {
		if !fs.ValidPath(f.Path) || f.Path == "." || strings.ContainsRune(f.Path, 0) || seen[f.Path] ||
			f.Size < 0 || (f.Path == required && f.Size == 0) || f.Size > math.MaxInt64-total {
			return errors.New("invalid or duplicate manifest entry")
		}
		if m.Generation == "" && (strings.HasPrefix(f.Path, captureNonceFile+"/") || (f.Path == captureNonceFile && f.Size != 2*captureNonceBytes)) {
			return errors.New("invalid capture nonce entry")
		}
		seen[f.Path] = true
		total += f.Size
	}
	// Older listings can omit total_size.
	if !seen[required] || (m.TotalSize != 0 && total != m.TotalSize) {
		return errors.New("missing inventory or incorrect total size")
	}
	m.nonceListed = m.Generation == "" && seen[captureNonceFile]
	if m.CaptureNonce != "" && (!validCaptureNonce(m.CaptureNonce) || !m.nonceListed) {
		return errors.New("invalid or missing capture nonce")
	}
	files := m.Files[:0]
	for _, f := range m.Files {
		for dir := filepath.Dir(f.Path); dir != "."; dir = filepath.Dir(dir) {
			if seen[dir] {
				return errors.New("manifest lists a file as a directory")
			}
		}
		// Compare payloads without the marker. An otherwise complete
		// legacy backup must not look like a strict subset.
		if f.Path == captureNonceFile && m.Generation == "" {
			continue
		}
		if !nodeLocalCheckpointFile(f.Path) {
			files = append(files, f)
		}
	}
	m.Files = files
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })
	return nil
}

// missingFilesOf reports a strict subset of another listing's paths.
// Both are sorted. A stale node can still have inventory.img after a
// partial eviction, and must not be tried even as a last resort.
func (m *peerManifest) missingFilesOf(other *peerManifest) bool {
	if other == nil || len(m.Files) >= len(other.Files) {
		return false
	}
	i := 0
	for _, f := range other.Files {
		if f.Path == m.Files[i].Path {
			i++
			if i == len(m.Files) {
				return true
			}
		}
	}
	return false
}

type peerGroup struct {
	manifest *peerManifest
	peers    []peerInfo
}

// Keep validated inventories for both passes. A retry must not accept
// a subset of an earlier listing, even if that peer failed mid-copy.
type manifestQueue struct {
	peers    []peerInfo
	pending  []int
	listings []*peerManifest
}

func newManifestQueue(peers []peerInfo) *manifestQueue {
	q := &manifestQueue{peers: peers, pending: make([]int, len(peers)), listings: make([]*peerManifest, len(peers))}
	for i := range q.pending {
		q.pending[i] = i
	}
	return q
}

// Give cold mounts the file budget until a usable inventory arrives.
// Stop waiting for stragglers at the shared speculative deadline. If all
// workers are busy, yield slots to untried peers and retain interrupted
// probes for one retry.
func (a *Agent) probePeers(ctx context.Context, id string, q *manifestQueue, retry bool) []peerGroup {
	// Start a fresh window for each pass. The first file transfer can
	// take longer than the entire manifest budget before it fails.
	wave, finish := context.WithTimeout(ctx, peerFetchTimeoutPerFile)
	waves := 1 + (len(q.pending)-1)/peerFetchConcurrency
	var fast context.Context
	var end context.CancelFunc
	var previous []*peerManifest
	if retry {
		// Reserve one share for files once we have a usable inventory.
		// A known subset cannot serve as that inventory. Snapshot the
		// earlier results before workers start filling more slots.
		previous = slices.Clone(q.listings)
		limit, _ := wave.Deadline()
		fast, end = context.WithDeadline(wave, limit.Add(-time.Until(limit)/time.Duration(waves+1)))
	} else {
		fast, end = peerAttemptContext(wave, true)
	}
	defer end()
	deadline, _ := fast.Deadline()
	stopAtLimit := sync.OnceFunc(func() { context.AfterFunc(fast, finish) })
	perProbe := time.Until(deadline) / time.Duration(waves)
	var started atomic.Int64
	total := int64(len(q.pending))
	// Only a parent deadline or an explicit stop ends this queue.
	// Keep successful results from workers already in flight.
	_ = runPeerTasks(wave, len(q.pending), func(ctx context.Context, j int) error {
		i := q.pending[j]
		probe, cancel := context.WithCancel(ctx)
		defer cancel()
		started.Add(1)
		if waves > 1 {
			timer := time.AfterFunc(perProbe, func() {
				// Only reclaim slots for a peer still in the queue.
				// With no usable answer yet, let the last wave use
				// the remaining time, even past the file reserve.
				if started.Load() < total {
					cancel()
				}
			})
			defer timer.Stop()
		}
		m, err := getPeerManifest(probe, q.peers[i].AgentURL, id)
		// Only an early cancellation merits a retry. A peer that spent
		// the full file timeout without answering had its chance.
		if err != nil && probe.Err() != nil && !errors.Is(wave.Err(), context.DeadlineExceeded) {
			// If a slot was reclaimed, leave time to revisit
			// that peer even if the last wave stalls.
			if !retry {
				stopAtLimit()
			}
			return nil
		}
		if err == nil {
			err = m.validate(ctx, id)
		}
		if err != nil {
			q.pending[j] = -1
			a.log.WithError(err).WithField("peer_node", q.peers[i].NodeName).Warn("peer manifest unavailable")
			return nil
		}
		q.listings[i] = m
		if m.Generation != "" || ctx.Value(fetchCheckKey{}) != nil || !slices.ContainsFunc(previous, m.missingFilesOf) {
			stopAtLimit()
		}
		return nil
	})
	finish()

	// Only identical, immutable checkpoints may share ranges.
	// Caller-verified and cachedir copies remain single-source.
	var groups []peerGroup
	for j, i := range q.pending {
		if i < 0 || q.listings[i] == nil {
			continue
		}
		q.pending[j] = -1
		m := q.listings[i]
		if m.Generation == "" && ctx.Value(fetchCheckKey{}) == nil {
			if slices.ContainsFunc(q.listings, m.missingFilesOf) {
				continue
			}
			if j := slices.IndexFunc(groups, func(g peerGroup) bool {
				return m.CaptureNonce != "" && m.CaptureNonce == g.manifest.CaptureNonce && slices.Equal(m.Files, g.manifest.Files)
			}); j >= 0 {
				groups[j].peers = append(groups[j].peers, q.peers[i])
				continue
			}
		}
		groups = append(groups, peerGroup{manifest: m, peers: []peerInfo{q.peers[i]}})
	}
	// Prefer the inventory corroborated by the most peers. If a source
	// disagrees with it, never use that source for any of its files.
	sort.SliceStable(groups, func(i, j int) bool { return len(groups[i].peers) > len(groups[j].peers) })
	q.pending = slices.DeleteFunc(q.pending, func(i int) bool { return i < 0 })
	return groups
}

func (g peerGroup) fetchPeerFiles(ctx context.Context, pool *rangePool, dir string) error {
	m := g.manifest
	pool.captureNonce = m.CaptureNonce
	files := m.Files
	if m.nonceListed {
		files = append(files, peerManifestFile{Path: captureNonceFile, Size: 2 * captureNonceBytes})
	}
	err := runPeerTasks(ctx, len(files), func(ctx context.Context, i int) error {
		f := files[i]
		dst, err := joinWithinRoot(dir, f.Path)
		if err != nil {
			return fmt.Errorf("manifest entry %q: %w", f.Path, err)
		}
		suffix := "/v1/checkpoints/" + url.PathEscape(m.CheckpointID) + "/file?path=" + url.QueryEscape(f.Path)
		if m.Generation != "" {
			suffix += "&" + cachedirGenerationParam + "=" + url.QueryEscape(m.Generation)
		}
		fileCtx, cancel := context.WithTimeout(ctx, peerFetchTimeout(f.Size))
		defer cancel()
		if err := pool.downloadToFile(fileCtx, suffix, f.Size, dst); err != nil {
			return fmt.Errorf("file %q: %w", f.Path, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if m.nonceListed {
		nonce, nonceErr := readCaptureNonce(dir)
		if nonceErr != nil || nonce == "" || (m.CaptureNonce != "" && nonce != m.CaptureNonce) {
			return errors.New("fetched capture nonce does not match listing")
		}
		if m.CaptureNonce == "" {
			// A legacy source cannot pin responses. Never offer this
			// copy as a source of ranges for a tagged checkpoint.
			return os.Remove(filepath.Join(dir, captureNonceFile))
		}
	}
	if m.Generation != "" {
		generation, gerr := cachedirGeneration(dir)
		if gerr != nil {
			return fmt.Errorf("read fetched cachedir generation: %w", gerr)
		}
		if generation != m.Generation {
			return fmt.Errorf("fetched cachedir capture %s is of generation %q, want %q", m.CheckpointID, generation, m.Generation)
		}
	}
	return nil
}

// getPeerManifest asks a peer agent for its file list of checkpointID.
func getPeerManifest(ctx context.Context, peerURL, checkpointID string) (*peerManifest, error) {
	manifestURL := fmt.Sprintf("%s/v1/checkpoints/%s/manifest", peerURL, url.PathEscape(checkpointID))
	if want := wantedCachedirGeneration(ctx); want != "" {
		manifestURL += "?" + cachedirGenerationParam + "=" + url.QueryEscape(want)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("manifest GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("manifest GET %d: %s", resp.StatusCode, body)
	}
	var m peerManifest
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	return &m, nil
}

// registerAsPeer tells the catalog this agent now has a local copy.
// Best-effort: failures don't fail the restore — the catalog will
// catch up on the next health-sweep, and same-node restores work
// regardless of catalog freshness.
func (a *Agent) registerAsPeer(ctx context.Context, checkpointID string) error {
	if a.config.CatalogURL == "" || a.config.NodeName == "" {
		return errors.New("CatalogURL or NodeName empty")
	}
	body := struct {
		NodeName string `json:"node_name"`
		AgentURL string `json:"agent_url"`
	}{
		NodeName: a.config.NodeName,
		AgentURL: a.selfAgentURL(),
	}
	if body.AgentURL == "" {
		return errors.New("self agent URL not derivable (NodeIP empty?)")
	}
	buf, _ := json.Marshal(body)
	u := fmt.Sprintf("%s/api/v1/checkpoints/%s/peer-add", a.config.CatalogURL, url.PathEscape(checkpointID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytesReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("peer-add returned %d: %s", resp.StatusCode, b)
	}
	return nil
}

// selfAgentURL returns the URL other agents should use to reach this
// agent's peer-server endpoints. Empty string if we don't have
// enough config to construct it (NodeIP missing).
func (a *Agent) selfAgentURL() string {
	// AdvertiseIP first: under pod networking peers must dial the pod IP,
	// since the node IP only resolves to us via hostPort (GH #490). Falls
	// back to NodeIP so a deployment that sets neither, or only the older
	// value, keeps working.
	ip := a.config.AdvertiseIP
	if ip == "" {
		ip = a.config.NodeIP
	}
	if ip == "" {
		return ""
	}
	port := a.peerPort()
	if port < 1 || port > 65535 {
		return ""
	}
	return "http://" + net.JoinHostPort(ip, strconv.Itoa(port))
}

// bytesReader returns an io.Reader for a byte slice. Tiny helper to
// avoid pulling bytes.NewReader into the package-level imports.
func bytesReader(b []byte) io.Reader {
	return &byteSliceReader{b: b}
}

type byteSliceReader struct {
	b []byte
	i int
}

func (r *byteSliceReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}
