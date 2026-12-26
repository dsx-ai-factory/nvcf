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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"go.opentelemetry.io/otel/attribute"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/objectstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
)

// replicateHandler triggers a cross-cluster pull-through for the {hash} path
// var. The pull is asynchronous: materializing the capture into a local L2
// rox PVC involves Hyperdisk provisioning + a mount-holder copy that can take
// minutes (independent of size), far longer than any HTTP client timeout. So
// the handler first does a fast bucket HEAD to confirm the hash is reachable,
// then kicks ReplicateFromObjectStore in the background (context.Background,
// not the request ctx — a client disconnect must NOT abort an in-flight
// promote) and returns 202. Callers observe readiness via the catalog's
// pvc_promote_state, exactly like a native capture's async L2 promote (#166).
//
// 202 Accepted: pull started (idempotency is handled by
// ReplicateFromObjectStore, which returns fast if the L2 rox PVC already
// exists). 404: no configured bucket holds the hash. 501: replication
// disabled.
func (a *Agent) replicateHandler(w http.ResponseWriter, r *http.Request) {
	hash := mux.Vars(r)["hash"]
	if hash == "" {
		fail(w, http.StatusBadRequest, codeRequestInvalid, report.Msg("capture hash required"))
		return
	}
	if a.objectStoreHome == nil {
		fail(w, http.StatusNotImplemented, codeUnavailable, report.Msg("replication not enabled on this agent"))
		return
	}
	namespace := r.URL.Query().Get("namespace")
	if namespace != "" && len(validation.IsDNS1123Label(namespace)) != 0 {
		fail(w, http.StatusBadRequest, codeRequestInvalid, report.Msg("invalid destination namespace"))
		return
	}
	// NOTE: no synchronous "already committed → 409" short-circuit here.
	// The chain Stat used to gate this on L1 (local hostPath cache),
	// which made a replicate that failed at L2 (the rox PVC restore
	// actually mounts) report "already committed" forever and never
	// self-heal. The authoritative L2 idempotency check now lives in
	// ReplicateFromObjectStore (StatInNamespace against rox-<hash> in the
	// destination namespace), which returns nil fast when L2 is truly
	// present and otherwise re-promotes. The handler just kicks it off.
	// Fast reachability check so we can 404 synchronously instead of
	// accepting a pull that will never find bytes.
	if _, err := a.probeBucketsForHash(r.Context(), hash); err != nil {
		if errors.Is(err, checkpointstore.ErrNotFound) {
			fail(w, http.StatusNotFound, codeNotFound, report.Msg("hash not found in any configured bucket"))
			return
		}
		failErr(w, http.StatusBadGateway, err, codeBadGateway)
		return
	}
	go func() {
		if err := a.pullReplica(context.Background(), hash, namespace); err != nil {
			a.log.WithError(err).WithField("hash", hash).Warn("background replicate from object store failed")
		}
	}()
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("replication started; poll pvc_promote_state for readiness\n"))
}

// ReplicateFromObjectStore is the cross-cluster pull-through: given a content hash,
// it probes the home + peer buckets for that capture, downloads its tree +
// manifest into a local staging dir, and replays the capture commit through
// the agent's normal backend chain (manifest CM + L2 rox PVC). After that,
// NVCA and the admission webhook treat the hash exactly like a native local
// capture. If the capture was pulled from a peer bucket (not home), the bytes
// are also pushed into the home bucket so the next local restore reads home
// (pull-through cache).
//
// Returns checkpointstore.ErrNotFound if no configured bucket holds the hash.
// Idempotent: if the hash is already committed locally, returns nil fast.
func (a *Agent) ReplicateFromObjectStore(ctx context.Context, hash string) error {
	return a.pullReplica(ctx, hash, "")
}

// A remote UID belongs to a different cluster. Authority comes from the
// recorded tenant or, when neither side has a tenant, the function version.
// The local copy is bound to a particular live namespace UID before use.
func (a *Agent) replicaDestination(ctx context.Context, m checkpointstore.Manifest, requested string) (checkpointstore.FilesystemScope, error) {
	var none checkpointstore.FilesystemScope
	meta := m.SourcePodMeta
	source := meta[checkpointstore.SourceNamespaceMetaKey]
	if (m.CaptureMethod != "cachedir" && m.CaptureMethod != "rootfs") || meta[checkpointstore.SourceNamespaceUIDMetaKey] == "" || len(validation.IsDNS1123Label(source)) != 0 {
		return none, errors.New("replica has no filesystem source identity")
	}
	tenant, fn := meta[checkpointstore.SourceTenantMetaKey], meta[checkpointstore.SourceFunctionMetaKey]
	authorized := func(d checkpointstore.FilesystemScope) bool {
		return d.UID != "" && tenant == d.Tenant && (tenant != "" || fn != "" && fn == d.Function)
	}
	// Keep the existing same-name fast path. Never redirect an explicit
	// request to a different namespace, even if another would qualify.
	name := requested
	if name == "" {
		name = source
	}
	dest, err := a.filesystemScope(ctx, name)
	if err != nil && (requested != "" || !apierrors.IsNotFound(err)) {
		return none, fmt.Errorf("read replica destination: %w", err)
	}
	if authorized(dest) {
		return dest, nil
	}
	if requested != "" {
		return none, errors.New("replica destination is not authorized")
	}
	// Deployments generate new names. Restrict discovery to the captured
	// function (both label spellings), or the tenant for tenant-only records.
	var selectors []labels.Set
	if fn != "" {
		selectors = []labels.Set{{"function-version-id": fn}, {"FUNCTION_VERSION_ID": fn}}
	} else if key := a.config.TenantLabel; key != "" {
		if value, ok := strings.CutPrefix(tenant, "tenant:"+key+"="); ok && value != "" {
			selectors = []labels.Set{{key: value}}
		}
	}
	var match checkpointstore.FilesystemScope
	for _, set := range selectors {
		sel, err := labels.ValidatedSelectorFromSet(set)
		if err != nil {
			return none, errors.New("invalid replica identity label")
		}
		namespaces, err := a.kubeClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return none, fmt.Errorf("discover replica destination: %w", err)
		}
		for i := range namespaces.Items {
			d := checkpointstore.NewFilesystemScope(&namespaces.Items[i], a.config.TenantLabel)
			if !authorized(d) || fn != "" && d.Function != fn {
				continue
			}
			if match.UID != "" && match != d {
				return none, errors.New("multiple replica destinations, specify a namespace")
			}
			match = d
		}
	}
	if match.UID == "" {
		return none, errors.New("no authorized replica destination")
	}
	return match, nil
}

func nativeReplica(dest checkpointstore.FilesystemScope, source, local checkpointstore.Manifest) bool {
	return dest.Namespace == source.SourcePodMeta[checkpointstore.SourceNamespaceMetaKey] &&
		dest.Allows(source.SourcePodMeta) && checkpointstore.SameFilesystemCapture(local, source)
}

// Another node can publish to our home bucket. When the registry already
// knows this generation, every new holder must use its exact provenance.
// The bool says whether to skip the manual file transfer.
func (a *Agent) replicaRegistration(ctx context.Context, dest checkpointstore.FilesystemScope, source, imported checkpointstore.Manifest) (peerCaptureGeneration, bool, error) {
	var none peerCaptureGeneration
	if a.localCaptures == nil || a.config.NodeName == "" {
		return none, false, nil
	}
	// No node-wide retirement lock is needed for a read-only probe.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	g, err := a.readPeerCapture(ctx, source.Hash)
	if errors.Is(err, errReplicaReservation) {
		if !checkpointstore.ReplicaReservationAllows(g.cm, imported) {
			return none, false, errors.New("replica conflicts with an existing reservation")
		}
		return none, false, nil
	}
	if apierrors.IsNotFound(err) {
		return none, false, nil
	}
	if err != nil {
		return g, false, err
	}
	if !nativeReplica(dest, source, g.manifest) && !checkpointstore.SameFilesystemCapture(g.manifest, imported) {
		// A live registration fences every other generation regardless of
		// its age. The operator can retry after retirement.
		return none, false, errors.New("replica conflicts with current registration")
	}
	if a.l2Backend != nil || a.config.L2.StorageClass != "" {
		// The PVC is missing. A matching L1 tree cannot satisfy L2.
		return g, false, nil
	}
	// A registry entry survives local eviction. Never skip an unfinished
	// publication or a tree that belongs to a different generation.
	dir := filepath.Join(a.localCaptures.Root(), source.Hash)
	if !slices.Contains(checkpointstore.CaptureHolders(g.cm, g.manifest), a.config.NodeName) || g.checkTree(dir) != nil {
		return g, false, nil
	}
	_, err = os.Lstat(filepath.Join(dir, checkpointstore.PendingPublicationFile))
	if os.IsNotExist(err) {
		return g, true, nil
	}
	return g, false, err
}

func (a *Agent) importManifest(manifest checkpointstore.Manifest, dest checkpointstore.FilesystemScope) checkpointstore.Manifest {
	// Keep the original commit intact for peer-to-home publication.
	manifest.SourcePodMeta = maps.Clone(manifest.SourcePodMeta)
	for _, k := range replicaScopeKeys {
		manifest.SourcePodMeta["replica_origin_"+k] = manifest.SourcePodMeta[k]
	}
	dest.Stamp(manifest.SourcePodMeta)
	// Register only this node for L1 fallback and retirement. L2 mounts
	// do not use L1 node affinity.
	manifest.CapturedOnNodes = []string{a.config.NodeName}
	return manifest
}

func (a *Agent) pullReplica(ctx context.Context, hash, namespace string) error {
	if a.objectStoreHome == nil {
		return errors.New("ReplicateFromObjectStore: replication not enabled")
	}
	if a.captureBackend == nil {
		return errors.New("ReplicateFromObjectStore: capture backend not initialized")
	}
	if hash == "" {
		return errors.New("hash required")
	}
	ctx, span := tracing.Tracer().Start(ctx, "replicate.object_store_pull")
	defer span.End()
	span.SetAttributes(attribute.String("nvsnap.hash", hash))

	log := a.log.WithField("hash", hash)

	// Probe home first, then peers, for the replica commit.
	src, err := a.probeBucketsForHash(ctx, hash)
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.String("nvsnap.object_store_source", src.Name()))
	log = log.WithField("source_bucket", src.Name())

	// Idempotency must be checked against the L2 rox PVC specifically —
	// NOT the chain Stat, which also succeeds when only L1 (the local
	// hostPath cache) has the hash. Cross-cluster restore mounts the L2
	// rox PVC, so a replicate that committed L1 but failed at L2 (e.g. a
	// transient mount-holder ImagePullBackOff) must NOT report "already
	// committed" — that's the permanent stuck state this guards against.
	// Resolve the authorized destination before checking its rox PVC
	// or committing to the full tree download.
	commit, err := fetchReplica(ctx, src, hash)
	if err != nil {
		return fmt.Errorf("fetch manifest: %w", err)
	}
	manifest := commit.Manifest
	dest, err := a.replicaDestination(ctx, manifest, namespace)
	if err != nil {
		return err
	}
	roxNS := dest.Namespace
	if l2, ok := a.l2Backend.(interface {
		StatInNamespace(context.Context, string, string) (checkpointstore.Manifest, error)
	}); ok {
		if _, serr := l2.StatInNamespace(ctx, hash, roxNS); serr == nil {
			log.WithField("namespace", roxNS).Info("ReplicateFromObjectStore: L2 rox PVC already present; nothing to do")
			return nil
		} else if !errors.Is(serr, checkpointstore.ErrNotFound) {
			return fmt.Errorf("L2 rox stat: %w", serr)
		}
	}
	cacheRoot := a.config.RootfsCapture.CacheDir
	if cacheRoot == "" {
		return errors.New("ReplicateFromObjectStore: RootfsCapture.CacheDir empty")
	}
	manifest = a.importManifest(manifest, dest)
	var registration peerCaptureGeneration
	// buildAgentBackend places the same registry first in the L2 chain.
	first := a.captureBackend
	if chain, ok := first.(*checkpointstore.Chain); ok && len(chain.Members) != 0 {
		first = chain.Members[0]
	}
	registry, _ := first.(*checkpointstore.ConfigMapBackend)
	// A manual transfer must preserve other holders and fence L2 promotion
	// even with no local publication marker.
	useRegistry := registry != nil && a.localCaptures != nil && checkpointstore.IsHash(hash)
	requested := false
	if useRegistry {
		g, skip, checkErr := a.replicaRegistration(ctx, dest, commit.Manifest, manifest)
		switch {
		case errors.Is(checkErr, errReplicaRequest):
			// A home L1 import can satisfy a request. Check before the
			// transfer and repeat under the registry's publication lock.
			if a.captureBackend != registry || src.Name() != a.objectStoreHome.Name() || g.cm == nil ||
				g.cm.Data["generation"] != commit.Generation || g.cm.Data["namespace"] != dest.Namespace ||
				g.cm.Data["namespaceUID"] != dest.UID {
				return errors.New("replica conflicts with a pinned request")
			}
			registration, requested = g, true
		case checkErr != nil:
			return fmt.Errorf("check local replica: %w", checkErr)
		case skip:
			return nil
		default:
			registration = g
		}
	}
	log.Info("ReplicateFromObjectStore: capture found, pulling")
	start := time.Now()

	// Concurrent pulls must never clean up one another's staging directories.
	parent := filepath.Join(cacheRoot, ".pull")
	if mkErr := os.MkdirAll(parent, 0o755); mkErr != nil {
		return fmt.Errorf("mkdir staging: %w", mkErr)
	}
	staging, err := os.MkdirTemp(parent, hash+"-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(staging) }()
	root, err := os.OpenRoot(staging)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err = commit.transfer(ctx, func(ctx context.Context, key string, f *replicaFile) error {
		return downloadOneObject(ctx, src, key, root, *f)
	}); err != nil {
		return fmt.Errorf("download capture: %w", err)
	}
	bytes := manifest.TotalSizeBytes

	// Replay the commit. The downloaded tree lives at <staging>/tree;
	// hand it to the backend as a single rootfs source rooted at the
	// tree dir (DstSubpath "" → copy the whole tree). Commit the
	// manifest before a separate, fenced L2 promotion.
	treeDir := filepath.Join(staging, "tree")
	if fi, statErr := os.Stat(treeDir); statErr != nil || !fi.IsDir() {
		return fmt.Errorf("pulled capture missing tree/ dir at %s", treeDir)
	}
	// The download may have outlived the destination namespace.
	current, err := a.filesystemScope(ctx, roxNS)
	if err != nil {
		return fmt.Errorf("recheck replica destination: %w", err)
	}
	if current != dest || a.config.NodeName == "" {
		return errors.New("replica destination changed or importing node unknown")
	}
	sources := []checkpointstore.CaptureSource{{
		Kind:       checkpointstore.SourceKindRootfs,
		SrcPath:    treeDir,
		DstSubpath: "",
	}}
	// Only a fresh, verified transfer proves the requested generation.
	// Fence a previous lost manual reply before replacing its pending tree.
	if requested {
		if retireErr := a.retirePendingReplica(ctx, registry, manifest, registration); retireErr != nil {
			return fmt.Errorf("recover requested replica: %w", retireErr)
		}
	}
	switch {
	case useRegistry && !requested:
		err = a.publishManualReplica(ctx, registry, registration, manifest, commit.Manifest, dest, sources)
	case registry != nil && a.captureBackend == registry && src.Name() == a.objectStoreHome.Name():
		_, err = registry.PutHomeReplica(ctx, commit.Generation, sources, manifest)
	default:
		_, err = a.captureBackend.Put(ctx, hash, sources, manifest)
	}
	if err != nil {
		if errors.Is(err, checkpointstore.ErrExists) {
			// A prior local generation can survive registration deletion.
			// Confirm the pinned import really won before reporting success.
			if requested {
				g, skip, checkErr := a.replicaRegistration(ctx, dest, commit.Manifest, manifest)
				if checkErr != nil || g.cm == nil || !skip {
					return fmt.Errorf("existing local tree does not confirm requested import: %w", errors.Join(err, checkErr))
				}
			}
			log.Info("ReplicateFromObjectStore: hash committed concurrently")
			return nil
		}
		return fmt.Errorf("replay commit: %w", err)
	}

	span.SetAttributes(attribute.Int64("nvsnap.total_bytes", bytes))
	log.WithFields(map[string]any{
		"bytes":   bytes,
		"elapsed": time.Since(start).String(),
	}).Info("ReplicateFromObjectStore: committed locally")

	// Pull-through cache: if pulled from a peer, also land in home so the
	// next local restore reads home, not cross-cluster. Best-effort.
	if src.Name() != a.objectStoreHome.Name() {
		if err := a.publishReplica(ctx, hash, root, commit); err != nil {
			log.WithError(err).Warn("ReplicateFromObjectStore: cache-to-home failed (non-fatal)")
		}
	}
	return nil
}

// A manual import can join an existing registration, even when it first observed
// NotFound. Commit L1 independently so an L2 failure can never roll back
// another node's registration. Both tiers use the verified download.
func (a *Agent) publishManualReplica(ctx context.Context, registry *checkpointstore.ConfigMapBackend, seen peerCaptureGeneration, imported, source checkpointstore.Manifest, dest checkpointstore.FilesystemScope, sources []checkpointstore.CaptureSource) error {
	m := imported
	if seen.cm != nil {
		// An observed registration must never be recreated by a slow import.
		checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		active, err := a.recheckPeerCapture(checkCtx, seen)
		cancel()
		if err != nil {
			return fmt.Errorf("recheck replica registration: %w", err)
		}
		seen = active
		m = active.manifest
		m.CapturedOnNodes = imported.CapturedOnNodes
	}
	if err := a.retirePendingReplica(ctx, registry, m, seen); err != nil {
		return err
	}
	var err error
	if seen.cm != nil {
		err = registry.PutRegisteredReplica(ctx, seen.cm, sources, m, imported)
	} else {
		m, err = registry.Put(ctx, m.Hash, sources, m)
		if errors.Is(err, checkpointstore.ErrExists) {
			// A previous L2 rollback could remove another holder's
			// registration while leaving that holder's local tree intact.
			m = imported
			if a.localCaptures != nil && checkpointstore.IsHash(m.Hash) {
				local, readErr := readPeerTree(filepath.Join(a.localCaptures.Root(), m.Hash))
				if readErr == nil && nativeReplica(dest, source, local) {
					m = source
					m.CapturedOnNodes = imported.CapturedOnNodes
				}
			}
			err = registry.RegisterExistingReplica(ctx, m)
		}
	}
	if err != nil || a.l2Backend == nil {
		return err
	}
	return a.promoteManualReplica(ctx, m, sources, seen)
}

func (a *Agent) promoteManualReplica(ctx context.Context, m checkpointstore.Manifest, sources []checkpointstore.CaptureSource, seen peerCaptureGeneration) error {
	// Mark just this hash busy, then recheck the retirement fence. Never
	// hold the node-wide lock for a potentially long PVC promotion.
	if _, loaded := a.pollPromotions.LoadOrStore(m.Hash, struct{}{}); loaded {
		return errCaptureBusy
	}
	defer a.pollPromotions.Delete(m.Hash)
	current := func(ctx context.Context) error {
		checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		g, err := a.readPeerCapture(checkCtx, m.Hash)
		if err != nil {
			return err
		}
		if (seen.cm != nil && seen.cm.UID != g.cm.UID) || !checkpointstore.SameFilesystemCapture(g.manifest, m) ||
			!slices.Contains(g.manifest.CapturedOnNodes, a.config.NodeName) {
			return errors.New("registration changed before L2 promotion")
		}
		return nil
	}
	promoteCtx, cancel := context.WithTimeout(ctx, l2PromoteTimeout)
	defer cancel()
	if pvc, ok := a.l2Backend.(*checkpointstore.PerCapturePVCBackend); ok {
		// The server also checks this lease before deleting shared
		// storage, including when a holder has gone offline.
		_, err := pvc.PutIfCurrent(promoteCtx, m.Hash, sources, m, current)
		return err
	}
	if err := current(promoteCtx); err != nil {
		return err
	}
	_, err := a.l2Backend.Put(promoteCtx, m.Hash, sources, m)
	return err
}

// An interrupted import may have published its registration but lost the
// reply. Exclude consumers before retiring any pinned copy. Only hold the
// node lock for cleanup, never for the download or a registry retry.
func (a *Agent) retirePendingReplica(ctx context.Context, registry *checkpointstore.ConfigMapBackend, incoming checkpointstore.Manifest, seen peerCaptureGeneration) error {
	if a.localCaptures == nil || !checkpointstore.IsHash(incoming.Hash) {
		return nil
	}
	dir := filepath.Join(a.localCaptures.Root(), incoming.Hash)
	if _, err := os.Lstat(filepath.Join(dir, checkpointstore.PendingPublicationFile)); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	old, err := readPeerTree(dir)
	if err == nil && !checkpointstore.CanRefreshFilesystemCapture(old, incoming) &&
		(seen.cm == nil || !checkpointstore.IsReplicaRequest(seen.cm)) {
		// Exact retries and conflicting copies are checked by the writer.
		return nil
	}
	// An interrupted retirement may already have removed tree/. The
	// locked check still requires the pending marker and exact scope.
	if !a.captureFetchMu.TryLock() {
		return errCaptureBusy
	}
	defer a.captureFetchMu.Unlock()
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return a.withUnusedCapture(checkCtx, incoming.Hash, func() error {
		return registry.RetireStalePendingReplica(checkCtx, incoming, seen.cm)
	})
}

// probeBucketsForHash HEADs the replica commit across home then peers and
// returns the first bucket that has it, or checkpointstore.ErrNotFound.
func (a *Agent) probeBucketsForHash(ctx context.Context, hash string) (objectstore.Bucket, error) {
	key := hash + replicaKey
	buckets := append([]objectstore.Bucket{a.objectStoreHome}, a.objectStorePeers...)
	for _, b := range buckets {
		_, err := b.Head(ctx, key)
		if err == nil {
			return b, nil
		}
		if !errors.Is(err, objectstore.ErrNotFound) {
			a.log.WithError(err).WithField("bucket", b.Name()).
				Warn("ReplicateFromObjectStore: bucket probe error (continuing)")
		}
	}
	return nil, checkpointstore.ErrNotFound
}

// Check the worker lease between reads, including buffered responses
// where the transport would otherwise have no reason to notice cancellation.
type replicaReader struct {
	ctx context.Context
	io.Reader
}

func (r replicaReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// Pin one immutable generation for the whole pull. Never infer a complete
// file inventory by listing a bucket while other writers are uploading.
func fetchReplica(ctx context.Context, src objectstore.Bucket, hash string) (replicaCommit, error) {
	var c replicaCommit
	r, err := src.Get(ctx, hash+replicaKey)
	if err != nil {
		return c, err
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(io.LimitReader(replicaReader{ctx, r}, maxReplicaRecord+1))
	if err != nil {
		return c, err
	}
	if len(data) > maxReplicaRecord {
		return c, errors.New("replica commit too large")
	}
	if decodeErr := json.Unmarshal(data, &c); decodeErr != nil {
		return c, decodeErr
	}
	err = c.validate(hash)
	return c, err
}

// downloadOneObject GETs key from src and writes it to rel beneath root
// (creating parent dirs). The file is created exclusively and without
// following a symlink. The write is direct (no temp+rename) — the whole
// staging dir is removed on any error by the caller.
func downloadOneObject(ctx context.Context, src objectstore.Bucket, key string, root *os.Root, file replicaFile) error {
	return writeReplicaObject(ctx, src, key, root, file, false)
}

// A requested replica writes into its preallocated file. Ordinary
// manual downloads continue to create each destination exclusively.
func writeReplicaObject(ctx context.Context, src objectstore.Bucket, key string, root *os.Root, file replicaFile, reserved bool) error {
	rel := filepath.FromSlash(file.Path)
	if err := root.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
		return fmt.Errorf("mkdir for %s: %w", rel, err)
	}
	r, err := src.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("get %s: %w", key, err)
	}
	defer func() { _ = r.Close() }()
	flags := os.O_WRONLY | syscall.O_NOFOLLOW
	if !reserved {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := root.OpenFile(rel, flags, 0o644)
	if err != nil {
		return fmt.Errorf("create %s: %w", rel, err)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(replicaReader{ctx, r}, file.Size))
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", rel, err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	var extra [1]byte
	if _, end := io.ReadFull(replicaReader{ctx, r}, extra[:]); end != io.EOF || n != file.Size || hex.EncodeToString(h.Sum(nil)) != file.SHA256 {
		return fmt.Errorf("replica integrity failure: %s", key)
	}
	return nil
}
