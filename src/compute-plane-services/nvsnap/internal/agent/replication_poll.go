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
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
)

const (
	maxReplicaRequests = 8
	maxReplicaAttempts = 5
	replicaLeaseTime   = time.Minute
	replicaAPITimeout  = 10 * time.Second
	replicaWorkTimeout = 2 * time.Hour
)

var errReplicaPlacement = errors.New("replica does not fit this node")

type observedRequest struct {
	retryPlacementAt    time.Time
	deferTicks          int
	uid, version, owner string
	since               time.Time
}

type replicaPollState struct {
	sync.Mutex
	observed map[string]observedRequest
	next     int
}

// Only the trusted agent namespace can supply requests. A request turns
// into the capture registration in one update. The same update cannot
// fence a PVC promotion, so L2 remains manual.
func (a *Agent) replicaRegistry() (*checkpointstore.ConfigMapBackend, error) {
	if a.l2Backend != nil || a.config.L2.StorageClass != "" {
		return nil, errors.New("L2 replication requires manual pulls")
	}
	reg, ok := a.captureBackend.(*checkpointstore.ConfigMapBackend)
	if !ok || a.localCaptures == nil || a.kubeClient == nil || a.config.NodeName == "" {
		return nil, errors.New("automatic imports require a local capture registry")
	}
	ns, err := os.ReadFile(serviceAccountNS)
	if err != nil || len(ns) == 0 || strings.TrimSpace(string(ns)) != a.config.RootfsCapture.CMNamespace {
		return nil, errors.New("automatic imports require the agent namespace as the capture registry")
	}
	return reg, nil
}

func (a *Agent) startReplicationPoller(ctx context.Context) {
	interval := a.config.Replication.PollInterval
	if a.objectStoreHome == nil || interval <= 0 {
		a.cleanupReplicaStaging()
		return
	}
	log := a.log.WithField("subsys", "replication-poller")
	if _, err := a.replicaRegistry(); err != nil {
		log.WithError(err).Warn("automatic imports disabled, use manual pulls")
		a.cleanupReplicaStaging()
		return
	}
	log.WithField("interval", interval.String()).Info("polling for generation-pinned L1 import requests")
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.replicationPollTick(ctx)
			}
		}
	}()
}

// Reclaim an interrupted preallocation on restart even if replication
// was disabled. Never settle a pending publication through a different
// registry, or touch manual downloads that share the .pull directory.
func (a *Agent) cleanupReplicaStaging() {
	if a.localCaptures == nil {
		return
	}
	parent := filepath.Join(a.localCaptures.Root(), ".pull", "automatic")
	lock, err := lockReplicaStaging(parent)
	if err != nil {
		if !os.IsNotExist(err) && !errors.Is(err, syscall.EWOULDBLOCK) {
			a.log.WithError(err).Warn("cannot lock interrupted replica staging")
		}
		return
	}
	defer func() { _ = lock.Close() }()
	info, err := os.Lstat(parent)
	if err != nil || !info.IsDir() {
		return
	}
	// Only the enabled poller may settle a renamed tree. The receipt
	// stays until it can check the original registry, even after a move.
	entries, err := os.ReadDir(parent)
	if err != nil {
		a.log.WithError(err).Warn("cannot inspect replica staging")
		return
	}
	for _, entry := range entries {
		if entry.IsDir() && entry.Name() != "pending" {
			if removeErr := os.RemoveAll(filepath.Join(parent, entry.Name())); removeErr != nil {
				a.log.WithError(removeErr).Warn("cannot reclaim interrupted replica staging")
			}
		}
	}
}

func lockReplicaStaging(parent string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Dir(parent), os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lock, nil
}

// A bucket manifest is never a request to import it. Only list the
// operator's bounded queue, and try at most one transfer each tick.
func (a *Agent) replicationPollTick(ctx context.Context) {
	state := &a.replicaPoll
	if !state.TryLock() {
		return
	}
	defer state.Unlock()
	registry, err := a.replicaRegistry()
	if err != nil || a.objectStoreHome == nil {
		return
	}
	// One reservation on the host, including across overlapping agent pods.
	// Reclaim an interrupted download before accepting any new request.
	parent := filepath.Join(a.localCaptures.Root(), ".pull", "automatic")
	if mkErr := os.MkdirAll(filepath.Dir(parent), 0o755); mkErr != nil {
		a.log.WithError(mkErr).Warn("cannot prepare replica staging")
		return
	}
	lock, err := lockReplicaStaging(parent)
	if err != nil {
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			a.log.WithError(err).Warn("cannot open replica staging")
		}
		return
	}
	defer func() { _ = lock.Close() }()
	if recoverErr := registry.RecoverRequestedReplica(ctx); recoverErr != nil {
		a.log.WithError(recoverErr).Warn("cannot resolve interrupted replica import")
		return
	}
	cms := a.kubeClient.CoreV1().ConfigMaps(a.config.RootfsCapture.CMNamespace)
	read, cancel := context.WithTimeout(ctx, replicaAPITimeout)
	const selector = checkpointstore.CMLabelKind + "=" + checkpointstore.CMLabelKindReplicaRequest +
		"," + checkpointstore.CMLabelReplicaExhausted + "!=true"
	list, err := cms.List(read, metav1.ListOptions{LabelSelector: selector, Limit: maxReplicaRequests + 1})
	cancel()
	if err != nil {
		a.log.WithError(err).Warn("could not list replica requests")
		return
	}
	if list.Continue != "" || len(list.Items) > maxReplicaRequests {
		// Older workers and recovery may have cleared the last owner
		// without setting the label. Repair one per tick, keeping both
		// the LIST and the number of writes bounded even on upgrades.
		for i := range list.Items {
			cm := &list.Items[i]
			count, valid := replicaAttempts(cm)
			if !valid || count != maxReplicaAttempts || cm.Annotations[checkpointstore.CMReplicaOwner] != "" || !checkpointstore.IsReplicaRequest(cm) {
				continue
			}
			cm.Labels[checkpointstore.CMLabelReplicaExhausted] = "true"
			write, end := context.WithTimeout(ctx, replicaAPITimeout)
			_, err = cms.Update(write, cm, metav1.UpdateOptions{})
			end()
			if err != nil && !apierrors.IsConflict(err) {
				a.log.WithError(err).WithField("request", cm.Name).Warn("cannot mark exhausted replica request")
			}
			return
		}
		a.log.Warn("too many replica requests, limit the queue to eight")
		return
	}
	now := time.Now()
	previous := state.observed
	state.observed = make(map[string]observedRequest)
	var selected *corev1.ConfigMap
	var attempts int
	start := state.next
	for i := range list.Items {
		index := (start + i) % len(list.Items)
		cm := &list.Items[index]
		if !checkpointstore.IsReplicaRequest(cm) {
			continue
		}
		count, valid := replicaAttempts(cm)
		if !valid {
			a.log.WithField("request", cm.Name).Warn("invalid replica attempt count, skipping request")
			continue
		}
		owner := cm.Annotations[checkpointstore.CMReplicaOwner]
		if count == maxReplicaAttempts && owner == "" {
			continue
		}
		placement := cm.Annotations[checkpointstore.CMReplicaFailure] == "placement"
		if owner != "" || count > 0 || placement {
			// A placement refund already waited out the previous transfer's
			// backoff. Only the incompatible node needs to wait again.
			old := previous[cm.Name]
			if old.uid != string(cm.UID) {
				old = observedRequest{uid: string(cm.UID)}
			}
			if old.version != cm.ResourceVersion || old.owner != owner {
				old.version, old.owner, old.since = cm.ResourceVersion, owner, now
			}
			state.observed[cm.Name] = old
			var wait time.Duration
			if count > 0 && count < maxReplicaAttempts && !placement {
				wait = (30 * time.Second) << (count - 1)
			}
			if owner != "" {
				wait = max(wait, replicaLeaseTime)
			}
			if now.Sub(old.since) < wait || now.Before(old.retryPlacementAt) {
				continue
			}
			// An incompatible node can otherwise win every retry by
			// polling first. Give peers time to observe this version
			// and take the next claim, even with offset polling ticks.
			if old.deferTicks > 0 {
				old.deferTicks--
				state.observed[cm.Name] = old
				continue
			}
		}
		if selected == nil {
			selected, attempts = cm, count
			state.next = index + 1
		}
	}
	if selected != nil {
		if attempts == maxReplicaAttempts {
			// The last worker disappeared without releasing its claim.
			_, err = updateReplicaOwner(ctx, cms, selected, attempts, "expired")
		} else {
			err = a.processReplicaRequest(ctx, cms, registry, selected, parent, attempts+1)
		}
		if err != nil && !apierrors.IsConflict(err) {
			a.log.WithError(err).WithField("request", selected.Name).Warn("replica request not completed")
		}
	}
}

// Only a new request starts with an empty budget. Corrupt state must
// never silently grant another set of downloads.
func replicaAttempts(cm *corev1.ConfigMap) (int, bool) {
	raw, found := cm.Annotations[checkpointstore.CMReplicaAttempts]
	if !found {
		return 0, true
	}
	n, err := strconv.Atoi(raw)
	return n, err == nil && n >= 1 && n <= maxReplicaAttempts && strconv.Itoa(n) == raw
}

// Each claim rotates the owner token, including on the same node. A
// takeover, cancellation or replacement changes the version and fences
// every outstanding renewal or final publication by the old worker.
func updateReplicaOwner(ctx context.Context, cms typedcorev1.ConfigMapInterface, cm *corev1.ConfigMap, attempt int, failure string) (*corev1.ConfigMap, error) {
	next := cm.DeepCopy()
	if attempt == 0 {
		// Absence is the only valid encoding of the unused budget.
		delete(next.Annotations, checkpointstore.CMReplicaAttempts)
	} else {
		next.Annotations[checkpointstore.CMReplicaAttempts] = strconv.Itoa(attempt)
	}
	if failure != "" {
		delete(next.Annotations, checkpointstore.CMReplicaOwner)
		next.Annotations[checkpointstore.CMReplicaFailure] = failure
		if attempt == maxReplicaAttempts {
			next.Labels[checkpointstore.CMLabelReplicaExhausted] = "true"
		}
	} else {
		delete(next.Annotations, checkpointstore.CMReplicaFailure)
		next.Annotations[checkpointstore.CMReplicaOwner] = rand.Text()
	}
	write, cancel := context.WithTimeout(ctx, replicaAPITimeout)
	defer cancel()
	updated, err := cms.Update(write, next, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	count, valid := replicaAttempts(updated)
	if !checkpointstore.IsReplicaRequest(updated) || updated.UID != cm.UID || updated.ResourceVersion == cm.ResourceVersion ||
		!valid || count != attempt || updated.Labels[checkpointstore.CMLabelReplicaExhausted] != next.Labels[checkpointstore.CMLabelReplicaExhausted] ||
		updated.Annotations[checkpointstore.CMReplicaFailure] != failure ||
		updated.Annotations[checkpointstore.CMReplicaOwner] != next.Annotations[checkpointstore.CMReplicaOwner] || !maps.Equal(updated.Data, cm.Data) {
		return nil, errors.New("replica request changed during claim")
	}
	return updated, nil
}

func (a *Agent) processReplicaRequest(ctx context.Context, cms typedcorev1.ConfigMapInterface, registry *checkpointstore.ConfigMapBackend, request *corev1.ConfigMap, parent string, attempt int) error {
	// Debit the attempt atomically with the claim, before any bucket I/O.
	// A crash or an ambiguous renewal cannot refund a full download.
	renewed := time.Now()
	held, err := updateReplicaOwner(ctx, cms, request, attempt, "")
	if err != nil {
		return err
	}
	bounded, endWork := context.WithTimeout(ctx, replicaWorkTimeout)
	defer endWork()
	work, cancel := context.WithCancelCause(bounded)
	defer cancel(nil)
	stop, done := make(chan struct{}), make(chan struct{})
	// Only this goroutine touches held and renewed until done is closed.
	go func() {
		defer close(done)
		tick := time.NewTicker(replicaLeaseTime / 3)
		defer tick.Stop()
		for {
			select {
			case <-work.Done():
				return
			case <-stop:
				return
			case <-tick.C:
				started := time.Now()
				if started.Sub(renewed) >= replicaLeaseTime {
					cancel(errors.New("replica claim expired"))
					return
				}
				next, renewErr := updateReplicaOwner(work, cms, held, attempt, "")
				if renewErr != nil {
					cancel(renewErr)
					return
				}
				held, renewed = next, started
			}
		}
	}()
	stage, manifest, pullErr := a.stageRequestedReplica(work, request, parent)
	if stage != "" {
		defer func() { _ = os.RemoveAll(stage) }()
	}
	close(stop)
	<-done
	// Only release the version we still own. Never retry with a newer
	// version after an ambiguous update, takeover or native publication.
	failure := "stage"
	switch cause := context.Cause(work); {
	case cause != nil:
		failure, pullErr = "lease", cause
		if errors.Is(bounded.Err(), context.DeadlineExceeded) {
			failure = "timeout"
		}
	case time.Since(renewed) >= replicaLeaseTime-replicaAPITimeout:
		failure, pullErr = "expired", errors.New("replica claim expired before publication")
	case pullErr == nil:
		failure = "publish"
		publish, end := context.WithTimeout(work, replicaAPITimeout)
		pullErr = registry.InstallRequestedReplica(publish, held, stage, manifest)
		end()
		if pullErr == nil {
			metrics.CountReplicaClaim(metrics.ReplicaClaimPublished)
			return nil
		}
	case errors.Is(pullErr, errReplicaPlacement):
		failure = "placement"
	}
	// Only a definite local refusal before any data GET is refundable.
	// The versioned release cannot refund another worker's attempt.
	if failure == "placement" {
		attempt--
	}
	released, releaseErr := updateReplicaOwner(ctx, cms, held, attempt, failure)
	switch {
	case releaseErr != nil:
		metrics.CountReplicaClaim(metrics.ReplicaClaimFailed)
		return errors.Join(pullErr, releaseErr)
	case failure == "placement":
		metrics.CountReplicaClaim(metrics.ReplicaClaimPlacement)
		a.replicaPoll.observed[released.Name] = observedRequest{
			uid: string(released.UID), version: released.ResourceVersion, since: time.Now(),
			retryPlacementAt: time.Now().Add(time.Minute), deferTicks: 2,
		}
		if manifest.Hash != "" {
			// A timed-out manual update can leave a pending copy. Its
			// cleanup advances the version, so refund before fencing it.
			// A new claimant or publisher will conflict with this version.
			if cleanupErr := a.retirePendingReplica(work, registry, manifest, peerCaptureGeneration{cm: released}); cleanupErr != nil {
				return cleanupErr
			}
		}
	case attempt == maxReplicaAttempts:
		metrics.CountReplicaClaim(metrics.ReplicaClaimExhausted)
	default:
		metrics.CountReplicaClaim(metrics.ReplicaClaimFailed)
	}
	return pullErr
}

func (a *Agent) stageRequestedReplica(ctx context.Context, request *corev1.ConfigMap, parent string) (string, checkpointstore.Manifest, error) {
	var none checkpointstore.Manifest
	hash := request.Annotations[checkpointstore.CMAnnotationHash]
	commit, err := fetchReplica(ctx, a.objectStoreHome, hash)
	if err != nil {
		return "", none, err
	}
	if commit.Generation != request.Data["generation"] || commit.Manifest.CapturedAt.IsZero() || commit.Manifest.CaptureFormatVersion != checkpointstore.CaptureFormatVersion {
		return "", none, errors.New("requested replica generation unavailable")
	}
	if !a.captureIsCompatible(ctx, commit.Manifest.SourcePodMeta, a.log.WithField("hash", hash)) {
		return "", none, fmt.Errorf("%w: incompatible replica", errReplicaPlacement)
	}
	dest, err := a.replicaDestination(ctx, commit.Manifest, request.Data["namespace"])
	if err != nil {
		return "", none, err
	}
	if dest.UID != request.Data["namespaceUID"] {
		return "", none, errors.New("replica destination changed")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", none, ctxErr
	}
	manifest := a.importManifest(commit.Manifest, dest)
	if _, statErr := os.Lstat(filepath.Join(a.localCaptures.Root(), hash)); !os.IsNotExist(statErr) {
		if statErr != nil {
			return "", none, statErr
		}
		return "", manifest, errors.Join(errReplicaPlacement, checkpointstore.ErrExists)
	}
	if mkErr := os.Mkdir(parent, 0o700); mkErr != nil {
		return "", none, replicaStagingError(mkErr)
	}
	stage, err := os.MkdirTemp(parent, hash+"-")
	if err != nil {
		return "", none, replicaStagingError(err)
	}
	root, err := os.OpenRoot(stage)
	if err != nil {
		return stage, none, err
	}
	defer func() { _ = root.Close() }()
	if reserveErr := reserveReplicaFiles(ctx, root, stage, commit); reserveErr != nil {
		return stage, none, replicaStagingError(reserveErr)
	}
	err = commit.transfer(ctx, func(ctx context.Context, key string, f *replicaFile) error {
		return writeReplicaObject(ctx, a.objectStoreHome, key, root, *f, true)
	})
	if err != nil {
		return stage, none, err
	}
	current, err := a.filesystemScope(ctx, dest.Namespace)
	if err != nil || current != dest {
		return stage, none, errors.New("replica destination changed during download")
	}
	return stage, manifest, nil
}

// Only classify errors before transfer. Invalid inventories (overflow,
// path collisions) must still consume the shared budget.
func replicaStagingError(err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EOPNOTSUPP) {
		return errors.Join(errReplicaPlacement, err)
	}
	return err
}

// Reserve physical blocks before issuing a single data GET. Account for
// directory entries and small files, then recheck the reserve after the
// filesystem has rounded up its allocations. Unsupported filesystems
// must use manual pulls.
func reserveReplicaFiles(ctx context.Context, root *os.Root, dir string, c replicaCommit) error {
	const keepPercent = 20
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return err
	}
	entries := int64(3)
	for _, f := range c.Files {
		entries += int64(strings.Count(f.Path, "/")) + 1
	}
	n := c.Manifest.TotalSizeBytes
	if n < 0 || st.Bsize <= 0 || entries < 0 || entries > (math.MaxInt64-n)/st.Bsize {
		return errors.New("replica size exceeds disk accounting range")
	}
	if st.Files != 0 && (st.Ffree < st.Files/5 || st.Ffree-st.Files/5 < uint64(entries)) {
		return fmt.Errorf("%w: insufficient free inodes for replica", errReplicaPlacement)
	}
	if err := checkFreeSpace(dir, n+entries*st.Bsize, keepPercent); err != nil {
		return errors.Join(errReplicaPlacement, err)
	}
	for _, f := range c.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := root.MkdirAll(filepath.Dir(f.Path), 0o755); err != nil {
			return err
		}
		file, err := root.OpenFile(f.Path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o644)
		if err != nil {
			return err
		}
		if f.Size > 0 {
			err = syscall.Fallocate(int(file.Fd()), 0, 0, f.Size)
		}
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			return fmt.Errorf("reserve replica file: %w", errors.Join(err, closeErr))
		}
	}
	if err := checkFreeSpace(dir, 0, keepPercent); err != nil {
		return errors.Join(errReplicaPlacement, err)
	}
	return nil
}

// captureIsCompatible is the safety gate: never auto-pull a capture this
// cluster can't run. It compares the capture's source driver major +
// GPU compute capability (from the manifest's SourcePodMeta) to this
// node's local values.
//
// Fail-open per dimension: if the LOCAL value is unknown (zero driver
// major / empty compute capability) we don't gate on that dimension —
// we can't prove an incompatibility we can't measure, and the existing
// manual replicate path has no such gate either. We only SKIP when both
// sides of a dimension are known AND mismatch. Malformed manifest values
// (e.g. a non-numeric driver_major) also fail open.
func (a *Agent) captureIsCompatible(ctx context.Context, meta map[string]string, log *logrus.Entry) bool {
	localDriver := a.config.RootfsCapture.CUDADriverMajor
	localCC := a.localGPUComputeCapability(ctx)

	srcDriverStr := meta["driver_major"]
	srcCC := meta["gpu_compute_capability"]

	if localDriver > 0 && srcDriverStr != "" {
		if srcDriver, err := strconv.Atoi(srcDriverStr); err == nil && srcDriver != localDriver {
			log.WithFields(map[string]any{
				"source_driver_major": srcDriver,
				"local_driver_major":  localDriver,
			}).Info("replication poller: skipping incompatible capture: driver mismatch")
			return false
		}
	}

	if localCC != "" && srcCC != "" && srcCC != localCC {
		log.WithFields(map[string]any{
			"source_gpu_compute_capability": srcCC,
			"local_gpu_compute_capability":  localCC,
		}).Info("replication poller: skipping incompatible capture: gpu mismatch")
		return false
	}

	return true
}

// localGPUComputeCapability reads this node's GPU compute capability
// ("9.0" for H100) from its K8s node labels — the same source the
// catalog uses (populateFromNode). Returns "" when the node can't be
// read or the label is absent, which makes the compat gate fail open on
// the GPU dimension.
func (a *Agent) localGPUComputeCapability(ctx context.Context) string {
	if a.kubeClient == nil || a.config.NodeName == "" {
		return ""
	}
	node, err := a.kubeClient.CoreV1().Nodes().Get(ctx, a.config.NodeName, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	var info CatalogInfo
	populateFromNode(&info, node)
	return info.GPUComputeCapability
}
