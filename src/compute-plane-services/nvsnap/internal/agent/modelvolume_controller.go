// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tarstream"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/toollog"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
	"github.com/gorilla/mux"

	"github.com/sirupsen/logrus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/cachedirlayout"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
)

// ModelVolumeController is the agent half of
// docs/design/helm-shared-model-volume.md.
//
//   - Download Jobs, RWX (any node): when the Job for an identity
//     succeeds, the shared claim is labelled complete.
//   - Staging pods, block storage (the pod's node): the Job's download
//     init wrote into a pod-local emptyDir and a hold container keeps the
//     pod Running (kubelet removes the emptyDir the moment a pod
//     terminates). This agent measures the bytes on disk, creates a claim
//     of that size in the nvsnap namespace, attaches it through a
//     mount-holder, copies the tree in, labels the retained PV complete,
//     releases the claim so the volume detaches, and deletes the Job. The
//     same download-then-copy shape as the cachedir capture: no size is
//     guessed, no expansion is assumed, any downloader works. After
//     StagingAttempts failures it gives up: records the failure so new
//     admissions keep their own download and releases the readers pending
//     on the claim, so nothing ever waits forever.
//   - Pending readers on this node (block storage): once the identity is
//     complete, the read-only claim is minted in the reader's namespace,
//     attached to this node through a mount-holder, bind-mounted read-only
//     onto the reader's hostPath landing (under the Bidirectional overlays
//     root, so kubelet's mount sees it), and the pod is un-pended. The Job
//     touched the marker inside the volume, so the reader's wait init sees
//     it as soon as the bind lands.
//
// Every agent watches Jobs; marking and minting are idempotent, so the
// race between agents is harmless. Only the agent on the reader's node
// binds for it.
type ModelVolumeController struct {
	Kube        kubernetes.Interface
	Provisioner *modelvolume.Provisioner
	// Minter mints read-only claims on block storage; nil in RWX mode.
	Minter *checkpointstore.SharedVolumePromoter
	// NodeName is this agent's node; readers elsewhere are ignored.
	NodeName string
	// HostRoot is where model volumes are bound for readers: <root>/<key>.
	// Its own Bidirectional hostPath (not the overlays root, whose sweeper
	// removes entries it does not own).
	HostRoot string
	// HolderNamespaceImage is the image for mount-holder pods (the agent image).
	HolderImage       string
	HolderPullSecrets []string
	Log               logrus.FieldLogger
	// Copier writes a staged download into the attached claim; the
	// agent's in-process tree copier. Required in block mode.
	Copier checkpointstore.Copier
	// HostFSRoot is the agent's view of the node filesystem (/host);
	// KubeletPodsDir is the host path of per-pod kubelet state, where
	// emptyDirs are materialised. Defaults: /host, /var/lib/kubelet/pods.
	HostFSRoot     string
	KubeletPodsDir string
	// peerURL verifies the serving agent before a request carries the agent credential.
	peerURL func(context.Context, string) (string, error)
	// fetchRankFn is the seam tests use for remote ranks; nil means HTTP.
	fetchRankFn func(ctx context.Context, uri string, r rankSource, dst string) error
	// rankSizeFn measures a remote rank's tree on its node (seam for
	// tests); nil uses the peer agent's size query.
	rankSizeFn func(ctx context.Context, uri string, r rankSource) (int64, error)
	// collectAttach attaches the set claim and returns its mount path and
	// a release; nil means a mount-holder on this node.
	collectAttach func(ctx context.Context, uri, sysNS, claim string) (dst string, release func(context.Context) error, err error)

	// StagingAttempts bounds the copy retries per identity before the
	// staged Job is dropped and readers are left to their fallback.
	StagingAttempts int
	// Cache is the KindCache provisioner for compile-cache volumes
	// captured from Ready pods; nil disables.
	Cache    *modelvolume.Provisioner
	podEvent func(*corev1.Pod, bool, report.Code, ...report.Safe)
	// CacheWarmup is the wait after a pod is Ready before its cachedir is
	// looked at. Zero means 30 seconds.
	CacheWarmup time.Duration
	// RefreshDisabled turns set refresh off; RefreshCooldown is the least
	// time between a generation's creation and the next refresh of the
	// same set (zero: 6 hours). docs/ARCHITECTURE.md, section 7.
	RefreshDisabled bool
	RefreshCooldown time.Duration
	// deltaScan is the warm-rank scan (seam for tests): new files not in
	// the seed index, their bytes, a fingerprint, and whether an index was
	// found at all.
	// Files written after `before` (the pod's Ready transition) are what
	// serving compiled, not what the next start pays for; they are left out.
	deltaScan func(src string, before time.Time) (files int, bytes int64, fingerprint string, indexed bool, err error)
	// CacheSettle is how long the cache tree must stay unchanged (bytes
	// and file count) before it is captured. Readiness is not "compiled":
	// a tensor-parallel worker reports Ready before its torch.compile
	// finishes (748-byte capture on dev1 2026-09-29) and some engines
	// compile lazily. Zero means 20 seconds.
	CacheSettle time.Duration

	// Seams for tests: attach returns the host path a claim is mounted at
	// on this node; bind bind-mounts src onto dst read-only; unbind undoes
	// it; mountedDevice reports the block device mounted at a path ("" when
	// nothing is mounted there).
	attach        func(ctx context.Context, ns, claim string) (string, error)
	bind          func(src, dst string) error
	unbind        func(dst string) error
	mountedDevice func(dst string) string
	// stageSize measures a staged tree (agent-visible path); copyStaging
	// copies host path src into claim ns/name and returns when the
	// volume is detached again.
	stageSize   func(path string) (int64, error)
	treeStat    func(path string) (bytes, files int64, err error)
	copyStaging func(ctx context.Context, ns, claim, src string) error
	// markFailed leaves the failure marker on the primary of a download Job
	// that gave up, on storage that is shared while written; nil uses a
	// mount holder on this node.
	markFailed func(ctx context.Context, uri, sysNS, claim string, reason report.Safe) error

	mu      sync.Mutex
	holders map[string]*checkpointstore.MountHolder
	// idleSince is when each bound volume was first seen unused.
	idleSince map[string]time.Time
	// bindLocks serializes binding and releasing one volume key.
	bindLocks sync.Map
	inflight  map[string]bool
	attempts  map[string]int
	checked   map[string]time.Time
}

// stagingBindTimeout bounds the wait for a freshly created primary
// claim to bind; stagingDetachTimeout the wait for the holder's
// attachment to go away after the copy.
const (
	stagingBindTimeout   = 3 * time.Minute
	stagingDetachTimeout = 2 * time.Minute
)

// Run starts the informer and blocks until ctx is done.
func (c *ModelVolumeController) Run(ctx context.Context) error {
	c.init()
	factory := informers.NewSharedInformerFactoryWithOptions(c.Kube, 30*time.Second,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = modelvolume.IdentityLabel }))
	pods := factory.Core().V1().Pods().Informer()
	if _, err := pods.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.handle(ctx, obj) },
		UpdateFunc: func(_, obj any) { c.handle(ctx, obj) },
	}); err != nil {
		return fmt.Errorf("AddEventHandler pods: %w", err)
	}
	jobs := factory.Batch().V1().Jobs().Informer()
	if _, err := jobs.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.handleJob(ctx, obj) },
		UpdateFunc: func(_, obj any) { c.handleJob(ctx, obj) },
	}); err != nil {
		return fmt.Errorf("AddEventHandler jobs: %w", err)
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), pods.HasSynced, jobs.HasSynced) {
		return fmt.Errorf("model volume informers did not sync")
	}
	c.log().WithFields(logrus.Fields{"node": c.NodeName, "mode": c.Provisioner.Cfg.Mode, "host_root": c.HostRoot}).Info("model volume controller started")
	if c.Provisioner.Cfg.ReaderMode() == modelvolume.ReaderHostPath {
		go c.runBindRelease(ctx)
	}
	if c.Cache != nil {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for ctx.Err() == nil {
			c.recoverCacheCollections(ctx)
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
		}
	} else {
		<-ctx.Done()
	}
	return nil
}

func (c *ModelVolumeController) init() {
	if c.holders == nil {
		c.holders = map[string]*checkpointstore.MountHolder{}
	}
	if c.attach == nil {
		c.attach = c.attachWithHolder
	}
	if c.bind == nil {
		c.bind = bindReadOnly
	}
	if c.unbind == nil {
		c.unbind = func(dst string) error { return syscall.Unmount(dst, syscall.MNT_DETACH) }
	}
	if c.mountedDevice == nil {
		c.mountedDevice = mountedDeviceAt
	}
	if c.stageSize == nil {
		c.stageSize = stagedSize
	}
	if c.markFailed == nil {
		c.markFailed = c.markFailedThroughHolder
	}
	if c.copyStaging == nil {
		c.copyStaging = c.copyThroughHolder
	}
	if c.inflight == nil {
		c.inflight = map[string]bool{}
	}
	if c.attempts == nil {
		c.attempts = map[string]int{}
	}
	if c.HostFSRoot == "" {
		c.HostFSRoot = "/host"
	}
	if c.KubeletPodsDir == "" {
		c.KubeletPodsDir = "/var/lib/kubelet/pods"
	}
	if c.StagingAttempts == 0 {
		c.StagingAttempts = 3
	}
}

func (c *ModelVolumeController) log() logrus.FieldLogger {
	if c.Log != nil {
		return c.Log
	}
	return logrus.NewEntry(redact.NewLogger()).WithField("subsys", "modelvolume")
}

// handle dispatches one pod event: pending readers on this node.
func (c *ModelVolumeController) handle(ctx context.Context, obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		return
	}
	c.init()
	uri := pod.Annotations[modelvolume.IdentityAnnotation]
	if uri == "" {
		return
	}
	if !c.inScope(ctx, pod.Namespace, uri, "pod "+pod.Namespace+"/"+pod.Name) {
		return
	}
	// A CRIU restore placeholder is never a source: its volumes hold what
	// the checkpoint brought back (or nothing yet), so it is not captured,
	// measured or collected. It stays a reader whose landing the agent may
	// still have to bind.
	restoring := pod.Annotations[webhook.CRIURestoreAnnotation] != ""
	if staging := pod.Annotations[modelvolume.StagingAnnotation]; staging != "" {
		// A Block-mode staging pod: its download init finished and the
		// hold container keeps the emptyDir alive for this node's agent.
		if pod.Spec.NodeName != c.NodeName {
			return
		}
		log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName})
		if reason, failed := modelvolume.StagingFailed(pod, c.StagingAttempts); failed {
			// The download itself cannot start or finish here (for
			// example an amd64-only engine image on an arm64 node). Do
			// not sit out the Job's deadline: give up now so the readers
			// are released and the pod's owner sees the real error.
			if c.ownsDownload(ctx, uri, pod.Namespace, nil, log) {
				c.giveUpOnce(ctx, uri, pod.Namespace, reason, log)
			}
			return
		}
		if modelvolume.StagingReady(pod) && c.ownsDownload(ctx, uri, pod.Namespace, complete, log) {
			c.promoteStaging(ctx, pod, uri, staging, log)
		}
		return
	}
	// A pod that downloads the model itself can still be a reader of
	// an earlier compile-cache set. Check it before the model-only return.
	cacheRank := c.trustedCacheRank(ctx, pod)
	if cacheRank && pod.Labels[cacheCaptureLabel] != "true" && pod.Spec.NodeName == c.NodeName && pod.Status.Phase == corev1.PodPending {
		if err := c.checkCacheAttachment(ctx, pod, pod.Annotations[cacheURIAnnotation]); err != nil {
			c.log().WithError(err).WithField("pod", pod.Namespace+"/"+pod.Name).Warn("cache volume: check reader attachment failed")
		}
	}
	if pod.Labels[modelvolume.CaptureLabel] == "true" && !restoring {
		// The engine downloaded the model itself into a pod volume; once
		// the pod is Ready the tree is final and this node's agent copies
		// it into the primary. Not a reader: it never waits on a claim.
		if pod.Spec.NodeName == c.NodeName && rootfsonly.IsPodReady(pod) && pod.DeletionTimestamp == nil {
			c.captureModel(ctx, pod, uri)
		}
		return
	}
	if cacheRank && pod.Labels[cacheCaptureLabel] != "true" {
		// A warm rank seeded from a complete set. Once Ready and settled
		// its cachedir is compared with the seed index; a rank that gained
		// files proposes a refresh and every agent runs that election.
		curi := pod.Annotations[cacheURIAnnotation]
		switch {
		case pod.Annotations[modelvolume.CacheRankDeltaAnnotation] == "true":
			c.tryRefresh(ctx, curi, c.log().WithFields(logrus.Fields{"cache": curi, "node": c.NodeName}))
		case pod.Spec.NodeName == c.NodeName && rootfsonly.IsPodReady(pod) && pod.DeletionTimestamp == nil && pod.Annotations[modelvolume.CacheRankReadyAnnotation] != "true":
			c.scanWarmRank(ctx, pod)
		}
	}
	if cacheRank && pod.Labels[cacheCaptureLabel] == "true" {
		switch {
		case pod.Annotations[modelvolume.CacheRankReadyAnnotation] == "true":
			// A rank became ready somewhere in the cluster: every agent
			// re-runs the election; atomic claim creation picks one
			// collector, the rest see AlreadyExists.
			c.tryCollect(ctx, pod.Annotations[cacheURIAnnotation], c.log().WithFields(logrus.Fields{"cache": pod.Annotations[cacheURIAnnotation], "node": c.NodeName}))
		case pod.Spec.NodeName == c.NodeName && rootfsonly.IsPodReady(pod) && pod.DeletionTimestamp == nil:
			c.captureCache(ctx, pod)
		}
	}
	if pod.Labels[modelvolume.RoleLabel] == "writer" {
		// A download Job's pod on storage that is shared while written: its
		// landing claim is the writer view, minted here once the primary is
		// bound (the webhook mints it at admission when the primary already
		// was; a brand-new filesystem can take longer than admission allows).
		log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName})
		if c.Provisioner.Cfg.SharedWhileWriting() && pod.DeletionTimestamp == nil && c.ownsDownload(ctx, uri, pod.Namespace, nil, log) {
			c.ensureWriterView(ctx, pod, uri)
			c.openWriterRoot(ctx, pod, uri)
		}
		return
	}
	if pod.Labels[modelvolume.RoleLabel] != "reader" {
		return
	}
	if pod.Labels[modelvolume.PendingLabel] != "true" {
		return
	}
	// hostPath readers are served by the agent on their node (it does the
	// bind); PVC readers may be unscheduled, so every agent serves them and
	// the idempotent mint converges.
	if c.Provisioner.Cfg.ReaderMode() == modelvolume.ReaderPVC || pod.Spec.NodeName == c.NodeName {
		c.handlePendingReader(ctx, pod, uri)
	}
}

// Handle is the test entry point for one pod event.
func (c *ModelVolumeController) Handle(ctx context.Context, pod *corev1.Pod) { c.handle(ctx, pod) }

// HandleJob is the test entry point for one Job event.
func (c *ModelVolumeController) HandleJob(ctx context.Context, job *batchv1.Job) {
	c.handleJob(ctx, job)
}

// handleJob completes the identity when its download Job succeeded.
func (c *ModelVolumeController) handleJob(ctx context.Context, obj any) {
	job, ok := obj.(*batchv1.Job)
	if !ok || job == nil {
		return
	}
	c.init()
	uri := job.Annotations[modelvolume.IdentityAnnotation]
	if uri == "" {
		return
	}
	if !c.inScope(ctx, job.Namespace, uri, "job "+job.Namespace+"/"+job.Name) {
		return
	}
	log := c.log().WithFields(logrus.Fields{"job": job.Namespace + "/" + job.Name, "model": uri})
	if job.Annotations[modelvolume.StagingAnnotation] != "" {
		// Block storage: the staging pod event drives the copy. A Job that
		// failed without the pod showing it (deadline exceeded, evicted
		// past its backoff limit) is given up here, or the readers pending
		// on the claim it never produces would wait forever.
		if cond := jobFailedCondition(job); cond != nil && c.ownsDownload(ctx, uri, job.Namespace, nil, log) {
			c.giveUpOnce(ctx, uri, job.Namespace, strings.TrimSpace(cond.Reason+": "+cond.Message), log)
		}
		return
	}
	if cond := jobFailedCondition(job); cond != nil {
		if c.ownsDownload(ctx, uri, job.Namespace, failed, log) {
			c.failJob(ctx, job, uri, cond, log)
		}
		return
	}
	if job.Status.Succeeded == 0 {
		return
	}
	if !c.ownsDownload(ctx, uri, job.Namespace, complete, log) {
		return
	}
	// The Job wrote through its namespace's read-write view into the
	// primary in the nvsnap namespace. The agent on the Job's node reads
	// the byte count the writer left in the marker and records it on the
	// primary, so views carry the real size; then every agent completes
	// the primary (idempotent) and retires the writer view.
	sysNS := c.Provisioner.Cfg.SystemNamespace()
	c.recordJobBytes(ctx, job, uri, log)
	if err := c.Provisioner.MarkComplete(ctx, uri, sysNS); err != nil {
		log.WithError(err).Warn("model volume: mark complete failed")
		return
	}
	if err := c.Provisioner.ReleaseWriterView(ctx, uri, job.Namespace); err != nil {
		log.WithError(err).Warn("model volume: release writer view failed; the reaper retires it with the namespace")
	}
	if err := c.Provisioner.ClearFailure(ctx, uri); err != nil {
		log.WithError(err).Warn("model volume: clear failure record failed")
	}
	log.Info("model volume: download complete; readers read the primary through their views")
}

// jobFailedCondition returns the Job's Failed condition if it is set.
func jobFailedCondition(job *batchv1.Job) *batchv1.JobCondition {
	for i := range job.Status.Conditions {
		if c := &job.Status.Conditions[i]; c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return c
		}
	}
	return nil
}

// failJob is the end of a download Job that gave up on storage that is
// shared while written. Without it the Job's TTL removed the only trace,
// no failure was recorded, and the readers waited out their deadline on
// a marker nobody would write (Qwen3-0.6B on an FSS primary, 2026-10-03:
// six crashes in three minutes, 30 min of waiting). The writer view is
// retired; the primary claim stays so a retry reuses the volume; the
// failure record keeps admissions off the model for a while and carries
// the reason, including the download container's last words.
func (c *ModelVolumeController) failJob(ctx context.Context, job *batchv1.Job, uri string, cond *batchv1.JobCondition, log logrus.FieldLogger) {
	key := "jobfail:" + string(job.UID) + "/" + job.Name
	c.mu.Lock()
	seen := c.attempts[key] > 0
	c.attempts[key] = 1
	c.mu.Unlock()
	if seen {
		return
	}
	text := strings.TrimSpace(cond.Reason + ": " + cond.Message)
	if last := c.jobPodLastWords(ctx, job); last != "" {
		text += "; download container: " + last
	}
	reason := modelFailureReason(ctx, uri, codeModelDownloadFailed, text)
	log.WithField("reason", reason.String()).Error("model volume: download job failed")
	if err := c.Provisioner.RecordFailure(ctx, uri, reason); err != nil {
		log.WithError(err).Warn("model volume: record failure failed")
	}
	if err := c.Provisioner.ReleaseWriterView(ctx, uri, job.Namespace); err != nil {
		log.WithError(err).Warn("model volume: release writer view failed; the reaper retires it with the namespace")
	}
	// Readers already admitted hold read-only views of the primary and
	// wait on the completion marker; the failure marker next to it gives
	// them the reason, and the readers are recreated on their own
	// download. One agent is enough: the Job's node does it.
	if c.Provisioner.Cfg.SharedWhileWriting() && c.jobRanHere(ctx, job) {
		sysNS := c.Provisioner.Cfg.SystemNamespace()
		if err := c.markFailed(ctx, uri, sysNS, c.Provisioner.Cfg.ClaimName(uri), reason); err != nil {
			log.WithError(err).Warn("model volume: failure marker not written")
		} else {
			log.Info("model volume: failure marker written; waiting readers log the reason")
		}
		// Their landing is the read-only view of the primary, so they
		// cannot fall back in place: recreate them on their own download.
		c.releaseReaders(ctx, uri, false, log)
	}
}

// modelFailureReason keeps text, a model download's or copy's own words
// (a Job's condition message, the download container's termination
// message: the function's own init, so tenant or tool output; or an
// error's text), in the tool log, and returns the failure record's
// reason: code and the log's ref. The record (an annotation) and the
// failure marker on the model volume, which every reader pod mounts,
// carry only that (I1).
func modelFailureReason(ctx context.Context, uri string, code report.Code, text string) report.Safe {
	ref := toollog.WriteBytes(toollog.WithRecord(ctx, "model-"+modelvolume.Key(uri)), "model-failure", []byte(text+"\n"))
	if ref.IsZero() {
		return code.Safe()
	}
	return report.Join(code.Safe(), ref.Safe())
}

// jobRanHere reports whether one of the Job's pods ran on this node. The
// Job's pods are usually gone with the Job; with no pod left to decide,
// the agent that first sees the failure writes the marker (markFailed is
// idempotent, so a second writer is harmless).
func (c *ModelVolumeController) jobRanHere(ctx context.Context, job *batchv1.Job) bool {
	pods, err := c.Kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + job.Name})
	if err != nil || len(pods.Items) == 0 {
		return true
	}
	for i := range pods.Items {
		if pods.Items[i].Spec.NodeName == c.NodeName {
			return true
		}
	}
	return false
}

// markFailedThroughHolder mounts the primary on this node and writes the
// failure marker with the reason. The marker is read by every reader pod
// of the model, so it takes only a report.Safe (I2): the text is in the
// tool log (modelFailureReason).
func (c *ModelVolumeController) markFailedThroughHolder(ctx context.Context, uri, sysNS, claim string, reason report.Safe) error {
	attach := c.collectAttach
	if attach == nil {
		attach = c.holderAttach(c.Provisioner)
	}
	dst, release, err := attach(ctx, uri, sysNS, claim)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), checkpointstore.MountHolderDeleteTimeout+5*time.Second)
		defer cancel()
		_ = release(cleanup)
	}()
	return os.WriteFile(filepath.Join(dst, modelvolume.FailedMarkerFile), []byte(reason.String()+"\n"), 0o644) //nolint:gosec // read by the model's reader pods; holds a code and a ref only
}

// jobPodLastWords is the exit code and message of the download container
// of the Job's most recent pod, if the pod is still around.
func (c *ModelVolumeController) jobPodLastWords(ctx context.Context, job *batchv1.Job) string {
	pods, err := c.Kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + job.Name})
	if err != nil || len(pods.Items) == 0 {
		return ""
	}
	var last string
	for i := range pods.Items {
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name != modelvolume.DownloadContainer {
				continue
			}
			t := cs.State.Terminated
			if t == nil {
				t = cs.LastTerminationState.Terminated
			}
			if t != nil {
				last = fmt.Sprintf("exit %d %s %s", t.ExitCode, t.Reason, strings.TrimSpace(t.Message))
			}
		}
	}
	return strings.TrimSpace(last)
}

// openWriterRoot makes the primary's root writable by the download Job's
// user. A fresh shared filesystem comes up root-owned and 0755; the Job
// runs with the function's posture (uid 1000 for Dynamo and NIM images)
// and could not create a directory in it (PermissionError on
// /model/hub, FSS 2026-10-03). The agent on the Job's node is root on the
// host and reaches the mount through the kubelet pod directory once the
// pod has it; the writer waits until its landing is writable, so the
// order between the two does not matter.
func (c *ModelVolumeController) openWriterRoot(ctx context.Context, pod *corev1.Pod, uri string) {
	if pod.Spec.NodeName != c.NodeName {
		return
	}
	claim := c.Provisioner.Cfg.WriterViewClaimName(uri)
	vol := ""
	for i := range pod.Spec.Volumes {
		if v := &pod.Spec.Volumes[i]; v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			vol = v.Name
		}
	}
	if vol == "" {
		return
	}
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName})
	src, err := c.podVolumeHostPath(ctx, pod, vol)
	if err != nil {
		log.WithError(err).Debug("model volume: writer landing not resolvable yet")
		return
	}
	root := filepath.Join(c.HostFSRoot, src)
	st, err := os.Stat(root)
	if err != nil {
		return // not mounted yet; the next pod event retries
	}
	if st.Mode().Perm()&0o002 != 0 {
		return
	}
	if err := os.Chmod(root, os.ModeSticky|0o777); err != nil {
		log.WithError(err).WithField("path", root).Warn("model volume: cannot open the primary root for the download job")
		return
	}
	log.Info("model volume: primary root opened for the download job's user")
}

// recordJobBytes stamps the tree size a download Job measured onto the
// primary PV. The writer prints the count into its termination message
// (kubelet unmounts a finished pod's volumes at once, so the volume itself
// cannot be read afterwards), which any agent reads from the pod status.
// A Job whose pod is already gone leaves the views at the primary's
// capacity.
func (c *ModelVolumeController) recordJobBytes(ctx context.Context, job *batchv1.Job, uri string, log logrus.FieldLogger) {
	pods, err := c.Kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + job.Name})
	if err != nil || len(pods.Items) == 0 {
		return
	}
	var bytes int64
	for i := range pods.Items {
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name != modelvolume.DownloadContainer || cs.State.Terminated == nil || cs.State.Terminated.ExitCode != 0 {
				continue
			}
			if n := modelvolume.MarkerBytes([]byte(cs.State.Terminated.Message)); n > 0 {
				bytes = n
			}
		}
	}
	if bytes == 0 {
		log.Info("model volume: the download left no byte count; views keep the primary's capacity")
		return
	}
	pv, err := c.Provisioner.PrimaryPVName(ctx, uri)
	if err != nil || pv == "" {
		log.WithError(err).Warn("model volume: primary volume unknown; bytes not recorded")
		return
	}
	c.recordPrimaryBytes(ctx, pv, bytes)
	log.WithFields(logrus.Fields{"bytes": bytes, "pv": pv}).Info("model volume: tree size recorded on the primary")
}

// promoteStaging turns a staging pod on this node into the completed
// primary PV. Idempotent and retried on every pod event until the
// identity is complete or StagingAttempts is spent.
func (c *ModelVolumeController) promoteStaging(ctx context.Context, pod *corev1.Pod, uri, staging string, log logrus.FieldLogger) {
	st, err := c.Provisioner.Lookup(ctx, uri)
	if err != nil {
		log.WithError(err).Warn("model volume: lookup failed")
		return
	}
	if st.Complete {
		// Another attempt finished it; the staged bytes are surplus.
		if derr := c.Provisioner.DeleteJob(ctx, uri, pod.Namespace); derr != nil {
			log.WithError(derr).Warn("model volume: delete surplus staging job failed")
		}
		return
	}
	c.mu.Lock()
	if c.inflight[uri] || c.attempts[uri] >= c.StagingAttempts {
		c.mu.Unlock()
		return
	}
	c.inflight[uri] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, uri)
			c.mu.Unlock()
		}()
		src, cerr := c.emptyDirTree(pod, staging, "")
		if cerr == nil {
			cerr = c.copyStaged(ctx, uri, src, log)
		}
		if cerr != nil {
			c.mu.Lock()
			c.attempts[uri]++
			n := c.attempts[uri]
			c.mu.Unlock()
			log.WithError(cerr).WithField("attempt", n).Warn("model volume: staging copy failed")
			if n >= c.StagingAttempts {
				c.giveUp(ctx, uri, pod.Namespace, codeModelStagingFailed, cerr.Error(), log)
			}
			return
		}
		c.mu.Lock()
		delete(c.attempts, uri)
		c.mu.Unlock()
		if err := c.Provisioner.DeleteJob(ctx, uri, pod.Namespace); err != nil {
			log.WithError(err).Warn("model volume: delete staging job after copy failed")
		}
	}()
}

// giveUpOnce runs giveUp for a failing staging pod once per identity;
// the pod keeps producing events while its Job is being deleted.
func (c *ModelVolumeController) giveUpOnce(ctx context.Context, uri, jobNS, text string, log logrus.FieldLogger) {
	c.mu.Lock()
	if c.inflight[uri] {
		c.mu.Unlock()
		return
	}
	c.inflight[uri] = true
	c.mu.Unlock()
	go func() {
		defer func() { c.mu.Lock(); delete(c.inflight, uri); c.mu.Unlock() }()
		log.Error("model volume: download cannot start on this node; giving up early")
		c.giveUp(ctx, uri, jobNS, codeModelDownloadFailed, text, log)
	}()
}

// giveUp is the fallback when the copy cannot be made to work: record the
// failure so new admissions keep their own download, drop the staging
// Job and the sized claim, and release the readers pending on a claim
// that will not come, so their controllers recreate them and they are
// admitted on their own path. Never a deadlock.
// text, the download's or the copy's own words, goes to the tool log; the
// record carries code and the log's ref.
func (c *ModelVolumeController) giveUp(ctx context.Context, uri, jobNS string, code report.Code, text string, log logrus.FieldLogger) {
	reason := modelFailureReason(ctx, uri, code, text)
	log.WithField("reason", reason.String()).Error("model volume: staging copy gave up; readers are released to their own download")
	if err := c.Provisioner.RecordFailure(ctx, uri, reason); err != nil {
		log.WithError(err).Warn("model volume: record failure failed")
	}
	sysNS := c.Provisioner.Cfg.SystemNamespace()
	if err := c.Kube.CoreV1().PersistentVolumeClaims(sysNS).Delete(ctx, modelvolume.ClaimName(uri), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		log.WithError(err).Warn("model volume: delete failed primary claim failed")
	}
	if err := c.Provisioner.DeleteJob(ctx, uri, jobNS); err != nil {
		log.WithError(err).Warn("model volume: delete staging job failed")
	}
	c.releaseReaders(ctx, uri, true, log)
	c.mu.Lock()
	delete(c.attempts, uri)
	c.mu.Unlock()
}

// releaseReaders deletes the readers of uri that still wait for the
// model, so their controllers recreate them and admission, seeing the
// failure record, leaves them on their own download. pendingOnly limits
// it to readers pending on a view that will not come; otherwise every
// reader that is not Ready goes, including those waiting on a read-only
// view of a shared primary whose download failed.
func (c *ModelVolumeController) releaseReaders(ctx context.Context, uri string, pendingOnly bool, log logrus.FieldLogger) {
	sel := modelvolume.IdentityLabel + "=" + modelvolume.Key(uri) + "," + modelvolume.RoleLabel + "=reader"
	if pendingOnly {
		sel += "," + modelvolume.PendingLabel + "=true"
	}
	pods, err := c.Kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		log.WithError(err).Warn("model volume: list waiting readers failed")
		return
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if rootfsonly.IsPodReady(p) {
			continue
		}
		if err := c.Kube.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			log.WithError(err).WithField("reader", p.Namespace+"/"+p.Name).Warn("model volume: release waiting reader failed")
			continue
		}
		log.WithField("reader", p.Namespace+"/"+p.Name).Info("model volume: released waiting reader to its own download")
	}
}

// captureModel turns a Ready pod's engine-downloaded landing volume into
// the completed primary. The pod keeps serving from its own copy; the
// volume outlives the copy because the pod does. Atomic claim creation
// decides which pod, of all those downloading the same model across the
// cluster, is the source; the rest keep their downloads and nothing more
// happens to them.
func (c *ModelVolumeController) captureModel(ctx context.Context, pod *corev1.Pod, uri string) {
	vol := pod.Annotations[modelvolume.CaptureVolumeAnnotation]
	if vol == "" {
		return
	}
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName, "volume": vol})
	key := "capture:" + uri
	c.mu.Lock()
	if c.inflight[key] || c.attempts[key] >= c.StagingAttempts {
		c.mu.Unlock()
		return
	}
	c.inflight[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, key)
			c.mu.Unlock()
		}()
		st, err := c.Provisioner.Lookup(ctx, uri)
		if err != nil {
			log.WithError(err).Warn("model volume: lookup failed")
			return
		}
		if st.Complete || st.Failed {
			return
		}
		src, err := c.podVolumeHostPath(ctx, pod, vol)
		if err != nil {
			log.WithError(err).Warn("model volume: cannot locate the engine's landing volume on this node")
			return
		}
		bytes, err := c.stageSize(filepath.Join(c.HostFSRoot, src))
		if err != nil || bytes <= 0 {
			log.WithError(err).WithField("bytes", bytes).Warn("model volume: engine landing volume is empty; nothing to capture")
			return
		}
		sysNS := c.Provisioner.Cfg.SystemNamespace()
		size := c.Provisioner.Cfg.VolumeSize(bytes)
		claim, created, err := c.Provisioner.ClaimSizedClaim(ctx, uri, sysNS, size)
		if err != nil {
			log.WithError(err).Warn("model volume: claim failed")
			return
		}
		if !created {
			return // another pod is the source for this model
		}
		log = log.WithFields(logrus.Fields{"bytes": bytes, "claim_size": size.String(), "claim": sysNS + "/" + claim})
		log.Info("model volume: primary claim sized from the engine's download; copying")
		start := time.Now()
		if err := c.copyCaptured(ctx, uri, sysNS, claim, src, bytes); err != nil {
			c.mu.Lock()
			c.attempts[key]++
			n := c.attempts[key]
			c.mu.Unlock()
			log.WithError(err).WithField("attempt", n).Warn("model volume: capture failed")
			// Release the claim so another pod can become the source; on
			// the last attempt record the failure so admissions stop
			// stamping pods for this model for a while.
			if derr := c.Kube.CoreV1().PersistentVolumeClaims(sysNS).Delete(ctx, claim, metav1.DeleteOptions{}); derr != nil && !apierrors.IsNotFound(derr) {
				log.WithError(derr).Warn("model volume: delete claim after failure failed")
			}
			if n >= c.StagingAttempts {
				if rerr := c.Provisioner.RecordFailure(ctx, uri, modelFailureReason(ctx, uri, codeModelCaptureFailed, err.Error())); rerr != nil {
					log.WithError(rerr).Warn("model volume: record failure failed")
				}
			}
			return
		}
		log.WithField("elapsed", time.Since(start).Round(time.Second).String()).Info("model volume: captured from the engine's download; later pods read it")
	}()
}

// copyCaptured waits for the claim, copies the tree in, marks it complete.
func (c *ModelVolumeController) copyCaptured(ctx context.Context, uri, sysNS, claim, src string, bytes int64) error {
	pv, err := c.Provisioner.WaitBound(ctx, sysNS, claim, stagingBindTimeout)
	if err != nil {
		return err
	}
	if err := c.copyStaging(ctx, sysNS, claim, src); err != nil {
		return err
	}
	if err := c.Provisioner.MarkComplete(ctx, uri, sysNS); err != nil {
		return err
	}
	c.recordPrimaryBytes(ctx, pv, bytes)
	return c.Provisioner.ClearFailure(ctx, uri)
}

// recordPrimaryBytes stamps the measured tree size on the primary so the
// views are sized from it whichever path filled the volume (download Job,
// staged copy, or capture from an engine download). Best effort: without
// it the views keep the primary's capacity.
func (c *ModelVolumeController) recordPrimaryBytes(ctx context.Context, pv string, bytes int64) {
	if pv == "" || bytes <= 0 {
		return
	}
	if err := c.Provisioner.RecordBytes(ctx, pv, bytes); err != nil {
		c.log().WithError(err).WithFields(logrus.Fields{"pv": pv, "bytes": bytes}).Warn("model volume: record bytes failed")
	}
}

// podVolumeHostPath is the kubelet path of a pod volume on this node: an
// emptyDir under kubernetes.io~empty-dir by volume name, a CSI-backed
// claim under kubernetes.io~csi by its PV name.
func (c *ModelVolumeController) podVolumeHostPath(ctx context.Context, pod *corev1.Pod, vol string) (string, error) {
	base := filepath.Join(c.KubeletPodsDir, string(pod.UID), "volumes")
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name != vol {
			continue
		}
		switch {
		case v.EmptyDir != nil:
			return filepath.Join(base, "kubernetes.io~empty-dir", vol), nil
		case v.PersistentVolumeClaim != nil:
			pvc, err := c.Kube.CoreV1().PersistentVolumeClaims(pod.Namespace).Get(ctx, v.PersistentVolumeClaim.ClaimName, metav1.GetOptions{})
			if err != nil {
				return "", fmt.Errorf("get claim %s/%s: %w", pod.Namespace, v.PersistentVolumeClaim.ClaimName, err)
			}
			if pvc.Spec.VolumeName == "" {
				return "", fmt.Errorf("claim %s/%s is not bound", pod.Namespace, pvc.Name)
			}
			return filepath.Join(base, "kubernetes.io~csi", pvc.Spec.VolumeName, "mount"), nil
		default:
			return "", fmt.Errorf("volume %s is neither an emptyDir nor a claim", vol)
		}
	}
	return "", fmt.Errorf("volume %s not in pod", vol)
}

// Labels and annotations the webhook stamps on a pod whose cachedir is to
// be captured (mirrors internal/webhook/cache_volume.go).
const (
	cacheCaptureLabel      = "nvsnap.io/cache-capture"
	cacheURIAnnotation     = "nvsnap.io/cache-uri"
	cacheVolumeAnnotation  = "nvsnap.io/cache-volume"
	cacheSubpathAnnotation = "nvsnap.io/cache-subpath"
)

// captureCache is the cache-set flow for a Ready pod stamped for capture.
// The pod's rank is not copied anywhere on its own: once its tree has
// settled the agent records rank-ready and the byte count on the pod, and
// whichever agent sees the whole group ready wins the election (atomic
// claim creation) and collects every rank into one volume, its own from
// the local emptyDir and the others streamed from their agents. One
// attach, one volume per configuration.
func (c *ModelVolumeController) captureCache(ctx context.Context, pod *corev1.Pod) {
	if c.Cache == nil {
		return
	}
	uri := pod.Annotations[cacheURIAnnotation]
	vol := pod.Annotations[cacheVolumeAnnotation]
	sub := pod.Annotations[cacheSubpathAnnotation]
	if vol == "" {
		return
	}
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "cache": uri, "ordinal": pod.Annotations[modelvolume.CacheOrdinalAnnotation], "node": c.NodeName})
	key := "rank:" + string(pod.UID)
	c.mu.Lock()
	if c.inflight[key] {
		c.mu.Unlock()
		return
	}
	c.inflight[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, key)
			c.mu.Unlock()
		}()
		warm := c.CacheWarmup
		if warm == 0 {
			warm = 30 * time.Second
		}
		select {
		case <-time.After(warm):
		case <-ctx.Done():
			return
		}
		st, err := c.Cache.Lookup(ctx, uri)
		if err != nil {
			log.WithError(err).Warn("cache volume: lookup failed")
			return
		}
		if st.Complete || st.Failed {
			return
		}
		src, err := c.emptyDirTree(pod, vol, sub)
		if err != nil {
			log.WithError(err).Warn("cache volume: cache tree not in the pod's volumes; not captured")
			return
		}
		bytes, files, err := c.measureCacheTree(filepath.Join(c.HostFSRoot, src))
		if err != nil || bytes <= 0 {
			log.WithError(err).WithField("bytes", bytes).Info("cache volume: nothing to capture yet")
			return
		}
		settle := c.CacheSettle
		if settle == 0 {
			settle = 20 * time.Second
		}
		select {
		case <-time.After(settle):
		case <-ctx.Done():
			return
		}
		again, filesAgain, err := c.measureCacheTree(filepath.Join(c.HostFSRoot, src))
		if err != nil || again != bytes || filesAgain != files {
			log.WithFields(logrus.Fields{"bytes": bytes, "bytes_after": again, "files": files, "files_after": filesAgain}).Info("cache volume: tree still changing; retrying on the next event")
			return
		}
		patch := fmt.Sprintf(`{"metadata":{"uid":%q,"annotations":{%q:"true",%q:%q}}}`, pod.UID, modelvolume.CacheRankReadyAnnotation, modelvolume.CacheRankBytesAnnotation, strconv.FormatInt(bytes, 10))
		if _, err := c.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
			log.WithError(err).Warn("cache volume: mark rank ready failed")
			return
		}
		log.WithFields(logrus.Fields{"bytes": bytes, "files": files}).Info("cache volume: rank ready for collection")
		c.tryCollect(ctx, uri, log)
	}()
}

// rankSource is one ready rank of a group: where its tree lives.
type rankSource struct {
	ordinal     int
	pod         *corev1.Pod
	bytes       int64
	src         string // host path of the cache subtree
	requiredUID string // require the peer to confirm a generation-specific source
}

// groupRanks lists the group's ready ranks, how many are ready, and the
// group size. ok is false until every ordinal 0..size-1 is ready.
func (c *ModelVolumeController) groupRanks(ctx context.Context, uri string, after time.Time) (ranks []rankSource, ready, size int, ok bool, err error) {
	if after.IsZero() {
		return c.groupRanksWhere(ctx, uri, nil)
	}
	// During recovery, exclude readers still using the failed volume
	// and cold ranks from an earlier collection of this configuration.
	return c.groupRanksWhere(ctx, uri, func(p *corev1.Pod) bool {
		return !p.CreationTimestamp.Time.Before(after) &&
			p.Labels[cacheCaptureLabel] == "true" && p.Annotations[modelvolume.CacheSeedGenerationAnnotation] == ""
	})
}

// groupRanksWhere is groupRanks over the pods keep accepts (nil: all).
func (c *ModelVolumeController) groupRanksWhere(ctx context.Context, uri string, keep func(*corev1.Pod) bool) ([]rankSource, int, int, bool, error) {
	pods, err := c.Kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: modelvolume.CacheKeyLabel + "=" + modelvolume.Key(uri)})
	if err != nil {
		return nil, 0, 0, false, err
	}
	size := 0
	byOrdinal := map[int]rankSource{}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Annotations[cacheURIAnnotation] != uri || (keep != nil && !keep(p)) || !c.trustedCacheRank(ctx, p) {
			continue
		}
		n, err := strconv.Atoi(p.Annotations[modelvolume.CacheGroupSizeAnnotation])
		if err != nil || n <= 0 {
			continue
		}
		size = max(size, n)
		if p.Annotations[modelvolume.CacheRankReadyAnnotation] != "true" {
			continue
		}
		ord, err := strconv.Atoi(p.Annotations[modelvolume.CacheOrdinalAnnotation])
		if err != nil {
			continue
		}
		bytes, _ := strconv.ParseInt(p.Annotations[modelvolume.CacheRankBytesAnnotation], 10, 64)
		if _, dup := byOrdinal[ord]; dup {
			continue // two pods of one ordinal (a rolling group); first wins
		}
		src, err := c.emptyDirTree(p, p.Annotations[cacheVolumeAnnotation], p.Annotations[cacheSubpathAnnotation])
		if err != nil {
			continue // not a rank this group can be collected from
		}
		byOrdinal[ord] = rankSource{ordinal: ord, pod: p, bytes: bytes, src: src}
	}
	if size == 0 {
		size = 1
	}
	// The annotation is mutable. Bound allocations and iteration by
	// actual rank records, even when the claimed size fits in an int.
	if size > len(byOrdinal) {
		return nil, len(byOrdinal), size, false, nil
	}
	ranks := make([]rankSource, 0, size)
	for o := 0; o < size; o++ {
		r, ok := byOrdinal[o]
		if !ok || (keep != nil && r.pod.UID == "") {
			return nil, len(byOrdinal), size, false, nil
		}
		if keep != nil {
			// Recovery and warm refresh select a particular generation.
			// A different pod of this ordinal may still be serving.
			r.requiredUID = string(r.pod.UID)
		}
		ranks = append(ranks, r)
	}
	return ranks, len(byOrdinal), size, true, nil
}

// tryCollect runs the election for the set and, when this agent wins,
// collects every rank into the new volume.
func (c *ModelVolumeController) tryCollect(ctx context.Context, uri string, log logrus.FieldLogger) {
	key := "set:" + uri
	c.mu.Lock()
	if c.inflight[key] || time.Since(c.checked[key]) < modelvolume.FailureTTL {
		c.mu.Unlock()
		return
	}
	delete(c.checked, key)
	c.inflight[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, key)
			c.mu.Unlock()
		}()
		st, err := c.Cache.Lookup(ctx, uri)
		if err != nil || st.Complete || st.Failed {
			return
		}
		ranks, ready, size, ok, err := c.groupRanks(ctx, uri, st.RecollectAfter)
		if err != nil {
			log.WithError(err).Warn("cache volume: list group failed")
			return
		}
		if !ok {
			log.WithFields(logrus.Fields{"ready": ready, "group_size": size}).Info("cache volume: waiting for the rest of the group")
			return
		}
		total, ok := c.measureRanks(ctx, uri, ranks, log)
		if !ok {
			return
		}
		sysNS := c.Cache.Cfg.SystemNamespace()
		gen := st.Generation + 1
		claim := c.Cache.Cfg.GenerationClaimName(uri, gen)
		_, created, err := c.Cache.ClaimSizedClaimNamed(ctx, claim, uri, sysNS, c.Cache.Cfg.VolumeSize(total))
		if err != nil {
			log.WithError(err).Warn("cache volume: claim failed")
			return
		}
		if !created {
			return // another agent collects this set
		}
		start := time.Now()
		var meta map[string]string
		if gen > 1 {
			meta = map[string]string{modelvolume.GenerationAnnotation: strconv.Itoa(gen), modelvolume.RefreshedFromAnnotation: st.PrimaryPV}
		}
		if err := c.collectSet(ctx, uri, sysNS, claim, ranks, meta, log); err != nil {
			if derr := c.releaseCacheWriter(ctx, uri, claim); derr != nil {
				log.WithError(derr).Warn("cache volume: delete claim after failure failed")
			}
			if errors.Is(err, errUnconfirmedRank) {
				return // reselect ranks without spending a collection retry
			}
			c.mu.Lock()
			c.attempts[key]++
			n := c.attempts[key]
			c.mu.Unlock()
			log.WithError(err).WithField("attempt", n).Warn("cache volume: collection failed")
			if n >= c.StagingAttempts {
				rerr := c.Cache.RecordFailure(ctx, uri, modelFailureReason(ctx, uri, codeCacheCollectFailed, err.Error()))
				// Lookup enforces the shared cooldown. If recording
				// failed, use the same bounded cooldown on this agent.
				c.mu.Lock()
				delete(c.attempts, key)
				if rerr != nil {
					if c.checked == nil {
						c.checked = map[string]time.Time{}
					}
					c.checked[key] = time.Now()
				}
				c.mu.Unlock()
				if rerr != nil {
					log.WithError(rerr).Warn("cache volume: record failure failed")
				}
			}
			return
		}
		c.mu.Lock()
		delete(c.attempts, key)
		c.mu.Unlock()
		log.WithFields(logrus.Fields{"ranks": len(ranks), "bytes": total, "claim": sysNS + "/" + claim, "elapsed": time.Since(start).Round(time.Second).String()}).Info("cache volume: set collected; later pods of this configuration seed from it")
	}()
}

// collectSet attaches the set claim once and fills /<ordinal>/ for every
// rank: local ranks through the copier, remote ranks streamed from the
// agent on their node. Then complete and release.
// credentialPaths are files that download scripts and engines write
// under HOME, which is the collected cachedir: the NGC CLI's config holds
// the API key (kimi-k3 chart, 2026-10-03), the Hub stores its token, and
// so on. A set is shared by every pod of the configuration, so these
// never travel in it. Paths are relative to the collected root.
var credentialPaths = []string{
	".ngc",
	".netrc",
	".git-credentials",
	".docker",
	".aws",
	".kube",
	".ssh",
	".config/gcloud",
	".huggingface/token",
	".cache/huggingface/token",
	".cache/huggingface/stored_tokens",
}

// cacheSetExcludes is credentialPaths in the form the tree copier takes
// (rooted at the source).
func cacheSetExcludes() []string {
	out := make([]string, len(credentialPaths))
	for i, p := range credentialPaths {
		out[i] = "/" + p
	}
	return out
}

// pinCacheTree resolves a host path once, without traversing any
// symbolic link, including the pod-controlled emptyDir subpath.
func pinCacheTree(src string) (*os.File, error) {
	if !filepath.IsAbs(src) {
		return nil, fmt.Errorf("expected absolute cache path %q", src)
	}
	return openNoLinks("/", strings.TrimPrefix(src, "/"))
}

// The trailing dot makes Lstat inspect the pinned directory itself.
func pinnedCachePath(dir *os.File) string {
	return fmt.Sprintf("/proc/self/fd/%d/.", dir.Fd())
}

func openCacheRoot(src string) (*os.Root, error) {
	dir, err := pinCacheTree(src)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	return os.OpenRoot(pinnedCachePath(dir))
}

func (c *ModelVolumeController) measureCacheTree(src string) (bytes, files int64, err error) {
	if c.treeStat != nil {
		return c.treeStat(src)
	}
	root, err := openCacheRoot(src)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = root.Close() }()
	err = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		info, err := root.Lstat(rel)
		if err == nil && info.Mode().IsRegular() {
			bytes += info.Size()
			files++
		}
		return err
	})
	return bytes, files, err
}

func (c *ModelVolumeController) collectSet(ctx context.Context, uri, sysNS, claim string, ranks []rankSource, meta map[string]string, log logrus.FieldLogger) error {
	if _, err := c.Cache.WaitBound(ctx, sysNS, claim, stagingBindTimeout); err != nil {
		return err
	}
	attach := c.collectAttach
	if attach == nil {
		attach = c.holderAttach(c.Cache)
	}
	dst, release, err := attach(ctx, uri, sysNS, claim)
	if err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			cleanup, cancel := context.WithTimeout(context.Background(), checkpointstore.MountHolderDeleteTimeout+5*time.Second)
			defer cancel()
			_ = release(cleanup)
		}
	}()
	for _, r := range ranks {
		rankDst := filepath.Join(dst, strconv.Itoa(r.ordinal))
		if r.pod.Spec.NodeName == c.NodeName {
			if _, _, err := c.Copier.Copy(ctx, rankDst, []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: r.src, Excludes: cacheSetExcludes(), SkipCredentials: true, Faithful: true}}); err != nil {
				return fmt.Errorf("copy rank %d: %w", r.ordinal, err)
			}
			continue
		}
		if err := c.fetchRank(ctx, uri, r, rankDst); err != nil {
			return fmt.Errorf("fetch rank %d from %s: %w", r.ordinal, r.pod.Spec.NodeName, err)
		}
	}
	if err := release(ctx); err != nil {
		return fmt.Errorf("release collect holder: %w", err)
	}
	released = true
	// Both copies above keep the engine's owners and modes.
	stamp := map[string]string{modelvolume.CacheOwnersAnnotation: modelvolume.CacheOwnersKept}
	for k, v := range meta {
		stamp[k] = v
	}
	if err := c.Cache.MarkCompleteClaim(ctx, uri, sysNS, claim, stamp); err != nil {
		return err
	}
	return c.Cache.ClearFailure(ctx, uri)
}

func collectHolderName(p *modelvolume.Provisioner, uri, claim, node string) string {
	return "nvsnap-cache-collect-" + modelvolume.Key(uri) + strings.TrimPrefix(claim, p.Cfg.ClaimName(uri)) + "-" + shortNode(node)
}

// holderAttach returns an attach that mounts a claim of p through a
// mount-holder on this node and waits for the detach on release, so the
// volume can be attached read-only elsewhere afterwards. p is the
// provisioner that owns the claim: c.Provisioner for a model volume,
// c.Cache for a compile-cache set. c.Cache is nil on an agent with no
// cache volume, and a failed model download goes through here.
func (c *ModelVolumeController) holderAttach(p *modelvolume.Provisioner) func(context.Context, string, string, string) (string, func(context.Context) error, error) {
	return func(ctx context.Context, uri, sysNS, claim string) (string, func(context.Context) error, error) {
		return c.holderAttachWith(ctx, p, uri, sysNS, claim)
	}
}

func (c *ModelVolumeController) holderAttachWith(ctx context.Context, p *modelvolume.Provisioner, uri, sysNS, claim string) (string, func(context.Context) error, error) {
	pvc, getErr := c.Kube.CoreV1().PersistentVolumeClaims(sysNS).Get(ctx, claim, metav1.GetOptions{})
	if getErr != nil {
		return "", nil, fmt.Errorf("get claim %s/%s: %w", sysNS, claim, getErr)
	}
	if p.Cfg.Kind == modelvolume.KindCache && (!p.IsCacheWriter(pvc, uri) || pvc.Annotations[modelvolume.CacheCollectorAnnotation] != p.Collector || pvc.DeletionTimestamp != nil) {
		return "", nil, fmt.Errorf("cache writer changed for claim %s/%s", sysNS, claim)
	}
	entry, _ := c.log().(*logrus.Entry)
	if entry == nil {
		entry = logrus.NewEntry(redact.NewLogger())
	}
	name := collectHolderName(p, uri, claim, c.NodeName)
	h := checkpointstore.NewMountHolder(c.Kube, entry, sysNS, name, c.NodeName, claim, pvc.UID, c.HolderImage, c.HostFSRoot, c.HolderPullSecrets)
	if err := h.Create(ctx); err != nil {
		return "", nil, fmt.Errorf("create collect holder: %w", err)
	}
	release := func(rctx context.Context) error {
		if err := h.Delete(rctx); err != nil {
			return err
		}
		return waitCacheDetach(rctx, p, pvc.Spec.VolumeName, stagingDetachTimeout)
	}
	if err := h.WaitRunning(ctx); err != nil {
		_ = release(ctx)
		return "", nil, fmt.Errorf("collect holder not running: %w", err)
	}
	dst, err := h.PVMountPath()
	if err != nil {
		_ = release(ctx)
		return "", nil, err
	}
	return dst, release, nil
}

// fetchRank streams one remote rank from the agent on its node into dst,
// with bounded retries. The peer address is that node's agent pod; the
// request carries the agent token through the shared peer transport.
func (c *ModelVolumeController) fetchRank(ctx context.Context, uri string, r rankSource, dst string) error {
	fetch := c.fetchRankFn
	if fetch == nil {
		fetch = c.fetchRankHTTP
	}
	var err error
	for attempt := 1; attempt <= 3; attempt++ {
		if err = fetch(ctx, uri, r, dst); err == nil || errors.Is(err, errUnconfirmedRank) {
			return err
		}
		select {
		case <-time.After(time.Duration(attempt) * 5 * time.Second):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (c *ModelVolumeController) rankURL(ctx context.Context, uri string, r rankSource) (string, error) {
	if c.peerURL == nil {
		return "", errors.New("missing cache rank agent resolver")
	}
	base, err := c.peerURL(ctx, r.pod.Spec.NodeName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/v1/cache-rank/%s/%d", base, modelvolume.Key(uri), r.ordinal), nil
}

// A peer running older code may serve a different pod of this ordinal.
const cacheRankUIDHeader = "X-Nvsnap-Cache-Rank-Uid"

var errUnconfirmedRank = errors.New("peer did not confirm the selected cache rank UID")

func (c *ModelVolumeController) requestRank(ctx context.Context, uri string, r rankSource, query string) (*http.Response, error) {
	u, err := c.rankURL(ctx, uri, r)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u+query, http.NoBody)
	if err != nil {
		return nil, err
	}
	if r.requiredUID != "" {
		req.Header.Set(cacheRankUIDHeader, r.requiredUID)
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		// The selected pod may disappear before stat or between stat
		// and fetch. Retrying its UID cannot find its replacement.
		if r.requiredUID != "" && (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone) {
			return nil, errUnconfirmedRank
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("peer returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if r.requiredUID != "" && resp.Header.Get(cacheRankUIDHeader) != r.requiredUID {
		_ = resp.Body.Close()
		return nil, errUnconfirmedRank
	}
	return resp, nil
}

func (c *ModelVolumeController) fetchRankHTTP(ctx context.Context, uri string, r rankSource, dst string) error {
	resp, err := c.requestRank(ctx, uri, r, "")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	// Every attempt extracts into a fresh staging tree published only when
	// complete: a retry must not extract over what an interrupted attempt
	// left behind.
	_, _, err = tarstream.ExtractFresh(resp.Body, dst, false)
	return err
}

// ServeRank answers GET /v1/cache-rank/{key}/{ordinal}: the tar of a
// ready rank whose pod runs on this node, for the collecting agent.
func (c *ModelVolumeController) ServeRank(w http.ResponseWriter, r *http.Request) {
	if c.Cache == nil {
		http.NotFound(w, r)
		return
	}
	vars := mux.Vars(r)
	key, ordinal := vars["key"], vars["ordinal"]
	requiredUID := r.Header.Get(cacheRankUIDHeader)
	pods, err := c.Kube.CoreV1().Pods("").List(r.Context(), metav1.ListOptions{LabelSelector: modelvolume.CacheKeyLabel + "=" + key, FieldSelector: "spec.nodeName=" + c.NodeName})
	if err != nil {
		failErr(w, http.StatusInternalServerError, err, codeInternal)
		return
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != c.NodeName || p.Labels[modelvolume.CacheKeyLabel] != key ||
			(requiredUID != "" && string(p.UID) != requiredUID) ||
			p.Annotations[modelvolume.CacheOrdinalAnnotation] != ordinal || p.Annotations[modelvolume.CacheRankReadyAnnotation] != "true" ||
			!c.trustedCacheRank(r.Context(), p) {
			continue
		}
		tree, err := c.emptyDirTree(p, p.Annotations[cacheVolumeAnnotation], p.Annotations[cacheSubpathAnnotation])
		if err != nil {
			failErr(w, http.StatusForbidden, err, codeForbidden)
			return
		}
		src := filepath.Join(c.HostFSRoot, tree)
		if requiredUID != "" {
			w.Header().Set(cacheRankUIDHeader, string(p.UID))
		}
		if r.URL.Query().Get("stat") == "1" {
			// The collector sizes the set from what the ranks hold now,
			// not from the stamp made when the rank first reported Ready.
			bytes, files, err := c.measureCacheTree(src)
			if err != nil {
				failErr(w, http.StatusInternalServerError, err, codeInternal)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int64{"bytes": bytes, "files": files})
			return
		}
		c.serveRankTree(w, r, p, src)
		return
	}
	fail(w, http.StatusNotFound, codeNotFound, report.Msg("no ready rank"), report.Name(ordinal), report.Msg("for the key on this node"))
}

func (c *ModelVolumeController) serveRankTree(w http.ResponseWriter, r *http.Request, p *corev1.Pod, src string) {
	dir, err := pinCacheTree(src)
	if err != nil {
		failErr(w, http.StatusForbidden, err, codeForbidden)
		return
	}
	defer func() { _ = dir.Close() }()
	checked, err := cachedirlayout.BeforeCheck(r.Context(), pinnedCachePath(dir))
	if err != nil {
		failErr(w, http.StatusForbidden, err, codeForbidden)
		return
	}
	root, err := os.OpenRoot(pinnedCachePath(dir))
	if err != nil {
		failErr(w, http.StatusForbidden, err, codeForbidden)
		return
	}
	defer func() { _ = root.Close() }()
	if err := cachedirlayout.CheckCredentialLinks(r.Context(), root); err != nil {
		failErr(w, http.StatusForbidden, err, codeForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/x-tar")
	skip := func(rel string, info os.FileInfo) bool {
		return cachedirlayout.CredentialFile(rel) || !checked.Unchanged(rel, info)
	}
	if err := tarstream.WriteRoot(w, root, skip); err != nil {
		c.log().WithError(err).WithField("pod", p.Namespace+"/"+p.Name).Warn("cache volume: rank stream failed")
	}
}

// copyStaged is one attempt: measure, claim, copy, complete.
func (c *ModelVolumeController) copyStaged(ctx context.Context, uri, src string, log logrus.FieldLogger) error {
	start := time.Now()
	bytes, err := c.stageSize(filepath.Join(c.HostFSRoot, src))
	if err != nil {
		return fmt.Errorf("measure staged tree: %w", err)
	}
	if bytes <= 0 {
		return fmt.Errorf("staged tree %s is empty", src)
	}
	size := c.Provisioner.Cfg.VolumeSize(bytes)
	sysNS := c.Provisioner.Cfg.SystemNamespace()
	claim, err := c.Provisioner.EnsureSizedClaim(ctx, uri, sysNS, size)
	if err != nil {
		return err
	}
	pv, err := c.Provisioner.WaitBound(ctx, sysNS, claim, stagingBindTimeout)
	if err != nil {
		return err
	}
	log = log.WithFields(logrus.Fields{"staged_bytes": bytes, "claim_size": size.String(), "claim": sysNS + "/" + claim, "pv": pv})
	log.Info("model volume: primary claim sized from the staged download; copying")
	if err := c.copyStaging(ctx, sysNS, claim, src); err != nil {
		return err
	}
	if err := c.Provisioner.MarkComplete(ctx, uri, sysNS); err != nil {
		return err
	}
	c.recordPrimaryBytes(ctx, pv, bytes)
	if err := c.Provisioner.ClearFailure(ctx, uri); err != nil {
		log.WithError(err).Warn("model volume: clear failure record failed")
	}
	log.WithField("elapsed", time.Since(start).Round(time.Second).String()).Info("model volume: download complete; readers may attach once the volume detaches")
	return nil
}

// stagedSize measures a staged tree; a missing tree is an error, not zero.
func stagedSize(path string) (int64, error) {
	b, _, err := treeStatFS(path)
	return b, err
}

// treeStatFS returns the regular-file bytes and file count under path.
func treeStatFS(path string) (bytes, files int64, err error) {
	if _, err = os.Stat(path); err != nil {
		return 0, 0, err
	}
	_ = filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err != nil || info == nil {
			return nil
		}
		if info.Mode().IsRegular() {
			bytes += info.Size()
			files++
		}
		return nil
	})
	return bytes, files, nil
}

// copyThroughHolder attaches the claim on this node with a one-shot
// mount-holder, copies the staged tree into it, removes the holder and
// waits for the volume to detach so read-only attaches elsewhere succeed.
func (c *ModelVolumeController) copyThroughHolder(ctx context.Context, ns, claim, src string) error {
	if c.Copier == nil {
		return fmt.Errorf("no copier configured")
	}
	pvc, err := c.Kube.CoreV1().PersistentVolumeClaims(ns).Get(ctx, claim, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get claim %s/%s: %w", ns, claim, err)
	}
	entry, _ := c.log().(*logrus.Entry)
	if entry == nil {
		entry = logrus.NewEntry(redact.NewLogger())
	}
	name := "nvsnap-model-copy-" + strings.TrimPrefix(claim, "nvsnap-model-") + "-" + shortNode(c.NodeName)
	h := checkpointstore.NewMountHolder(c.Kube, entry, ns, name, c.NodeName, claim, pvc.UID, c.HolderImage, c.HostFSRoot, c.HolderPullSecrets)
	if err = h.Create(ctx); err != nil {
		return fmt.Errorf("create copy holder: %w", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), checkpointstore.MountHolderDeleteTimeout+5*time.Second)
		defer cancel()
		if derr := h.Delete(cleanup); derr != nil {
			entry.WithError(derr).Warn("model volume: copy holder delete failed")
		}
	}()
	if err = h.WaitRunning(ctx); err != nil {
		return fmt.Errorf("copy holder not running: %w", err)
	}
	dst, err := h.PVMountPath()
	if err != nil {
		return err
	}
	if _, _, err = c.Copier.Copy(ctx, dst, []checkpointstore.CaptureSource{{Kind: checkpointstore.SourceKindRootfs, SrcPath: src, DstSubpath: ""}}); err != nil {
		return fmt.Errorf("copy staged tree: %w", err)
	}
	if err = h.Delete(ctx); err != nil {
		return fmt.Errorf("release copy holder: %w", err)
	}
	deadline := time.Now().Add(stagingDetachTimeout)
	for {
		detached, err := c.Provisioner.Detached(ctx, pvc.Spec.VolumeName)
		if err != nil {
			return err
		}
		if detached {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("primary %s still attached %s after the copy holder left", pvc.Spec.VolumeName, stagingDetachTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func (c *ModelVolumeController) handlePendingReader(ctx context.Context, pod *corev1.Pod, uri string) {
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName})
	st, err := c.Provisioner.Lookup(ctx, uri)
	if err != nil {
		log.WithError(err).Warn("model volume: lookup failed")
		return
	}
	if !st.Complete {
		// On storage that is shared while written a bound primary is
		// already readable: give the reader its view now and let its wait
		// init watch for the marker. Block storage waits for completion.
		if c.Provisioner.Cfg.SharedWhileWriting() && st.InFlightPV != "" && c.Minter != nil {
			st.PrimaryPV = st.InFlightPV
			c.servePVCReader(ctx, pod, uri, st, log)
			return
		}
		c.releaseIfStranded(ctx, pod, uri, st, log)
		return
	}
	if c.Provisioner.Cfg.ReaderMode() == modelvolume.ReaderPVC {
		c.servePVCReader(ctx, pod, uri, st, log)
		return
	}
	dst := filepath.Join(c.HostRoot, modelvolume.Key(uri))
	// The release of unused binds (modelvolume_release.go) must not unbind
	// what is being bound for this reader.
	defer c.lockBind(modelvolume.Key(uri))()
	// The mount table is the truth, not memory: the agent may have
	// restarted, the volume may have been replaced by a re-download of the
	// same identity, or an operator may have unmounted by hand. A bind is
	// current only if the device under dst belongs to this primary PV.
	primary, err := c.Kube.CoreV1().PersistentVolumes().Get(ctx, st.PrimaryPV, metav1.GetOptions{})
	if err != nil {
		log.WithError(err).Warn("model volume: get primary PV failed")
		return
	}
	handle := ""
	if primary.Spec.CSI != nil {
		handle = primary.Spec.CSI.VolumeHandle
	}
	if dev := c.mountedDevice(dst); dev != "" && !deviceMatchesHandle(dev, handle) {
		log.WithFields(logrus.Fields{"dst": dst, "device": dev}).Info("model volume: stale bind for a replaced volume; unbinding")
		if err := c.unbind(dst); err != nil {
			log.WithError(err).Warn("model volume: unbind stale bind failed")
			return
		}
	}
	if dev := c.mountedDevice(dst); dev == "" {
		if c.Minter != nil {
			if ready, err := c.primaryReadable(ctx, st.PrimaryPV, log); err != nil || !ready {
				return
			}
			if err := c.Minter.MintReadOnlyFromPV(ctx, st.PrimaryPV, modelvolume.ReadOnlyPVName(uri, pod.Namespace), modelvolume.ReadOnlyClaimName(uri), pod.Namespace, modelvolume.Key(uri)); err != nil {
				log.WithError(err).Warn("model volume: mint read-only claim in reader namespace failed")
				return
			}
		}
		src, err := c.attach(ctx, pod.Namespace, modelvolume.ReadOnlyClaimName(uri))
		if err != nil {
			log.WithError(err).Warn("model volume: attach read-only claim to node failed")
			return
		}
		if err := os.MkdirAll(dst, 0o755); err != nil {
			log.WithError(err).Warn("model volume: create bind target failed")
			return
		}
		if err := c.bind(src, dst); err != nil {
			log.WithError(err).Warn("model volume: bind failed")
			return
		}
		if dev := c.mountedDevice(dst); dev == "" {
			log.WithField("dst", dst).Warn("model volume: bind reported success but nothing is mounted at the target; not un-pending")
			return
		}
		log.WithFields(logrus.Fields{"src": src, "dst": dst}).Info("model volume: bound read-only volume for reader")
	}
	patch, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]string{modelvolume.PendingLabel: "false"}}})
	if _, err := c.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		log.WithError(err).Warn("model volume: un-pend reader failed")
	}
}

// attachWithHolder mounts the claim on this node through a mount-holder pod
// and returns the agent-visible path of the mounted volume. The holder
// stays for the life of the agent; the volume is read-only and shared.
func (c *ModelVolumeController) attachWithHolder(ctx context.Context, ns, claim string) (string, error) {
	key := ns + "/" + claim
	c.mu.Lock()
	h := c.holders[key]
	c.mu.Unlock()
	if h == nil {
		pvc, err := c.Kube.CoreV1().PersistentVolumeClaims(ns).Get(ctx, claim, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get claim %s: %w", key, err)
		}
		entry, _ := c.log().(*logrus.Entry)
		if entry == nil {
			entry = logrus.NewEntry(redact.NewLogger())
		}
		name := modelHolderPrefix + strings.TrimPrefix(claim, "nvsnap-model-") + "-" + shortNode(c.NodeName)
		h = checkpointstore.NewMountHolder(c.Kube, entry, ns, name, c.NodeName, claim, pvc.UID, c.HolderImage, "/host", c.HolderPullSecrets)
		if err := h.Create(ctx); err != nil {
			return "", fmt.Errorf("create mount-holder: %w", err)
		}
		if err := h.WaitRunning(ctx); err != nil {
			return "", fmt.Errorf("mount-holder not running: %w", err)
		}
		c.mu.Lock()
		c.holders[key] = h
		c.mu.Unlock()
	}
	return h.PVMountPath()
}

func shortNode(n string) string {
	n = strings.SplitN(n, ".", 2)[0]
	if len(n) > 20 {
		n = n[len(n)-20:]
	}
	return n
}

// bindReadOnly bind-mounts src onto dst and remounts it read-only. dst is
// under the agent's Bidirectional overlays root, so the mount propagates
// to the host and into pods whose mounts propagate HostToContainer.
func bindReadOnly(src, dst string) error {
	if err := syscall.Mount(src, dst, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
		return fmt.Errorf("bind %s -> %s: %w", src, dst, err)
	}
	if err := syscall.Mount("", dst, "", syscall.MS_BIND|syscall.MS_REMOUNT|syscall.MS_RDONLY, ""); err != nil {
		return fmt.Errorf("remount %s read-only: %w", dst, err)
	}
	return nil
}

// mountedDeviceAt returns the source device of the mount at dst, or ""
// when dst is not a mount point. Reads the agent's own mount table; dst
// lives under the Bidirectional model root, so agent and host agree.
func mountedDeviceAt(dst string) string {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return ""
	}
	dst = filepath.Clean(dst)
	best := ""
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 10 {
			continue
		}
		if f[4] != dst {
			continue
		}
		// fields after the "-" separator: fstype, source, options
		for i := 6; i < len(f)-2; i++ {
			if f[i] == "-" {
				best = f[i+2]
				break
			}
		}
	}
	return best
}

// deviceMatchesHandle reports whether a mounted device belongs to the CSI
// volume behind handle. NVMesh devices are /dev/nvmesh/<csi-id> and the
// handle carries the same csi-id segment; other drivers fall back to
// "something is mounted, trust it".
func deviceMatchesHandle(device, handle string) bool {
	base := filepath.Base(device)
	if !strings.HasPrefix(base, "csi-") || handle == "" {
		return true
	}
	return strings.Contains(handle, base)
}

// servePVCReader mints the read-only claim the pending reader already
// references, once the primary is detached, and un-pends it. Kubelet
// binds the claim and starts the pod; no hostPath and no agent bind.
// ensureWriterView mints the read-write view a download Job's pod mounts,
// in the pod's namespace, once the primary claim is bound. Idempotent and
// retried on every pod event until the view exists.
func (c *ModelVolumeController) ensureWriterView(ctx context.Context, pod *corev1.Pod, uri string) {
	if c.Minter == nil {
		return
	}
	cfg := c.Provisioner.Cfg
	view := cfg.WriterViewClaimName(uri)
	if _, err := c.Kube.CoreV1().PersistentVolumeClaims(pod.Namespace).Get(ctx, view, metav1.GetOptions{}); err == nil {
		return
	}
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "model": uri, "node": c.NodeName, "view": view})
	st, err := c.Provisioner.Lookup(ctx, uri)
	if err != nil {
		log.WithError(err).Warn("model volume: lookup failed")
		return
	}
	pv := st.InFlightPV
	if pv == "" {
		pv = st.PrimaryPV
	}
	if pv == "" {
		return // the primary has not bound yet; the next pod event retries
	}
	if err := c.Minter.MintViewFromPVLabels(ctx, pv, cfg.WriterViewPVName(uri, pod.Namespace), view, pod.Namespace, cfg.ReadOnlyLabels(uri), false); err != nil {
		log.WithError(err).Warn("model volume: mint writer view failed")
		return
	}
	log.WithField("pv", pv).Info("model volume: writer view minted for the download job")
}

// primaryReadable reports whether a complete primary may be attached
// read-only now. Block storage refuses the read-only attach while the
// writer's read-write attachment still exists, so it waits for the detach;
// a filesystem shared while written has nothing to wait for.
func (c *ModelVolumeController) primaryReadable(ctx context.Context, pv string, log logrus.FieldLogger) (bool, error) {
	if c.Provisioner.Cfg.SharedWhileWriting() {
		return true, nil
	}
	detached, err := c.Provisioner.Detached(ctx, pv)
	if err != nil {
		log.WithError(err).Warn("model volume: detach check failed")
		return false, err
	}
	if !detached {
		log.WithField("pv", pv).Info("model volume: primary still attached; retrying after detach")
	}
	return detached, nil
}

func (c *ModelVolumeController) servePVCReader(ctx context.Context, pod *corev1.Pod, uri string, st modelvolume.State, log logrus.FieldLogger) {
	if c.Minter == nil || st.PrimaryPV == "" {
		return
	}
	if ready, err := c.primaryReadable(ctx, st.PrimaryPV, log); err != nil || !ready {
		return
	}
	if err := c.Minter.MintReadOnlyFromPV(ctx, st.PrimaryPV, modelvolume.ReadOnlyPVName(uri, pod.Namespace), modelvolume.ReadOnlyClaimName(uri), pod.Namespace, modelvolume.Key(uri)); err != nil {
		log.WithError(err).Warn("model volume: mint read-only claim in reader namespace failed")
		return
	}
	patch, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]string{modelvolume.PendingLabel: "false"}}})
	if _, err := c.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		log.WithError(err).Warn("model volume: un-pend reader failed")
		return
	}
	log.WithField("claim", modelvolume.ReadOnlyClaimName(uri)).Info("model volume: read-only claim minted for reader")
}

// scanWarmRank measures a warm rank after Ready and the settle period,
// marks it rank-ready so it can be listed and streamed, and when its
// cachedir holds files the seed index did not, marks the delta and
// proposes a refresh (docs/ARCHITECTURE.md, section 7).
func (c *ModelVolumeController) scanWarmRank(ctx context.Context, pod *corev1.Pod) {
	if c.RefreshDisabled {
		return
	}
	uri, vol, sub := pod.Annotations[cacheURIAnnotation], pod.Annotations[cacheVolumeAnnotation], pod.Annotations[cacheSubpathAnnotation]
	if vol == "" {
		return
	}
	log := c.log().WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "cache": uri, "ordinal": pod.Annotations[modelvolume.CacheOrdinalAnnotation], "node": c.NodeName})
	key := "warm:" + string(pod.UID)
	c.mu.Lock()
	if c.inflight[key] {
		c.mu.Unlock()
		return
	}
	c.inflight[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, key)
			c.mu.Unlock()
		}()
		warm := c.CacheWarmup
		if warm == 0 {
			warm = 30 * time.Second
		}
		select {
		case <-time.After(warm):
		case <-ctx.Done():
			return
		}
		src, err := c.emptyDirTree(pod, vol, sub)
		if err != nil {
			log.WithError(err).Warn("cache volume: cache tree not in the pod's volumes; not scanned")
			return
		}
		bytes, files, err := c.measureCacheTree(filepath.Join(c.HostFSRoot, src))
		if err != nil || bytes <= 0 {
			log.WithError(err).Info("cache volume: warm rank not measurable yet")
			return
		}
		settle := c.CacheSettle
		if settle == 0 {
			settle = 20 * time.Second
		}
		select {
		case <-time.After(settle):
		case <-ctx.Done():
			return
		}
		if again, filesAgain, statErr := c.measureCacheTree(filepath.Join(c.HostFSRoot, src)); statErr != nil || again != bytes || filesAgain != files {
			log.Info("cache volume: warm rank still changing; retrying on the next event")
			return
		}
		scan := c.deltaScan
		if scan == nil {
			scan = scanSeedDelta
		}
		// Only what the engine compiled before it reported Ready costs the
		// next start; kernels compiled while serving (new request shapes)
		// change on every rank with every traffic mix and would refresh
		// the set forever (GB300, 2026-10-01: 1 to 38 files per rank in
		// the first minutes of traffic). A short grace covers writes that
		// land as readiness flips.
		before := readyAt(pod).Add(readyGrace)
		newFiles, newBytes, fp, indexed, err := scan(filepath.Join(c.HostFSRoot, src), before)
		if err != nil {
			log.WithError(err).Warn("cache volume: warm rank delta scan failed")
			return
		}
		if !indexed {
			log.Info("cache volume: warm rank has no seed index; nothing to compare")
			return
		}
		ann := map[string]string{modelvolume.CacheRankReadyAnnotation: "true", modelvolume.CacheRankBytesAnnotation: strconv.FormatInt(bytes, 10)}
		if newFiles > 0 {
			ann[modelvolume.CacheRankDeltaAnnotation] = "true"
			ann[modelvolume.CacheRankDeltaBytesAnnotation] = strconv.FormatInt(newBytes, 10)
			ann[modelvolume.CacheRankDeltaFingerprintAnnotation] = fp
		}
		body, _ := json.Marshal(map[string]any{"metadata": map[string]any{"uid": pod.UID, "annotations": ann}})
		if _, err := c.Kube.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
			log.WithError(err).Warn("cache volume: mark warm rank failed")
			return
		}
		if newFiles == 0 {
			log.WithField("files", files).Info("cache volume: warm rank matches the set")
			return
		}
		log.WithFields(logrus.Fields{"new_files": newFiles, "new_bytes": newBytes, "fingerprint": fp}).Info("cache volume: warm rank gained files the set lacks; proposing a refresh")
		c.tryRefresh(ctx, uri, log)
	}()
}

// readyGrace is added to the Ready transition when deciding which new
// files belong to startup.
const readyGrace = 5 * time.Second

// readyAt is the pod's Ready transition time, zero when unknown. A pod
// held out of service until its capture is settled became ready, for the
// files of its startup, when it became warm.
func readyAt(pod *corev1.Pod) time.Time {
	if capturehold.Held(pod) {
		at, _ := capturehold.WarmSince(pod)
		return at
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.Time
		}
	}
	return time.Time{}
}

// scanSeedDelta lists the files under root that the seed index does not
// name and that were written before `before` (zero: any time), ignoring
// bookkeeping the engine rewrites on every start: lock files, logs and
// tmp directories. indexed is false when there is no index.
func scanSeedDelta(root string, before time.Time) (int, int64, string, bool, error) {
	dir, err := pinCacheTree(root)
	if err != nil {
		return 0, 0, "", false, err
	}
	defer func() { _ = dir.Close() }()
	index, err := openNoLinks(pinnedCachePath(dir), webhook.SeedIndexFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, "", false, nil
		}
		return 0, 0, "", false, err
	}
	defer func() { _ = index.Close() }()
	raw, err := io.ReadAll(index)
	if err != nil {
		return 0, 0, "", false, err
	}
	tree, err := os.OpenRoot(pinnedCachePath(dir))
	if err != nil {
		return 0, 0, "", false, err
	}
	defer func() { _ = tree.Close() }()
	seeded := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			seeded[line] = true
		}
	}
	var added []string
	var bytes int64
	err = fs.WalkDir(tree.FS(), ".", func(rel string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return nil
		}
		if seeded[rel] || deltaIgnored(rel) {
			return nil
		}
		info, ierr := tree.Lstat(rel)
		if ierr != nil {
			return nil
		}
		if !before.IsZero() && info.ModTime().After(before) {
			return nil // compiled while serving
		}
		bytes += info.Size()
		added = append(added, rel)
		return nil
	})
	if err != nil {
		return 0, 0, "", true, err
	}
	sort.Strings(added)
	sum := sha256.Sum256([]byte(strings.Join(added, "\n")))
	return len(added), bytes, hex.EncodeToString(sum[:8]), true, nil
}

// deltaIgnored names the per-start bookkeeping a delta scan skips.
func deltaIgnored(rel string) bool {
	base := filepath.Base(rel)
	if base == webhook.SeedIndexFile || strings.HasSuffix(base, ".lock") || strings.HasSuffix(base, ".log") {
		return true
	}
	for _, part := range strings.Split(filepath.Dir(rel), string(filepath.Separator)) {
		if part == "locks" || part == "tmp" {
			return true
		}
	}
	return false
}

// tryRefresh runs the refresh election for a complete set: when a rank
// reports a delta, every rank of the group is listed and ready, the
// cooldown since the serving generation has passed and the same delta
// has not been collected before, one agent collects a new generation from
// the warm ranks. Readers of the old generation are unaffected.
func (c *ModelVolumeController) tryRefresh(ctx context.Context, uri string, log logrus.FieldLogger) {
	if c.RefreshDisabled {
		return
	}
	key := "refresh:" + uri
	c.mu.Lock()
	if c.inflight[key] || c.attempts[key] >= c.StagingAttempts {
		c.mu.Unlock()
		return
	}
	c.inflight[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inflight, key)
			c.mu.Unlock()
		}()
		st, err := c.Cache.Lookup(ctx, uri)
		if err != nil || !st.Complete || st.Failed {
			return
		}
		if st.RefreshStable {
			return
		}
		cooldown := c.RefreshCooldown
		if cooldown == 0 {
			cooldown = 6 * time.Hour
		}
		if since := time.Since(st.PrimaryCreated); since < cooldown {
			log.WithFields(logrus.Fields{"generation": st.Generation, "since": since.Round(time.Second).String(), "cooldown": cooldown.String()}).Info("cache volume: refresh proposed inside the cooldown; waiting")
			return
		}
		// Only ranks seeded from the serving generation take part: a rank
		// seeded from an older one already gave its delta to this
		// generation, or reports against a tree that no longer serves.
		serving := strconv.Itoa(st.Generation)
		ranks, ready, size, ok, err := c.groupRanksWhere(ctx, uri, func(p *corev1.Pod) bool {
			g := p.Annotations[modelvolume.CacheSeedGenerationAnnotation]
			if g == "" {
				g = "1"
			}
			return g == serving
		})
		if err != nil {
			log.WithError(err).Warn("cache volume: list group failed")
			return
		}
		if !ok {
			if ready > 0 {
				log.WithFields(logrus.Fields{"ready": ready, "group_size": size, "generation": st.Generation}).Info("cache volume: refresh waits for the rest of the group")
			}
			return
		}
		deltas := map[int]string{}
		total, ok := c.measureRanks(ctx, uri, ranks, log)
		if !ok {
			return
		}
		for _, r := range ranks {
			if r.pod.Annotations[modelvolume.CacheRankDeltaAnnotation] == "true" {
				deltas[r.ordinal] = r.pod.Annotations[modelvolume.CacheRankDeltaFingerprintAnnotation]
			}
		}
		if len(deltas) == 0 {
			return
		}
		fp := refreshFingerprint(deltas)
		if fp == st.DeltaFingerprint {
			if err := c.Cache.MarkRefreshStable(ctx, st.PrimaryPV); err != nil {
				log.WithError(err).Warn("cache volume: mark set stable failed")
			}
			log.WithField("fingerprint", fp).Info("cache volume: the same delta came back after a refresh; the engine rewrites these files every start, set marked stable")
			return
		}
		gen := st.Generation + 1
		sysNS := c.Cache.Cfg.SystemNamespace()
		claim := c.Cache.Cfg.GenerationClaimName(uri, gen)
		_, created, err := c.Cache.ClaimSizedClaimNamed(ctx, claim, uri, sysNS, c.Cache.Cfg.VolumeSize(total))
		if err != nil {
			log.WithError(err).Warn("cache volume: refresh claim failed")
			return
		}
		if !created {
			return // another agent refreshes this set
		}
		meta := map[string]string{modelvolume.GenerationAnnotation: strconv.Itoa(gen), modelvolume.RefreshedFromAnnotation: st.PrimaryPV, modelvolume.DeltaFingerprintAnnotation: fp}
		start := time.Now()
		if err := c.collectSet(ctx, uri, sysNS, claim, ranks, meta, log); err != nil {
			if derr := c.releaseCacheWriter(ctx, uri, claim); derr != nil {
				log.WithError(derr).Warn("cache volume: delete refresh claim after failure failed")
			}
			if errors.Is(err, errUnconfirmedRank) {
				return // the next refresh can select the replacement pod
			}
			c.mu.Lock()
			c.attempts[key]++
			c.mu.Unlock()
			log.WithError(err).Warn("cache volume: refresh collection failed")
			return
		}
		log.WithFields(logrus.Fields{"generation": gen, "ranks": len(ranks), "bytes": total, "claim": sysNS + "/" + claim, "fingerprint": fp, "elapsed": time.Since(start).Round(time.Second).String()}).Info("cache volume: set refreshed; later pods of this configuration seed from the new generation")
	}()
}

// refreshFingerprint identifies a set-wide delta: the per-rank
// fingerprints of the ranks that reported one, by ordinal.
func refreshFingerprint(deltas map[int]string) string {
	parts := make([]string, 0, len(deltas))
	for o, f := range deltas {
		parts = append(parts, strconv.Itoa(o)+":"+f)
	}
	sort.Strings(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, ",")))
	return hex.EncodeToString(sum[:8])
}

// measureRanks sizes a set from what each rank holds at collection time.
// The rank-ready stamp records the tree when the pod first reported Ready,
// and a pod whose readiness comes from a stub (a multi-node follower's
// health responder) reports Ready before its engine has compiled anything
// (Kimi K3, GB300 2026-10-01: stamp 1.2 MB, tree 550 MB at collection; the
// set claim was sized at 1Gi for 1.27 GB of content). Local ranks are
// measured directly, remote ranks through the peer agent; a measurement
// that fails or comes back smaller than the stamp keeps the stamp.
// A missing pod or older peer cannot confirm the selected UID.
// Defer the election without spending a collection retry.
func (c *ModelVolumeController) measureRanks(ctx context.Context, uri string, ranks []rankSource, log logrus.FieldLogger) (int64, bool) {
	var total int64
	for _, r := range ranks {
		size := r.bytes
		var fresh int64
		var err error
		if r.pod.Spec.NodeName == c.NodeName {
			fresh, _, err = c.measureCacheTree(filepath.Join(c.HostFSRoot, r.src))
		} else {
			measure := c.rankSizeFn
			if measure == nil {
				measure = c.rankSizeHTTP
			}
			fresh, err = measure(ctx, uri, r)
		}
		switch {
		case errors.Is(err, errUnconfirmedRank):
			log.WithError(err).WithField("ordinal", r.ordinal).Warn("cache volume: waiting for peer rank confirmation")
			return 0, false
		case err != nil:
			log.WithError(err).WithField("ordinal", r.ordinal).Warn("cache volume: rank measurement failed; sizing from its stamp")
		case fresh > size:
			size = fresh
		}
		total += size
	}
	return total, true
}

func (c *ModelVolumeController) rankSizeHTTP(ctx context.Context, uri string, r rankSource) (int64, error) {
	resp, err := c.requestRank(ctx, uri, r, "?stat=1")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var out struct {
		Bytes int64 `json:"bytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, err
	}
	return out.Bytes, nil
}

// A successful holder deletion alone does not mean the CSI driver has
// detached its writer. A timeout is a failed collection.
func waitCacheDetach(ctx context.Context, p *modelvolume.Provisioner, pv string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		detached, err := p.Detached(ctx, pv)
		if err != nil || detached {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for writer volume %s to detach: %w", pv, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

const cacheAttachDeadline = 5 * time.Minute

// Pending also covers init containers that are running or have already
// completed. Never replace a reader after any of its containers started.
func waitingForCache(pod *corev1.Pod, claim string) bool {
	if pod.UID == "" || pod.ResourceVersion == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodPending {
		return false
	}
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses} {
		for i := range statuses {
			s := &statuses[i]
			if s.ContainerID != "" || s.RestartCount != 0 || s.State.Running != nil || s.State.Terminated != nil || s.LastTerminationState.Terminated != nil {
				return false
			}
		}
	}
	scheduled := false
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() && time.Since(cond.LastTransitionTime.Time) >= cacheAttachDeadline {
			scheduled = true
		}
	}
	if !scheduled {
		return false
	}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name != "nvsnap-cache-seed" || v.PersistentVolumeClaim == nil || !v.PersistentVolumeClaim.ReadOnly || v.PersistentVolumeClaim.ClaimName != claim {
			continue
		}
		for j := range pod.Spec.InitContainers {
			init := &pod.Spec.InitContainers[j]
			if init.Name == "nvsnap-seed-cache" {
				for _, m := range init.VolumeMounts {
					if m.Name == v.Name && m.ReadOnly {
						return true
					}
				}
			}
		}
	}
	return false
}

// Failing one attachment must not invalidate another generation, another
// tenant's set or even the model mounted by this same pod. Require a
// matching attachment for the actual, bound cache view on this node.
func (c *ModelVolumeController) checkCacheAttachment(ctx context.Context, pod *corev1.Pod, uri string) error {
	gen, err := strconv.Atoi(pod.Annotations[modelvolume.CacheSeedGenerationAnnotation])
	if err != nil || gen < 1 || c.Cache.Cfg.Mode != modelvolume.ModeBlock {
		return nil
	}
	claim := c.Cache.Cfg.GenerationReadOnlyClaimName(uri, gen)
	if !waitingForCache(pod, claim) {
		return nil
	}
	viewName := c.Cache.Cfg.GenerationReadOnlyPVName(uri, pod.Namespace, gen)
	k := c.Kube.CoreV1()
	view, err := k.PersistentVolumes().Get(ctx, viewName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	ref, source := view.Spec.ClaimRef, view.Labels[modelvolume.SourcePVLabel]
	key := modelvolume.Key(uri)
	if view.DeletionTimestamp != nil || view.Status.Phase != corev1.VolumeBound || view.Spec.CSI == nil || !view.Spec.CSI.ReadOnly ||
		view.Labels[modelvolume.CacheLabel] != key || view.Labels[modelvolume.ViewRoleLabel] != modelvolume.ViewRoleReader ||
		view.Labels["app.kubernetes.io/managed-by"] != "nvsnap" || source == "" || ref == nil || ref.Namespace != pod.Namespace || ref.Name != claim || ref.UID == "" {
		return nil
	}
	pvc, err := k.PersistentVolumeClaims(pod.Namespace).Get(ctx, claim, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if pvc.UID != ref.UID || pvc.Spec.VolumeName != view.Name || pvc.Status.Phase != corev1.ClaimBound || pvc.DeletionTimestamp != nil || pvc.Labels[modelvolume.CacheLabel] != key {
		return nil
	}
	attachments, err := c.Kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	var timedOut *metav1.ObjectMeta
	for i := range attachments.Items {
		va := &attachments.Items[i]
		src := va.Spec.Source.PersistentVolumeName
		if src == nil || *src != view.Name || va.Spec.NodeName != pod.Spec.NodeName || va.Spec.Attacher != view.Spec.CSI.Driver {
			continue
		}
		if va.Status.Attached || va.DeletionTimestamp != nil || va.CreationTimestamp.IsZero() || va.CreationTimestamp.Before(&view.CreationTimestamp) || time.Since(va.CreationTimestamp.Time) < cacheAttachDeadline {
			return nil
		}
		if timedOut != nil || va.UID == "" || va.ResourceVersion == "" {
			return nil
		}
		timedOut = &va.ObjectMeta
	}
	if timedOut == nil {
		return nil
	}
	primary, err := k.PersistentVolumes().Get(ctx, source, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if primary.DeletionTimestamp != nil || primary.CreationTimestamp.After(view.CreationTimestamp.Time) || modelvolume.IsViewPV(primary) ||
		!c.Minter.Attaches(view, primary) || primary.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		primary.Annotations[modelvolume.IdentityAnnotation] != uri || primary.Labels[modelvolume.CacheLabel] != key || primary.Labels[modelvolume.CompleteLabel] != "true" || modelvolume.Generation(primary) != gen {
		return nil
	}
	pods := k.Pods(pod.Namespace)
	live, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if live.UID != pod.UID || live.ResourceVersion != pod.ResourceVersion {
		return nil
	}
	// A delayed list can predate a successful attach. Require the same
	// pending attachment just before fencing this generation.
	current, err := c.Kube.StorageV1().VolumeAttachments().Get(ctx, timedOut.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != timedOut.UID || current.ResourceVersion != timedOut.ResourceVersion || current.Status.Attached || current.DeletionTimestamp != nil {
		return nil
	}
	if primary.Annotations[modelvolume.CacheAttachFailedAnnotation] != "true" {
		// Persist before requesting replacement. The webhook must see the
		// fence even if this agent exits between the two calls.
		primary.Annotations[modelvolume.CacheAttachFailedAnnotation] = "true"
		primary.Annotations[modelvolume.CacheAttachFailedAtAnnotation] = time.Now().UTC().Format(time.RFC3339)
		if _, err := k.PersistentVolumes().Update(ctx, primary, metav1.UpdateOptions{}); err != nil {
			return err
		}
		c.log().WithFields(logrus.Fields{"cache": key, "generation": gen, "node": c.NodeName}).Warn("cache view failed to attach, later readers compile locally")
		if c.podEvent != nil {
			c.podEvent(pod, true, eventCacheAttachFailed, report.Msg("cache set"), report.Name(key), report.Msg("generation"), report.Int(gen), report.Msg("failed to attach, later readers compile locally"))
		}
	}
	if ok, ownerErr := c.cacheReaderReplaceable(ctx, live); !ok {
		return ownerErr
	}
	return pods.Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}})
}

// Recover independently of rank events. A failed collector may have
// disappeared with every pod that originally triggered the election.
func (c *ModelVolumeController) recoverCacheCollections(ctx context.Context) {
	ns := c.Cache.Cfg.SystemNamespace()
	claims, err := c.Kube.CoreV1().PersistentVolumeClaims(ns).List(ctx, metav1.ListOptions{LabelSelector: modelvolume.CacheLabel + ",app.kubernetes.io/managed-by=nvsnap"})
	if err != nil {
		c.log().WithError(err).Warn("cache volume: list writers failed")
		return
	}
	for i := range claims.Items {
		pvc := &claims.Items[i]
		uri := pvc.Annotations[modelvolume.IdentityAnnotation]
		if !c.Cache.IsCacheWriter(pvc, uri) || pvc.UID == "" || pvc.ResourceVersion == "" {
			continue
		}
		if err := c.recoverCacheWriter(ctx, pvc, uri); err != nil {
			c.log().WithError(err).WithField("claim", pvc.Name).Warn("cache volume: recover writer failed")
		}
	}
}

func (c *ModelVolumeController) recoverCacheWriter(ctx context.Context, pvc *corev1.PersistentVolumeClaim, uri string) error {
	collector := pvc.Annotations[modelvolume.CacheCollectorAnnotation]
	owner := strings.Split(collector, "/")
	if len(owner) != 3 || owner[0] == "" || owner[1] == "" || owner[2] == "" {
		// A legacy writer with no provable owner is left alone.
		return nil
	}
	if collector == c.Cache.Collector {
		// Only this pod can tell whether a writer from the same pod UID
		// survived a container restart. Both elections enter inflight
		// before creating the claim and leave after releasing it.
		c.mu.Lock()
		active := c.inflight["set:"+uri] || c.inflight["refresh:"+uri]
		c.mu.Unlock()
		if active {
			return nil
		}
	} else {
		pod, err := c.Kube.CoreV1().Pods(owner[0]).Get(ctx, owner[1], metav1.GetOptions{})
		if err == nil && (pod.UID == "" || string(pod.UID) == owner[2]) {
			return nil
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	k := c.Kube.CoreV1()
	current, err := k.PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != pvc.UID || current.ResourceVersion != pvc.ResourceVersion {
		return nil
	}
	complete := false
	if pvc.Spec.VolumeName != "" {
		pv, err := k.PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		ref := pv.Spec.ClaimRef
		if ref == nil || ref.UID != pvc.UID || ref.Namespace != pvc.Namespace || ref.Name != pvc.Name || modelvolume.IsViewPV(pv) {
			return nil
		}
		if pv.Labels[modelvolume.CompleteLabel] == "true" {
			if pv.Labels[modelvolume.CacheLabel] != modelvolume.Key(uri) || pv.Annotations[modelvolume.IdentityAnnotation] != uri ||
				pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
				pvc.Name != c.Cache.Cfg.GenerationClaimName(uri, modelvolume.Generation(pv)) {
				return nil
			}
			complete = true
		}
	}
	// A refresh that died before publication leaves the previous
	// generation available. A finished, retained copy is safe to release.
	if !complete && pvc.Name == c.Cache.Cfg.ClaimName(uri) {
		if err := c.Cache.RecordFailure(ctx, uri, report.Msg("cache collection interrupted")); err != nil {
			return err
		}
	}
	if err := c.removeCacheHolders(ctx, pvc, uri); err != nil {
		return err
	}
	if err := c.deleteCacheWriter(ctx, pvc); err != nil {
		return err
	}
	c.log().WithFields(logrus.Fields{"claim": pvc.Name, "complete": complete}).Info("cache volume: released abandoned writer")
	return nil
}

// PVC protection waits for the holder, while garbage collection of the
// holder waits for the PVC. Remove only this writer's mount holder first.
func (c *ModelVolumeController) removeCacheHolders(ctx context.Context, pvc *corev1.PersistentVolumeClaim, uri string) error {
	pods := c.Kube.CoreV1().Pods(pvc.Namespace)
	list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: "nvsnap.io/mount-holder=" + pvc.Name + ",app.kubernetes.io/managed-by=nvsnap-agent,app.kubernetes.io/component=mount-holder"})
	if err != nil {
		return err
	}
	for i := range list.Items {
		pod := &list.Items[i]
		node := pod.Spec.NodeSelector["kubernetes.io/hostname"]
		want := collectHolderName(c.Cache, uri, pvc.Name, node)
		owner := metav1.GetControllerOf(pod)
		if node == "" || pod.Name != want || pod.UID == "" || pod.ResourceVersion == "" || owner == nil || owner.Kind != "PersistentVolumeClaim" || owner.UID != pvc.UID || owner.Name != pvc.Name {
			continue
		}
		opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}}
		if err := pods.Delete(ctx, pod.Name, opts); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (c *ModelVolumeController) releaseCacheWriter(ctx context.Context, uri, claim string) error {
	pvc, err := c.Kube.CoreV1().PersistentVolumeClaims(c.Cache.Cfg.SystemNamespace()).Get(ctx, claim, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !c.Cache.IsCacheWriter(pvc, uri) || pvc.Annotations[modelvolume.CacheCollectorAnnotation] != c.Cache.Collector {
		return nil
	}
	return c.deleteCacheWriter(ctx, pvc)
}

func (c *ModelVolumeController) deleteCacheWriter(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pvc.UID, ResourceVersion: &pvc.ResourceVersion}}
	err := c.Kube.CoreV1().PersistentVolumeClaims(pvc.Namespace).Delete(ctx, pvc.Name, opts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// An owner reference on a pending reader can be stale or supplied by the
// tenant. Confirm both the live controller and its intent to replace the
// pod. An unknown controller, a scale-down or an API error leaves it alone.
func (c *ModelVolumeController) cacheReaderReplaceable(ctx context.Context, pod *corev1.Pod) (bool, error) {
	ref := metav1.GetControllerOf(pod)
	if ref == nil || ref.Name == "" || ref.UID == "" {
		return false, nil
	}
	var selector *metav1.LabelSelector
	switch {
	case ref.APIVersion == "apps/v1" && ref.Kind == "StatefulSet":
		sts, err := c.Kube.AppsV1().StatefulSets(pod.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if sts.UID != ref.UID || sts.DeletionTimestamp != nil || sts.Spec.Replicas == nil {
			return false, nil
		}
		first := int64(0)
		if sts.Spec.Ordinals != nil {
			first = int64(sts.Spec.Ordinals.Start)
		}
		ordinal, err := strconv.ParseInt(strings.TrimPrefix(pod.Name, sts.Name+"-"), 10, 32)
		if err != nil || pod.Name != sts.Name+"-"+strconv.FormatInt(ordinal, 10) || ordinal < first || ordinal >= first+int64(*sts.Spec.Replicas) {
			return false, nil
		}
		selector = sts.Spec.Selector
	case ref.APIVersion == "apps/v1" && ref.Kind == "ReplicaSet":
		rs, err := c.Kube.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if rs.UID != ref.UID || rs.DeletionTimestamp != nil || rs.Spec.Replicas == nil || *rs.Spec.Replicas < 1 {
			return false, nil
		}
		selector = rs.Spec.Selector
	case ref.APIVersion == "batch/v1" && ref.Kind == "Job":
		job, err := c.Kube.BatchV1().Jobs(pod.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if job.UID != ref.UID || job.DeletionTimestamp != nil || !cacheJobCanRetry(job, pod) {
			return false, nil
		}
		selector = job.Spec.Selector
	default:
		return false, nil
	}
	sel, err := metav1.LabelSelectorAsSelector(selector)
	return err == nil && !sel.Empty() && sel.Matches(labels.Set(pod.Labels)), err
}

// Deleting a Pending pod can count as a failure. Only request replacement
// when the built-in controller can retry under both applicable limits.
// Leave custom success and failure decisions to the Job's owner.
func cacheJobCanRetry(job *batchv1.Job, pod *corev1.Pod) bool {
	spec, status := &job.Spec, &job.Status
	if (spec.ManagedBy != nil && *spec.ManagedBy != batchv1.JobControllerName) ||
		spec.PodFailurePolicy != nil || spec.SuccessPolicy != nil ||
		spec.Parallelism == nil || *spec.Parallelism < 1 || status.Active > *spec.Parallelism ||
		(spec.Suspend != nil && *spec.Suspend) || status.CompletionTime != nil {
		return false
	}
	if limit := spec.ActiveDeadlineSeconds; limit != nil && (status.StartTime == nil || int64(time.Since(status.StartTime.Time)/time.Second) >= *limit) {
		return false
	}
	for _, cond := range status.Conditions {
		if cond.Status == corev1.ConditionTrue {
			switch cond.Type {
			case batchv1.JobComplete, batchv1.JobFailed, batchv1.JobFailureTarget, batchv1.JobSuccessCriteriaMet, batchv1.JobSuspended:
				return false
			}
		}
	}

	// Several readers can time out together before Active catches up.
	// Reserve a retry for each possible concurrent reader and account
	// for terminations still missing from Failed.
	failed, succeeded := int64(status.Failed), int64(status.Succeeded)
	if u := status.UncountedTerminatedPods; u != nil {
		failed += int64(len(u.Failed))
		succeeded += int64(len(u.Succeeded))
	}
	if status.Terminating != nil {
		failed += int64(*status.Terminating)
	}
	active := int64(max(status.Active, 1))
	budget := int64(6) // ordinary Job default when the API has not populated it
	if spec.BackoffLimit != nil {
		budget = int64(*spec.BackoffLimit)
	}
	reserve := int64(*spec.Parallelism)
	if spec.Completions == nil {
		// A work queue stops replacing pods after the first success.
		if succeeded > 0 {
			return false
		}
	} else {
		reserve = min(reserve, int64(*spec.Completions)-succeeded)
	}
	if active > reserve || failed+reserve > budget {
		return false
	}
	if spec.CompletionMode == nil || *spec.CompletionMode == batchv1.NonIndexedCompletion {
		return spec.BackoffLimitPerIndex == nil
	}
	// Once an index has finished, a parallel job's aggregate counts
	// cannot prove this particular index is still wanted.
	if *spec.CompletionMode != batchv1.IndexedCompletion || spec.Completions == nil ||
		succeeded != 0 || status.CompletedIndexes != "" || (status.FailedIndexes != nil && *status.FailedIndexes != "") {
		return false
	}
	index, err := strconv.ParseInt(pod.Annotations[batchv1.JobCompletionIndexAnnotation], 10, 32)
	if err != nil || index < 0 || index >= int64(*spec.Completions) {
		return false
	}
	if limit := spec.BackoffLimitPerIndex; limit != nil {
		prior, err := strconv.ParseInt(pod.Annotations[batchv1.JobIndexFailureCountAnnotation], 10, 32)
		return err == nil && prior >= 0 && prior < int64(*limit)
	}
	return true
}
