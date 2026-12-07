// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A restored pod's container keeps the placeholder's shell as its pid 1,
// and the webhook removed its liveness probe, so the kubelet would not
// notice the restored engine dying: the pod would stay Running and never
// Ready. The agent watches its node's restored pods instead. When nothing
// but the placeholder's shell is left in the container, or the container
// restarted (the shell came back without the engine), the restore failed:
// its checkpoints are blocked and its pods deleted, so their replacements
// start fresh.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// placeholderComms are the processes of an idle placeholder: nvsnap-idle
// and its children, or the shell loop of placeholders admitted before it.
var placeholderComms = map[string]bool{"nvsnap-idle": true, "sh": true, "sleep": true}

// restoredRef is what the agent restored into a pod, from its own records
// (restore_trust.go), never from the pod's annotations: a lone restore's
// checkpoint, or a group restore's record key.
type restoredRef struct {
	container  string
	checkpoint string // a lone restore
	group      string // a rank of a group restore
	// failed: a lone restore whose failure is recorded already, its
	// placeholder not yet disposed of (restoreRecord.Failed).
	failed bool
}

// restoredBy returns what the agent restored into pod, or false when it
// restored nothing there, whatever the pod's annotations say.
func (c *criuAutoRestorer) restoredBy(ctx context.Context, pod *corev1.Pod) (restoredRef, bool, error) {
	if rec, ok := c.restoredRecordOf(pod.UID); ok {
		return restoredRef{container: rec.Container, checkpoint: rec.Checkpoint, failed: rec.Failed}, true, nil
	}
	key := pod.Annotations[webhook.CRIUGroupAnnotation]
	if key == "" || (!isGroupPlaceholder(pod) && pod.Annotations[nscapture.SessionAnnotation] != key) {
		return restoredRef{}, false, nil
	}
	container, err := c.groupRestoredContainer(ctx, key, pod.UID)
	if err != nil || container == "" {
		return restoredRef{}, false, err
	}
	return restoredRef{container: container, group: key}, true, nil
}

// considerRestored checks a restored pod's engine.
func (c *criuAutoRestorer) considerRestored(ctx context.Context, pod *corev1.Pod) {
	if pod.Annotations[webhook.CRIURestoredAnnotation] == "" || coldStarted(pod) || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return
	}
	if _, busy := c.attempted.LoadOrStore("watch/"+string(pod.UID), struct{}{}); busy {
		return
	}
	go func() {
		defer c.attempted.Delete("watch/" + string(pod.UID))
		ref, ok, err := c.restoredBy(ctx, pod)
		if err != nil {
			c.a.log.WithError(err).WithField("pod", pod.Namespace+"/"+pod.Name).Warn("CRIU restore: cannot read the restore record; the engine is checked again on the pod's next event")
			return
		}
		if !ok {
			return // not a restore of this agent's: nothing to watch
		}
		if ref.group == "" && ref.failed {
			// Its failure is recorded; only its disposal is left, whatever
			// the engine probe would say now.
			c.failRestored(ctx, pod, ref, errors.New("the restored engine died; disposing of its placeholder again"))
			return
		}
		reason, sure := c.restoredEngineGone(ctx, pod, ref.container)
		if reason == "" {
			c.goneSince.Delete(pod.UID)
			// Its own goroutine: verifying sends requests and may retry
			// for minutes, while this watch keeps checking the engine.
			if _, busy := c.attempted.LoadOrStore("verify/"+string(pod.UID), struct{}{}); !busy {
				go func() {
					defer c.attempted.Delete("verify/" + string(pod.UID))
					c.considerVerify(ctx, pod, ref)
				}()
			}
			return
		}
		if !sure {
			// Seen once is not enough: act on it only when it holds a
			// while later.
			first, seen := c.goneSince.LoadOrStore(pod.UID, time.Now())
			if !seen || time.Since(first.(time.Time)) < restoredGoneConfirm {
				return
			}
		}
		c.goneSince.Delete(pod.UID)
		c.failRestored(ctx, pod, ref, restoredGoneCause(reason, sure))
	}()
}

// restoredGoneConfirm is how long an engine must stay gone before its pod
// is ended.
const restoredGoneConfirm = time.Minute

// restoredEngineGone returns why the pod's restored engine is gone, or ""
// while it runs or when that cannot be told; sure when no second look is
// needed (the container restarted).
func (c *criuAutoRestorer) restoredEngineGone(ctx context.Context, pod *corev1.Pod, container string) (reason string, sure bool) {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == container && cs.RestartCount > 0 && cs.LastTerminationState.Terminated != nil &&
			cs.LastTerminationState.Terminated.FinishedAt.After(restoredAt(pod).Time) {
			return fmt.Sprintf("container %s restarted after the restore", container), true
		}
	}
	info, err := c.a.runtime.FindContainerByPod(ctx, pod.Namespace, pod.Name, container)
	if err != nil || info == nil || info.PID == 0 {
		return "", false
	}
	procBase := "/proc"
	if _, err := os.Stat("/host/proc"); err == nil {
		procBase = "/host/proc"
	}
	if root, ok := c.restoredRootOf(info.ID); ok {
		// The engine is the restored tree: its root ended, the engine is
		// gone, whatever else of the pod holds a GPU.
		if processEnded(procBase, root.PID, root.Start) {
			return fmt.Sprintf("the restored process tree's root (pid %d) has ended", root.PID), true
		}
		return "", false
	}
	if !onlyPlaceholderLeft(procBase, int(info.PID)) {
		return "", false
	}
	// No record of the restored root (a restore by an agent before this
	// one): a GPU process of the pod anywhere (the restored tree may hang
	// off another parent) means the engine runs.
	if gpuPID, err := c.a.gpuProcessInSamePidNS(ctx, procBase, int(info.PID)); err != nil || gpuPID != 0 {
		return "", false
	}
	return "only the placeholder's shell runs in container " + container + " and it has no GPU process", false
}

func restoredAt(pod *corev1.Pod) (t metav1.Time) {
	_ = t.UnmarshalQueryParameter(pod.Annotations[webhook.CRIURestoredAnnotation])
	return t
}

// onlyPlaceholderLeft reports whether the container whose pid 1 is hostPID
// runs nothing but the placeholder's shell and its sleeps.
func onlyPlaceholderLeft(procBase string, hostPID int) bool {
	tree := processTree(procBase, hostPID)
	if len(tree) == 0 {
		return false
	}
	for _, p := range tree {
		comm, err := os.ReadFile(filepath.Join(procBase, strconv.Itoa(p), "comm"))
		if err != nil {
			continue // exited meanwhile
		}
		if !placeholderComms[strings.TrimSpace(string(comm))] {
			return false
		}
	}
	return true
}

// failRestored ends a restored pod whose engine died: a lone pod, or every
// pod of its group. What it blocks comes from the agent's record of the
// restore (ref), not from the pod.
func (c *criuAutoRestorer) failRestored(ctx context.Context, pod *corev1.Pod, ref restoredRef, cause error) {
	ctx = context.WithoutCancel(ctx)
	if ref.group == "" && ref.failed {
		// Recorded already: only the disposal is left to do.
		c.disposeFailedRestored(ctx, pod, ref, c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "checkpoint": ref.checkpoint}))
		return
	}
	// The GPUs first: a pod deleted after a GPU fault (an eviction) still
	// has its fault named and kept off the capture's count.
	cause = c.a.onPodGPUFault(ctx, pod, probedContainer(pod), cause, logrus.NewEntry(c.a.log))
	if onFaultyGPU(cause) == nil {
		if down, err := c.restoreWindingDown(ctx, pod, ref.group); err != nil || down {
			c.a.log.WithError(err).WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "record": ref.group, "cause": cause.Error()}).
				Info("CRIU restore: the restore is being taken down (a pod of it or its namespace is being deleted) or cannot be read; no failure is recorded")
			return
		}
	}
	if strings.HasPrefix(ref.group, nscapture.RecordKeyPrefix) {
		c.endNamespaceRestore(ctx, pod, ref.group, cause, c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "record": ref.group}))
		return
	}
	if ref.group != "" {
		c.endGroup(ctx, pod, ref.group, true, true, cause, c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "criuGroup": ref.group}))
		return
	}
	id := ref.checkpoint
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "checkpoint": id})
	// Only a record of this checkpoint is touched (recordFailure).
	if fault := onFaultyGPU(cause); fault != nil {
		log.WithError(cause).Warn("CRIU restore failed after it ran, on a faulty GPU; it is not counted against the checkpoint, and the pod is deleted so its replacement restores again")
		if key := pod.Annotations[webhook.CRIUGroupAnnotation]; key != "" {
			if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool { return recordGPUFault(d, id, fault) }); err != nil && !apierrors.IsNotFound(err) {
				log.WithError(err).Warn("CRIU restore: cannot update the group record")
			}
		}
	} else if c.failedRestoreBlocks(ctx, pod.Annotations[webhook.CRIUGroupAnnotation], id, cause, log) {
		log.WithError(cause).Error("CRIU restore failed after it ran; blocking the checkpoint and deleting the pod so its replacement starts fresh")
		if err := c.markFailed(ctx, id, cause); err != nil {
			log.WithError(err).Error("CRIU restore: could not block the checkpoint")
		}
	} else {
		log.WithError(cause).Error("CRIU restore failed after it ran; its capture was verified, so it is kept and the replacement restores from it again")
	}
	c.disposeFailedRestored(ctx, pod, ref, log)
}

// disposeFailedRestored disposes of the placeholder of a lone restore
// whose engine died, its failure recorded, and then drops the restore's
// record. A placeholder not settled (it could not be read or deleted)
// keeps its record, marked failed, so a later event or the next agent
// retries the disposal without recording the failure again.
func (c *criuAutoRestorer) disposeFailedRestored(ctx context.Context, pod *corev1.Pod, ref restoredRef, log *logrus.Entry) {
	container := ref.container
	if container == "" {
		container = pod.Annotations[webhook.CRIURestoreContainerAnnotation]
	}
	if !c.a.disposeFailedPlaceholder(ctx, pod.Namespace, pod.Name, pod.UID, container, log) {
		if rec, ok := c.restoredRecordOf(pod.UID); ok && !rec.Failed {
			rec.Failed = true
			if err := c.recordRestore(pod.UID, rec); err != nil {
				log.WithError(err).Error("CRIU restore: cannot mark the restore record failed; the failure may be recorded again")
			}
		}
		log.Warn("CRIU restore: the failed placeholder is not disposed of yet; its record is kept, and the disposal is tried again on its next event")
		return
	}
	// Dropped after: an agent that stops before the pod is marked or gone
	// finds the record, and the dead engine, again.
	c.dropRestoreRecord(pod.UID)
}

// engineDiedError is the cause of a restore failed because its restored
// engine surely died (its container restarted, or the restored tree's
// root ended): the one failure that fails a capture on probation
// (recordFailure). A request that went unanswered is not one.
type engineDiedError struct{ error }

func (e engineDiedError) Unwrap() error { return e.error }

// engineDied reports whether cause is a restored engine's sure death.
func engineDied(cause error) bool {
	var e engineDiedError
	return errors.As(cause, &e)
}

// restoredGoneCause is the failure of a restore whose engine the watch
// found gone for reason.
func restoredGoneCause(reason string, sure bool) error {
	err := fmt.Errorf("the restored engine is gone: %s", reason)
	if sure {
		return engineDiedError{err}
	}
	return err
}

// restoreWindingDown reports whether the restore pod is of (record key,
// "" for a lone restore) is being taken down rather than failing: its
// namespace terminating, or the pod, a pod of its session or group, or a
// pod its restore made (the record's restored pods, when they include
// pod) being deleted or gone. A scale-down deletes the ranks of an
// instance one by one; a rank whose peer went first dies of it, which
// says nothing of the capture. An error: the pods or the namespace could
// not be read, and nothing is decided now.
func (c *criuAutoRestorer) restoreWindingDown(ctx context.Context, pod *corev1.Pod, key string) (bool, error) {
	ns, err := c.a.kubeClient.CoreV1().Namespaces().Get(ctx, pod.Namespace, metav1.GetOptions{})
	switch {
	case err == nil && (ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating):
		return true, nil
	case err != nil && !apierrors.IsNotFound(err):
		return false, err
	}
	pods, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, err
	}
	byUID := make(map[types.UID]*corev1.Pod, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		byUID[p.UID] = p
		if p.DeletionTimestamp == nil {
			continue
		}
		if p.UID == pod.UID || (key != "" && (p.Annotations[nscapture.SessionAnnotation] == key || p.Annotations[webhook.CRIUGroupAnnotation] == key)) {
			return true, nil
		}
	}
	if key == "" {
		return false, nil
	}
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		return false, nil // no record to read the restore's pods from: the failure path decides
	}
	pinned := restoredPodUIDs(cm.Data[groupRestoredPodsKey])
	if !slices.Contains(pinned, pod.UID) {
		return false, nil
	}
	for _, u := range pinned {
		if p := byUID[u]; p == nil || p.DeletionTimestamp != nil {
			return true, nil
		}
	}
	return false, nil
}
