// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Which group and namespace restores the restored-pod watch acts on
// (restored_watch.go). A lone restore is on its own node's record
// (restore_trust.go); a rank of a group or namespace restore may run on
// any node, so the agent that drove the restore writes, for each pod it
// restored, a watch entry: one ConfigMap per restored pod in nvsnap's own
// namespace, which only agents write.
//
// The invariant: every restored instance with a published route is
// watched for as long as the route exists. So the entries are per
// restored pod, never per capture. One capture is restored into many
// instances (namespaces); when the watch read the capture's record
// (restoredPods, the last restore's pods), a second restore of the same
// capture replaced the first's pods there, and the first instance's
// engine was no longer checked while its route stayed (pass-16 review).
// The capture's record also outlives no instance: a recapture rewrites
// it, and retirement deletes it, while instances restored from it run on.
//
//   - A restore only creates or rewrites the entries of its own pods,
//     before their routes are written (or, a rank registered before its
//     restore, before the restore is declared done) and before the pods
//     are marked restored; never another pod's.
//   - An entry is removed only once its pod is gone: by the sweep of the
//     pod's node (sweepRestoredWatches), past restoredWatchGrace, or of
//     any node once the pod's node is gone. A pod whose engine died has
//     its route withdrawn and is deleted (failRestored), then its entry
//     goes.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// restoredWatchPrefix names a watch entry: the prefix and a hash of
	// its pod's UID. Not criuGroupConfigMapPrefix: the record sweeps
	// never read an entry as a record.
	restoredWatchPrefix = "nvsnap-restored-pod-"
	// restoredWatchComponent labels the entries, for the sweep's list.
	restoredWatchComponent = "nvsnap-restored-pod"
	// restoredWatchGrace spares an entry younger than this from its own
	// node's sweep: its pod existed before its restore wrote it, so an
	// entry this old has a pod that the sweep's earlier pod list shows,
	// unless the pod is gone.
	restoredWatchGrace = 10 * time.Minute
)

// restoredWatch is a restored pod's watch entry.
type restoredWatch struct {
	uid       types.UID
	record    string // the group or namespace record its restore ran under
	container string // the container restored
	namespace string
	pod       string
	node      string
	// instance is every pod of its restore, "UID/container" in slot
	// order, comma-separated; the first one's agent decides for all.
	instance string
	at       time.Time
}

// restoredWatchName is the entry name of pod uid.
func restoredWatchName(uid types.UID) string {
	h := sha256.Sum256([]byte(uid))
	return restoredWatchPrefix + hex.EncodeToString(h[:16])
}

// recordRestoredWatches writes the watch entries of pods, every pod of one
// restore under record key, in slot order: each pod's own entry only,
// created or, for a pod a restore of the same attempt recorded already,
// rewritten. Retried within groupRecordRetry; the first error that
// outlasts it is returned, and the caller does not route to the restore.
func (c *criuAutoRestorer) recordRestoredWatches(ctx context.Context, key string, pods []*corev1.Pod) error {
	if key == "" || len(pods) == 0 {
		return errors.New("a restored pod's watch entry needs its record and its pods")
	}
	members := make([]string, len(pods))
	for i, p := range pods {
		if p.UID == "" {
			return errors.New("a restored pod's watch entry needs its pod's UID")
		}
		members[i] = string(p.UID) + "/" + p.Annotations[webhook.CRIURestoreContainerAnnotation]
	}
	instance := strings.Join(members, ",")
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	at := time.Now().UTC().Format(time.RFC3339)
	for _, p := range pods {
		data := map[string]string{
			"uid": string(p.UID), "record": key, "container": p.Annotations[webhook.CRIURestoreContainerAnnotation],
			"namespace": p.Namespace, "pod": p.Name, "node": p.Spec.NodeName, "instance": instance, "at": at,
		}
		name := restoredWatchName(p.UID)
		err := retryUntil(ctx, groupRecordRetry.first, groupRecordRetry.most, groupRecordRetry.total, func() (bool, error) {
			wctx, cancel := context.WithTimeout(ctx, groupRecordWriteTimeout)
			defer cancel()
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app.kubernetes.io/component": restoredWatchComponent}}, Data: data}
			_, err := cms.Create(wctx, cm, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				// The entry of the same pod (its name hashes the UID): a
				// retry, or another driver of the same restore.
				var cur *corev1.ConfigMap
				if cur, err = cms.Get(wctx, name, metav1.GetOptions{}); err == nil {
					cur.Data = data
					_, err = cms.Update(wctx, cur, metav1.UpdateOptions{})
				}
			}
			return err == nil, err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// restoredWatchOf returns pod uid's watch entry, false when it has none.
func (c *criuAutoRestorer) restoredWatchOf(ctx context.Context, uid types.UID) (restoredWatch, bool, error) {
	if uid == "" {
		return restoredWatch{}, false, nil
	}
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, restoredWatchName(uid), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return restoredWatch{}, false, nil
	}
	if err != nil {
		return restoredWatch{}, false, err
	}
	w := watchFrom(cm)
	if w.uid != uid || w.record == "" || w.container == "" {
		return restoredWatch{}, false, nil
	}
	return w, true, nil
}

func watchFrom(cm *corev1.ConfigMap) restoredWatch {
	d := cm.Data
	w := restoredWatch{uid: types.UID(d["uid"]), record: d["record"], container: d["container"], namespace: d["namespace"],
		pod: d["pod"], node: d["node"], instance: d["instance"]}
	w.at, _ = time.Parse(time.RFC3339, d["at"])
	return w
}

// sweepRestoredWatches removes the watch entries of pods gone: those of
// this node's pods not among pods (this node's pods, listed before the
// entries) once past restoredWatchGrace, and those of any node that no
// longer exists. Each delete is bound to the entry read (UID and
// resourceVersion).
func (c *criuAutoRestorer) sweepRestoredWatches(ctx context.Context, pods []corev1.Pod, now time.Time) {
	node := c.a.config.NodeName
	onNode := make(map[types.UID]bool, len(pods))
	for i := range pods {
		onNode[pods[i].UID] = true
	}
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	list, err := cms.List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/component=" + restoredWatchComponent})
	if err != nil {
		c.a.log.WithError(err).Warn("restored-pod watch: cannot list the watch entries; sweeping none this time")
		return
	}
	nodeGone := map[string]bool{}
	for i := range list.Items {
		cm := &list.Items[i]
		if !strings.HasPrefix(cm.Name, restoredWatchPrefix) {
			continue
		}
		w := watchFrom(cm)
		gone := false
		switch {
		case w.node == node && node != "":
			// Unparsable times count as old: an entry is never kept for
			// good.
			gone = !onNode[w.uid] && (w.at.IsZero() || now.Sub(w.at) >= restoredWatchGrace)
		case w.node != "":
			g, seen := nodeGone[w.node]
			if !seen {
				_, nerr := c.a.kubeClient.CoreV1().Nodes().Get(ctx, w.node, metav1.GetOptions{})
				g = apierrors.IsNotFound(nerr)
				nodeGone[w.node] = g
			}
			gone = g
		default:
			// No node recorded: gone once its pod is (not found, or
			// another pod of the name).
			p, perr := c.a.kubeClient.CoreV1().Pods(w.namespace).Get(ctx, w.pod, metav1.GetOptions{})
			gone = apierrors.IsNotFound(perr) || (perr == nil && p.UID != w.uid)
		}
		if !gone {
			continue
		}
		uid, rv := cm.UID, cm.ResourceVersion
		if err := cms.Delete(ctx, cm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}}); err != nil &&
			!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			c.a.log.WithError(err).WithField("pod", w.namespace+"/"+w.pod).Warn("restored-pod watch: cannot remove the watch entry of a pod gone; trying on the next sweep")
		}
	}
}
