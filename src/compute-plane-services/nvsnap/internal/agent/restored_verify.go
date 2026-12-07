// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A capture is verified by restoring it, but restored processes are not a
// served engine: an engine can restore and never finish a step, or restore
// and register where no frontend looks (its frontends, Ready, list no
// model). So a capture being verified becomes complete only once its
// restore serves real requests (restored_requests.go): every pod the
// restore made is Ready, and through every edge pod of the namespace
// /v1/models lists a model and a batch of completions returns text. It
// passes as soon as that holds. Its restore fails when that has not held
// restoredRequestDeadline after every restored pod became Ready, or when a
// pod is not Ready restoredServeDeadline after its restore.
//
// An edge that speaks no OpenAI-compatible API cannot be asked: such a
// restore is verified by readiness alone, every restored pod Ready for
// restoredReadyHeldFor, and counted as not request-verified (reason
// "readiness-only" on the verified capture outcome).
//
// A verified capture whose restores have failed (recordFailure) is kept
// until they fail criuGroupMaxRestoreFailures times; a restore of it that
// serves the same way clears its count. A namespace restore (v2) of a
// verified capture is checked the same way, so its namespace never sits
// behind a restore that does not serve.

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// restoredServeDeadline bounds, from its restore, how long a restored
	// pod may take to become Ready.
	restoredServeDeadline = 20 * time.Minute
	// restoredRequestDeadline bounds, from when every restored pod is
	// Ready, how long the restore may take to serve requests. A restored
	// engine is warm and is Ready within seconds of its restore
	// (restoredToReadySeconds 0-3 s; dsv24: Ready 1 s after the restore),
	// its connections re-established before its readiness gate opens; the
	// only waits left are a frontend discovering re-registered workers
	// (seconds) and a first request's lazy setup. Three minutes is tens of
	// times that, room for a few attempts at verifyRequestTimeout, and
	// keeps the decision to fall back to a cold start well inside the
	// 5-minute target for it.
	restoredRequestDeadline = 3 * time.Minute
	// restoredReadyHeldFor is how long every restored pod must stay Ready
	// to verify a restore whose edge speaks no OpenAI-compatible API, the
	// only case without requests: longer than a hung engine takes to drop
	// its readiness or give up on its step and exit (vLLM: 300 s), the
	// only sign of a hang readiness gives.
	restoredReadyHeldFor = 6 * time.Minute

	// verifiedByRequests and verifiedByReadiness say how a restore was
	// found serving; verifiedByReadiness is the verified outcome's reason.
	verifiedByRequests  = "requests"
	verifiedByReadiness = "readiness-only"
)

// restoredRequestMinTrying is the least an agent tries requests before
// failing a restore, however long its pods have been Ready: an agent that
// comes to a restore late (restarted) does not fail it on one attempt.
var restoredRequestMinTrying = time.Minute

// considerVerify verifies the capture a restored pod is being verified
// from, or fails its restore; for a verified capture with failed restores,
// it clears their count once this restore has served. Only the first pod
// the record names acts, so the agents of a group's nodes do not both
// decide.
func (c *criuAutoRestorer) considerVerify(ctx context.Context, pod *corev1.Pod, ref restoredRef) {
	key := ref.group
	if key == "" {
		key = pod.Annotations[webhook.CRIUGroupAnnotation]
	}
	if key == "" {
		return
	}
	log := c.a.log.WithFields(map[string]interface{}{"pod": pod.Namespace + "/" + pod.Name, "criuGroup": key})
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		return
	}
	verifying := cm.Data["state"] == criuGroupStateVerifying
	// A namespace restore (v2) of a verified capture is checked too: its
	// namespace must not sit behind a restore that does not serve.
	nsRestore := strings.HasPrefix(key, nscapture.RecordKeyPrefix)
	if !verifying && (cm.Data["state"] != criuGroupStateComplete || (cm.Data[groupRestoreFailuresKey] == "" && !nsRestore)) {
		return
	}
	pinned := cm.Data[groupRestoredPodsKey]
	uids := restoredPodUIDs(pinned)
	if len(uids) == 0 || uids[0] != pod.UID {
		return
	}
	// A restore found serving is not asked again (every event would send
	// another batch); the memo skips only the requests, the record is
	// still updated below.
	memo := "served|" + key + "|" + pinned
	var (
		served  bool
		by, why string
	)
	if v, ok := c.servedRestores.Load(memo); ok {
		served, by = true, v.(string)
	} else {
		served, by, why = c.restoreServing(ctx, pod, ref, uids, log)
		if served {
			c.servedRestores.Store(memo, by)
		}
	}
	switch {
	case served && !verifying && cm.Data[groupRestoreFailuresKey] != "":
		if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
			if d["state"] != criuGroupStateComplete || d[groupRestoredPodsKey] != pinned || d[groupRestoreFailuresKey] == "" {
				return false
			}
			delete(d, groupRestoreFailuresKey)
			delete(d, groupLastRestoreFailureKey)
			return true
		}); err != nil {
			log.WithError(err).Warn("CRIU restore: cannot clear the capture's failed restores; it is tried again on a later event")
			return
		}
		log.WithField("verifiedBy", by).Info("CRIU restore: the restored pods served; the capture's earlier failed restores are cleared")
	case !verifying && nsRestore && why != "":
		// A namespace restore of a verified capture that never served:
		// its session ends cold; the capture keeps its failure budget
		// (endNamespaceRestore).
		c.failRestored(ctx, pod, ref, fmt.Errorf("the restored engine never served: %s", why))
	case !verifying:
		// A verified capture is not failed for a slow restore: the
		// restored-pod watch fails an engine that dies.
	case served:
		if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
			if d["state"] != criuGroupStateVerifying || d[groupRestoredPodsKey] != pinned {
				return false // another restore or capture took the record over
			}
			d["state"], d["verifiedAt"] = criuGroupStateComplete, time.Now().UTC().Format(time.RFC3339)
			delete(d, "sourceNamespace")
			return true
		}); err != nil {
			log.WithError(err).Warn("CRIU restore: cannot record the capture verified; it is tried again on a later event")
			return
		}
		log.WithField("verifiedBy", by).Info("CRIU restore: the restored pods served; their capture is verified")
		c.observeVerify(ctx, key, pod, cm.Data, true, by, "", log)
	case why != "":
		c.observeVerify(ctx, key, pod, cm.Data, false, "", why, log)
		c.failRestored(ctx, pod, ref, fmt.Errorf("the restored engine never served: %s", why))
	}
}

// restoreServing decides whether the restore of uids, whose first pod is
// pod, serves: served, with how it was found serving (verifiedBy*); or
// why it failed; or neither while it may still serve, while a pod of it is
// gone (deleted, not failed: the capture stays to be verified by the
// namespace's next restore), or while its pods cannot be read. Once every
// restored pod is Ready it sends requests until they succeed or the
// deadline has passed, re-reading the pods between attempts.
func (c *criuAutoRestorer) restoreServing(ctx context.Context, pod *corev1.Pod, ref restoredRef, uids []types.UID, log *logrus.Entry) (served bool, by, failure string) {
	pods, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		log.WithError(err).Warn("CRIU restore: cannot list the restored pods; their capture is verified on a later event")
		return false, "", ""
	}
	ready, readyAt, why := restoreReady(pods.Items, uids, time.Now())
	if why != "" || !ready {
		return false, "", why
	}
	hc, release := c.verifyClient(ctx, pod, ref.container, log)
	defer release()
	gpu := 0
	for _, p := range restoredPods(pods.Items, uids) {
		if nscapture.IsGPUPod(p) {
			gpu++
		}
	}
	batch := verifyBatch(gpu)
	deadline := func(readyAt time.Time) time.Time {
		return maxTime(readyAt.Add(restoredRequestDeadline), time.Now().Add(restoredRequestMinTrying))
	}
	end, wait := deadline(readyAt), verifyBackoff
	for attempt := 1; ; attempt++ {
		edge, known := c.verifyEdge(ctx, pod.Namespace, pods.Items, uids)
		r := checkServing(ctx, hc, edge, batch)
		fields := logrus.Fields{"attempt": attempt, "edge": len(edge), "edgeKnown": known, "batch": batch}
		switch {
		case r.failure == "" && len(r.served) > 0 && (len(r.noAPI) == 0 || !known):
			// With the edge unknown every pod is asked; the pods that speak
			// no API are workers behind the ones that served.
			log.WithFields(fields).WithField("servedBy", strings.Join(r.served, ",")).
				Info("CRIU restore: every edge pod served real requests")
			return true, verifiedByRequests, ""
		case r.failure == "":
			// An edge pod speaks no API: readiness alone decides.
			if _, logged := c.servedRestores.LoadOrStore("noapi|"+string(uids[0])+"|"+readyAt.String(), ""); !logged {
				log.WithFields(fields).WithFields(logrus.Fields{"noAPI": strings.Join(r.noAPI, ","), "readyFor": restoredReadyHeldFor.String()}).
					Warn("CRIU restore: an edge pod speaks no OpenAI-compatible API; the restore is verified by its pods staying Ready, not by requests")
			}
			if time.Since(readyAt) >= restoredReadyHeldFor {
				return true, verifiedByReadiness, ""
			}
			return false, "", "" // a later event decides
		}
		if !time.Now().Before(end) {
			return false, "", fmt.Sprintf("not serving %s after every restored pod became Ready (%d attempts): %s",
				time.Since(readyAt).Truncate(time.Second), attempt, r.failure)
		}
		log.WithFields(fields).WithField("reason", r.failure).Info("CRIU restore: the restored pods do not serve requests yet; asking again")
		select {
		case <-ctx.Done():
			return false, "", ""
		case <-time.After(wait):
		}
		wait = min(2*wait, verifyBackoffMax)
		if pods, err = c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{}); err != nil {
			return false, "", ""
		}
		var nowReadyAt time.Time
		if ready, nowReadyAt, why = restoreReady(pods.Items, uids, time.Now()); why != "" || !ready {
			return false, "", why
		}
		if !nowReadyAt.Equal(readyAt) {
			// A pod dropped its readiness and regained it: count anew.
			readyAt, end = nowReadyAt, deadline(nowReadyAt)
		}
	}
}

// verifyEdge returns the restored pods (uids among pods) that are the
// namespace's edge: those its edge source selects (nscapture.Config.Edge,
// as for a capture's members); all of them, with known false, when it
// selects none. Pods the restore did not make are never asked: in a
// namespace that holds more than one instance they are another's.
func (c *criuAutoRestorer) verifyEdge(ctx context.Context, ns string, pods []corev1.Pod, uids []types.UID) ([]*corev1.Pod, bool) {
	cfg := c.a.config.NamespaceCapture.nsConfig()
	var svcs []corev1.Service
	if l, err := c.a.kubeClient.CoreV1().Services(ns).List(ctx, metav1.ListOptions{}); err == nil {
		svcs = l.Items
	}
	return cfg.Edge(restoredPods(pods, uids), pods, svcs)
}

// verifyClient is the HTTP client the requests go out by: from the network
// namespace of pod (a restored member of the namespace, on this node), so
// that they take the path the namespace's own pods take to its edge, under
// its network policies, whether or not the agent runs on the host
// network; from the agent's own network when that namespace cannot be
// entered.
func (c *criuAutoRestorer) verifyClient(ctx context.Context, pod *corev1.Pod, container string, log *logrus.Entry) (*http.Client, func()) {
	tr := &http.Transport{MaxIdleConnsPerHost: verifyBatchMax, DisableCompression: true}
	release := func() {}
	if dial, rel, err := c.a.podNetnsDialer(ctx, pod, container); err == nil {
		tr.DialContext, release = dial, rel
	} else {
		log.WithError(err).Debug("CRIU restore: cannot enter the restored pod's network namespace; requests go from the agent's network")
		tr.DialContext = (&net.Dialer{Timeout: verifyModelsTimeout}).DialContext
	}
	return &http.Client{Transport: tr}, func() { tr.CloseIdleConnections(); release() }
}

// restoreReady reports whether every pod of uids among pods is Ready, and
// since when the last of them is; else why its restore failed (a pod not
// Ready restoredServeDeadline after its restore), or "" while it may still
// become Ready or while a pod of it is gone.
func restoreReady(pods []corev1.Pod, uids []types.UID, now time.Time) (ready bool, since time.Time, failure string) {
	byUID := make(map[types.UID]*corev1.Pod, len(pods))
	for i := range pods {
		byUID[pods[i].UID] = &pods[i]
	}
	// A pod gone first: the rest of an instance missing a pod cannot
	// serve, which says nothing about the capture.
	for _, uid := range uids {
		if p := byUID[uid]; p == nil || p.DeletionTimestamp != nil {
			return false, time.Time{}, ""
		}
	}
	ready = true
	for _, uid := range uids {
		p := byUID[uid]
		if s := readySince(p); !s.IsZero() {
			since = maxTime(since, s)
			continue
		}
		ready = false
		if at := restoredAt(p); !at.IsZero() && now.Sub(at.Time) >= restoredServeDeadline {
			return false, time.Time{}, fmt.Sprintf("pod %s was not Ready within %s of its restore", p.Name, restoredServeDeadline)
		}
	}
	if !ready {
		return false, time.Time{}, ""
	}
	return true, since, ""
}

// restoredPods returns the pods of uids among pods.
func restoredPods(pods []corev1.Pod, uids []types.UID) []*corev1.Pod {
	want := make(map[types.UID]bool, len(uids))
	for _, u := range uids {
		want[u] = true
	}
	var out []*corev1.Pod
	for i := range pods {
		if want[pods[i].UID] {
			out = append(out, &pods[i])
		}
	}
	return out
}

// readySince returns when pod last became Ready, or zero when it is not.
func readySince(pod *corev1.Pod) time.Time {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			if c.Status == corev1.ConditionTrue {
				return c.LastTransitionTime.Time
			}
			return time.Time{}
		}
	}
	return time.Time{}
}

// restoredPodUIDs returns the pods of a groupRestoredPodsKey value, in its
// order.
func restoredPodUIDs(v string) []types.UID {
	var out []types.UID
	for _, e := range strings.Split(v, ",") {
		if u, _, ok := strings.Cut(e, "/"); ok && u != "" {
			out = append(out, types.UID(u))
		}
	}
	return out
}
