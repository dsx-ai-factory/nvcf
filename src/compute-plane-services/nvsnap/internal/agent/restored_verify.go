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
// passes as soon as that holds. Its restore fails only on a definite
// failure still seen restoredRequestDeadline after every restored pod
// became Ready (and two attempts have been made), or when a pod is not
// Ready restoredServeDeadline after its restore. An edge that is busy
// (429, 503, a request past its timeout: a full queue under customer
// traffic) while every pod stays Ready never fails it: once the pods have
// held Ready restoredReadyHeldFor it passes on readiness (busy). An agent
// shutting down decides nothing.
//
// A pass is recorded on the record (groupServedRestoreKey), so an agent
// that restarts neither asks that restore again nor holds it to
// restoredServeDeadline. It is watched on: the capture is on probation for
// verifyProbation (a restore of it whose engine surely dies then fails the
// capture as if it were still being verified, recordFailure), and the
// edge is asked again once, verifyReaskAfter after the pass, as patiently
// as the verify asks, to measure and log: it never ends the restore.
//
// An edge that cannot be asked is verified by readiness alone, every
// restored pod Ready for restoredReadyHeldFor, and counted apart (the
// verified outcome's reason): one that speaks no OpenAI-compatible API
// (readiness-only), one that asks for credentials (auth), one whose
// models generate nothing (no-generating-model).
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
	"slices"
	"strings"
	"sync"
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
	// restoredReadyHeldFor is how long every restored pod must stay Ready
	// to verify a restore whose edge cannot be asked: longer than a hung
	// engine takes to drop its readiness or give up on its step and exit
	// (vLLM: 300 s), the only sign of a hang readiness gives.
	restoredReadyHeldFor = 6 * time.Minute

	// verifiedByRequests says a restore was found serving by requests; any
	// other way is a readiness reason (readiness*).
	verifiedByRequests = "requests"

	// groupProbationKey is when a capture verified by a restore that
	// served stops being on probation (RFC 3339).
	groupProbationKey = "probationUntil"
	// groupServedRestoreKey names the restore (its groupRestoredPodsKey
	// value) found serving, and groupServedAtKey when (RFC 3339).
	groupServedRestoreKey = "servedRestore"
	groupServedAtKey      = "servedAt"
)

var (
	// restoredRequestDeadline bounds, from when every restored pod is
	// Ready, how long the restore may take to serve requests. A restored
	// engine is warm and is Ready within seconds of its restore
	// (restoredToReadySeconds 0-3 s; dsv24: Ready 1 s after the restore),
	// its connections re-established before its readiness gate opens; the
	// only waits left are a frontend discovering re-registered workers
	// (seconds) and a first request's lazy setup. Three minutes is tens of
	// times that and room for several attempts. A failure is decided by
	// an attempt that starts past it, so the fall-back to a cold start
	// comes within about 4 minutes of Ready, inside its 5-minute target.
	restoredRequestDeadline = 3 * time.Minute
	// restoredRequestMinTrying is the least an agent keeps asking after its
	// first attempt answered, however long the pods have been Ready: an
	// agent that comes to a restore late (restarted) does not fail it on
	// one attempt.
	restoredRequestMinTrying = time.Minute
	// verifyReaskAfter is when, after a pass, the edge is asked again;
	// verifyProbation how long after a pass a failed restore fails the
	// capture outright (recordFailure).
	verifyReaskAfter = 5 * time.Minute
	verifyProbation  = 10 * time.Minute
)

// verifyReachRounds bounds the batches sent on, after the first, while a
// GPU member sampled is not seen reached (reachEngines). A batch is at
// least twice the GPU members; spread over M members at random, one
// member is missed by a batch with probability (1-1/M)^(2M) < e^-2, so by
// all 1+3 batches with less than e^-8 (3 in 10,000). A member missed past
// that is not reached by the spread (a router pinning one engine, a
// worker reached over NATS or RDMA, which shows no inbound TCP data): more
// batches only load the restore. It measures, it does not gate.
const verifyReachRounds = 3

// serveAsk is how restoreServing asks: from, when set, is the earliest
// the deadline is counted from (a re-ask: when it started); a re-ask
// knows the restore served, so it is not held to restoredServeDeadline,
// and measures no engine reach.
type serveAsk struct {
	from  time.Time
	reask bool
}

// serveVerdict is what restoreServing found.
type serveVerdict struct {
	served  bool
	by      string // verifiedByRequests or a readiness reason
	failure string
	reach   engineReach
	at      time.Time // when it was memoized (servedRestores)
}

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
	pinned := cm.Data[groupRestoredPodsKey]
	// A namespace restore (v2) of a verified capture is checked too: its
	// namespace must not sit behind a restore that does not serve.
	nsRestore := strings.HasPrefix(key, nscapture.RecordKeyPrefix)
	if !verifying && (cm.Data["state"] != criuGroupStateComplete || (cm.Data[groupRestoreFailuresKey] == "" && !nsRestore)) {
		c.forgetVerify(key, "")
		return
	}
	c.forgetVerify(key, pinned) // an earlier restore's
	c.sweepVerifyMemo(time.Now())
	uids := restoredPodUIDs(pinned)
	if len(uids) == 0 || uids[0] != pod.UID {
		return
	}
	if !verifying && pinned != "" && cm.Data[groupServedRestoreKey] == pinned {
		// Found serving and recorded (by this agent before a restart, or
		// another): not asked again, nor held to restoredServeDeadline.
		return
	}
	// A restore found serving is not asked again (every event would send
	// another batch); the memo skips only the requests, the record is
	// still updated below.
	memo := "served|" + key + "|" + pinned
	var v serveVerdict
	if m, ok := c.servedRestores.Load(memo); ok {
		v = m.(serveVerdict)
	} else {
		v = c.restoreServing(ctx, pod, key, pinned, uids, serveAsk{}, log)
		if v.served {
			v.at = time.Now()
			c.servedRestores.Store(memo, v)
		}
	}
	if ctx.Err() != nil {
		return // the agent is stopping: nothing is decided
	}
	switch {
	case v.served && !verifying:
		cleared := false
		if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
			if d["state"] != criuGroupStateComplete || d[groupRestoredPodsKey] != pinned || d[groupServedRestoreKey] == pinned {
				return false
			}
			cleared = d[groupRestoreFailuresKey] != ""
			delete(d, groupRestoreFailuresKey)
			delete(d, groupLastRestoreFailureKey)
			d[groupServedRestoreKey], d[groupServedAtKey] = pinned, time.Now().UTC().Format(time.RFC3339)
			return true
		}); err != nil {
			log.WithError(err).Warn("CRIU restore: cannot record that the restored pods served; it is tried again on a later event")
			return
		}
		if cleared {
			log.WithFields(logrus.Fields{"verifiedBy": v.by, "enginesReached": v.reach.String()}).
				Info("CRIU restore: the restored pods served; the capture's earlier failed restores are cleared")
		}
		c.reaskLater(ctx, pod, key, pinned, v, log)
	case !verifying && nsRestore && v.failure != "":
		// A namespace restore of a verified capture that never served:
		// its session ends cold; the capture keeps its failure budget
		// (endNamespaceRestore).
		c.failRestored(ctx, pod, ref, fmt.Errorf("the restored engine never served: %s", v.failure))
	case !verifying:
		// A verified capture is not failed for a slow restore: the
		// restored-pod watch fails an engine that dies.
	case v.served:
		if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
			if d["state"] != criuGroupStateVerifying || d[groupRestoredPodsKey] != pinned {
				return false // another restore or capture took the record over
			}
			now := time.Now().UTC()
			d["state"], d["verifiedAt"] = criuGroupStateComplete, now.Format(time.RFC3339)
			d[groupServedRestoreKey], d[groupServedAtKey] = pinned, now.Format(time.RFC3339)
			if v.by == verifiedByRequests {
				d[groupProbationKey] = now.Add(verifyProbation).Format(time.RFC3339)
			}
			delete(d, "sourceNamespace")
			return true
		}); err != nil {
			log.WithError(err).Warn("CRIU restore: cannot record the capture verified; it is tried again on a later event")
			return
		}
		log.WithFields(logrus.Fields{"verifiedBy": v.by, "enginesReached": v.reach.String()}).
			Info("CRIU restore: the restored pods served; their capture is verified")
		c.observeVerify(ctx, key, pod, cm.Data, v, log)
		c.reaskLater(ctx, pod, key, pinned, v, log)
		c.afterProbation(ctx, key, pinned, func(ctx context.Context) {
			if c.pastProbation != nil {
				c.pastProbation(ctx, key)
			}
		})
	case v.failure != "":
		c.observeVerify(ctx, key, pod, cm.Data, v, log)
		c.failRestored(ctx, pod, ref, fmt.Errorf("the restored engine never served: %s", v.failure))
	}
}

// restoreServing decides whether the restore of uids (record key, its
// restored pods pinned), whose first pod is pod, serves; or why it failed;
// or neither while it may still serve, while a pod of it is gone (deleted,
// not failed: the capture stays to be verified by the namespace's next
// restore), while no edge pod is Ready, while its pods cannot be read, or
// while the agent stops. Once every restored pod is Ready it sends
// requests until they succeed or the deadline has passed (counted from
// when they all became Ready, or ask.from if later), re-reading the pods
// between attempts.
func (c *criuAutoRestorer) restoreServing(ctx context.Context, pod *corev1.Pod, key, pinned string, uids []types.UID, ask serveAsk, log *logrus.Entry) serveVerdict {
	pods, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		log.WithError(err).Warn("CRIU restore: cannot list the restored pods; their capture is verified on a later event")
		return serveVerdict{}
	}
	ready, readyAt, gone, why := restoreReady(pods.Items, uids, time.Now(), ask.reask)
	if gone {
		c.forgetVerify(key, "")
	}
	if why != "" || !ready {
		return serveVerdict{failure: why}
	}
	var gpuPods []*corev1.Pod
	for _, p := range restoredPods(pods.Items, uids) {
		if nscapture.IsGPUPod(p) {
			gpuPods = append(gpuPods, p)
		}
	}
	batch := verifyBatch(len(gpuPods))
	var end time.Time
	wait := verifyBackoff
	for attempt := 1; ; attempt++ {
		started := time.Now()
		edge, known := c.verifyEdge(ctx, pod.Namespace, pods.Items, uids)
		if len(edge) == 0 {
			// An edge pod not Ready is not asked (it may be starting, or a
			// replica the restore did not make): with none Ready, a later
			// event decides.
			log.WithField("attempt", attempt).Info("CRIU restore: no edge pod is Ready; the restore is asked on a later event")
			return serveVerdict{}
		}
		clients, closeClients := c.verifyClients(ctx, pods.Items, uids, log)
		var before map[types.UID][]nscapture.Conn
		if !ask.reask {
			before = c.sampleEngines(ctx, gpuPods)
		}
		r := checkServing(ctx, clients, edge, batch, func(p *corev1.Pod) bool { return slices.Contains(uids, p.UID) }, known)
		fields := logrus.Fields{"attempt": attempt, "edge": len(edge), "edgeKnown": known, "batch": batch, "requests": r.requests}
		if ctx.Err() != nil {
			r.release()
			closeClients()
			return serveVerdict{}
		}
		switch {
		case r.failure == "" && r.busy == "" && len(r.served) > 0 && (len(r.readyOn) == 0 || !known):
			// With the edge unknown every restored pod is asked; those that
			// cannot be asked are workers behind the ones that served.
			var reach engineReach
			if !ask.reask {
				reach = c.reachEngines(ctx, r, gpuPods, pods.Items, before, batch, log)
			}
			r.release()
			closeClients()
			var by []string
			for _, u := range r.served {
				by = append(by, u.pod)
				if len(u.skipped) > 0 {
					log.WithFields(logrus.Fields{"edgePod": u.pod, "generated": strings.Join(u.models, ","), "notGenerating": strings.Join(u.skipped, "; ")}).
						Warn("CRIU restore: listed models did not generate on their first request; the restore is verified through the ones that did")
				}
			}
			log.WithFields(fields).WithFields(logrus.Fields{"servedBy": strings.Join(by, ","), "enginesReached": reach.String()}).
				Info("CRIU restore: every edge pod served real requests")
			return serveVerdict{served: true, by: verifiedByRequests, reach: reach}
		case r.failure == "" && r.busy == "":
			r.release()
			closeClients()
			reason, on := readinessReason(r.readyOn)
			if _, logged := c.servedRestores.LoadOrStore("noapi|"+key+"|"+pinned+"|"+readyAt.String(), serveVerdict{at: time.Now()}); !logged {
				log.WithFields(fields).WithFields(logrus.Fields{"reason": reason, "edgePods": strings.Join(on, ","), "readyFor": restoredReadyHeldFor.String()}).
					Warn("CRIU restore: the edge cannot be asked; the restore is verified by its pods staying Ready, not by requests")
			}
			if time.Since(readyAt) >= restoredReadyHeldFor {
				return serveVerdict{served: true, by: reason}
			}
			return serveVerdict{} // a later event decides
		}
		r.release()
		closeClients()
		if attempt == 1 {
			// Counted from when the first attempt answered: one slow
			// attempt does not use up the agent's own time to ask.
			end = maxTime(maxTime(readyAt, ask.from).Add(restoredRequestDeadline), time.Now().Add(restoredRequestMinTrying))
		}
		why := r.failure
		if why == "" {
			why = r.busy
		}
		switch {
		case attempt < 2 || started.Before(end):
		case r.failure != "" && ask.reask:
			return serveVerdict{failure: fmt.Sprintf("not serving for %s of asking again (%d attempts): %s",
				time.Since(ask.from).Truncate(time.Second), attempt, r.failure)}
		case r.failure != "":
			return serveVerdict{failure: fmt.Sprintf("not serving %s after every restored pod became Ready (%d attempts): %s",
				time.Since(readyAt).Truncate(time.Second), attempt, r.failure)}
		case time.Since(readyAt) >= restoredReadyHeldFor:
			// Only busy: a saturated queue under customer traffic, its pods
			// Ready all along. Not a failed restore; verified by readiness.
			log.WithFields(fields).WithFields(logrus.Fields{"reason": readinessBusy, "busy": why, "readyFor": restoredReadyHeldFor.String()}).
				Warn("CRIU restore: the edge stayed busy (429, 503 or requests past their timeout) with every pod Ready; the restore is verified by readiness, not by requests")
			return serveVerdict{served: true, by: readinessBusy}
		}
		log.WithFields(fields).WithField("reason", why).Info("CRIU restore: the restored pods do not serve requests yet; asking again")
		select {
		case <-ctx.Done():
			return serveVerdict{}
		case <-time.After(wait):
		}
		wait = min(2*wait, verifyBackoffMax)
		if pods, err = c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{}); err != nil {
			return serveVerdict{}
		}
		var nowReadyAt time.Time
		if ready, nowReadyAt, gone, why = restoreReady(pods.Items, uids, time.Now(), ask.reask); why != "" || !ready {
			if gone {
				c.forgetVerify(key, "")
			}
			return serveVerdict{failure: why}
		}
		if !nowReadyAt.Equal(readyAt) {
			// A pod dropped its readiness and regained it: count anew.
			readyAt = nowReadyAt
			end = maxTime(maxTime(readyAt, ask.from).Add(restoredRequestDeadline), time.Now().Add(restoredRequestMinTrying))
		}
	}
}

// readinessReason is the reason a restore whose edge pods could not be
// asked (by reason) is verified by readiness: credentials first, then
// models that generate nothing, then no API; and the pods it names.
func readinessReason(on map[string][]string) (string, []string) {
	for _, r := range []string{readinessAuth, readinessNoGen, readinessNoAPI} {
		if len(on[r]) > 0 {
			return r, on[r]
		}
	}
	return readinessNoAPI, nil
}

// reachEngines measures which GPU members the requests reached, from the
// inbound connections nvsnap samples (before: sampled before the attempt),
// and sends more batches through the edge pods that served while a member
// sampled is not reached: verifyReachRounds more at most, and no more than
// verifyBatchMax completions per edge pod in all.
// It never fails a restore: a worker reached over NATS or RDMA shows no
// inbound TCP data, so it measures, it does not gate.
func (c *criuAutoRestorer) reachEngines(ctx context.Context, r servingCheck, gpuPods []*corev1.Pod, pods []corev1.Pod, before map[types.UID][]nscapture.Conn, batch int, log *logrus.Entry) engineReach {
	peers := map[string]bool{}
	for i := range pods {
		for _, ip := range pods[i].Status.PodIPs {
			peers[ip.IP] = true
		}
		if ip := pods[i].Status.PodIP; ip != "" {
			peers[ip] = true
		}
	}
	reach := engineReach{total: len(gpuPods)}
	reached := map[types.UID]bool{}
	prev := before
	sent := batch
	for round := 0; ; round++ {
		after := c.sampleEngines(ctx, gpuPods)
		missing := 0
		for _, p := range gpuPods {
			if reached[p.UID] {
				continue
			}
			b, okb := prev[p.UID]
			a, oka := after[p.UID]
			switch {
			case !okb || !oka:
			case reachedBetween(b, a, peers):
				reached[p.UID] = true
			default:
				missing++
			}
		}
		if missing == 0 || round >= verifyReachRounds || sent+batch > verifyBatchMax || ctx.Err() != nil {
			break
		}
		for _, u := range r.served {
			if why, _ := sendBatch(ctx, u.hc, u, sent, batch); why != "" {
				log.WithField("reason", why).Warn("CRIU restore: a batch sent on to reach every engine failed; the restore is asked again later")
				missing = 0
			}
		}
		if missing == 0 {
			break
		}
		sent += batch
		prev = after
	}
	for _, p := range gpuPods {
		_, okb := before[p.UID]
		switch {
		case reached[p.UID]:
			reach.reached++
		case !okb:
			reach.unknown++
		}
	}
	return reach
}

// sampleEngines samples the inbound connections of each pod, concurrently;
// a pod whose connections cannot be sampled is left out.
func (c *criuAutoRestorer) sampleEngines(ctx context.Context, pods []*corev1.Pod) map[types.UID][]nscapture.Conn {
	sample := c.engineConns
	if sample == nil {
		sample = c.a.podInboundConns
	}
	out := map[types.UID][]nscapture.Conn{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, p := range pods {
		wg.Add(1)
		go func(p *corev1.Pod) {
			defer wg.Done()
			conns, err := sample(ctx, p)
			if err != nil {
				return
			}
			mu.Lock()
			out[p.UID] = conns
			mu.Unlock()
		}(p)
	}
	wg.Wait()
	return out
}

// reaskLater asks the edge of a restore that served once more,
// verifyReaskAfter later, in the background, as patiently as the verify
// asks (restoreServing). It measures and logs: the namespace serves
// customer traffic by then, and a restore that served is ended only by
// its engine's death (the restored-pod watch), never by requests. Once
// per restore.
func (c *criuAutoRestorer) reaskLater(ctx context.Context, pod *corev1.Pod, key, pinned string, v serveVerdict, log *logrus.Entry) {
	if v.by != verifiedByRequests {
		return
	}
	if _, started := c.servedRestores.LoadOrStore("reask|"+key+"|"+pinned, serveVerdict{at: time.Now()}); started {
		return
	}
	after := verifyReaskAfter
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(after):
		}
		why := c.reask(ctx, pod, key, pinned, after, log)
		if why != "" && ctx.Err() == nil {
			log.WithFields(logrus.Fields{"after": after.String(), "reason": why}).
				Warn("CRIU restore: the restored pods stopped serving requests after they served; not acted on (only an engine's death ends a restore that served)")
		}
		if c.reasked != nil {
			c.reasked(key, why)
		}
	}()
}

// reask asks the edge of the restore pinned on record key again; why it
// does not serve, or "" when it does, when that is not decided (no edge
// pod Ready, a pod of it not Ready or gone, the agent stopping), or when
// the restore is no longer this one.
func (c *criuAutoRestorer) reask(ctx context.Context, pod *corev1.Pod, key, pinned string, after time.Duration, log *logrus.Entry) string {
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil || cm.Data[groupRestoredPodsKey] != pinned || cm.Data["state"] != criuGroupStateComplete {
		return ""
	}
	v := c.restoreServing(ctx, pod, key, pinned, restoredPodUIDs(pinned), serveAsk{from: time.Now(), reask: true}, log)
	if v.served {
		log.WithField("after", after.String()).Info("CRIU restore: the restored pods still serve")
	}
	return v.failure
}

// sweepVerifyMemo drops what servedRestores holds that is older than a
// record lives (idleRecordAge): entries of records no restored pod is
// seen of again, which forgetVerify never reaches.
func (c *criuAutoRestorer) sweepVerifyMemo(now time.Time) {
	c.servedRestores.Range(func(k, v any) bool {
		if e, ok := v.(serveVerdict); !ok || now.Sub(e.at) > idleRecordAge {
			c.servedRestores.Delete(k)
		}
		return true
	})
}

// forgetVerify drops what servedRestores holds of record key's restores
// other than the one pinned ("": all of them).
func (c *criuAutoRestorer) forgetVerify(key, keep string) {
	c.servedRestores.Range(func(k, _ any) bool {
		_, rest, _ := strings.Cut(k.(string), "|") // past "served|", "noapi|" or "reask|"
		if rest, ok := strings.CutPrefix(rest, key+"|"); ok {
			if pinned, _, _ := strings.Cut(rest, "|"); keep == "" || pinned != keep {
				c.servedRestores.Delete(k)
			}
		}
		return true
	})
}

// verifyEdge returns the edge pods the requests go through: the
// namespace's pods (live, not excluded) its edge source selects, restored
// or not (nscapture.Config.Edge); with no edge source, the restored pods,
// with known false. Only those Ready with an IP (or no port to ask) are
// returned: one that is not may be starting (a replica scaled out, or replaced, that the
// restore did not make), and the edge's Service sends it no traffic.
func (c *criuAutoRestorer) verifyEdge(ctx context.Context, ns string, pods []corev1.Pod, uids []types.UID) ([]*corev1.Pod, bool) {
	cfg := c.a.config.NamespaceCapture.nsConfig()
	var svcs []corev1.Service
	if l, err := c.a.kubeClient.CoreV1().Services(ns).List(ctx, metav1.ListOptions{}); err == nil {
		svcs = l.Items
	}
	var live []*corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || nscapture.Terminal(p) || cfg.Exclude.Excluded(p) {
			continue
		}
		live = append(live, p)
	}
	edge, known := cfg.Edge(live, pods, svcs)
	if !known {
		edge = restoredPods(pods, uids)
	}
	var out []*corev1.Pod
	for _, p := range edge {
		// A pod with no port to ask needs no IP: it is verified by
		// readiness (checkEdgePod).
		if readyCondition(p) && (p.Status.PodIP != "" || len(apiPorts(p)) == 0) {
			out = append(out, p)
		}
	}
	return out, known
}

// readyCondition reports whether pod's Ready condition is true.
func readyCondition(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// verifyClients returns the HTTP client each edge pod is asked by, and a
// func that releases them all. The requests leave from the edge pod's own
// network namespace when it runs on this node, so no network policy
// stands between them and the edge; else from the
// namespace's NVCF worker pod on this node, the platform's own client of
// the edge; else from a pod the restore made on this node, a peer of the
// edge inside the namespace; else, and when a dial from a pod's namespace
// fails, from the agent's network, which a policy admitting only the
// namespace's own pods turns away. Never from a member the restore did
// not make (etcd, NATS): it may run under a policy of its own.
func (c *criuAutoRestorer) verifyClients(ctx context.Context, pods []corev1.Pod, uids []types.UID, log *logrus.Entry) (edgeClient, func()) {
	cfg := c.a.config.NamespaceCapture.nsConfig()
	node := c.a.config.NodeName
	var mu sync.Mutex
	var held []*heldDialer
	var transports []*http.Transport
	clients := func(p *corev1.Pod) (*http.Client, func()) {
		tr := &http.Transport{MaxIdleConnsPerHost: verifyBatchMax, DisableCompression: true}
		via, container := verifySource(p, pods, uids, node, cfg)
		tr.DialContext = (&net.Dialer{Timeout: verifyDialTimeout}).DialContext
		if via != nil {
			if dial, rel, err := c.a.podNetnsDialer(ctx, via, container); err == nil {
				h := &heldDialer{dial: dial, release: rel}
				tr.DialContext = netnsThenHost(h)
				mu.Lock()
				held = append(held, h)
				mu.Unlock()
			} else {
				log.WithError(err).WithField("via", via.Name).Debug("CRIU restore: cannot enter the pod's network namespace; requests go from the agent's network")
			}
		}
		mu.Lock()
		transports = append(transports, tr)
		mu.Unlock()
		return &http.Client{Transport: tr}, tr.CloseIdleConnections
	}
	return clients, func() {
		mu.Lock()
		defer mu.Unlock()
		for _, tr := range transports {
			tr.CloseIdleConnections()
		}
		for _, h := range held {
			h.close()
		}
	}
}

// verifySource is the pod (and a container of it) whose network namespace
// edge pod p is asked from: p itself when it runs on node; else the
// namespace's NVCF worker pod on node; else a pod of uids (the restore's)
// on node, a GPU member first; else none (the agent's network).
func verifySource(p *corev1.Pod, pods []corev1.Pod, uids []types.UID, node string, cfg nscapture.Config) (*corev1.Pod, string) {
	if p.Spec.NodeName == node && len(p.Spec.Containers) > 0 {
		return p, p.Spec.Containers[0].Name
	}
	live := func(q *corev1.Pod) bool {
		return q.Spec.NodeName == node && q.DeletionTimestamp == nil && !nscapture.Terminal(q) && len(q.Spec.Containers) > 0
	}
	for i := range pods {
		w := &pods[i]
		if name, ok := cfg.Exclude.WorkerContainer(w); ok && live(w) {
			return w, name
		}
	}
	var member *corev1.Pod
	for _, q := range restoredPods(pods, uids) {
		if !live(q) {
			continue
		}
		if nscapture.IsGPUPod(q) {
			return q, q.Spec.Containers[0].Name
		}
		if member == nil {
			member = q
		}
	}
	if member != nil {
		return member, member.Spec.Containers[0].Name
	}
	return nil, ""
}

// restoreReady reports whether every pod of uids among pods is Ready, and
// since when the last of them is; gone when a pod of it is gone; else why
// its restore failed (a pod not Ready restoredServeDeadline after its
// restore, unless the restore served: then a pod not Ready now was Ready
// before, and dropped its readiness for a while), or "" while it may
// still become Ready or while a pod is gone.
func restoreReady(pods []corev1.Pod, uids []types.UID, now time.Time, served bool) (ready bool, since time.Time, gone bool, failure string) {
	byUID := make(map[types.UID]*corev1.Pod, len(pods))
	for i := range pods {
		byUID[pods[i].UID] = &pods[i]
	}
	// A pod gone first: the rest of an instance missing a pod cannot
	// serve, which says nothing about the capture.
	for _, uid := range uids {
		if p := byUID[uid]; p == nil || p.DeletionTimestamp != nil {
			return false, time.Time{}, true, ""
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
		if at := restoredAt(p); !served && !at.IsZero() && now.Sub(at.Time) >= restoredServeDeadline {
			return false, time.Time{}, false, fmt.Sprintf("pod %s was not Ready within %s of its restore", p.Name, restoredServeDeadline)
		}
	}
	if !ready {
		return false, time.Time{}, false, ""
	}
	return true, since, false, ""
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

// afterProbation runs run once the capture verified on record key (by
// restore pinned) is past its probation without failing (probationOver):
// at once when it has none (a pass by readiness), else when it ends, in
// the background. It never runs when the capture fails meanwhile (an
// engine's death on probation), or counts a failed restore. What cannot be
// undone after a pass waits on it. Once per restore; an agent stopping
// first leaves it to a later sweep (which applies probationOver too).
func (c *criuAutoRestorer) afterProbation(ctx context.Context, key, pinned string, run func(context.Context)) {
	if _, started := c.servedRestores.LoadOrStore("settle|"+key+"|"+pinned, serveVerdict{at: time.Now()}); started {
		return
	}
	// due reads the record: run now, wait until, or never.
	due := func() (now bool, until time.Time, ok bool) {
		cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
		if err != nil {
			return false, time.Time{}, false
		}
		t := time.Now()
		if probationOver(cm.Data, t) {
			return true, time.Time{}, true
		}
		if !onProbation(cm.Data, t) || cm.Data["state"] != criuGroupStateComplete {
			return false, time.Time{}, false // failed, or failures counted
		}
		until, _ = time.Parse(time.RFC3339, cm.Data[groupProbationKey])
		return false, until, true
	}
	now, until, ok := due()
	switch {
	case now:
		run(ctx)
		return
	case !ok:
		return
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(until) + time.Second):
			}
			if now, until, ok = due(); now {
				run(ctx)
				return
			} else if !ok {
				c.a.log.WithField("criuGroup", key).Info("CRIU restore: the capture failed or counted a failed restore on probation; what waits for its probation does not run")
				return
			}
		}
	}()
}
