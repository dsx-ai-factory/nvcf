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

package mscontroller

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// Metering leader: exactly one replica of an HA instance sends infrastructure metering events. NVCA marks it
// with MeteringLeaderAnnotation; worker-init and utils in a replica that carries utilsHAReplicaEnv read the mark from a
// downward API file in their own pod (the kubelet refreshes it on its periodic sync, so a change can take up to about a
// minute to appear) and send events only
// while the mark names them. The replicas need no Kubernetes API access. The names are shared with
// src/libraries/go/worker/metering.
const (
	MeteringLeaderAnnotation = "nvca.nvcf.nvidia.io/metering-leader"
	// meteringLeaderAssignedAnnotation on the utils Deployment records that the instance has had a metering leader, so
	// only the first designation backdates the leader's interval to the pod's creation. It is written before the first
	// leader's mark and holds that pod's UID (earlier versions wrote "true"): a pod mark that failed is retried as the
	// first designation, and no replica can meter before the record exists.
	meteringLeaderAssignedAnnotation = "nvca.nvcf.nvidia.io/metering-leader-assigned"
	// meteringLeaderHolderAnnotation on the utils Deployment names the UID of the replica that last got the leader mark.
	// It is the one versioned authority for the grant: another replica is marked only after this holder was demoted
	// with a write checked against its current version, and after this annotation was moved with the Deployment's
	// version. A cache that still shows the holder unmarked then conflicts instead of leaving two leader marks.
	meteringLeaderHolderAnnotation = "nvca.nvcf.nvidia.io/metering-leader-holder"
	// meteringLeaderHolderSinceAnnotation on the utils Deployment is the since of the holder's grant, written with the
	// holder. A grant whose pod mark failed is retried with this since, so a failed write leaves no metering gap.
	meteringLeaderHolderSinceAnnotation = "nvca.nvcf.nvidia.io/metering-leader-holder-since"
	utilsHAReplicaEnv                   = "NVCF_UTILS_HA_REPLICA"
	utilsPodInfoVolume                  = "nvcf-pod-info"
	utilsPodInfoMountPath               = "/var/run/nvcf/pod-info"
	utilsPodInfoAnnotationsFile         = "annotations"
)

// addMeteringLeaderSupport prepares the HA replica template for the metering leader: the env flag that switches
// worker-init and utils to leader-only metering, and a read-only downward API volume with the pod's annotations, where
// they read the mark. The bare utils pod gets none of this and meters as today. Calling it again on a prepared spec
// changes nothing.
func addMeteringLeaderSupport(spec *corev1.PodSpec) {
	if !slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == utilsPodInfoVolume }) {
		spec.Volumes = append(spec.Volumes, corev1.Volume{
			Name: utilsPodInfoVolume,
			VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
				DefaultMode: ptr.To(int32(0o444)),
				Items: []corev1.DownwardAPIVolumeFile{{
					Path: utilsPodInfoAnnotationsFile, FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations"}}},
			}},
		})
	}
	prepare := func(c *corev1.Container) {
		setEnv(c, utilsHAReplicaEnv, "true")
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == utilsPodInfoVolume }) {
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
				Name: utilsPodInfoVolume, MountPath: utilsPodInfoMountPath, ReadOnly: true})
		}
	}
	for i := range spec.Containers {
		if spec.Containers[i].Name == common.UtilsContainerName {
			prepare(&spec.Containers[i])
		}
	}
	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name == common.InitContainerName {
			prepare(&spec.InitContainers[i])
		}
	}
}

// Metering leader mark values (shared with src/libraries/go/worker/metering/leader.go):
//
//	utils=<start>;since=<RFC3339Nano>  the leader. start is the RFC3339 start time of the pod's utils container that was
//	                                   marked, or "init" before that container runs (worker-init leads), so a restarted
//	                                   utils process is not the leader until NVCA marks it again. since is where the
//	                                   leader's metered interval starts: the pod's creation for the first leader of an
//	                                   instance (so startup is metered), otherwise the designation time.
//	until=<RFC3339Nano>                a former leader. It stops metering, and its last interval ends no later than this.
//
// Any other value, including the earlier "true" and the restart-count form "utils=<n>", means not the leader.
type meteringLeaderMark struct {
	Leader bool
	// UtilsStarted is the marked utils container's start time; zero means "init".
	UtilsStarted time.Time
	Since        time.Time
	Until        time.Time
}

const meteringLeaderInit = "init"

func (m meteringLeaderMark) String() string {
	if m.Leader {
		started := meteringLeaderInit
		if !m.UtilsStarted.IsZero() {
			started = m.UtilsStarted.UTC().Format(time.RFC3339)
		}
		return fmt.Sprintf("utils=%s;since=%s", started, m.Since.UTC().Format(time.RFC3339Nano))
	}
	return "until=" + m.Until.UTC().Format(time.RFC3339Nano)
}

// parseMeteringLeaderMark parses a mark value. ok is false for an empty or unknown value.
func parseMeteringLeaderMark(v string) (m meteringLeaderMark, ok bool) {
	fields := map[string]string{}
	for _, part := range strings.Split(v, ";") {
		k, val, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			return meteringLeaderMark{}, false
		}
		fields[k] = val
	}
	if u, has := fields["until"]; has && len(fields) == 1 {
		t, err := time.Parse(time.RFC3339Nano, u)
		return meteringLeaderMark{Until: t}, err == nil
	}
	since, err := time.Parse(time.RFC3339Nano, fields["since"])
	if len(fields) != 2 || err != nil {
		return meteringLeaderMark{}, false
	}
	m = meteringLeaderMark{Leader: true, Since: since}
	if u := fields["utils"]; u != meteringLeaderInit {
		started, err := time.Parse(time.RFC3339, u)
		if err != nil {
			return meteringLeaderMark{}, false
		}
		m.UtilsStarted = started
	}
	return m, true
}

// utilsStartedAt returns the start time of the pod's running utils container, zero while it is not running.
func utilsStartedAt(p *corev1.Pod) time.Time {
	for _, s := range p.Status.ContainerStatuses {
		if s.Name == common.UtilsContainerName && s.State.Running != nil {
			return s.State.Running.StartedAt.UTC()
		}
	}
	return time.Time{}
}

// isMeteringLeader reports whether p carries a leader mark that is valid for its current utils container.
func isMeteringLeader(p *corev1.Pod) bool {
	m, ok := parseMeteringLeaderMark(p.Annotations[MeteringLeaderAnnotation])
	return ok && m.Leader && m.UtilsStarted.Equal(utilsStartedAt(p))
}

// carriesLeaderValue reports whether p carries a value that a worker could read as leader now or did before (a leader
// mark for any utils start, or an earlier format). Such a pod must get an until= mark when it is not the leader.
func carriesLeaderValue(p *corev1.Pod) bool {
	v, has := p.Annotations[MeteringLeaderAnnotation]
	if !has {
		return false
	}
	m, ok := parseMeteringLeaderMark(v)
	return !ok || m.Leader
}

// staleMeteringLeaderView ends a pass of ensureMeteringLeader whose view of p is older than the API server's: the marks
// are patched with the resource version they were read at, so a cache that lags behind (for example right after NVCA
// starts) cannot rewrite a mark again and again. The newer version's event starts the next reconciliation.
func staleMeteringLeaderView(ctx context.Context, p *corev1.Pod) error {
	logf.FromContext(ctx).V(1).Info("Utils replica changed since it was read, marking the metering leader on the next pass",
		"pod", p.Name)
	return nil
}

// vanishedLeaderMargin delays the new leader's interval when the previous leader's pod disappeared without an until=.
const vanishedLeaderMargin = 2 * time.Second

// meteringNow is the clock for marks; tests replace it.
var meteringNow = func() time.Time { return time.Now().UTC() }

// pickMeteringLeader chooses the replica that meters. Serving replicas come first (the same serving test as health,
// for the status mode byWorkerReadiness), then, while none serves, replicas whose utils container runs, then any live
// replica, so initialization is metered too. A current leader that still qualifies keeps the mark, so the leader does
// not move without a reason; otherwise the oldest qualifying replica is chosen. It returns nil when no replica
// qualifies. statuses is aligned with pods.
func pickMeteringLeader(pods []*corev1.Pod, statuses []ObjectStatus, byWorkerReadiness bool) *corev1.Pod {
	var serving, running, live []*corev1.Pod
	for i, p := range pods {
		serves := replicaServes(p, byWorkerReadiness)
		// In worker-readiness mode a replica whose worker serves is not failed by a degraded sidecar, as in health.
		failed := statuses[i].TerminalBad && (!byWorkerReadiness || !serves)
		if p.DeletionTimestamp != nil || failed ||
			p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		live = append(live, p)
		if !utilsStartedAt(p).IsZero() {
			running = append(running, p)
		}
		if serves {
			serving = append(serving, p)
		}
	}
	choose := func(ps []*corev1.Pod) *corev1.Pod {
		if len(ps) == 0 {
			return nil
		}
		sort.SliceStable(ps, func(i, j int) bool {
			ti, tj := ps[i].CreationTimestamp, ps[j].CreationTimestamp
			if !ti.Equal(&tj) {
				return ti.Before(&tj)
			}
			return ps[i].Name < ps[j].Name
		})
		for _, p := range ps {
			if isMeteringLeader(p) {
				return p
			}
		}
		return ps[0]
	}
	if l := choose(serving); l != nil {
		return l
	}
	if l := choose(running); l != nil {
		return l
	}
	return choose(live)
}

// ensureMeteringLeader keeps exactly one replica marked as the metering leader. It first turns every other leader
// value into an until= mark, then marks the chosen one, so two replicas never hold a leader mark at the same time. A
// leader whose utils container restarted, or that worker-init led until utils started, has a stale mark and is marked
// again (with a new since) only when it is still the right choice. Only pods found through the ownership chain are
// passed in; the bare utils pod is never marked. dep is the instance's utils Deployment; it records the first
// designation.
//
//nolint:gocyclo // the handoff steps share the read state; split, each would read and order the marks again
func (r *Reconciler) ensureMeteringLeader(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	statuses []ObjectStatus, byWorkerReadiness bool) error {
	leader := pickMeteringLeader(pods, statuses, byWorkerReadiness)
	record, holder, holderSince := "", "", ""
	if dep != nil {
		record = dep.Annotations[meteringLeaderAssignedAnnotation]
		holder = dep.Annotations[meteringLeaderHolderAnnotation]
		holderSince = dep.Annotations[meteringLeaderHolderSinceAnnotation]
	}
	podMarked := false
	now := meteringNow()
	leaderValueSeen, leaderTerminating := false, false
	for _, p := range pods {
		if _, has := p.Annotations[MeteringLeaderAnnotation]; has {
			podMarked = true
		}
		if carriesLeaderValue(p) {
			leaderValueSeen = true
			if p != leader && p.DeletionTimestamp != nil {
				leaderTerminating = true
			}
		}
		if p == leader || !carriesLeaderValue(p) {
			continue
		}
		before := p.DeepCopy()
		patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
		p.Annotations[MeteringLeaderAnnotation] = meteringLeaderMark{Until: now}.String()
		if err := r.Client.Patch(ctx, p, patch); apierrors.IsConflict(err) {
			return staleMeteringLeaderView(ctx, p)
		} else if apierrors.IsNotFound(err) {
			// The pod vanished before its cutoff was stored, so its process may still close its interval at its own
			// exit. Keep the unwritten cutoff out of the grant: the successor starts after the vanished-leader margin.
			p.Annotations = before.Annotations
			leaderTerminating = true
			continue
		} else if err != nil {
			return fmt.Errorf("end the metering leader mark of %s: %w", p.Name, err)
		}
		logf.FromContext(ctx).Info("Utils replica is no longer the metering leader", "pod", p.Name)
	}
	if leader == nil || isMeteringLeader(leader) {
		return nil
	}
	// The first designation: no record and no mark, or a record for this pod whose mark was never written while the
	// grant has not moved on. Once another replica held the grant, it may have metered, so the recorded pod returning
	// is not backdated to its creation, also when it holds a later grant again: only the original grant starts at the
	// pod's creation, and a retry of a later grant reuses its recorded start.
	first := !podMarked && (record == "" || record == string(leader.UID)) &&
		(holder == "" || (holder == string(leader.UID) && isOriginalGrant(holderSince, leader)))
	since := now
	current, currentOK := parseMeteringLeaderMark(leader.Annotations[MeteringLeaderAnnotation])
	pendingSince, pendingOK := pendingGrantSince(dep, pods, leader)
	switch {
	case currentOK && current.Leader && current.UtilsStarted.IsZero():
		// worker-init led this pod; its utils container now runs. utils continues the same interval: it starts at the
		// later of since and its own start, so nothing is counted twice.
		since = current.Since
	case currentOK && current.Leader && current.Since.After(now):
		// The grant's start is still ahead (the vanished-leader margin). A utils restart changes the start in the mark,
		// not the grant.
		since = current.Since
	case first:
		since = leader.CreationTimestamp.UTC()
	case pendingOK:
		// A handoff that started in an earlier pass and did not complete: the new interval starts where the demoted
		// leader's ends, as it would have without the failed write.
		since = pendingSince
	case !leaderValueSeen || leaderTerminating:
		// The previous leader's pod is gone or terminating (delete, lost node). Its process may be unable to read the
		// until= mark while it stops, and then closes its interval at its own exit. Start the new interval a little
		// later: a short gap is accepted, counting time twice is not.
		since = now.Add(vanishedLeaderMargin)
	}
	if dep != nil {
		var stale bool
		var err error
		if since, stale, err = r.fenceMeteringLeaderGrant(ctx, dep, pods, leader, since, first && record == "", now); err != nil || stale {
			return err
		}
	}
	patch := client.MergeFromWithOptions(leader.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if leader.Annotations == nil {
		leader.Annotations = map[string]string{}
	}
	leader.Annotations[MeteringLeaderAnnotation] = meteringLeaderMark{
		Leader: true, UtilsStarted: utilsStartedAt(leader), Since: since}.String()
	if err := r.Client.Patch(ctx, leader, patch); apierrors.IsConflict(err) {
		return staleMeteringLeaderView(ctx, leader)
	} else if apierrors.IsNotFound(err) {
		// The chosen pod vanished after it was listed. The holder record already names it, so the next pass finds the
		// holder missing and grants a remaining replica after the vanished-leader margin.
		logf.FromContext(ctx).V(1).Info("The chosen metering leader is gone, choosing again on the next pass",
			"pod", leader.Name)
		return nil
	} else if err != nil {
		return fmt.Errorf("mark %s as the metering leader: %w", leader.Name, err)
	}
	logf.FromContext(ctx).Info("Utils replica is the metering leader", "pod", leader.Name, "since", since)
	return nil
}

// fenceMeteringLeaderGrant runs before leader is marked. If the Deployment names another replica as the holder, that
// replica is demoted first with a write checked against its version, whatever the cached view of its mark says. A
// holder that is gone by then may have received its grant and metered before the cache saw it, so the new grant starts
// no earlier than the vanished-leader margin; the returned since is the one recorded and used. Then the holder (and,
// for the first designation, the first-leader record) moves to leader with the Deployment's version checked. stale is
// true when a view was older than the API server's: the pass ends and the newer version's event starts the next one.
func (r *Reconciler) fenceMeteringLeaderGrant(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	leader *corev1.Pod, since time.Time, recordFirst bool, now time.Time) (_ time.Time, stale bool, err error) {
	holder := dep.Annotations[meteringLeaderHolderAnnotation]
	if holder != "" && holder != string(leader.UID) {
		found := false
		for _, h := range pods {
			if string(h.UID) != holder {
				continue
			}
			found = true
			// The write is checked against the holder's version even when nothing changes. Only a holder that carries a
			// leader mark gets an until= cutoff: a holder whose grant never reached its pod never metered, and a cutoff on
			// it would be taken as the end of an interval nobody counted.
			hpatch := client.MergeFromWithOptions(h.DeepCopy(), client.MergeFromWithOptimisticLock{})
			if m, ok := parseMeteringLeaderMark(h.Annotations[MeteringLeaderAnnotation]); ok && m.Leader {
				if h.Annotations == nil {
					h.Annotations = map[string]string{}
				}
				h.Annotations[MeteringLeaderAnnotation] = meteringLeaderMark{Until: now}.String()
			}
			if err := r.Client.Patch(ctx, h, hpatch); apierrors.IsConflict(err) {
				return since, true, staleMeteringLeaderView(ctx, h)
			} else if apierrors.IsNotFound(err) {
				if vanished := now.Add(vanishedLeaderMargin); since.Before(vanished) {
					since = vanished
				}
			} else if err != nil {
				return since, false, fmt.Errorf("end the metering leader mark of %s: %w", h.Name, err)
			}
		}
		if !found {
			// The recorded holder is not among the replicas: its pod is gone, and it may have metered up to its exit
			// without a cutoff. The new grant starts after the vanished-leader margin, as for a holder that vanished
			// during fencing.
			if vanished := now.Add(vanishedLeaderMargin); since.Before(vanished) {
				since = vanished
			}
		}
	}
	dpatch := client.MergeFromWithOptions(dep.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if holder != string(leader.UID) || recordFirst {
		if dep.Annotations == nil {
			dep.Annotations = map[string]string{}
		}
		dep.Annotations[meteringLeaderHolderAnnotation] = string(leader.UID)
		dep.Annotations[meteringLeaderHolderSinceAnnotation] = since.UTC().Format(time.RFC3339Nano)
	}
	// The same holder renewing its mark changes nothing here, but the write is still checked against the Deployment's
	// version: a cached view that still names this pod while the API server already moved the grant ends the pass.
	if recordFirst {
		// Durable before any replica can meter: a lost pod mark must not make a later leader the first one.
		dep.Annotations[meteringLeaderAssignedAnnotation] = string(leader.UID)
	}
	if err := r.Client.Patch(ctx, dep, dpatch); apierrors.IsConflict(err) {
		logf.FromContext(ctx).V(1).Info("The utils Deployment changed since it was read, marking the metering leader on "+
			"the next pass", "deployment", dep.Name)
		return since, true, nil
	} else if apierrors.IsNotFound(err) {
		// The Deployment was deleted after it was read: no grant without its record.
		logf.FromContext(ctx).V(1).Info("The utils Deployment is gone, not marking a metering leader", "deployment", dep.Name)
		return since, true, nil
	} else if err != nil {
		return since, false, fmt.Errorf("record the metering leader on %s: %w", dep.Name, err)
	}
	return since, false, nil
}

// isOriginalGrant reports whether the recorded grant start holderSince belongs to the original grant of leader, which
// starts at the pod's creation. Any later grant to the same pod records a later start. A missing or unreadable record
// counts as the original grant, as before the start was recorded.
func isOriginalGrant(holderSince string, leader *corev1.Pod) bool {
	t, err := time.Parse(time.RFC3339Nano, holderSince)
	return err != nil || t.Equal(leader.CreationTimestamp.UTC())
}

// pendingGrantSince returns the since of a handoff that an earlier pass started and did not complete, read only from the
// Deployment's current holder and its recorded grant, so an until= mark older than that grant is never reused:
//   - the holder was demoted (until=T) after its grant and no grant followed: the next leader, the holder itself
//     included, starts at T;
//   - the holder's grant never got its pod mark (no mark, or only a mark from before the grant): the next grant starts
//     at the recorded since, where the previous leader's interval ended.
func pendingGrantSince(dep *appsv1.Deployment, pods []*corev1.Pod, _ *corev1.Pod) (time.Time, bool) {
	if dep == nil {
		return time.Time{}, false
	}
	holder := dep.Annotations[meteringLeaderHolderAnnotation]
	if holder == "" {
		return time.Time{}, false
	}
	granted, grantedErr := time.Parse(time.RFC3339Nano, dep.Annotations[meteringLeaderHolderSinceAnnotation])
	for _, p := range pods {
		if string(p.UID) != holder || p.DeletionTimestamp != nil {
			continue
		}
		m, ok := parseMeteringLeaderMark(p.Annotations[MeteringLeaderAnnotation])
		switch {
		case ok && m.Leader:
			return time.Time{}, false
		case ok && !m.Until.IsZero() && (grantedErr != nil || !m.Until.Before(granted)):
			return m.Until, true
		case grantedErr == nil:
			return granted, true
		}
	}
	return time.Time{}, false
}
