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
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// Metering grant: exactly one replica of an HA instance sends infrastructure metering events, and only inside the
// interval NVCA granted it. The one authoritative grant of an instance is ConditionUtilsMeteringGrant on the
// MiniService status, changed only by a resourceVersion-checked status write. Only after that write succeeded is the
// grant copied to the chosen replica's pod as MeteringGrantAnnotation. worker-init and utils of a replica that carries
// utilsHAReplicaEnv read it from a downward API file in their own pod and meter only inside the latest grant they read,
// after their own cursor. The replicas need no Kubernetes API access. The names are shared with
// src/libraries/go/worker/metering.
//
// Invariants (I1-I4 in the design notes):
//   - I1: grants are serialized by the checked status write; a new grant's from is at least every recorded to, and
//     to only grows within a grant.
//   - I2: any grant on a pod was recorded on the MiniService first, so a late pod write never exceeds the record.
//   - I3: a process meters only inside a grant of its own pod that it has read, and after its cursor.
//   - I4: processes of one pod run one after another; a restarted process starts at its own start.
const (
	// MeteringGrantAnnotation on a replica's pod is "from=<RFC3339Nano>;to=<RFC3339Nano>", a copy of the recorded
	// grant.
	MeteringGrantAnnotation = "nvca.nvcf.nvidia.io/metering-grant"
	// ConditionUtilsMeteringGrant on the MiniService status records the instance's grant in its message,
	// "pod=<UID>;from=<RFC3339Nano>;to=<RFC3339Nano>". It records state, not health, so it emits no events.
	ConditionUtilsMeteringGrant = "UtilsMeteringGrant"
	utilsHAReplicaEnv           = "NVCF_UTILS_HA_REPLICA"
	utilsPodInfoVolume          = "nvcf-pod-info"
	utilsPodInfoMountPath       = "/var/run/nvcf/pod-info"
	utilsPodInfoAnnotationsFile = "annotations"
)

// The grant's timing. A grant runs for meteringLease past the pass that made or renewed it, and a renewal pass is due
// every meteringRenewEvery, so the recorded to stays about meteringLease-meteringRenewEvery ahead. A lost leader stops
// at the last to it read; the successor starts at the recorded to, so the gap is at most the delivery delay plus the
// lease plus the worker's event interval. A successor's grant never reaches back more than meteringBackfill.
const (
	meteringLease      = 20 * time.Second
	meteringRenewEvery = 10 * time.Second
	// meteringRenewSlack lets the renewal pass that comes due renew, also when it runs a little early.
	meteringRenewSlack = 2 * time.Second
	meteringBackfill   = 30 * time.Second
)

// addMeteringLeaderSupport prepares the HA replica template for the metering grant: the env flag that switches
// worker-init and utils to leader-only metering, and a read-only downward API volume with the pod's annotations, where
// they read the grant. The bare utils pod gets none of this and meters as today. Calling it again on a prepared spec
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

// meteringGrant is the interval [From, To] the replica Pod may meter.
type meteringGrant struct {
	Pod      types.UID
	From, To time.Time
}

func (g meteringGrant) equal(o meteringGrant) bool {
	return g.Pod == o.Pod && g.From.Equal(o.From) && g.To.Equal(o.To)
}

// podValue is the grant as the pod carries it (MeteringGrantAnnotation).
func (g meteringGrant) podValue() string {
	return "from=" + g.From.UTC().Format(time.RFC3339Nano) + ";to=" + g.To.UTC().Format(time.RFC3339Nano)
}

// String is the grant as the MiniService records it (ConditionUtilsMeteringGrant).
func (g meteringGrant) String() string {
	return "pod=" + string(g.Pod) + ";" + g.podValue()
}

// parseMeteringGrant parses a recorded grant. ok is false for an empty or malformed value.
func parseMeteringGrant(v string) (g meteringGrant, ok bool) {
	parts := strings.Split(v, ";")
	if len(parts) != 3 {
		return meteringGrant{}, false
	}
	pod, okPod := strings.CutPrefix(parts[0], "pod=")
	from, okFrom := strings.CutPrefix(parts[1], "from=")
	to, okTo := strings.CutPrefix(parts[2], "to=")
	var errFrom, errTo error
	g.Pod = types.UID(pod)
	g.From, errFrom = time.Parse(time.RFC3339Nano, from)
	g.To, errTo = time.Parse(time.RFC3339Nano, to)
	if !okPod || !okFrom || !okTo || pod == "" || errFrom != nil || errTo != nil {
		return meteringGrant{}, false
	}
	return g, true
}

// meteringGrantOf returns the grant recorded on ms.
func meteringGrantOf(ms *v1alpha1.MiniService) (meteringGrant, bool) {
	c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsMeteringGrant)
	if c == nil {
		return meteringGrant{}, false
	}
	return parseMeteringGrant(c.Message)
}

func setMeteringGrant(ms *v1alpha1.MiniService, g meteringGrant) {
	meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{Type: ConditionUtilsMeteringGrant,
		Status: metav1.ConditionTrue, Reason: "Granted", Message: g.String(), ObservedGeneration: ms.Generation})
}

// meteringStatusBase is the resourceVersion at which a pass's view of the MiniService status is known current: the
// version the pass read, then the version of the pass's own grant write. The workload config apply (saveWorkloadConfig)
// moves the pass's resourceVersion without refreshing its status, so it does not move the status base. Reconcile keeps
// it in the context.
type meteringStatusBase struct{ version string }

type meteringStatusBaseContextKey struct{}

// withMeteringStatusBase starts the status base of a pass at the resourceVersion of ms, the MiniService it read.
func withMeteringStatusBase(ctx context.Context, ms *v1alpha1.MiniService) context.Context {
	return context.WithValue(ctx, meteringStatusBaseContextKey{}, &meteringStatusBase{version: ms.ResourceVersion})
}

// meteringStatusBaseOf returns the status base of the pass in ctx. Without one (a helper called outside Reconcile) it
// is the resourceVersion of ms.
func meteringStatusBaseOf(ctx context.Context, ms *v1alpha1.MiniService) string {
	if b, ok := ctx.Value(meteringStatusBaseContextKey{}).(*meteringStatusBase); ok {
		return b.version
	}
	return ms.ResourceVersion
}

// moveMeteringStatusBase records that the pass's view of the status is current at version.
func moveMeteringStatusBase(ctx context.Context, version string) {
	if b, ok := ctx.Value(meteringStatusBaseContextKey{}).(*meteringStatusBase); ok {
		b.version = version
	}
}

// statusPatchKeepingConditions returns the patch for the final status write of a pass from old to updated. A merge
// patch replaces the conditions array whole, so a pass that started from a stale view and changes a condition would put
// back an older metering grant, or drop one it did not see. Where a grant can exist (meteringGrantMayExist), that write
// is checked against the pass's status base, which includes the pass's own grant write: a stale pass conflicts and
// runs again. When another write of the pass moved the resourceVersion past the status base, the MiniService is read
// from the API server: the write is checked against that version when it holds the pass's grant, and conflicts
// otherwise. Elsewhere it stays the plain merge patch.
func (r *Reconciler) statusPatchKeepingConditions(ctx context.Context, old,
	updated *v1alpha1.MiniService) (client.Patch, error) {
	if updated.ResourceVersion == "" || !r.meteringGrantMayExist(old) ||
		equality.Semantic.DeepEqual(old.Status.Conditions, updated.Status.Conditions) {
		return client.MergeFrom(old), nil
	}
	version := meteringStatusBaseOf(ctx, updated)
	if version != updated.ResourceVersion {
		stored := &v1alpha1.MiniService{}
		if err := r.uncachedReader().Get(ctx, client.ObjectKeyFromObject(updated), stored); err != nil {
			return nil, fmt.Errorf("read the metering grant of %s: %w", updated.Name, err)
		}
		if !sameMeteringGrant(stored, updated) {
			return nil, apierrors.NewConflict(v1alpha1.Resource("miniservices"), updated.Name,
				errors.New("the metering grant changed since the pass read the MiniService status"))
		}
		version = stored.ResourceVersion
	}
	base := old.DeepCopy()
	base.ResourceVersion = version
	return client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}), nil
}

// sameMeteringGrant reports whether a and b record the same metering grant, or both none.
func sameMeteringGrant(a, b *v1alpha1.MiniService) bool {
	ga, okA := meteringGrantOf(a)
	gb, okB := meteringGrantOf(b)
	return okA == okB && ga.equal(gb)
}

// meteringGrantMayExist reports whether the API server may hold a metering grant for ms that a stale view of it does
// not show. A grant needs HA utils, and NVCA creates HA utils only with worker identity on, so an agent without it can
// hold a grant only for an instance that already shows one or its HA record.
func (r *Reconciler) meteringGrantMayExist(ms *v1alpha1.MiniService) bool {
	_, granted := meteringGrantOf(ms)
	return r.WorkerIdentityEnabled || granted || recordedUtilsHAReplicas(ms) > 0
}

// meteringNow is the clock for grants; tests replace it.
var meteringNow = func() time.Time { return time.Now().UTC() }

// meteringRenewalDue returns when the next renewal pass of ms is due: when its grant's to is less than
// meteringLease-meteringRenewEvery ahead, or now once that has passed. An expired grant gets a pass every
// meteringRenewEvery, so a replica that qualifies again is granted without a pod event. Zero without a grant.
func meteringRenewalDue(ms *v1alpha1.MiniService, now time.Time) time.Time {
	g, granted := meteringGrantOf(ms)
	switch {
	case !granted:
		return time.Time{}
	case g.To.After(now):
		return latest(now, g.To.Add(-(meteringLease - meteringRenewEvery)))
	default:
		return now.Add(meteringRenewEvery)
	}
}

// queueMeteringRenewal queues the renewal pass of the grant recorded on ms. Passes that may grant call it before
// anything that can fail, so a failing read or write cannot leave a grant without its renewal pass.
func (r *Reconciler) queueMeteringRenewal(ms *v1alpha1.MiniService) {
	now := meteringNow()
	r.leaseRenewals.renewBy(ms, meteringRenewalDue(ms, now), now)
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

// initRunning reports whether the pod's worker-init container is running.
func initRunning(p *corev1.Pod) bool {
	for _, s := range p.Status.InitContainerStatuses {
		if s.Name == common.InitContainerName && s.State.Running != nil {
			return true
		}
	}
	return false
}

// pickMeteringLeader chooses the replica that meters. Serving replicas come first (the same serving test as health, for
// the status mode byWorkerReadiness), then, while none serves, replicas whose utils container runs, then replicas whose
// worker-init runs, so initialization is metered too, then any live replica. The holder of the current grant keeps it
// while it still qualifies, so the grant does not move without a reason; otherwise the oldest qualifying replica is
// chosen. It returns nil when no replica qualifies. statuses is aligned with pods.
func pickMeteringLeader(pods []*corev1.Pod, statuses []ObjectStatus, byWorkerReadiness bool,
	holder types.UID) *corev1.Pod {
	var serving, running, initializing, live []*corev1.Pod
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
		if initRunning(p) {
			initializing = append(initializing, p)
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
			if holder != "" && p.UID == holder {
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
	if l := choose(initializing); l != nil {
		return l
	}
	return choose(live)
}

// nextMeteringGrant returns the grant after a pass at now that chose leader, given the recorded grant prev (granted is
// false when there is none):
//   - keep: prev belongs to another replica and has not started (from after now). A new grant would start at prev's
//     to, a lease ahead, and every further handoff before it starts would add another lease. The renewal pass, due at
//     to-(meteringLease-meteringRenewEvery), after from, decides again.
//   - renew: leader holds prev and prev has not run out. Once to is less than
//     meteringLease-meteringRenewEvery+meteringRenewSlack ahead, to moves to now+meteringLease; it never shrinks.
//   - new grant: from = max(prev to, now-meteringBackfill), to = max(from, now)+meteringLease. The first grant of an
//     instance starts at the leader's creation, so its startup is metered, but not before now-meteringBackfill.
func nextMeteringGrant(prev meteringGrant, granted bool, leader *corev1.Pod, now time.Time) meteringGrant {
	if granted && prev.Pod != leader.UID && prev.From.After(now) {
		return prev
	}
	if granted && prev.Pod == leader.UID && prev.To.After(now) {
		if prev.To.Sub(now) < meteringLease-meteringRenewEvery+meteringRenewSlack {
			prev.To = latest(prev.To, now.Add(meteringLease))
		}
		return prev
	}
	from := now.Add(-meteringBackfill)
	if granted {
		from = latest(from, prev.To)
	} else {
		from = latest(from, leader.CreationTimestamp.UTC())
	}
	return meteringGrant{Pod: leader.UID, From: from, To: latest(from, now).Add(meteringLease)}
}

// ensureMeteringLeader keeps the instance's metering grant current: it renews the holder's grant or grants the chosen
// replica a new one, records it on ms with a resourceVersion-checked status write, and only then copies it to the pod
// of the grant's replica. That is the chosen replica, unless a grant that has not started yet stays with another one.
// The former holder is never written to: it stops at the end of the last grant it read. ms is the object the pass
// saves at its end; it gets the recorded grant and resourceVersion, so that final write keeps the grant. Only pods
// found through the ownership chain are passed in; the bare utils pod is never granted.
func (r *Reconciler) ensureMeteringLeader(ctx context.Context, ms *v1alpha1.MiniService, pods []*corev1.Pod,
	statuses []ObjectStatus, byWorkerReadiness bool) error {
	prev, granted := meteringGrantOf(ms)
	leader := pickMeteringLeader(pods, statuses, byWorkerReadiness, prev.Pod)
	if leader == nil {
		return nil
	}
	next := nextMeteringGrant(prev, granted, leader, meteringNow())
	if !next.equal(prev) {
		renewal := next.Pod == prev.Pod && next.From.Equal(prev.From)
		if stale, err := r.recordMeteringGrant(ctx, ms, next, renewal); err != nil || stale {
			return err
		}
	}
	i := slices.IndexFunc(pods, func(p *corev1.Pod) bool { return p.UID == next.Pod })
	if i < 0 {
		return nil
	}
	return r.copyMeteringGrant(ctx, pods[i], next)
}

// recordMeteringGrant writes g to the MiniService status, checked against the pass's status base (meteringStatusBase):
// a pass whose view lacks a newer grant cannot replace it, even after another write of the pass moved the version.
// stale is true when ms changed or is gone since then: the pass grants nothing and queues a prompt pass, which reads
// the newer version.
func (r *Reconciler) recordMeteringGrant(ctx context.Context, ms *v1alpha1.MiniService, g meteringGrant,
	renewal bool) (stale bool, err error) {
	version := meteringStatusBaseOf(ctx, ms)
	if version == "" {
		// Not read from the API server: there is no version to check the write against.
		logf.FromContext(ctx).V(1).Info("MiniService has no resource version, not granting metering")
		return true, nil
	}
	base := ms.DeepCopy()
	base.ResourceVersion = version
	rec := ms.DeepCopy()
	setMeteringGrant(rec, g)
	err = r.Client.Status().Patch(ctx, rec, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	switch {
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		logf.FromContext(ctx).V(1).Info("MiniService changed since it was read, granting metering on the next pass")
		now := meteringNow()
		r.leaseRenewals.renewBy(ms, now, now)
		return true, nil
	case err != nil:
		return false, fmt.Errorf("record the metering grant of %s: %w", ms.Name, err)
	}
	setMeteringGrant(ms, g)
	ms.ResourceVersion = rec.ResourceVersion
	moveMeteringStatusBase(ctx, rec.ResourceVersion)
	// The renewal delay is taken from the clock after the write, so a slow write cannot push it past the grant's to.
	r.queueMeteringRenewal(ms)
	if renewal {
		logf.FromContext(ctx).V(1).Info("Renewed the metering grant", "pod", g.Pod, "to", g.To)
	} else {
		logf.FromContext(ctx).Info("Granted infrastructure metering to a utils replica", "pod", g.Pod, "from", g.From,
			"to", g.To)
	}
	return false, nil
}

// copyMeteringGrant writes the recorded grant g to its pod p when the pod does not carry it yet. The patch carries p's
// UID as a precondition, so a pod created under the same name after p was deleted never gets a grant recorded for p. A
// pod that is gone or replaced is left to the next pass, which grants another replica after g.To.
func (r *Reconciler) copyMeteringGrant(ctx context.Context, p *corev1.Pod, g meteringGrant) error {
	v := g.podValue()
	if p.Annotations[MeteringGrantAnnotation] == v {
		return nil
	}
	patch, err := uidCheckedAnnotationPatch(p.UID, map[string]string{MeteringGrantAnnotation: v})
	if err != nil {
		return fmt.Errorf("build the metering grant patch for %s: %w", p.Name, err)
	}
	switch err := r.Client.Patch(ctx, p.DeepCopy(), patch); {
	case apierrors.IsNotFound(err) || apierrors.IsConflict(err) || uidPreconditionFailed(err):
		logf.FromContext(ctx).V(1).Info("The granted utils replica is gone, granting again on the next pass",
			"pod", p.Name, "podUID", p.UID, "error", err.Error())
		return nil
	case err != nil:
		return fmt.Errorf("copy the metering grant to %s: %w", p.Name, err)
	}
	return nil
}
