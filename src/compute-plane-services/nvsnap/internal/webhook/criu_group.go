// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

// CRIU restore of a multi-pod instance (a Helm chart's StatefulSet or
// LeaderWorkerSet). The agent checkpoints a Ready instance as one group
// (internal/agent/criu_group.go) and records the checkpoints by the
// instance's configuration, one per rank. A later instance of the same
// configuration and size is admitted pod by pod: each becomes the restore
// placeholder for its rank's checkpoint, and the agent restores the group
// together once every placeholder runs.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/election"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
)

const (
	// CRIUGroupAnnotation names the group record a placeholder restores
	// from; CRIUGroupOrdinalAnnotation and CRIUGroupSizeAnnotation place it
	// in the instance.
	CRIUGroupAnnotation        = "nvsnap.io/criu-group"
	CRIUGroupOrdinalAnnotation = "nvsnap.io/criu-group-ordinal"
	CRIUGroupSizeAnnotation    = "nvsnap.io/criu-group-size"
	// CRIURestoredAnnotation marks a placeholder the agent restored into, so
	// an agent that restarts does not restore into it again.
	CRIURestoredAnnotation = "nvsnap.io/criu-restored"
	// CRIUGroupCompanionAnnotation marks a placeholder that restores a
	// companion of the instance: a pod without GPUs that its GPU ranks
	// were connected to (an etcd, a NATS), captured and restored with them.
	CRIUGroupCompanionAnnotation = "nvsnap.io/criu-group-companion"
	// CRIUNamespaceGroupAnnotation marks a placeholder of a namespace
	// group's restore (CRIUGroup.NamespaceGroup): its restore's members are
	// the namespace's placeholders of its group record, whatever their
	// controllers.
	CRIUNamespaceGroupAnnotation = "nvsnap.io/criu-namespace-group"
	// GroveCliqueLabel names a Grove pod's PodClique, and
	// GroveCliquePodIndexLabel its index there: a GPU rank's slot in a
	// namespace group (WorkloadSlotOf).
	GroveCliqueLabel         = "grove.io/podclique"
	GroveCliquePodIndexLabel = "grove.io/podclique-pod-index"
	// CRIUGroupLabel carries the group record key as a label too, so
	// nvsnap-server can watch a restore's pods by selector and keep its
	// history (docs/design/FUNCTION-CACHE-STATUS.md, History).
	CRIUGroupLabel = "nvsnap.io/criu-group"
)

// CRIUGroup is a complete group capture: the checkpoint of each rank, in
// rank order, and the node it was taken on.
type CRIUGroup struct {
	Key         string
	Checkpoints []string
	Nodes       []string
	GPUShare    bool
	// Companion marks the members without GPUs (by slot), captured with
	// the GPU ranks, which hold slots 0 to Ranks()-1.
	Companion []bool
	// Containers names the container each member's checkpoint was taken
	// from (by slot); empty in records from before it was recorded.
	Containers []string
	// Bundles names the node bundle version each member's pod mounted (by
	// slot); its placeholder mounts the same. Empty for none recorded.
	Bundles []string
	// ColdEntrypoints holds, by slot, what each GPU rank's runtime ran
	// ahead of its pod's args, as JSON (ColdEntrypointMeta). Empty for
	// none recorded.
	ColdEntrypoints []string
	// ProcessConfigs holds, by slot, each GPU rank's process
	// configuration as its pod was admitted (ProcessConfig). Empty for
	// none recorded: a capture from before it was.
	ProcessConfigs []string
	// UnusedVolumes are the emptyDir volumes no restored process of any
	// member uses, whose setup every placeholder skips
	// (GroupUnusedVolumes); empty for none, or a capture that did not
	// decide it.
	UnusedVolumes []string
	// VerifyNamespace, when set, is the only namespace that may restore
	// from the capture: the instance stopped for it, whose restore
	// verifies it. Empty once a restore has succeeded.
	VerifyNamespace string
	// IdentityNamespace is the namespace a capture holding an etcd
	// identity was taken in (the agent's identity restore, on: a record
	// with an identity is not looked up with it off). A placeholder that
	// names its own instance in its configuration may restore from it
	// only in that namespace.
	IdentityNamespace string
	// Slots are the members a companion's own configuration names, when
	// the record was found through a companion's alias: one, or several
	// for identical companions (replicas of one template), any of which a
	// pod of that configuration can restore. Empty otherwise.
	Slots []int
	// Leaving holds the UIDs of the captured pods the agent deletes so
	// their replacements restore from the capture, written to the record
	// at LeavingAt, before the first delete. A replacement may be admitted
	// before the API server has accepted a sibling's delete; such a
	// sibling is leaving, not running. Empty for none.
	Leaving   []string
	LeavingAt time.Time
	// NamespaceGroup marks the capture of a whole namespace (every GPU pod
	// of an NVCF instance, internal/agent/criu_namespace_group.go): a GPU
	// pod restores the rank whose slot (RankSlots) is its own.
	NamespaceGroup bool
	// RankSlots holds, by GPU rank, a namespace group's slots
	// (WorkloadSlot.String): "<PodClique>/<index>" for a Grove pod,
	// "StatefulSet/<name>/<ordinal>" for a StatefulSet's.
	RankSlots []string
}

// Kinds of the controllers a namespace group's GPU pods may be run by
// (WorkloadSlot.Kind), and LeaderWorkerSetKind, whose pods have no slot.
const (
	PodCliqueKind       = "PodClique"
	StatefulSetKind     = "StatefulSet"
	LeaderWorkerSetKind = "LeaderWorkerSet"
)

// lwsLabelPrefix starts the labels LeaderWorkerSet gives its pods.
const lwsLabelPrefix = "leaderworkerset.sigs.k8s.io/"

// WorkloadSlot is a GPU pod's slot in its namespace: the controller that
// runs it and its stable index there, which the pod that replaces it in
// the same or a new namespace has too.
type WorkloadSlot struct {
	// Kind is the controller's kind: PodCliqueKind, StatefulSetKind, or
	// another (LeaderWorkerSetKind, ReplicaSet, ...) whose pods have no
	// slot; "" for a pod no controller runs.
	Kind string
	// Name is the controller's name; "" when the pod has no slot.
	Name    string
	Ordinal int
}

// String is the slot as a namespace group record names it: "" for none,
// "<PodClique>/<index>" for a Grove pod (as before StatefulSets were
// slotted, so earlier records keep their meaning),
// "StatefulSet/<name>/<ordinal>" for a StatefulSet's. A PodClique's name
// holds no "/", so the two never collide.
func (s WorkloadSlot) String() string {
	switch {
	case s.Name == "":
		return ""
	case s.Kind == PodCliqueKind:
		return s.Name + "/" + strconv.Itoa(s.Ordinal)
	default:
		return s.Kind + "/" + s.Name + "/" + strconv.Itoa(s.Ordinal)
	}
}

// canonicalOrdinal parses s, a non-negative integer written without
// leading zeros or sign.
func canonicalOrdinal(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	return n, err == nil && n >= 0 && strconv.Itoa(n) == s
}

// WorkloadSlotOf is pod's slot, read from what its controller sets on
// every pod it creates, so that capture and admission agree:
//   - a Grove pod (its PodClique labels): the PodClique and the pod's index;
//   - a StatefulSet's pod (its controller reference): the StatefulSet and
//     the ordinal its name ends with, which its pod-index label, when set,
//     must agree with;
//   - a LeaderWorkerSet's pod (its labels; its pods are a StatefulSet's
//     too): no slot. A LeaderWorkerSet recreates a group's pods together
//     and splits it over a leader and a worker StatefulSet, which no
//     namespace group restore handles.
//
// Any other controller, or none, gives no slot.
func WorkloadSlotOf(pod *corev1.Pod) WorkloadSlot {
	if t, idx := pod.Labels[GroveCliqueLabel], pod.Labels[GroveCliquePodIndexLabel]; t != "" || idx != "" {
		if n, ok := canonicalOrdinal(idx); ok && t != "" {
			return WorkloadSlot{Kind: PodCliqueKind, Name: t, Ordinal: n}
		}
		return WorkloadSlot{Kind: PodCliqueKind}
	}
	for k := range pod.Labels {
		if strings.HasPrefix(k, lwsLabelPrefix) {
			return WorkloadSlot{Kind: LeaderWorkerSetKind}
		}
	}
	if pod.Annotations[lwsSizeAnnotation] != "" {
		return WorkloadSlot{Kind: LeaderWorkerSetKind}
	}
	ref := metav1.GetControllerOf(pod)
	if ref == nil {
		return WorkloadSlot{}
	}
	if ref.Kind != StatefulSetKind || (ref.APIVersion != "" && !strings.HasPrefix(ref.APIVersion, "apps/")) {
		return WorkloadSlot{Kind: ref.Kind}
	}
	none := WorkloadSlot{Kind: StatefulSetKind}
	n, ok := canonicalOrdinal(strings.TrimPrefix(pod.Name, ref.Name+"-"))
	if !ok || !strings.HasPrefix(pod.Name, ref.Name+"-") {
		return none
	}
	if idx, set := pod.Labels[statefulSetPodIndexLabel]; set && idx != strconv.Itoa(n) {
		return none
	}
	return WorkloadSlot{Kind: StatefulSetKind, Name: ref.Name, Ordinal: n}
}

// statefulSetPodIndexLabel is the ordinal the StatefulSet controller
// labels its pods with (Kubernetes 1.28 and later).
const statefulSetPodIndexLabel = "apps.kubernetes.io/pod-index"

// RankSlot returns the GPU rank of namespace group g whose slot
// (WorkloadSlotOf) is pod's, or -1.
func (g CRIUGroup) RankSlot(pod *corev1.Pod) int {
	s := WorkloadSlotOf(pod).String()
	if s == "" {
		return -1
	}
	for i, r := range g.RankSlots {
		if r == s && i < len(g.Companion) && !g.Companion[i] {
			return i
		}
	}
	return -1
}

// Ranks is the number of GPU ranks of the group.
func (g CRIUGroup) Ranks() int {
	n := 0
	for i := range g.Checkpoints {
		if i >= len(g.Companion) || !g.Companion[i] {
			n++
		}
	}
	return n
}

// CompanionSlots returns the companion slots the record names for the
// looked-up pod; none when it is no companion of the record.
func (g CRIUGroup) CompanionSlots() []int {
	if len(g.Slots) == 0 {
		return nil
	}
	out := make([]int, 0, len(g.Slots))
	for _, s := range g.Slots {
		if s < 0 || s >= len(g.Checkpoints) || s >= len(g.Companion) || !g.Companion[s] {
			return nil
		}
		out = append(out, s)
	}
	return out
}

// matchingSlots returns the slots whose recorded process configuration
// matches pc (a slot with none recorded matches), and, when none does,
// what differs from the first.
func matchingSlots(slots []int, recorded []string, pc string) (match []int, changed []string) {
	for _, s := range slots {
		var c []string
		if s < len(recorded) {
			c = ProcessConfigChanges(recorded[s], pc)
		}
		if len(c) == 0 {
			match = append(match, s)
		} else if changed == nil {
			changed = c
		}
	}
	return match, changed
}

// criuGroupRestorePatches admits pod as its member's restore placeholder
// when a group capture of its configuration exists, else returns nil: a
// GPU rank by its ordinal in its instance, a companion by the slot its own
// configuration names.
func (m *Mutator) criuGroupRestorePatches(ctx context.Context, pod *corev1.Pod) []PatchOp {
	if m.CRIUGroups == nil || pod.Annotations[CRIUGroupAnnotation] != "" {
		return nil
	}
	uri, ok := m.cacheURI(pod)
	if !ok {
		return nil
	}
	g, ok := m.CRIUGroups(ctx, pod.Namespace, CRIUURI(uri, pod), ProcessConfig(pod))
	if !ok {
		return nil
	}
	key := g.Key
	log := m.logger().WithFields(logrus.Fields{"pod": election.PodIdentity(pod), "criuGroup": key})
	slots := g.CompanionSlots()
	companion := len(slots) > 0
	if gpuRequest(pod) == 0 && !companion {
		return nil
	}
	size := len(g.Checkpoints)
	// What became of a rank of a captured instance, for history; a
	// companion follows its ranks.
	admit := func(decision, reason string) {
		if !companion {
			metrics.CountAdmission(decision, reason)
		}
	}
	var ordinal int
	if companion {
		if m.CRIUCompanionAdmits != nil {
			if ok, why := m.CRIUCompanionAdmits(ctx, pod, g); !ok {
				log.WithField("reason", why).Info("CRIU group restore: the companion cannot restore with its instance; cold start")
				return nil
			}
		}
		// Before a slot is claimed, and only slots whose checkpoint has the
		// pod's configuration: companions that share a cache URI can
		// differ in fields it leaves out.
		var changed []string
		slots, changed = matchingSlots(slots, g.ProcessConfigs, ProcessConfig(pod))
		if len(slots) == 0 {
			log.WithField("changed", strings.Join(changed, ", ")).
				Info("CRIU group restore: the companion's process configuration differs from its checkpoint's, which the restored process would keep; cold start")
			return nil
		}
	} else {
		// A capture holding the worker's etcd identity, taken in this very
		// namespace, restores the worker as itself (the agent's identity
		// restore): the namespace in its configuration is its own. The
		// configuration hash leaves that wiring out and a tenant's
		// namespaces share captures, so any other namespace is refused.
		if name := NamesOwnInstance(m.asAdmitted(ctx, pod)); name != "" && !m.dynamoRestorable(pod) && g.IdentityNamespace != pod.Namespace {
			log.WithField("env", name).Info("CRIU group restore: the pod names its own instance in its configuration; it starts from the caches")
			admit(metrics.AdmitCold, "own-instance")
			return nil
		}
		ranks := m.groupSize(ctx, pod)
		ordinal = podOrdinal(pod)
		if g.NamespaceGroup {
			// A rank of a whole namespace's capture: the rank of its own
			// slot (its controller and index there), whatever its own
			// group's size.
			ranks, ordinal = g.Ranks(), g.RankSlot(pod)
			if ordinal < 0 {
				log.WithField("slot", WorkloadSlotOf(pod).String()).Info("CRIU group restore: the namespace's capture has no rank of this pod's slot; cold start")
				admit(metrics.AdmitCold, "size-mismatch")
				return nil
			}
		}
		if ranks != g.Ranks() || ordinal >= ranks {
			log.WithFields(logrus.Fields{"ordinal": ordinal, "size": ranks, "captured": g.Ranks()}).
				Info("CRIU group restore: the capture is of a different instance size; cold start")
			admit(metrics.AdmitCold, "size-mismatch")
			return nil
		}
		// The restored process keeps the configuration it was captured
		// with (process_config.go).
		if ordinal < len(g.ProcessConfigs) {
			if changed := ProcessConfigChanges(g.ProcessConfigs[ordinal], ProcessConfig(pod)); len(changed) > 0 {
				log.WithFields(logrus.Fields{"ordinal": ordinal, "changed": strings.Join(changed, ", ")}).
					Info("CRIU group restore: the pod's process configuration differs from its checkpoint's, which the restored process would keep; cold start")
				admit(metrics.AdmitCold, "config-changed")
				return nil
			}
		}
		// Only an instance of several ranks waits for all of them; one
		// pod restores alone whatever its controller, unless it restores
		// companions too, which the namespace's other workers may share.
		if (ranks > 1 || hasCompanion(g)) && m.CRIUGroupAdmits != nil {
			if ok, why := m.CRIUGroupAdmits(ctx, pod, g); !ok {
				log.WithField("reason", why).Info("CRIU group restore: the instance cannot restore as a group; cold start")
				admit(metrics.AdmitCold, "not-restorable-as-group")
				return nil
			}
		}
	}
	if m.CRIURestoreBlocked != nil {
		for _, id := range g.Checkpoints {
			if m.CRIURestoreBlocked(ctx, id) {
				log.WithField("checkpoint", id).Warn("CRIU group restore: a checkpoint of this group failed to restore before; cold start")
				admit(metrics.AdmitCold, "checkpoint-blocked")
				return nil
			}
		}
	}
	if companion {
		// Last, so a pod refused above holds no slot.
		var err error
		if ordinal, err = m.companionSlot(ctx, pod, g, slots); err != nil {
			log.WithError(err).Info("CRIU group restore: no slot of the capture for the companion; cold start")
			return nil
		}
	}
	man := checkpointstore.Manifest{SourcePodMeta: map[string]string{}}
	if g.GPUShare && !companion {
		man.SourcePodMeta["gpushare"] = "true"
	}
	if ordinal < len(g.Nodes) && g.Nodes[ordinal] != "" {
		man.CapturedOnNodes = []string{g.Nodes[ordinal]}
	}
	if ordinal < len(g.Containers) && g.Containers[ordinal] != "" {
		man.SourcePodMeta[restoreContainerMeta] = g.Containers[ordinal]
	}
	if ordinal < len(g.Bundles) && g.Bundles[ordinal] != "" {
		man.SourcePodMeta[BundleMeta] = g.Bundles[ordinal]
	}
	if ordinal < len(g.ColdEntrypoints) && g.ColdEntrypoints[ordinal] != "" {
		man.SourcePodMeta[ColdEntrypointMeta] = g.ColdEntrypoints[ordinal]
	}
	if len(g.UnusedVolumes) > 0 {
		man.SourcePodMeta[unusedVolumesMeta] = strings.Join(g.UnusedVolumes, ",")
	}
	id := g.Checkpoints[ordinal]
	// A capture of one pod with no companions restores alone: nothing it
	// waits on is a placeholder, so it runs its init containers like a
	// lone placeholder.
	cp, err := m.criuPlaceholderPatches(pod, id, man, len(g.Checkpoints) > 1)
	if err != nil {
		log.WithError(err).Warn("CRIU group restore: cannot prepare the pod; cold start")
		admit(metrics.AdmitCold, "prepare-failed")
		return nil
	}
	cp = append(cp,
		PatchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(CRIUGroupAnnotation), Value: key},
		PatchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(CRIUGroupOrdinalAnnotation), Value: strconv.Itoa(ordinal)},
		PatchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(CRIUGroupSizeAnnotation), Value: strconv.Itoa(size)},
	)
	cp = append(cp, newMetaPatcher(pod).label(CRIUGroupLabel, key)...)
	if g.NamespaceGroup {
		cp = append(cp, PatchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(CRIUNamespaceGroupAnnotation), Value: "true"})
	}
	if companion {
		cp = append(cp, PatchOp{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(CRIUGroupCompanionAnnotation), Value: "true"})
		log.WithFields(logrus.Fields{"checkpoint": id, "slot": ordinal, "size": size}).Info("CRIU group restore: pod admitted as its instance's companion placeholder")
		return mergePatchPlan(withPIDReserve(pod, cp))
	}
	// The restored processes keep the mounts they were dumped with, so the
	// placeholder gets the model landing the captured pod had; nothing a
	// fresh engine needs to start (it is not one). Its configuration is
	// stamped for the agent's trust check, which binds it to the record.
	vp, err := m.placeholderModelPatches(ctx, pod)
	if err != nil {
		log.WithError(err).Warn("CRIU group restore: the captured pod's model landing is not available; cold start")
		admit(metrics.AdmitCold, "model-unavailable")
		return nil
	}
	cp = append(cp, newMetaPatcher(pod).annotation(CacheURIAnnotation, uri)...)
	cp = append(cp, m.processConfigPatches(pod)...)
	cp = append(cp, m.placeholderModelCachePatches(ctx, pod, cp)...)
	if g.NamespaceGroup {
		// The rank's slot, claimed as a companion's is, and last: a pod
		// refused or failing above holds no claim. Two pods of one slot (a
		// replacement admitted beside the pod it replaces) do not both
		// restore it. A pod the API server refuses after this admission
		// holds its claim for the claim's TTL only (companionClaimTTL in
		// the agent); its replacement is admitted after that, or cold.
		if m.CRIUGroupSlot == nil {
			log.Info("CRIU group restore: no slot claims for a namespace group; cold start")
			admit(metrics.AdmitCold, "not-restorable-as-group")
			return nil
		}
		if _, err := m.CRIUGroupSlot(ctx, pod, g, []int{ordinal}); err != nil {
			log.WithError(err).Info("CRIU group restore: the pod's rank of the namespace's capture is taken; cold start")
			admit(metrics.AdmitCold, "not-restorable-as-group")
			return nil
		}
	}
	log.WithFields(logrus.Fields{"checkpoint": id, "ordinal": ordinal, "size": size}).Info("CRIU group restore: pod admitted as its rank's restore placeholder")
	admit(metrics.AdmitRestore, "")
	return mergePatchPlan(withPIDReserve(pod, append(cp, vp...)))
}

// companionSlot picks the slot a companion placeholder restores: its
// configuration's only one, else one of the identical companions' slots
// that no other placeholder of the instance holds (CRIUCompanionSlot).
func (m *Mutator) companionSlot(ctx context.Context, pod *corev1.Pod, g CRIUGroup, slots []int) (int, error) {
	if len(slots) == 1 {
		return slots[0], nil
	}
	if m.CRIUCompanionSlot == nil {
		return 0, fmt.Errorf("%d identical companions and no slot claims", len(slots))
	}
	return m.CRIUCompanionSlot(ctx, pod, g, slots)
}

// CRIUURI is the configuration a pod's CRIU records are keyed by: its cache
// URI, and the role of a disaggregated worker (rootfsonly.PodRole). The
// cache URI leaves the role out so that prefill and decode share one model
// download, but a checkpoint is of a process: a decode worker restored from
// a prefill worker's would serve as prefill. Unchanged for a pod of no role.
func CRIUURI(uri string, pod *corev1.Pod) string {
	if r := rootfsonly.PodRole(pod); uri != "" && r != "" {
		return uri + "/role=" + r
	}
	return uri
}

// hasCompanion reports a group record that restores companions (members
// without GPUs) with its ranks.
func hasCompanion(g CRIUGroup) bool {
	for _, c := range g.Companion {
		if c {
			return true
		}
	}
	return false
}
