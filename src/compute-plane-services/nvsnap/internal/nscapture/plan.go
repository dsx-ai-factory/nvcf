// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// Member is one member of a capture: its pod, the slot it restores into,
// and whether it has GPU state (it votes in the quiesce and is held at
// the vote; any other member is held at the freeze point).
type Member struct {
	Pod  *corev1.Pod
	Slot Slot
	GPU  bool
}

// Plan is what a capture of a namespace does, decided from its objects.
type Plan struct {
	Namespace string
	Scope     string
	// Members in slot order; Members[0] is the leader, whose node's agent
	// drives the capture.
	Members []Member
	// Edge are the members traffic enters by, held out of service until
	// the capture is decided; EdgeKnown is false when no edge Service
	// was found and every member is the edge (edge-unknown).
	Edge      []*corev1.Pod
	EdgeKnown bool
	// Addrs are the member addresses (MemberAddrs): a connection to any
	// other is closed before the dump.
	Addrs []string
	// Controllers counts the members of each controller (by
	// ControllerKey): what its /scale must say at restore.
	Controllers map[string]int
	// OrderedStart is set when a member was created only after another
	// became Ready: captured, never restored (OrderedStart).
	OrderedStart       bool
	OrderedStartDetail string
	// NamesNamespace is where a member names its namespace (NamesNamespace),
	// "" when none does: the capture restores only into this namespace.
	NamesNamespace string
}

// Leader is the member whose node's agent drives the capture.
func (p *Plan) Leader() *corev1.Pod { return p.Members[0].Pod }

// Pods are the members' pods, in slot order.
func (p *Plan) Pods() []*corev1.Pod {
	out := make([]*corev1.Pod, len(p.Members))
	for i := range p.Members {
		out[i] = p.Members[i].Pod
	}
	return out
}

// Slots are the members' slots, in order.
func (p *Plan) Slots() []Slot {
	out := make([]Slot, len(p.Members))
	for i := range p.Members {
		out[i] = p.Members[i].Slot
	}
	return out
}

// ErrNotQualified is a namespace namespace capture does not apply to: no
// scope label, or no GPU member.
var ErrNotQualified = errors.New("the namespace is not a function namespace with GPU pods")

// Plan decides a capture of a namespace from its labels, its pods and its
// Services. It refuses (a *Refusal) a namespace with a member it cannot
// restore into a slot; it returns ErrNotQualified for one it does not
// apply to.
func (c Config) Plan(ns string, nsLabels map[string]string, pods []corev1.Pod, svcs []corev1.Service) (*Plan, error) {
	ms := c.Members(pods)
	scope, ok := c.Qualifies(nsLabels, ms)
	if !ok {
		return nil, ErrNotQualified
	}
	p := &Plan{Namespace: ns, Scope: scope, Controllers: map[string]int{}}
	for _, pod := range ms.Members {
		s, err := c.SlotOf(pod)
		switch {
		case errors.Is(err, ErrNoController):
			return nil, refuse(ReasonNoController, "pod %s: deleted for its restore, nothing would recreate it", pod.Name)
		case errors.Is(err, ErrNoFingerprint):
			return nil, refuse(ReasonNoFingerprint, "pod %s", pod.Name)
		case err != nil:
			return nil, refuse(ReasonNoController, "pod %s: %v", pod.Name, err)
		}
		if _, ok := c.ScaleResources[s.Group+"/"+s.Kind]; !ok {
			return nil, refuse(ReasonNoScale, "pod %s: its controller %s/%s has no configured /scale; its replicas cannot be checked at restore", pod.Name, s.Group, s.Kind)
		}
		p.Members = append(p.Members, Member{Pod: pod, Slot: s, GPU: IsGPUPod(pod)})
		p.Controllers[s.ControllerKey()]++
	}
	sort.SliceStable(p.Members, func(i, j int) bool {
		a, b := p.Members[i], p.Members[j]
		if a.Slot.String() == b.Slot.String() {
			return a.Pod.Name < b.Pod.Name
		}
		return Less(a.Slot, b.Slot)
	})
	if err := uniqueIndexed(p.Members); err != nil {
		return nil, err
	}
	p.Edge, p.EdgeKnown = c.Edge(p.Pods(), pods, svcs)
	p.Addrs = MemberAddrs(p.Pods(), pods, svcs)
	p.OrderedStart, p.OrderedStartDetail = orderedStart(p.Pods(), c.replacements(p.Members, pods))
	for _, m := range p.Members {
		if w := NamesNamespace(m.Pod, ns); w != "" {
			p.NamesNamespace = m.Pod.Name + "/" + w
			break
		}
	}
	return p, nil
}

// uniqueIndexed refuses two members with one indexed slot: a restore
// could not tell them apart.
func uniqueIndexed(ms []Member) error {
	seen := map[string]string{}
	for _, m := range ms {
		if m.Slot.Pool() {
			continue
		}
		k := m.Slot.String()
		if other, ok := seen[k]; ok {
			return refuse(ReasonMemberChanged, "pods %s and %s have the same slot %s", other, m.Pod.Name, k)
		}
		seen[k] = m.Pod.Name
	}
	return nil
}

// Snapshot is a pod set's identity for an attempt: each member's UID and
// restart count. A different snapshot later in the attempt is a member
// added, removed or restarted (member-changed).
func Snapshot(pods []*corev1.Pod) string {
	parts := make([]string, 0, len(pods))
	for _, p := range pods {
		n := int32(0)
		for _, cs := range p.Status.ContainerStatuses {
			n += cs.RestartCount
		}
		for _, cs := range p.Status.InitContainerStatuses {
			n += cs.RestartCount
		}
		parts = append(parts, string(p.UID)+":"+strconv.Itoa(int(n)))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// SameMembers refuses an attempt whose members changed since the plan:
// now is the namespace's pods as read again.
func (c Config) SameMembers(plan *Plan, now []corev1.Pod) error {
	ms := c.Members(now)
	if a, b := Snapshot(plan.Pods()), Snapshot(ms.Members); a != b {
		return refuse(ReasonMemberChanged, "the namespace's members changed during the attempt (%d then, %d now)", len(plan.Members), len(ms.Members))
	}
	return nil
}

// DescribeSlots lists a plan's slots for a log line.
func DescribeSlots(slots []Slot) string {
	parts := make([]string, len(slots))
	for i, s := range slots {
		parts[i] = s.String()
	}
	return fmt.Sprintf("[%s]", strings.Join(parts, " "))
}

// replacements returns the members created to replace an earlier pod of
// the same slot that the namespace still shows: one that failed or was
// evicted, or is being deleted, created before the member. Each such pod
// explains one member. A predecessor already gone (deleted; a StatefulSet
// deletes it before it creates the replacement under the same name)
// leaves no evidence, and its replacement still counts as an ordered
// start.
func (c Config) replacements(members []Member, pods []corev1.Pod) map[*corev1.Pod]bool {
	out := map[*corev1.Pod]bool{}
	for i := range pods {
		q := &pods[i]
		if !Terminal(q) && q.DeletionTimestamp == nil {
			continue
		}
		s, err := c.SlotOf(q)
		if err != nil {
			continue
		}
		for _, m := range members {
			if !out[m.Pod] && m.Slot.Matches(s) && q.CreationTimestamp.Before(&m.Pod.CreationTimestamp) {
				out[m.Pod] = true
				break
			}
		}
	}
	return out
}
