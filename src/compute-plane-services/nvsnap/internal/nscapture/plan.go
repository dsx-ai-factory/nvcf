// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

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
	// LeftOut are the namespace's members the capture leaves out
	// (LeaveOut), not in Members.
	LeftOut []LeftOutMember
	// leftOutPods are the left-out members' pods.
	leftOutPods []*corev1.Pod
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
	return c.PlanAfter(ns, nsLabels, pods, svcs, time.Time{})
}

// PlanAfter is Plan for a namespace whose members nvsnap deleted from
// deleted on (Session.ReplacementsSince; zero for never): a member created
// then replaces a deleted pod (replacements).
func (c Config) PlanAfter(ns string, nsLabels map[string]string, pods []corev1.Pod, svcs []corev1.Service, deleted time.Time) (*Plan, error) {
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
	c.derive(p, pods, svcs, deleted)
	return p, nil
}

// derive sets what a plan reads from its members: their addresses, an
// ordered start, a member that names its namespace.
func (c Config) derive(p *Plan, pods []corev1.Pod, svcs []corev1.Service, deleted time.Time) {
	p.Addrs = MemberAddrs(p.Pods(), pods, svcs)
	p.OrderedStart, p.OrderedStartDetail = orderedStart(p.Pods(), c.replacements(p.Members, pods, deleted))
	p.NamesNamespace = ""
	for _, m := range p.Members {
		if w := NamesNamespace(m.Pod, p.Namespace); w != "" {
			p.NamesNamespace = m.Pod.Name + "/" + w
			break
		}
	}
}

// LeaveOut returns plan without the members that are broken on their own,
// or plan itself when there are none. A member is left out when, read
// from its pod alone:
//
//   - it requests no GPU (it holds no state the instance is warm in);
//   - it is not an edge pod (traffic does not enter by it; with the edge
//     unknown every member is the edge, and none is left out);
//   - it is crash-looping: Running, a container of it restarted, and it
//     is not Ready now (a container not running or not ready). A member
//     that restarted and is Ready again, or one not Ready that never
//     restarted (it may be coming up, or wait on the held edge), is not;
//   - every member of its controller is left out too, so the capture's
//     count of each controller (Controllers, its /scale at restore) and
//     its slots stay whole.
//
// A member left out is not held, dumped or deleted: it runs on as it
// does, and a restore never waits on it. Its controller's pods are
// admitted cold at restore (Sessions.Admit), as any pod of a capture with
// none of that controller's would otherwise end the session cold. The
// members' connections to it are closed before the dump, as to any pod
// outside the capture (Addrs). pods, svcs and deleted are what the plan was
// made from (PlanAfter).
func (c Config) LeaveOut(plan *Plan, pods []corev1.Pod, svcs []corev1.Service, deleted time.Time) *Plan {
	edge := map[*corev1.Pod]bool{}
	for _, e := range plan.Edge {
		edge[e] = true
	}
	why := map[*corev1.Pod]string{}
	broken := map[string]bool{} // by controller: every member of it is broken
	for _, m := range plan.Members {
		k := m.Slot.ControllerKey()
		w, ok := "", false
		if !m.GPU && !edge[m.Pod] {
			w, ok = crashLoop(m.Pod)
		}
		if seen, was := broken[k]; was && !seen {
			continue
		}
		broken[k] = ok
		if ok {
			why[m.Pod] = w
		}
	}
	out := *plan
	out.Members, out.Controllers = nil, map[string]int{}
	out.LeftOut, out.leftOutPods = append([]LeftOutMember(nil), plan.LeftOut...), append([]*corev1.Pod(nil), plan.leftOutPods...)
	for _, m := range plan.Members {
		k := m.Slot.ControllerKey()
		if broken[k] {
			out.LeftOut = append(out.LeftOut, LeftOutMember{Pod: m.Pod.Name, Controller: k, Why: why[m.Pod]})
			out.leftOutPods = append(out.leftOutPods, m.Pod)
			continue
		}
		out.Members = append(out.Members, m)
		out.Controllers[k]++
	}
	if len(out.LeftOut) == len(plan.LeftOut) || len(out.Members) == 0 {
		return plan
	}
	c.derive(&out, pods, svcs, deleted)
	return &out
}

// crashLoop says why pod p is crash-looping (LeaveOut), ok false when it
// is not: Running, a container restarted, and not every container running
// and ready.
func crashLoop(p *corev1.Pod) (why string, ok bool) {
	if p.Status.Phase != corev1.PodRunning {
		return "", false
	}
	var restarts int32
	for _, cs := range p.Status.InitContainerStatuses {
		restarts += cs.RestartCount
	}
	for _, cs := range p.Status.ContainerStatuses {
		restarts += cs.RestartCount
	}
	if restarts == 0 {
		return "", false
	}
	state := ""
	ready := len(p.Status.ContainerStatuses) >= len(p.Spec.Containers)
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Running != nil && cs.Ready {
			continue
		}
		ready = false
		if state != "" {
			continue
		}
		switch {
		case cs.State.Waiting != nil && cs.State.Waiting.Reason != "":
			state = cs.State.Waiting.Reason
		case cs.State.Terminated != nil && cs.State.Terminated.Reason != "":
			state = cs.State.Terminated.Reason
		case cs.State.Running != nil:
			state = "container " + cs.Name + " not ready"
		}
	}
	if ready {
		return "", false
	}
	if state == "" {
		state = "not ready"
	}
	return fmt.Sprintf("member %s is not Ready (%s, %d restarts): left out; it starts fresh", p.Name, state, restarts), true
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
	// A member left out runs on, restarting as it does: only that it is
	// the same pod counts. Replaced, the new pod is a member, and a change.
	out := map[string]bool{}
	for _, p := range plan.leftOutPods {
		out[string(p.UID)] = true
	}
	var members []*corev1.Pod
	for _, p := range ms.Members {
		if !out[string(p.UID)] {
			members = append(members, p)
		}
	}
	ms.Members = members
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

// DeletionClockSkew is how far an agent's clock may run ahead of the API
// server's when a deletion's mark (written by the agent) is compared with
// a replacement's creation time (the API server's). An assumption of
// NTP-synchronised nodes, not a measurement: a replacement is created
// after the delete returns, and the cost of too large a value is only
// that a member created that much before the deletion is excused too.
const DeletionClockSkew = 2 * time.Second

// replacements returns the members created to replace an earlier pod:
//
//   - every member created at or after deleted (less DeletionClockSkew),
//     from when nvsnap deleted members of the namespace (a capture's, or a cold restore's
//     placeholders). Their controllers recreate them as each sees its pod
//     gone: a Deployment at once, a StatefulSet only once the old pod has
//     terminated, under the same name, so seconds after the rest are
//     Ready. That lag is nvsnap's deletion, not the controller waiting
//     for another member. An ordered start is read from a namespace's
//     first pod set, before nvsnap deleted any of it; once read, the
//     namespace's session keeps it (Session.ReplacementsSince is zero),
//     so a later capture there reads it again.
//   - a member of the same slot as a pod the namespace still shows, one
//     that failed or was evicted, or is being deleted, created before the
//     member. Each such pod explains one member. A predecessor deleted by
//     anything else and already gone leaves no evidence, and its
//     replacement still counts as an ordered start.
func (c Config) replacements(members []Member, pods []corev1.Pod, deleted time.Time) map[*corev1.Pod]bool {
	out := map[*corev1.Pod]bool{}
	if !deleted.IsZero() {
		// The mark is the agent's clock; a creation time is the API
		// server's, in whole seconds.
		from := deleted.Truncate(time.Second).Add(-DeletionClockSkew)
		for _, m := range members {
			if !m.Pod.CreationTimestamp.IsZero() && !m.Pod.CreationTimestamp.Time.Before(from) {
				out[m.Pod] = true
			}
		}
	}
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
