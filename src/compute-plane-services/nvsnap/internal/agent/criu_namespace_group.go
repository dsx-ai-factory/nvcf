// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Namespace groups. An NVCF instance is one namespace. A disaggregated one
// (a Dynamo graph whose prefill and decode engines exchange KV over NIXL)
// runs a decode gang (a Grove scaling group), prefill pods (plain
// PodCliques, each pod a whole engine) and the frontends they all use. Its
// engines hold UCX endpoints to each other, which a restore can rebind only
// between members of one capture session: captured apart, every
// prefill<->decode endpoint of a restored instance would be dead. And the
// decode gang's capture would freeze the frontends the prefill pods use.
//
// So with agent.namespaceGroupCapture on, such a namespace is captured as
// one group: every GPU pod of it, in a stable order (by PodClique, then the
// pod's index in it), with the companions their connections find
// (discoverCompanions over every GPU member). Its leader is decode rank 0
// (pod 0 of replica 0 of a scaling group), else the first pod in that order.
// Only the leader decides and captures; the other GPU pods stay held
// (capture_hold.go) until it does, and start no capture of their own (no
// identity-pool record of a prefill pod). The shared-companions guards,
// which keep one replica's capture from stopping what the others use, do
// not apply: the group is every replica.
//
// The trigger (namespaceGroupWanted) is narrow on purpose: an sr-* function
// namespace with the platform's function label, whose GPU pods are all
// Grove PodClique pods, at least two of them use NIXL, and they run more
// than one role. Anything else keeps today's rules.
//
// The group record says so (namespaceGroup "true") and names each GPU
// rank's slot (rankSlot.<i>: "<PodClique>/<index>"), from which a group
// restore can place the replacement pods. The restore is not built yet.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// groveCliqueLabel names a Grove pod's PodClique, its template.
	groveCliqueLabel = "grove.io/podclique"
	// groveCliquePodIndexLabel is a Grove pod's index in its PodClique.
	groveCliquePodIndexLabel = "grove.io/podclique-pod-index"

	// namespaceGroupKey marks a group record of a whole namespace.
	namespaceGroupKey = "namespaceGroup"
	// rankSlotKey holds GPU rank i's slot in a namespace group record.
	rankSlotKey = "rankSlot.%d"

	// retireNamespaceGroup is the reason a one-pod identity-pool record is
	// retired once a namespace group of its configuration is captured.
	retireNamespaceGroup = "namespace-group"
)

// grovePodCliques is the Grove PodClique resource.
var grovePodCliques = schema.GroupVersionResource{Group: "grove.io", Version: "v1alpha1", Resource: "podcliques"}

// groveClique is what a namespace group needs of a PodClique: how many
// pods it runs, and whether they request GPUs.
type groveClique struct {
	replicas int
	gpu      bool
}

// groupSlot is a GPU rank's place in its namespace: its PodClique and its
// index there.
type groupSlot struct {
	template string
	ordinal  int
}

func (s groupSlot) String() string { return s.template + "/" + strconv.Itoa(s.ordinal) }

// namespaceGroup is the capture group of a whole namespace.
type namespaceGroup struct {
	leader  *corev1.Pod
	members []*corev1.Pod // the GPU pods, in slot order
	slots   []groupSlot   // members[i]'s slot
}

// has reports whether p is a GPU member of g; false for a nil g.
func (g *namespaceGroup) has(p *corev1.Pod) bool {
	if g == nil {
		return false
	}
	for _, m := range g.members {
		if m.UID == p.UID {
			return true
		}
	}
	return false
}

// sameAs reports whether g and o have the same leader and members.
func (g *namespaceGroup) sameAs(o *namespaceGroup) bool {
	if g == nil || o == nil || g.leader.UID != o.leader.UID || len(g.members) != len(o.members) {
		return false
	}
	for i := range g.members {
		if g.members[i].UID != o.members[i].UID {
			return false
		}
	}
	return true
}

// liveGPUPods returns the pods of pods that request GPUs and have not ended
// or begun to end.
func liveGPUPods(pods []corev1.Pod) []*corev1.Pod {
	var out []*corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || !hasGPU(p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

// podCliqueSlot is p's slot from its Grove labels; false for a pod Grove
// did not create.
func podCliqueSlot(p *corev1.Pod) (groupSlot, bool) {
	t := p.Labels[groveCliqueLabel]
	o, err := strconv.Atoi(p.Labels[groveCliquePodIndexLabel])
	if t == "" || err != nil || o < 0 {
		return groupSlot{}, false
	}
	return groupSlot{template: t, ordinal: o}, true
}

// namespaceGroupWanted reports whether namespace ns, labelled nsLabels,
// with live GPU pods gpu, is captured as one group: an NVCF function
// namespace (sr-*, with the platform's function label that scopes its
// records) whose GPU pods are all Grove PodClique pods, at least two of
// which use NIXL, of more than one role (rootfsonly.PodRole; a pod that
// names none, a decode worker say, counts as a role of its own).
func namespaceGroupWanted(ns string, nsLabels map[string]string, gpu []*corev1.Pod) bool {
	if !strings.HasPrefix(ns, nvcaFunctionNSPrefix) || !strings.HasPrefix(criuScopeOf(ns, nsLabels), "function-version/") {
		return false
	}
	nixl := 0
	roles := map[string]bool{}
	for _, p := range gpu {
		if _, ok := podCliqueSlot(p); !ok {
			return false
		}
		if webhook.UsesNIXL(p) {
			nixl++
		}
		roles[rootfsonly.PodRole(p)] = true
	}
	return nixl >= 2 && len(roles) > 1
}

// namespaceInstanceGroup orders gpu, the namespace's live GPU pods, by
// PodClique and index, and picks the leader: decode rank 0 (pod 0 of
// replica 0 of a scaling group, a prefill one last), else the first pod.
// err when two pods claim one slot (a replacement beside the pod it
// replaces) or a pod has none.
func namespaceInstanceGroup(gpu []*corev1.Pod) (*namespaceGroup, error) {
	if len(gpu) == 0 {
		return nil, fmt.Errorf("no GPU pod")
	}
	type member struct {
		p    *corev1.Pod
		slot groupSlot
	}
	ms := make([]member, 0, len(gpu))
	seen := map[groupSlot]string{}
	for _, p := range gpu {
		s, ok := podCliqueSlot(p)
		if !ok {
			return nil, fmt.Errorf("GPU pod %s has no PodClique index", p.Name)
		}
		if other, dup := seen[s]; dup {
			return nil, fmt.Errorf("GPU pods %s and %s both hold slot %s", other, p.Name, s)
		}
		seen[s] = p.Name
		ms = append(ms, member{p, s})
	}
	sort.Slice(ms, func(i, j int) bool {
		if ms[i].slot.template != ms[j].slot.template {
			return ms[i].slot.template < ms[j].slot.template
		}
		return ms[i].slot.ordinal < ms[j].slot.ordinal
	})
	g := &namespaceGroup{members: make([]*corev1.Pod, len(ms)), slots: make([]groupSlot, len(ms))}
	for i, m := range ms {
		g.members[i], g.slots[i] = m.p, m.slot
	}
	for _, m := range g.members {
		if m.Labels[webhook.GroveScalingGroupLabel] == "" || m.Labels[webhook.GroveScalingGroupReplicaLabel] != "0" ||
			m.Labels[webhook.GroveScalingGroupPodLabel] != "0" {
			continue
		}
		if g.leader == nil || (rootfsonly.PodRole(g.leader) == "prefill" && rootfsonly.PodRole(m) != "prefill") {
			g.leader = m
		}
	}
	if g.leader == nil {
		g.leader = g.members[0]
	}
	return g, nil
}

// namespaceGroupCandidate reports whether pod may belong to a namespace
// group at all, from what it alone shows: the agent's switch is on, and it
// is a GPU pod of an NVCF function namespace.
func (a *Agent) namespaceGroupCandidate(pod *corev1.Pod) bool {
	return a.config.NamespaceGroupCapture && strings.HasPrefix(pod.Namespace, nvcaFunctionNSPrefix) && hasGPU(pod)
}

// namespaceGroupOf returns the namespace group pod is a GPU member of, or
// nil when none applies (namespaceGroupWanted). pods are the namespace's
// pods, listed now when nil. err when the namespace or its pods cannot be
// read, or its group cannot be told yet: the caller does not decide.
func (a *Agent) namespaceGroupOf(ctx context.Context, pod *corev1.Pod, pods []corev1.Pod) (*namespaceGroup, error) {
	if !a.namespaceGroupCandidate(pod) || pod.DeletionTimestamp != nil {
		return nil, nil
	}
	labels, err := a.namespaceLabels(ctx, pod.Namespace)
	if err != nil {
		return nil, fmt.Errorf("read namespace %s: %w", pod.Namespace, err)
	}
	if pods == nil {
		list, err := a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, fmt.Errorf("list the namespace's pods: %w", err)
		}
		pods = list.Items
	}
	gpu := liveGPUPods(pods)
	if !namespaceGroupWanted(pod.Namespace, labels, gpu) {
		return nil, nil
	}
	g, err := namespaceInstanceGroup(gpu)
	if err != nil {
		return nil, err
	}
	if !g.has(pod) {
		return nil, nil
	}
	return g, nil
}

// groveCliqueReplicas returns the PodCliques of namespace ns by name.
func (a *Agent) groveCliqueReplicas(ctx context.Context, ns string) (map[string]groveClique, error) {
	if a.groveCliques != nil {
		return a.groveCliques(ctx, ns)
	}
	if a.dynClient == nil {
		return nil, fmt.Errorf("no client for custom resources")
	}
	list, err := a.dynClient.Resource(grovePodCliques).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Grove PodCliques in %s: %w", ns, err)
	}
	out := make(map[string]groveClique, len(list.Items))
	for _, it := range list.Items {
		cl := groveClique{replicas: 1} // the API default
		if r, found, err := unstructured.NestedInt64(it.Object, "spec", "replicas"); err == nil && found {
			cl.replicas = int(r)
		}
		containers, _, _ := unstructured.NestedSlice(it.Object, "spec", "podSpec", "containers")
		for _, c := range containers {
			if _, ok, _ := unstructured.NestedFieldNoCopy(c.(map[string]any), "resources", "limits", "nvidia.com/gpu"); ok {
				cl.gpu = true
			}
		}
		out[it.GetName()] = cl
	}
	return out, nil
}

// namespaceGroupRanks returns g's GPU members, in slot order, once the
// whole namespace runs: every PodClique with GPUs runs all its pods, and
// every member passes keep. err names what is missing: the capture waits.
// Fail closed: PodCliques that cannot be read count as missing pods.
func (a *Agent) namespaceGroupRanks(ctx context.Context, g *namespaceGroup, keep func(*corev1.Pod) bool) ([]*corev1.Pod, error) {
	cliques, err := a.groveCliqueReplicas(ctx, g.leader.Namespace)
	if err != nil {
		return nil, err
	}
	running := map[string]int{}
	for i, m := range g.members {
		t := g.slots[i].template
		if cl, ok := cliques[t]; !ok || !cl.gpu {
			return nil, fmt.Errorf("GPU pod %s is of PodClique %s, which the namespace does not list with GPUs", m.Name, t)
		}
		running[t]++
	}
	names := make([]string, 0, len(cliques))
	for name := range cliques {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if cl := cliques[name]; cl.gpu && running[name] != cl.replicas {
			return nil, fmt.Errorf("PodClique %s runs %d of its %d GPU pods", name, running[name], cl.replicas)
		}
	}
	for _, m := range g.members {
		if !keep(m) {
			return nil, fmt.Errorf("GPU pod %s is not ready", m.Name)
		}
	}
	return g.members, nil
}

// recordNamespaceGroup marks data, a namespace group's capture outcome,
// and names each GPU rank's slot.
func recordNamespaceGroup(data map[string]string, g *namespaceGroup) {
	data[namespaceGroupKey] = "true"
	for i, s := range g.slots {
		data[fmt.Sprintf(rankSlotKey, i)] = s.String()
	}
}

// pooledRecord reports a record of one GPU pod without companions: an
// identity-pool slot (identity_pool.go) of a prefill pod captured alone,
// whose capture, verification or restore is not under way.
func pooledRecord(d map[string]string) bool {
	return d["state"] != criuGroupStateAlias && d[namespaceGroupKey] != "true" && recordGPURanks(d) == 1 &&
		!recordHasCompanions(d) && recordFinal(d)
}

// retirePooledRecords retires the one-pod records under the configuration
// keys of a namespace group's GPU ranks (group, the group's own key, is
// never one): an admission finds a pod's real record before the alias to
// its namespace group, and writeGroupAliases leaves a real record alone,
// so such a record would shadow the group for good. A configuration's
// identity pool is retired whole, from its top slot (retireUnit); one with
// a record that is not a finished one-pod record is left alone.
func (c *criuAutoRestorer) retirePooledRecords(ctx context.Context, group string, keys []string, log *logrus.Entry) {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	done := map[string]bool{group: true}
	for _, base := range keys {
		if done[base] {
			continue
		}
		done[base] = true
		var unit recordUnit
		ok := true
		for k := 0; k < identityPoolSlots && ok; k++ {
			cm, err := cms.Get(ctx, criuGroupConfigMapName(poolSlotKey(base, k)), metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				break
			}
			if err != nil {
				log.WithError(err).WithField("record", base).Warn("CRIU group capture: cannot read a rank's one-pod records; left as they are")
				ok = false
				break
			}
			if !pooledRecord(cm.Data) {
				ok = false
				break
			}
			unit = append(recordUnit{cm}, unit...) // highest slot first
		}
		if !ok || len(unit) == 0 {
			continue
		}
		n := c.a.retireUnit(ctx, unit, retireNamespaceGroup, map[string]any{"namespaceGroup": group})
		log.WithFields(logrus.Fields{"record": base, "retired": n, "of": len(unit)}).
			Info("CRIU group capture: retired the one-pod records of a rank's configuration; its pods restore with the namespace group")
	}
}

// namespaceGroupLogOnce logs, once per pod and a minute, why its namespace
// group cannot be told.
func (c *criuAutoRestorer) namespaceGroupLogOnce(pod *corev1.Pod, err error) {
	key := "nsgroup/" + string(pod.UID)
	if at, seen := c.attempted.Load(key); seen && time.Since(at.(time.Time)) < time.Minute {
		return
	}
	c.attempted.Store(key, time.Now())
	c.a.log.WithError(err).WithField("pod", pod.Namespace+"/"+pod.Name).
		Info("CRIU group capture: cannot tell the namespace's group yet; the pod stays held")
}
