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
// (pod 0 of replica 0 of a scaling group), else a prefill scaling group's
// rank 0, else the first pod in that order.
// Only the leader decides and captures; the other GPU pods stay held
// (capture_hold.go) until it does, and start no capture of their own (no
// identity-pool record of a prefill pod). The shared-companions guards,
// which keep one replica's capture from stopping what the others use, do
// not apply: the group is every replica.
//
// The trigger (namespaceGroupWanted) is narrow on purpose: an sr-* function
// namespace with the platform's function label, whose GPU pods are all
// Grove PodClique pods, at least two of them use NIXL, and they run more
// than one role. Anything else keeps today's rules. A namespace that does
// not qualify yet while a PodClique with GPUs still runs fewer pods than it
// wants (its other roles not created yet) is not told
// (namespaceGroupPending): its pods stay held, for at most
// namespaceGroupCompleteWait after each is warm, rather than be decided
// as lone pods.
//
// A namespace counts its GPU pods being deleted, but not ended, as long as
// no pod has taken their slot: while a captured instance is torn down (its
// decode pods first, say) it stays one group, and no prefill pod falls
// back to the rules of a lone pod.
//
// The group record is keyed by its GPU ranks' configurations alone
// (namespaceGroupRecordKey), so its leader finds it before discovering
// companions: an instance of a configuration already captured is not held
// again. It says namespaceGroup "true", names each GPU rank's slot
// (rankSlot.<i>: "<PodClique>/<index>"), and keeps its companions'
// configurations (namespaceGroupCompanions), a change of which is a new
// configuration.
//
// Once published, every member's configuration leads to the record (an
// alias), after the finished one-pod (identity-pool) records of the ranks'
// configurations are retired (retirePooledRecords). A new instance is then
// admitted as one group: each GPU pod as the placeholder of the rank of its
// own slot, claimed (webhook.CRIUGroup.RankSlot), each companion by its
// slot, all marked webhook.CRIUNamespaceGroupAnnotation. The placeholder of
// slot 0, decode rank 0, drives the restore of every placeholder of the
// record in the namespace (groupMember), in one fabric session and with one
// address map; a GPU pod of the namespace admitted outside it ends the
// restore at once (gpuPodOutsideNamespaceGroup).

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

const (
	// groveCliqueLabel names a Grove pod's PodClique, its template.
	groveCliqueLabel = webhook.GroveCliqueLabel
	// groveCliquePodIndexLabel is a Grove pod's index in its PodClique.
	groveCliquePodIndexLabel = webhook.GroveCliquePodIndexLabel

	// namespaceGroupKey marks a group record of a whole namespace.
	namespaceGroupKey = "namespaceGroup"
	// rankSlotKey holds GPU rank i's slot in a namespace group record.
	rankSlotKey = "rankSlot.%d"
	// namespaceGroupCompanionsKey holds a namespace group's companions'
	// configurations, comma-separated, in slot order.
	namespaceGroupCompanionsKey = "namespaceGroupCompanions"

	// namespaceGroupCompleteWait bounds how long a namespace group's leader,
	// warm, waits for the rest of the namespace (every pod of every
	// PodClique with GPUs, Ready) before the capture is given up and every
	// pod of the group released into service. A namespace group holds the
	// whole instance, every GPU pod and so every engine, out of service
	// while it waits, so the wait is far shorter than captureHoldLimit.
	// Grove schedules a PodCliqueSet's pods together (one PodGang), and the
	// engines load the same weights, so a healthy instance's GPU pods warm
	// within minutes of each other (unmeasured on DeepSeek); a pod missing
	// or unready 10 minutes after the leader is unschedulable or failing,
	// and the instance serves cold rather than waits on it.
	namespaceGroupCompleteWait = 10 * time.Minute

	// namespaceGroupCacheTTL bounds how long a namespace's group, read for
	// a pod's event, is reused for the events of its other pods.
	namespaceGroupCacheTTL = 10 * time.Second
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

// presentGPUPods returns the pods of pods that request GPUs and have not
// ended, those being deleted included.
func presentGPUPods(pods []corev1.Pod) []*corev1.Pod {
	var out []*corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || !hasGPU(p) {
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
// with GPU pods gpu (presentGPUPods), is captured as one group: an NVCF function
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

// namespaceInstanceGroup orders gpu, the namespace's GPU pods
// (presentGPUPods), by PodClique and index, and picks the leader: decode
// rank 0 (pod 0 of replica 0 of a scaling group, a prefill one last), else
// the first pod. The leader is moved to the front (slot 0). A pod being deleted keeps its slot until another takes it:
// the leader stays decode rank 0 while it is deleted, and never passes to a
// pod that cannot lead. err when two pods not being deleted (or two being
// deleted) claim one slot, or a pod has none.
func namespaceInstanceGroup(gpu []*corev1.Pod) (*namespaceGroup, error) {
	if len(gpu) == 0 {
		return nil, fmt.Errorf("no GPU pod")
	}
	type member struct {
		p    *corev1.Pod
		slot groupSlot
	}
	bySlot := map[groupSlot]*corev1.Pod{}
	for _, p := range gpu {
		s, ok := podCliqueSlot(p)
		if !ok {
			return nil, fmt.Errorf("GPU pod %s has no PodClique index", p.Name)
		}
		other, dup := bySlot[s]
		switch {
		case !dup:
			bySlot[s] = p
		case (other.DeletionTimestamp == nil) == (p.DeletionTimestamp == nil):
			return nil, fmt.Errorf("GPU pods %s and %s both hold slot %s", other.Name, p.Name, s)
		case p.DeletionTimestamp == nil:
			bySlot[s] = p // the replacement takes the slot of the pod it replaces
		}
	}
	ms := make([]member, 0, len(bySlot))
	for s, p := range bySlot {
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
	// The leader holds slot 0: the record's rank 0, whose placeholder
	// drives the group's restore (criuGroupRestoreLeader).
	for i, m := range g.members {
		if m == g.leader && i > 0 {
			lm, ls := g.members[i], g.slots[i]
			copy(g.members[1:i+1], g.members[:i])
			copy(g.slots[1:i+1], g.slots[:i])
			g.members[0], g.slots[0] = lm, ls
			break
		}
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
// nil when none applies (namespaceGroupWanted, or pod lost its slot to its
// replacement). pods are the namespace's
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
	gpu := presentGPUPods(pods)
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
		if m.DeletionTimestamp != nil {
			return nil, fmt.Errorf("GPU pod %s is being deleted", m.Name)
		}
		if !keep(m) {
			return nil, fmt.Errorf("GPU pod %s is not ready", m.Name)
		}
	}
	return g.members, nil
}

// namespaceGroupStillWhole re-reads the namespace group of leader, told
// earlier as nsg, from the cluster as it is now: nil only when it is still
// nsg (the same leader and GPU pods, sameAs) and whole, every PodClique
// with GPUs running as many pods as it wants now (namespaceGroupRanks).
// The pods nsg knows being unchanged does not say a rank was not added: a
// scaling raises a PodClique's replicas before its new pod exists. An
// error says why not, logged; again says whether to try the capture again
// (true for each). Readiness is not read again: the hold for the capture
// takes it away.
func (a *Agent) namespaceGroupStillWhole(ctx context.Context, leader *corev1.Pod, nsg *namespaceGroup, log *logrus.Entry) (again bool, err error) {
	now, err := a.namespaceGroupOf(ctx, leader, nil)
	if err != nil {
		log.WithError(err).Info("CRIU group capture: waiting to tell the namespace's group")
		return true, err
	}
	if !nsg.sameAs(now) {
		log.Info("CRIU group capture: the namespace's GPU pods changed while it warmed up; tried again")
		return true, errors.New("the namespace's GPU pods changed")
	}
	if _, err := a.namespaceGroupRanks(ctx, now, func(*corev1.Pod) bool { return true }); err != nil {
		log.WithError(err).Info("CRIU group capture: the namespace's GPU pods changed while it warmed up (a PodClique wants another number of pods); tried again")
		return true, err
	}
	return false, nil
}

// gpuCliqueCounts returns, for leader's namespace, how many pods each
// PodClique with GPUs wants (its spec, not the pods that exist), when
// leader is a Grove PodClique pod a namespace group could hold
// (namespaceGroupCandidate); nil otherwise. A capture that begins as one
// instance keeps it, to tell a role scaled since (namespaceStillNoGroup).
func (a *Agent) gpuCliqueCounts(ctx context.Context, leader *corev1.Pod) (map[string]int, error) {
	if !a.namespaceGroupCandidate(leader) {
		return nil, nil
	}
	if _, ok := podCliqueSlot(leader); !ok {
		return nil, nil
	}
	cliques, err := a.groveCliqueReplicas(ctx, leader.Namespace)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	for name, cl := range cliques {
		if cl.gpu {
			out[name] = cl.replicas
		}
	}
	return out, nil
}

// namespaceStillNoGroup re-reads, for leader, whose capture began as its
// own instance (no namespace group), whether its namespace is still not
// one: nil only when it is not one now (namespaceGroupOf), and every
// PodClique with GPUs wants as many pods as when the capture began
// (atStart, gpuCliqueCounts; nil when none was read), every role counted,
// one that wanted none then or did not exist included. A role scaled up
// has no pod yet; captured alone, the instance would stop the companions
// that role is coming to share. A role that wanted pods it never got when
// the capture began is not counted against it: that namespace was decided
// as no group (namespaceGroupCached, namespaceGroupCompleteWait). An error
// says why not, logged; again says whether to try the capture again (true
// for each).
func (a *Agent) namespaceStillNoGroup(ctx context.Context, leader *corev1.Pod, atStart map[string]int, log *logrus.Entry) (again bool, err error) {
	g, err := a.namespaceGroupOf(ctx, leader, nil)
	if err != nil {
		log.WithError(err).Info("CRIU group capture: waiting to tell the namespace's group")
		return true, err
	}
	if g != nil {
		log.WithField("leader", g.leader.Name).Info("CRIU group capture: the namespace became one group; this instance is not captured alone")
		return true, errors.New("the namespace became one group")
	}
	if atStart == nil {
		return false, nil
	}
	now, err := a.gpuCliqueCounts(ctx, leader)
	if err != nil {
		log.WithError(err).Info("CRIU group capture: waiting to read the namespace's PodCliques")
		return true, err
	}
	names := make([]string, 0, len(now)+len(atStart))
	for name := range now {
		names = append(names, name)
	}
	for name := range atStart {
		if _, ok := now[name]; !ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if now[name] != atStart[name] {
			err := fmt.Errorf("PodClique %s wants %d GPU pods, %d when the capture began", name, now[name], atStart[name])
			log.WithError(err).Info("CRIU group capture: the namespace's GPU roles were scaled while it warmed up; tried again")
			return true, err
		}
	}
	return false, nil
}

// recordNamespaceGroup marks data, a namespace group's capture outcome,
// and names each GPU rank's slot.
func recordNamespaceGroup(data map[string]string, g *namespaceGroup) {
	data[namespaceGroupKey] = "true"
	for i, s := range g.slots {
		data[fmt.Sprintf(rankSlotKey, i)] = s.String()
	}
}

// namespaceGroupRecordKey is the group record key of namespace group g in
// a tenant scope under driver major drv: its GPU ranks' configurations in
// slot order, so that its leader finds it before it knows the companions
// (whose configurations the record keeps, namespaceGroupCompanionsKey).
// Marked, so that it is never the key of another kind of group.
func namespaceGroupRecordKey(g *namespaceGroup, scope string, drv int) string {
	uris := make([]string, len(g.members))
	for i, m := range g.members {
		uris[i] = criuURI(m)
	}
	return criuGroupKeyDriver("namespace-group:"+instanceConfigURIOf(uris), scope, drv)
}

// namespaceGroupCompanionsChanged reports whether record d, a namespace
// group's, kept other companion configurations than uris. A record that
// keeps none (claimed, not yet captured) has not changed.
func namespaceGroupCompanionsChanged(d map[string]string, uris []string) bool {
	prev, ok := d[namespaceGroupCompanionsKey]
	return ok && prev != strings.Join(uris, ",")
}

// namespaceGroupCaptured reports whether the namespace group g has a record
// to leave alone (captured, being captured, or out of attempts), as a lone
// pod's is (considerGroupCapture): then its pods are not held for a
// capture. The companions are not known yet, so only the ranks' process
// configurations are compared; captureGroup compares the companions'.
func (c *criuAutoRestorer) namespaceGroupCaptured(ctx context.Context, g *namespaceGroup, scope string) bool {
	key := namespaceGroupRecordKey(g, scope, c.a.keyDriver(ctx))
	prev, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		return false
	}
	if prev.Data["state"] == criuGroupStateComplete {
		// What is left of making it every configuration's record (a pool
		// kept for a pod that restored from it, an alias not written).
		c.settleNamespaceGroup(ctx, key, false)
	}
	changed := len(processConfigChanged(prev.Data, g.members, len(g.members), nil)) > 0 || namespaceGroupSlotsChanged(prev.Data, g)
	return !c.groupRecaptures(ctx, prev.Data) && (!replaceableRecord(prev.Data, time.Now()) || !changed)
}

// namespaceGroupSlotsChanged reports whether record d, a namespace
// group's, names another slot for a GPU rank than g has (a PodClique
// renamed with its configuration kept). A record that names none (claimed,
// not yet captured) has not changed.
func namespaceGroupSlotsChanged(d map[string]string, g *namespaceGroup) bool {
	for i, s := range g.slots {
		if prev, ok := d[fmt.Sprintf(rankSlotKey, i)]; ok && prev != s.String() {
			return true
		}
	}
	return false
}

// namespaceGroupPending returns an error while the namespace group verdict
// "no group" is not final yet: the namespace could be one (an NVCF
// function namespace whose GPU pods, gpu, are all Grove PodClique pods),
// and a PodClique with GPUs runs fewer pods than it wants, so a role may
// still come. Fail closed: PodCliques that cannot be read leave it
// pending. The caller bounds the wait per pod (namespaceGroupCompleteWait).
func (a *Agent) namespaceGroupPending(ctx context.Context, pod *corev1.Pod, nsLabels map[string]string, gpu []*corev1.Pod) error {
	if !strings.HasPrefix(criuScopeOf(pod.Namespace, nsLabels), "function-version/") {
		return nil
	}
	running := map[string]int{}
	for _, p := range gpu {
		s, ok := podCliqueSlot(p)
		if !ok {
			return nil
		}
		running[s.template]++
	}
	cliques, err := a.groveCliqueReplicas(ctx, pod.Namespace)
	if err != nil {
		return fmt.Errorf("whether the namespace is one group: %w", err)
	}
	names := make([]string, 0, len(cliques))
	for name := range cliques {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if cl := cliques[name]; cl.gpu && running[name] < cl.replicas {
			return fmt.Errorf("PodClique %s runs %d of its %d GPU pods, so whether the namespace is one group is not known yet", name, running[name], cl.replicas)
		}
	}
	return nil
}

// namespaceGroupEntry is a namespace's group as read for one pod's event:
// the group (nil for none) and the GPU pods it was told from.
type namespaceGroupEntry struct {
	g   *namespaceGroup
	gpu map[string]bool // UIDs
	at  time.Time
}

var namespaceGroupCache sync.Map // namespace -> namespaceGroupEntry

// namespaceGroupCached is namespaceGroupOf for a pod's event, reusing for
// namespaceGroupCacheTTL what an event of another pod of the namespace
// read. A pod the read did not see (created since) reads again. Callers
// that act on the group once for good (a capture, its release) read it
// afresh.
func (a *Agent) namespaceGroupCached(ctx context.Context, pod *corev1.Pod) (*namespaceGroup, error) {
	if !a.namespaceGroupCandidate(pod) || pod.DeletionTimestamp != nil {
		return nil, nil
	}
	if e, ok := namespaceGroupCache.Load(pod.Namespace); ok {
		e := e.(namespaceGroupEntry)
		if time.Since(e.at) < namespaceGroupCacheTTL && e.gpu[string(pod.UID)] {
			if e.g.has(pod) {
				return e.g, nil
			}
			return nil, nil
		}
	}
	list, err := a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list the namespace's pods: %w", err)
	}
	g, err := a.namespaceGroupOf(ctx, pod, list.Items)
	if err != nil {
		return nil, err
	}
	gpu := presentGPUPods(list.Items)
	e := namespaceGroupEntry{gpu: map[string]bool{}, at: time.Now()}
	for _, p := range gpu {
		e.gpu[string(p.UID)] = true
	}
	if g != nil {
		// The group pod belongs to is the namespace's, whichever pod asks.
		e.g = g
	} else if labels, lerr := a.namespaceLabels(ctx, pod.Namespace); lerr == nil && !namespaceGroupWanted(pod.Namespace, labels, gpu) {
		// No group, unless the namespace still comes up: then nothing is
		// decided, and nothing cached. A pod warm for longer than
		// namespaceGroupCompleteWait is decided as no group, but for
		// itself only: the others' waits are their own.
		if err := a.namespaceGroupPending(ctx, pod, labels, gpu); err != nil {
			if since, warm := capturehold.WarmSince(pod); warm && time.Since(since) > namespaceGroupCompleteWait {
				return nil, nil
			}
			return nil, err
		}
		e.g = nil
	} else {
		return nil, nil // pod alone lost its slot: not cached
	}
	// Entries past their use are dropped, so namespaces that are gone
	// are not kept.
	namespaceGroupCache.Range(func(k, v any) bool {
		if time.Since(v.(namespaceGroupEntry).at) >= namespaceGroupCacheTTL {
			namespaceGroupCache.Delete(k)
		}
		return true
	})
	namespaceGroupCache.Store(pod.Namespace, e)
	return g, nil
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

// namespaceGroupPlaceholder reports a placeholder admitted to restore a
// namespace group (webhook.CRIUNamespaceGroupAnnotation).
func namespaceGroupPlaceholder(p *corev1.Pod) bool {
	return p.Annotations[webhook.CRIUGroupAnnotation] != "" && p.Annotations[webhook.CRIUNamespaceGroupAnnotation] == "true"
}

// namespaceGroupAdmits is criuGroupAdmits for a GPU rank of namespace group
// g: no GPU pod of its namespace runs but the placeholders of g's restore
// and the captured pods leaving for it (the capture's own instance). A
// namespace group restores a whole instance; a pod of one that runs is
// replaced cold, alone.
func (a *Agent) namespaceGroupAdmits(ctx context.Context, pod *corev1.Pod, g webhook.CRIUGroup) (bool, string) {
	pods, err := a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, fmt.Sprintf("cannot list the instance's pods: %v", err)
	}
	if p := gpuPodOutside(pods.Items, g, pod, false, time.Now(), a.leavingPod); p != nil {
		return false, fmt.Sprintf("GPU pod %s of the namespace already runs outside the namespace's group restore; this pod replaces one rank", p.Name)
	}
	return true, ""
}

// gpuPodOutside returns a GPU pod of pods, other than self, that is neither
// a placeholder of g's restore nor leaving for it; nil when there is none.
// restoredInside counts a pod g's restore already restored as inside it: a
// restore marks its pods restored one by one, and a peer marked first is
// no stray. Admission does not (restoredInside false): a running restored
// instance is no restore to join.
func gpuPodOutside(pods []corev1.Pod, g webhook.CRIUGroup, self *corev1.Pod, restoredInside bool, now time.Time, leaving func(webhook.CRIUGroup, *corev1.Pod, time.Time) bool) *corev1.Pod {
	for i := range pods {
		p := &pods[i]
		if (self != nil && p.Name == self.Name) || p.DeletionTimestamp != nil || !hasGPU(p) ||
			p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || leaving(g, p, now) {
			continue
		}
		if p.Annotations[webhook.CRIUGroupAnnotation] == g.Key && (restoredInside || p.Annotations[webhook.CRIURestoredAnnotation] == "") {
			continue // a placeholder of this restore, or one it restored
		}
		return p
	}
	return nil
}

// gpuPodOutsideNamespaceGroup is why the restore of namespace group key
// cannot run in pods' namespace: a GPU pod admitted outside it. nil when
// there is none, or when the record cannot be read (the wait decides).
func (a *Agent) gpuPodOutsideNamespaceGroup(ctx context.Context, pods []corev1.Pod, key string) error {
	g, ok := a.lookupCRIUGroup(ctx, key)
	if !ok {
		return nil
	}
	if p := gpuPodOutside(pods, g, nil, true, time.Now(), a.leavingPod); p != nil {
		return fmt.Errorf("%w: GPU pod %s of the namespace runs outside its group restore", errNamespaceGroupShape, p.Name)
	}
	return nil
}

// rankKeys are the record keys of the ranks' configurations uris.
func rankKeys(uris []string, scope string, drv int) []string {
	out := make([]string, len(uris))
	for i, u := range uris {
		out[i] = criuGroupKeyDriver(u, scope, drv)
	}
	return out
}

// retireNamespaceGroup is the reason a record is retired once a namespace
// group of its configuration is verified.
const retireNamespaceGroup = "namespace-group"

const (
	// namespaceGroupConfigsKey holds a namespace group's members'
	// configurations, comma-separated, in slot order, and
	// namespaceGroupScopeKey the tenant scope it was captured in:
	// settleNamespaceGroup writes the aliases of those configurations.
	namespaceGroupConfigsKey = "namespaceGroupConfigs"
	namespaceGroupScopeKey   = "namespaceGroupScope"
	// namespaceGroupSourceKey is the namespace a namespace group was
	// captured in, whose replacements verify it.
	namespaceGroupSourceKey = "namespaceGroupSource"
	// lastAdmittedKey is when admission last handed a pod a record it
	// restores from alone (stampAdmitted).
	lastAdmittedKey = "lastAdmittedAt"

	// shadowRetireGrace is how long a record that would hide a namespace
	// group must have been unused (no capture, verification, restore or
	// admission) before it is retired: longer than an admitted pod takes
	// to run and be restored (criuGroupPlaceholderWait, then the restore),
	// so a pod admitted from it, not yet persisted or not yet restored, is
	// never left without its record.
	shadowRetireGrace = criuGroupPlaceholderWait + restoredServeDeadline
	// namespaceGroupSettleEvery bounds how often an agent settles one
	// namespace group record (aliases, retirements) on its own events.
	namespaceGroupSettleEvery = 5 * time.Minute
	// namespaceGroupKeptRetry is how soon a settle that kept a record (in
	// use, or used recently) may run again.
	namespaceGroupKeptRetry = time.Minute
	// namespaceGroupPlaceholderWait bounds how long a placeholder of a
	// namespace group other than its leader waits for the group's restore
	// (a leader admitted cold, or from another record, never drives it).
	namespaceGroupPlaceholderWait = criuGroupPlaceholderWait + 5*time.Minute
)

// errNamespaceGroupShape ends a namespace group's restore as not run
// without counting it against the record: the namespace does not hold the
// instance the record restores (a GPU pod admitted outside it, the agent's
// switch off), which says nothing about the capture.
var errNamespaceGroupShape = errors.New("the namespace cannot restore as the namespace group")

// verifyScope is the scope of the aliases that lead the namespace ns, whose
// capture is being verified, to its namespace group record: no other
// namespace looks them up (lookupCRIUGroupFor).
func verifyScope(scope, ns string) string { return scope + "\x00verify-ns=" + ns }

// shadowingRecord reports a record under a rank's configuration key that
// would keep the pods of that configuration from their namespace group's
// alias, and may be retired for it: a real record (no alias, no namespace
// group), finished (recordFinal), unused for shadowRetireGrace at now. A
// one-pod identity-pool slot of a prefill pod, or the decode gang's own
// record when the gang was captured without companions.
func shadowingRecord(d map[string]string, created, now time.Time) bool {
	if d["state"] == criuGroupStateAlias || d[namespaceGroupKey] == "true" || !recordFinal(d) {
		return false
	}
	last := recordLastActive(d, created)
	return !last.IsZero() && now.Sub(last) >= shadowRetireGrace
}

// recordLastActive is the last capture, verification, restore or admission
// of record d, created at created.
func recordLastActive(d map[string]string, created time.Time) time.Time {
	last := created
	for _, k := range []string{"startedAt", "verifiedAt", groupAbandonedKey, lastAdmittedKey} {
		if t, err := time.Parse(time.RFC3339, d[k]); err == nil && t.After(last) {
			last = t
		}
	}
	for _, e := range strings.Fields(d[groupRestoresKey]) {
		at, _, _ := strings.Cut(e, "=")
		if t, err := time.Parse(time.RFC3339, at); err == nil && t.After(last) {
			last = t
		}
	}
	return last
}

// retireShadowing retires the records under the configuration keys of a
// namespace group's GPU ranks (group, its own key, is never one) that
// would keep those configurations' pods from the group (shadowingRecord):
// admission finds a pod's real record before the alias to its group, and
// writeGroupAliases leaves a real record alone. It reports the keys whose
// records are kept, for which no alias can be written yet.
//
// A configuration's records (its identity pool) are retired whole, from
// the top slot (retireUnit), and only when every one may be and no
// placeholder anywhere waits to restore from one: a pod admitted from it
// and not restored keeps the whole pool. A record of several members (the
// decode gang's own) is kept while any live pod restored from it runs: a
// group restore's engines are watched through its record's restored pods. Each delete names the record's
// resourceVersion, so one used since it was read is kept. A pool that is
// kept is tried again by the next settle (settleNamespaceGroup).
//
// Pods already restored from a retired one-pod record run on: their
// checkpoints are in use on their nodes, which the reaper never removes,
// and a lone restore's engine is watched through its agent's own restore
// record (restoredRecordOf), not the group record.
func (c *criuAutoRestorer) retireShadowing(ctx context.Context, group string, keys []string, now time.Time, log *logrus.Entry) (kept map[string]bool) {
	cms := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace())
	kept = map[string]bool{}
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
			if err == nil && cm.Data["state"] == criuGroupStateAlias && k == 0 {
				break // an alias: writeGroupAliases points it at the group
			}
			if err != nil || !shadowingRecord(cm.Data, cm.CreationTimestamp.Time, now) {
				ok = false
				break
			}
			pending, err := c.a.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: webhook.CRIUGroupLabel + "=" + poolSlotKey(base, k)})
			if err != nil {
				ok = false
				break
			}
			group := recordGPURanks(cm.Data) > 1 || recordHasCompanions(cm.Data)
			for i := range pending.Items {
				p := &pending.Items[i]
				if p.DeletionTimestamp != nil {
					continue
				}
				if p.Annotations[webhook.CRIURestoredAnnotation] == "" || group {
					// A restore from it is admitted and has not run, or a
					// group restored from it is watched through it.
					ok = false
				}
			}
			unit = append(recordUnit{cm}, unit...) // highest slot first
		}
		if !ok {
			kept[base] = true
			log.WithField("record", base).Info("CRIU group capture: a rank's own records are in use, recently used or unreadable; kept for now, tried again later")
			continue
		}
		if len(unit) == 0 {
			continue
		}
		if n := c.a.retireUnit(ctx, unit, retireNamespaceGroup, map[string]any{"namespaceGroup": group}); n < len(unit) {
			kept[base] = true
		}
		log.WithFields(logrus.Fields{"record": base, "of": len(unit)}).
			Info("CRIU group capture: retired a rank's own records; its pods restore with the namespace group")
	}
	return kept
}

// settleNamespaceGroup makes a verified namespace group (record key) the
// record every member's configuration restores from, in its whole scope:
// it retires the records that would hide it (retireShadowing) and writes
// the aliases of every member's configuration (writeGroupAliases), and
// removes the aliases that led only its captured namespace to it while it
// was verified. Idempotent: each call does what is left, so a pool kept
// for a pod that restored from it, or an alias whose write failed, is done
// by a later call. Called when the record is verified (considerVerify), and
// again, at most every namespaceGroupSettleEvery unless forced, on a new
// instance's leader (considerGroupCapture) and on the node sweep
// (settleNamespaceGroups). Bounded: one record's ranks' keys, each at most
// identityPoolSlots records.
func (c *criuAutoRestorer) settleNamespaceGroup(ctx context.Context, key string, force bool) {
	if !c.a.config.NamespaceGroupCapture {
		return
	}
	now := time.Now()
	if !force {
		if at, ok := c.namespaceGroupSettled.Load(key); ok && now.Sub(at.(time.Time)) < namespaceGroupSettleEvery {
			return
		}
	}
	c.namespaceGroupSettled.Store(key, now)
	log := c.a.log.WithField("criuGroup", key)
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		return
	}
	d := cm.Data
	if d["state"] != criuGroupStateComplete || d[namespaceGroupKey] != "true" || d[namespaceGroupConfigsKey] == "" {
		return
	}
	uris := strings.Split(d[namespaceGroupConfigsKey], ",")
	ranks := recordGPURanks(d)
	if ranks < 1 || ranks > len(uris) {
		return
	}
	scope, drv := d[namespaceGroupScopeKey], recordDriver(d)
	kept := c.retireShadowing(ctx, key, rankKeys(uris[:ranks], scope, drv), now, log)
	if len(kept) > 0 {
		// Retried on the next settle; the other members' aliases now.
		c.namespaceGroupSettled.Store(key, now.Add(-namespaceGroupSettleEvery+namespaceGroupKeptRetry))
	}
	if failed := c.writeGroupAliases(ctx, key, scope, drv, uris, ranks, log); failed > 0 {
		c.namespaceGroupSettled.Delete(key) // tried again on the next event
	}
	if ns := d[namespaceGroupSourceKey]; ns != "" {
		for _, u := range uris {
			ak := criuGroupKeyDriver(u, verifyScope(scope, ns), drv)
			if err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Delete(ctx, criuGroupConfigMapName(ak), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				log.WithError(err).Debug("CRIU group capture: cannot remove a verification alias; it leads nowhere now")
			}
		}
	}
}

// settleNamespaceGroups settles the verified namespace group records among
// records (the node sweep's list).
func (c *criuAutoRestorer) settleNamespaceGroups(ctx context.Context, records []corev1.ConfigMap) {
	if !c.a.config.NamespaceGroupCapture {
		return
	}
	for i := range records {
		if d := records[i].Data; d[namespaceGroupKey] == "true" && d["state"] == criuGroupStateComplete {
			c.settleNamespaceGroup(ctx, strings.TrimPrefix(records[i].Name, criuGroupConfigMapPrefix), false)
		}
	}
}

// stampAdmitted notes on record key that admission handed a pod a record it
// restores from alone: retireShadowing leaves such a record for
// shadowRetireGrace. Off the admission's path, at most once a minute per
// record, while the record was active recently; on it when the record has
// been idle for nearly shadowRetireGrace, so that a retirement either sees
// the stamp, conflicts with it (it deletes at the version it read), or has
// deleted the record already: then gone is true and the pod starts cold
// rather than restore from a record that is gone.
func (a *Agent) stampAdmitted(ctx context.Context, key string) (gone bool) {
	if !a.config.NamespaceGroupCapture || a.kubeClient == nil {
		return false
	}
	now := time.Now()
	cms := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace())
	if cm, err := cms.Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{}); apierrors.IsNotFound(err) {
		return true
	} else if err == nil && now.Sub(recordLastActive(cm.Data, cm.CreationTimestamp.Time)) >= shadowRetireGrace-5*time.Minute {
		admittedStamps.Store(key, now)
		patch := fmt.Sprintf(`{"data":{%q:%q}}`, lastAdmittedKey, now.UTC().Format(time.RFC3339))
		_, perr := cms.Patch(ctx, criuGroupConfigMapName(key), types.MergePatchType, []byte(patch), metav1.PatchOptions{})
		return apierrors.IsNotFound(perr)
	}
	if at, ok := admittedStamps.Load(key); ok && now.Sub(at.(time.Time)) < time.Minute {
		return false
	}
	admittedStamps.Store(key, now)
	stamp := func() {
		ctx, cancel := context.WithTimeout(context.Background(), recordNameWait)
		defer cancel()
		patch := fmt.Sprintf(`{"data":{%q:%q}}`, lastAdmittedKey, now.UTC().Format(time.RFC3339))
		if _, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).Patch(ctx, criuGroupConfigMapName(key), types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
			admittedStamps.Delete(key)
			a.log.WithError(err).WithField("criuGroup", key).Debug("CRIU group restore: cannot note the record's admission")
		}
	}
	if stampAdmittedInline {
		stamp()
		return false
	}
	go stamp()
	return false
}

var admittedStamps sync.Map // record key -> last stamp

// stampAdmittedInline stamps on the caller's path; for tests.
var stampAdmittedInline = false

// restoreStartedAnnotation is set on a namespace group's leader placeholder
// when its restore begins (restoreGroup): the other placeholders wait for
// it rather than end it (considerNamespaceGroupPlaceholder).
const restoreStartedAnnotation = "nvsnap.io/criu-group-restore-started"

// namespaceGroupRestoreBound is the longest any namespace group placeholder
// waits, whatever its leader says: the leader's wait for its placeholders,
// its restore, and a margin. Nothing waits for ever.
const namespaceGroupRestoreBound = criuGroupPlaceholderWait + criuAutoRestoreTimeout + 10*time.Minute

// namespaceGroupWaitOver says why pod, a namespace group placeholder other
// than its leader, waits in vain at now; "" while it may still be restored.
// leader is the group's live slot-0 placeholder in its namespace, or nil
// (none, or one that started cold). With a leader whose restore has
// started, it waits for that restore (up to namespaceGroupRestoreBound
// from the start); with a leader not started yet, for the leader's own
// placeholder wait; with none, for namespaceGroupPlaceholderWait from its
// own admission. Past namespaceGroupRestoreBound from its admission, it
// is over regardless.
func namespaceGroupWaitOver(pod, leader *corev1.Pod, now time.Time) string {
	if now.Sub(pod.CreationTimestamp.Time) >= namespaceGroupRestoreBound {
		return fmt.Sprintf("namespace group placeholder not restored after %s", namespaceGroupRestoreBound)
	}
	if leader == nil {
		if now.Sub(pod.CreationTimestamp.Time) >= namespaceGroupPlaceholderWait {
			return fmt.Sprintf("namespace group placeholder not restored after %s, and no leader drives its restore", namespaceGroupPlaceholderWait)
		}
		return ""
	}
	if at, err := time.Parse(time.RFC3339, leader.Annotations[restoreStartedAnnotation]); err == nil {
		if now.Sub(at) >= criuAutoRestoreTimeout+5*time.Minute {
			return fmt.Sprintf("the leader's restore started %s ago and has not ended", now.Sub(at).Round(time.Second))
		}
		return ""
	}
	if now.Sub(leader.CreationTimestamp.Time) >= namespaceGroupPlaceholderWait {
		return fmt.Sprintf("the leader's restore has not started %s after its admission", namespaceGroupPlaceholderWait)
	}
	return ""
}

// namespaceGroupLeader returns the live, not cold, slot-0 placeholder of
// group key among pods, or nil.
func namespaceGroupLeader(pods []corev1.Pod, key string) *corev1.Pod {
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || p.Annotations[webhook.CRIUGroupAnnotation] != key || !namespaceGroupPlaceholder(p) || coldStarted(p) {
			continue
		}
		if o, _, ok := podRank(p, webhook.CRIUGroupOrdinalAnnotation, webhook.CRIUGroupSizeAnnotation); ok && o == 0 {
			return p
		}
	}
	return nil
}

// considerNamespaceGroupPlaceholder ends the restore of a namespace group
// placeholder other than its leader that waits in vain
// (namespaceGroupWaitOver), at once when a GPU pod of its namespace runs
// outside the restore, or when the agent's switch is off. Its group's
// placeholders are deleted, as for a failed restore, and their
// replacements start cold. A placeholder its group record names as
// restored (its own mark failed) is restored, not waiting.
func (c *criuAutoRestorer) considerNamespaceGroupPlaceholder(ctx context.Context, pod *corev1.Pod) {
	if !namespaceGroupPlaceholder(pod) || isCompanion(pod) || pod.Annotations[webhook.CRIURestoredAnnotation] != "" || pod.DeletionTimestamp != nil {
		return
	}
	if o, _, ok := podRank(pod, webhook.CRIUGroupOrdinalAnnotation, webhook.CRIUGroupSizeAnnotation); !ok || o == 0 {
		return // the leader drives, and ends, the restore itself
	}
	key := pod.Annotations[webhook.CRIUGroupAnnotation]
	var cause error
	if !c.a.config.NamespaceGroupCapture {
		cause = fmt.Errorf("%w: the agent's namespace group switch is off", errNamespaceGroupShape)
	} else {
		pods, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return
		}
		if why := namespaceGroupWaitOver(pod, namespaceGroupLeader(pods.Items, key), time.Now()); why != "" {
			cause = errors.New(why)
		} else {
			cause = c.a.gpuPodOutsideNamespaceGroup(ctx, pods.Items, key)
		}
	}
	if cause == nil {
		return
	}
	if cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{}); err == nil {
		for _, uid := range restoredPodUIDs(cm.Data[groupRestoredPodsKey]) {
			if uid == pod.UID {
				return // restored; its mark is set on a later event
			}
		}
	}
	attempt := "nsgroup-wait/" + string(pod.UID)
	if _, busy := c.attempted.LoadOrStore(attempt, struct{}{}); busy {
		return
	}
	log := c.a.log.WithFields(logrus.Fields{"pod": pod.Namespace + "/" + pod.Name, "criuGroup": key})
	c.failGroup(ctx, pod, key, false, cause, log)
	if cur, err := c.a.kubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); err == nil && cur.UID == pod.UID && cur.DeletionTimestamp == nil {
		// Not ended (its namespace could not be listed): tried again.
		c.attempted.Delete(attempt)
	}
}
