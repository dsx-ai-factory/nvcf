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
	return !c.groupRecaptures(ctx, prev.Data) &&
		!(replaceableRecord(prev.Data, time.Now()) && len(processConfigChanged(prev.Data, g.members, len(g.members), nil)) > 0)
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
	e := namespaceGroupEntry{gpu: map[string]bool{}, at: time.Now()}
	for _, p := range presentGPUPods(list.Items) {
		e.gpu[string(p.UID)] = true
	}
	if g != nil {
		// The group pod belongs to is the namespace's, whichever pod asks.
		e.g = g
	} else if labels, lerr := a.namespaceLabels(ctx, pod.Namespace); lerr == nil && !namespaceGroupWanted(pod.Namespace, labels, presentGPUPods(list.Items)) {
		e.g = nil
	} else {
		return nil, nil // pod alone lost its slot: not cached
	}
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
	if p := gpuPodOutside(pods.Items, g, pod, time.Now(), a.leavingPod); p != nil {
		return false, fmt.Sprintf("GPU pod %s of the namespace already runs outside the namespace's group restore; this pod replaces one rank", p.Name)
	}
	return true, ""
}

// gpuPodOutside returns a GPU pod of pods, other than self, that is neither
// a placeholder of g's restore nor leaving for it; nil when there is none.
func gpuPodOutside(pods []corev1.Pod, g webhook.CRIUGroup, self *corev1.Pod, now time.Time, leaving func(webhook.CRIUGroup, *corev1.Pod, time.Time) bool) *corev1.Pod {
	for i := range pods {
		p := &pods[i]
		if (self != nil && p.Name == self.Name) || p.DeletionTimestamp != nil || !hasGPU(p) ||
			p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || leaving(g, p, now) {
			continue
		}
		if p.Annotations[webhook.CRIUGroupAnnotation] == g.Key && p.Annotations[webhook.CRIURestoredAnnotation] == "" {
			continue // a placeholder of this restore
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
	if p := gpuPodOutside(pods, g, nil, time.Now(), a.leavingPod); p != nil {
		return fmt.Errorf("GPU pod %s of the namespace runs outside its group restore; the instance cannot restore as one", p.Name)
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

// retireNamespaceGroup is the reason a one-pod record is retired once a
// namespace group of its configuration is captured.
const retireNamespaceGroup = "namespace-group"

// pooledRecord reports a record of one GPU pod without companions (an
// identity-pool slot, identity_pool.go, of a prefill pod captured alone)
// whose capture, verification or restore is not under way.
func pooledRecord(d map[string]string) bool {
	return d["state"] != criuGroupStateAlias && d[namespaceGroupKey] != "true" && recordGPURanks(d) == 1 &&
		!recordHasCompanions(d) && recordFinal(d)
}

// retirePooledRecords retires the one-pod records under the configuration
// keys of a namespace group's GPU ranks (group, its own key, is never one).
// Admission finds a pod's real record before the alias to its namespace
// group, and writeGroupAliases leaves a real record alone, so such a record
// would keep the pods of its configuration from the group.
//
// A configuration's records (its identity pool) are retired whole, from the
// top slot (retireUnit), and only when every one is a finished one-pod
// record and no placeholder anywhere waits to restore from one: a pod
// admitted from it and not restored yet keeps the whole pool. Each delete
// names the record's resourceVersion, so one used since it was read is
// kept. Pods already restored from a retired record run on (their
// checkpoints are in use on their nodes, which the reaper never removes);
// only the restored-engine watch of those pods ends with the record.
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
			if err != nil || !pooledRecord(cm.Data) {
				ok = false
				break
			}
			pending, err := c.a.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{LabelSelector: webhook.CRIUGroupLabel + "=" + poolSlotKey(base, k)})
			if err != nil {
				ok = false
				break
			}
			for i := range pending.Items {
				p := &pending.Items[i]
				if p.DeletionTimestamp == nil && p.Annotations[webhook.CRIURestoredAnnotation] == "" {
					ok = false // a restore from it is admitted and has not run
				}
			}
			unit = append(recordUnit{cm}, unit...) // highest slot first
		}
		if !ok {
			log.WithField("record", base).Info("CRIU group capture: a rank's one-pod records are in use or unreadable; kept, and its pods start without the namespace group")
			continue
		}
		if len(unit) == 0 {
			continue
		}
		n := c.a.retireUnit(ctx, unit, retireNamespaceGroup, map[string]any{"namespaceGroup": group})
		log.WithFields(logrus.Fields{"record": base, "retired": n, "of": len(unit)}).
			Info("CRIU group capture: retired the one-pod records of a rank's configuration; its pods restore with the namespace group")
	}
}
