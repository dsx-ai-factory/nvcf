// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// dsPlaceholders are the DeepSeek instance of ns admitted as placeholders
// of namespace group record key: its 14 GPU ranks (decode rank 0 first)
// and two frontends, slots 0 to 15, running, not restored.
func dsPlaceholders(t *testing.T, ns, key string) []*corev1.Pod {
	t.Helper()
	pods := deepSeekPods(ns)
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	members := append([]*corev1.Pod{}, g.members...)
	members = append(members, podNamed(pods, dsFrontend+"-0"), podNamed(pods, dsFrontend+"-1"))
	out := make([]*corev1.Pod, len(members))
	for i, m := range members {
		p := m.DeepCopy()
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[webhook.CRIUGroupAnnotation] = key
		p.Annotations[webhook.CRIUGroupOrdinalAnnotation] = strconv.Itoa(i)
		p.Annotations[webhook.CRIUGroupSizeAnnotation] = strconv.Itoa(len(members))
		p.Annotations[webhook.CRIUNamespaceGroupAnnotation] = "true"
		p.Annotations[webhook.CRIURestoreAnnotation] = fmt.Sprintf("ck-%d", i)
		p.Annotations[webhook.CRIURestoreContainerAnnotation] = "main"
		if i >= len(g.members) {
			p.Annotations[webhook.CRIUGroupCompanionAnnotation] = "true"
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		out[i] = p
	}
	return out
}

// The restore of a namespace group is led by the placeholder of decode
// rank 0 (slot 0) and collects every placeholder of its record in the
// namespace, whatever its controller, in slot order; a doubled GPU slot is
// refused. Placeholders that are not a namespace group's keep the rule by
// instance (flag-off records unchanged).
func TestNamespaceGroupRestore_Members(t *testing.T) {
	const ns, key = "sr-ds-restore", "nsg-key"
	ph := dsPlaceholders(t, ns, key)
	leader := ph[0]
	if k, size, ok := criuGroupRestoreLeader(leader); !ok || k != key || size != 16 || leader.Name != dsDecodeLdr+"-0" {
		t.Fatalf("leader %s: key %q size %d ok %v; want decode rank 0 leading 16", leader.Name, k, size, ok)
	}
	for _, p := range ph[1:] {
		if _, _, ok := criuGroupRestoreLeader(p); ok {
			t.Errorf("%s also leads", p.Name)
		}
	}
	keep := func(p *corev1.Pod) bool {
		_, _, running := criuRestoreTarget(p)
		return p.Annotations[webhook.CRIUGroupAnnotation] == key && running
	}
	ranks, err := instanceRanks(podsOf(ph), leader, 16, webhook.CRIUGroupOrdinalAnnotation, webhook.CRIUGroupSizeAnnotation, keep)
	if err != nil || len(ranks) != 16 {
		t.Fatalf("placeholders collected: %d (err %v), want 16", len(ranks), err)
	}
	for i, r := range ranks {
		if r != nil && r.Annotations[webhook.CRIUGroupOrdinalAnnotation] != strconv.Itoa(i) {
			t.Errorf("rank %d is %s", i, r.Name)
		}
	}
	if got := len(groupPlaceholders(podsOf(ph), leader, key, false)); got != 16 {
		t.Errorf("groupPlaceholders = %d, want 16 (a failure ends every one)", got)
	}
	// Another namespace's placeholder of the same record is not a member.
	other := ph[5].DeepCopy()
	other.Namespace, other.UID = "sr-other", "other"
	if groupMember(leader, other) {
		t.Error("a placeholder of another namespace is a member")
	}
	// A doubled GPU slot.
	dup := ph[7].DeepCopy()
	dup.Name, dup.UID = "dup", "dup"
	if err := doubledSlot(append(podsOf(ph), *dup), leader, key); err == nil {
		t.Error("two placeholders of one GPU slot were not refused")
	}
	// Without the namespace group mark, the members are by instance, as
	// before: the prefill placeholders are of other controllers.
	for _, p := range ph {
		delete(p.Annotations, webhook.CRIUNamespaceGroupAnnotation)
	}
	if _, err := instanceRanks(podsOf(ph), leader, 16, webhook.CRIUGroupOrdinalAnnotation, webhook.CRIUGroupSizeAnnotation, keep); err == nil {
		t.Error("placeholders of other controllers joined a restore that is not a namespace group's")
	}
}

// Admission of a namespace group's GPU rank: refused once any GPU pod of
// the namespace runs outside the restore (a running instance), allowed
// beside its placeholders and the captured pods leaving for it; the
// shared-companion guards, which would refuse the namespace, are not
// consulted. Its companions likewise.
func TestNamespaceGroupAdmits(t *testing.T) {
	const ns, key = "sr-ds-admit", "nsg-key"
	ph := dsPlaceholders(t, ns, key)
	g := webhook.CRIUGroup{Key: key, NamespaceGroup: true, Leaving: []string{string(types.UID("old-uid"))}, LeavingAt: time.Now()}
	newPod := ph[3].DeepCopy()
	newPod.Name = "new"
	newPod.Annotations = map[string]string{}
	running := deepSeekPods(ns)[6].DeepCopy() // a prefill pod admitted cold, running
	running.Name, running.UID = "cold-prefill", "cold-uid"
	leavingPod := deepSeekPods(ns)[7].DeepCopy()
	leavingPod.Name, leavingPod.UID = "captured-prefill", "old-uid"
	for _, tc := range []struct {
		name string
		pods []*corev1.Pod
		want bool
	}{
		{"first pod", nil, true},
		{"beside placeholders", ph[1:], true},
		{"beside a captured pod leaving", []*corev1.Pod{leavingPod}, true},
		{"beside a running GPU pod", append([]*corev1.Pod{running}, ph[1:]...), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs := []runtime.Object{functionNamespace(ns)}
			for _, p := range tc.pods {
				objs = append(objs, p)
			}
			// Grove scaling groups unreadable: the shared-companion guards
			// would refuse; a namespace group does not ask.
			c, _ := nsGroupAgent(t, true, nil, nil, objs...)
			c.a.groveReplicas = replicasOf(nil, fmt.Errorf("unreadable"))
			ok, why := c.a.criuGroupAdmits(context.Background(), newPod, g)
			if ok != tc.want {
				t.Errorf("admits %v (%s), want %v", ok, why, tc.want)
			}
			comp := ph[14].DeepCopy()
			comp.Name, comp.Annotations = "fe-new", map[string]string{}
			cok, cwhy := c.a.criuCompanionAdmits(context.Background(), comp, g)
			if (tc.name == "first pod" || tc.name == "beside placeholders") && !cok {
				t.Errorf("companion refused (%s)", cwhy)
			}
		})
	}
	// An ordinary group's admission still asks the guards.
	c, _ := nsGroupAgent(t, true, nil, nil, functionNamespace(ns))
	c.a.groveReplicas = replicasOf(nil, fmt.Errorf("unreadable"))
	if ok, _ := c.a.criuGroupAdmits(context.Background(), ph[0].DeepCopy(), webhook.CRIUGroup{Key: key}); ok {
		t.Error("an ordinary group's rank was admitted with the scaling groups unreadable")
	}
}

// A GPU pod of the namespace admitted outside the namespace group's
// restore ends the restore now, as not run, rather than after the
// placeholder wait.
func TestNamespaceGroupRestore_StrayGPUPodEndsIt(t *testing.T) {
	const ns, key = "sr-ds-stray", "nsg-key"
	ph := dsPlaceholders(t, ns, key)
	ph = append(ph[:9], ph[10:]...) // prefill pod 9's own pod started cold instead:
	cold := deepSeekPods(ns)[9].DeepCopy()
	cold.Name, cold.UID = "cold-prefill", "cold-uid"
	rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": criuGroupStateComplete, "size": "16", namespaceGroupKey: "true"}}
	for i := 0; i < 16; i++ {
		rec.Data[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
	}
	objs := append(objects(functionNamespace(ns), append(ph, cold)), rec)
	c, kc := nsGroupAgent(t, true, nil, nil, objs...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { c.restoreGroup(ctx, ph[0], key, 16); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the restore waited for a placeholder that will not come")
	}
	left, _ := kc.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	for _, p := range left.Items {
		if p.Annotations[webhook.CRIUGroupAnnotation] == key {
			t.Errorf("placeholder %s kept; its restore did not run", p.Name)
		}
	}
}

// One fabric session over every GPU member of a DeepSeek-sized restore:
// every rank's merged list is every rank's out (UCX and verbs lines), in
// rank order; and one address map, the captured and new address of every
// member (GPU ranks and companions), for every member and its DNAT.
func TestGroupRestore_NamespaceGroupOneSessionOneMap(t *testing.T) {
	const ranks, companions = 14, 2
	ckpts := map[string]*CheckpointMetadata{}
	ips := map[string]string{}
	var req GroupRestoreRequest
	outs := map[string]string{}
	for i := 0; i < ranks+companions; i++ {
		id, pod := fmt.Sprintf("c%d", i), fmt.Sprintf("new-%d", i)
		ckpts[id] = &CheckpointMetadata{SourcePodIP: fmt.Sprintf("10.0.0.%d", i+1),
			GPUShareGroup: &GPUShareGroupInfo{Session: "sx", Index: i, Size: ranks + companions, Companion: i >= ranks}}
		ips[pod] = fmt.Sprintf("10.1.0.%d", i+1)
		req.Members = append(req.Members, GroupRestoreMember{CheckpointID: id, PlaceholderNamespace: "llm", PlaceholderPodName: pod})
		if i < ranks {
			outs[pod] = fmt.Sprintf("ucxa:%d old%d new%d\nucxr:%d k%d k%d\nibv%d 1 2\n", i, i, i, i, i, i, i)
		}
	}
	h := newGroupRestoreHarness(t, ckpts)
	h.outs = outs
	groupRestoreCluster(t, h, ips)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := h.a.groupRestore(ctx, req, quietFabricLog())
	if err != nil {
		t.Fatalf("group restore: %v", err)
	}
	var want strings.Builder
	for i := 0; i < ranks; i++ {
		want.WriteString(outs[fmt.Sprintf("new-%d", i)])
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := 0; i < ranks; i++ {
		if got := h.ins[fmt.Sprintf("new-%d", i)]; got != want.String() {
			t.Errorf("rank %d in:\n%s\nwant every rank's out:\n%s", i, got, want.String())
		}
	}
	if !res.Fabric.Exchanged || res.Fabric.Handles != 3*ranks {
		t.Errorf("fabric %+v, want %d lines exchanged", res.Fabric, 3*ranks)
	}
	sessions := map[string]bool{}
	for _, r := range h.requests {
		sessions[r.GPUShareFabricSession] = true
		for i := 0; i < ranks+companions; i++ {
			if pair := fmt.Sprintf("10.0.0.%d=10.1.0.%d", i+1, i+1); !strings.Contains(","+r.InetAddrMap+",", ","+pair+",") {
				t.Errorf("%s: map %q lacks member %d (%s)", r.PlaceholderPodName, r.InetAddrMap, i, pair)
			}
		}
	}
	if len(h.requests) != ranks+companions || len(sessions) != 1 {
		t.Errorf("%d restores in %d sessions, want %d in one", len(h.requests), len(sessions), ranks+companions)
	}
	if v4, _ := instanceNATRules(res.InetAddrMap); len(v4) != ranks+companions {
		t.Errorf("%d DNAT rules, want one per member (%d)", len(v4), ranks+companions)
	}
}

// One member failing fails the whole group: no companion restores, and the
// restore returns the failure (its caller ends every placeholder).
func TestGroupRestore_NamespaceGroupOneFailureFailsAll(t *testing.T) {
	const ranks, companions = 14, 2
	ckpts := map[string]*CheckpointMetadata{}
	ips := map[string]string{}
	var req GroupRestoreRequest
	for i := 0; i < ranks+companions; i++ {
		id, pod := fmt.Sprintf("c%d", i), fmt.Sprintf("new-%d", i)
		ckpts[id] = &CheckpointMetadata{SourcePodIP: fmt.Sprintf("10.0.0.%d", i+1),
			GPUShareGroup: &GPUShareGroupInfo{Session: "sx", Index: i, Size: ranks + companions, Companion: i >= ranks}}
		ips[pod] = fmt.Sprintf("10.1.0.%d", i+1)
		req.Members = append(req.Members, GroupRestoreMember{CheckpointID: id, PlaceholderNamespace: "llm", PlaceholderPodName: pod})
	}
	h := newGroupRestoreHarness(t, ckpts)
	h.failCkpt = "c9" // a prefill rank
	groupRestoreCluster(t, h, ips)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := h.a.groupRestore(ctx, req, quietFabricLog())
	if err == nil {
		t.Fatal("a group with a failed member restored")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.companionAt) != 0 {
		t.Errorf("companions restored after a rank failed: %v", h.companionAt)
	}
	if res == nil || !strings.Contains(err.Error(), "new-9") {
		t.Errorf("failure %v does not name the failed rank", err)
	}
}

// Once a namespace group is published, the finished one-pod records of
// its ranks' configurations are retired, from the top slot, and every
// member's configuration finds the group through its alias (a companion's
// with its slot). A pool a placeholder still waits to restore from is
// kept, and so is its configuration's lookup.
func TestNamespaceGroupPublished_AliasesAndRetirement(t *testing.T) {
	const ns = "sr-ds-publish"
	scope := "function-version/fv-" + ns
	uris := []string{"cache://decode", "cache://prefilla/role=prefill", "cache://prefillb/role=prefill", "cache://frontend"}
	base := func(u string) string { return criuGroupKeyDriver(u, scope, 0) }
	group := "nsg"
	rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(group), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": criuGroupStateComplete, "size": "4", namespaceGroupKey: "true", "companion.3": "true",
			"rankSlot.0": "dec-ldr/0", "rankSlot.1": "prefilla/0", "rankSlot.2": "prefillb/0"}}
	for i := 0; i < 4; i++ {
		rec.Data[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
	}
	pa := []*corev1.ConfigMap{poolRecord(base(uris[1]), "10.0.0.1", 1), poolRecord(base(uris[1])+"-s1", "10.0.0.2", 2)}
	pb := []*corev1.ConfigMap{poolRecord(base(uris[2]), "10.0.1.1", 3)}
	// A placeholder elsewhere still waits to restore from prefillb's pool.
	waiting := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "sr-elsewhere",
		Labels: map[string]string{webhook.CRIUGroupLabel: base(uris[2])}}}
	objs := []runtime.Object{functionNamespace(ns), rec, waiting, pa[0], pa[1], pb[0]}
	kc := fake.NewSimpleClientset(objs...)
	nsLabelsCache.Delete(ns)
	criuScopeCache.Delete(ns)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	c := a.criuRestorer()
	c.capturePublished(context.Background(), group, scope, 0, uris, 3, true, nil, nil, logrus.NewEntry(a.log))()
	ctx := context.Background()
	exists := func(k string) bool {
		_, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(k), metav1.GetOptions{})
		return err == nil
	}
	if exists(base(uris[1])+"-s1") || !exists(base(uris[2])) {
		t.Errorf("prefilla's pool retired: %v; prefillb's (waited on) kept: %v", !exists(base(uris[1])+"-s1"), exists(base(uris[2])))
	}
	for i, u := range uris {
		g, ok := a.lookupCRIUGroupFor(ctx, ns, u, "")
		switch {
		case i == 2:
			if !ok || g.Key == group {
				t.Errorf("prefillb, its pool kept: found %q (ok %v), want its pooled record", g.Key, ok)
			}
		case !ok || g.Key != group || !g.NamespaceGroup:
			t.Errorf("%s: found %q (ok %v, namespace group %v), want %q", u, g.Key, ok, g.NamespaceGroup, group)
		case i == 3 && (len(g.CompanionSlots()) != 1 || g.CompanionSlots()[0] != 3):
			t.Errorf("frontend: slots %v, want [3]", g.CompanionSlots())
		case i < 3 && g.RankSlots[i] == "":
			t.Errorf("%s: no rank slots", u)
		}
	}
	// Without a namespace group (any other capture), nothing is retired.
	kc2 := fake.NewSimpleClientset(rec.DeepCopy(), poolRecord(base(uris[1]), "10.0.0.1", 1))
	a2 := &Agent{kubeClient: kc2, log: logrus.New()}
	a2.criuRestorer().capturePublished(ctx, group, scope, 0, uris, 3, false, nil, nil, logrus.NewEntry(a2.log))()
	if cm, err := kc2.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(base(uris[1])), metav1.GetOptions{}); err != nil || cm.Data["state"] != criuGroupStateComplete {
		t.Error("another capture retired a one-pod record")
	}
}

// A GPU rank of a namespace group claims its own slot: refused while a
// live placeholder of the record in its namespace holds it (a replacement
// admitted beside the pod it replaces) or another admission just claimed
// it, granted in another namespace.
func TestClaimGroupSlot_GPURank(t *testing.T) {
	ctx := context.Background()
	kc := fake.NewSimpleClientset()
	casConfigMaps(kc)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("nsg"), ResourceVersion: "1"},
		Data: map[string]string{"state": "complete"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	g := webhook.CRIUGroup{Key: "nsg", NamespaceGroup: true}
	holder := dsPlaceholders(t, "fn", "nsg")[5] // a GPU rank's placeholder, slot 5
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, holder, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn"}}
	if _, err := a.claimCompanionSlot(ctx, pod, g, []int{5}); err == nil {
		t.Error("claimed the slot a GPU rank's placeholder holds")
	}
	if s, err := a.claimCompanionSlot(ctx, pod, g, []int{6}); err != nil || s != 6 {
		t.Fatalf("slot 6: %d (%v)", s, err)
	}
	if _, err := a.claimCompanionSlot(ctx, pod, g, []int{6}); err == nil {
		t.Error("claimed slot 6 twice within the claim's TTL")
	}
	if s, err := a.claimCompanionSlot(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn2"}}, g, []int{5}); err != nil || s != 5 {
		t.Errorf("another namespace's slot 5: %d (%v)", s, err)
	}
}
