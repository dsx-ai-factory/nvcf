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
	k8stesting "k8s.io/client-go/testing"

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
		p.CreationTimestamp = metav1.NewTime(time.Now())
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
	// The namespace's shape, not the capture: not counted against it.
	if cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{}); cm.Data["stalls"] != "" {
		t.Errorf("a stray GPU pod counted a stall on the record: %q", cm.Data["stalls"])
	}
}

// dsRestoreBed is the DeepSeek namespace's 16 placeholders of record key in
// namespace "llm" (the harness's), their checkpoints served by the
// harness as one group capture, and the group restore the leader builds
// from the placeholders it collects (instanceRanks over groupMember).
func dsRestoreBed(t *testing.T, outs bool) (*groupRestoreHarness, GroupRestoreRequest, map[string]string) {
	t.Helper()
	const key = "nsg-key"
	ph := dsPlaceholders(t, "llm", key)
	ranks, err := instanceRanks(podsOf(ph), ph[0], len(ph), webhook.CRIUGroupOrdinalAnnotation, webhook.CRIUGroupSizeAnnotation, func(p *corev1.Pod) bool {
		_, _, running := criuRestoreTarget(p)
		return p.Annotations[webhook.CRIUGroupAnnotation] == key && running
	})
	if err != nil {
		t.Fatalf("the leader collects its placeholders: %v", err)
	}
	req := groupRestoreRequestOf(ranks, "")
	ckpts := map[string]*CheckpointMetadata{}
	ips := map[string]string{}
	h := &groupRestoreHarness{}
	outMap := map[string]string{}
	for i, p := range ranks {
		companion := isCompanion(p)
		ckpts[fmt.Sprintf("ck-%d", i)] = &CheckpointMetadata{SourcePodIP: fmt.Sprintf("10.0.0.%d", i+1),
			GPUShareGroup: &GPUShareGroupInfo{Session: "sx", Index: i, Size: len(ranks), Companion: companion}}
		ips[p.Name] = fmt.Sprintf("10.1.0.%d", i+1)
		if outs && !companion {
			outMap[p.Name] = fmt.Sprintf("ucxa:%d old%d new%d\nucxr:%d k%d k%d\nibv%d 1 2\n", i, i, i, i, i, i, i)
		}
	}
	h = newGroupRestoreHarness(t, ckpts)
	h.outs = outMap
	kc := groupRestoreCluster(t, h, ips)
	// The cluster's pods are the placeholders the request was built from:
	// the restore refuses a member whose pod's UID is not the one it was set
	// up for (GroupRestoreMember.PlaceholderUID).
	for _, p := range ranks {
		live, err := kc.CoreV1().Pods("llm").Get(context.Background(), p.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		live.UID = p.UID
		if _, err := kc.CoreV1().Pods("llm").Update(context.Background(), live, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return h, req, outMap
}

// One fabric session over every GPU member of the DeepSeek restore the
// leader builds from its namespace's placeholders: every rank's merged
// list is every rank's out (UCX and verbs lines), in rank order; and one
// address map, the captured and new address of every member (GPU ranks and
// companions), for every member and its DNAT.
func TestGroupRestore_NamespaceGroupOneSessionOneMap(t *testing.T) {
	h, req, outs := dsRestoreBed(t, true)
	const ranks, members = 14, 16
	if len(req.Members) != members {
		t.Fatalf("%d members, want %d", len(req.Members), members)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := h.a.groupRestore(ctx, req, quietFabricLog())
	if err != nil {
		t.Fatalf("group restore: %v", err)
	}
	var want strings.Builder
	for _, m := range req.Members[:ranks] {
		want.WriteString(outs[m.PlaceholderPodName])
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, m := range req.Members[:ranks] {
		if got := h.ins[m.PlaceholderPodName]; got != want.String() {
			t.Errorf("%s in:\n%s\nwant every rank's out:\n%s", m.PlaceholderPodName, got, want.String())
		}
	}
	if !res.Fabric.Exchanged || res.Fabric.Handles != 3*ranks {
		t.Errorf("fabric %+v, want %d lines exchanged", res.Fabric, 3*ranks)
	}
	sessions := map[string]bool{}
	for _, r := range h.requests {
		sessions[r.GPUShareFabricSession] = true
		for i := 0; i < members; i++ {
			if pair := fmt.Sprintf("10.0.0.%d=10.1.0.%d", i+1, i+1); !strings.Contains(","+r.InetAddrMap+",", ","+pair+",") {
				t.Errorf("%s: map %q lacks member %d (%s)", r.PlaceholderPodName, r.InetAddrMap, i, pair)
			}
		}
	}
	if len(h.requests) != members || len(sessions) != 1 {
		t.Errorf("%d restores in %d sessions, want %d in one", len(h.requests), len(sessions), members)
	}
	if v4, _ := instanceNATRules(res.InetAddrMap); len(v4) != members {
		t.Errorf("%d DNAT rules, want one per member (%d)", len(v4), members)
	}
}

// One member of the DeepSeek restore failing fails the whole group: no
// companion restores, and the restore returns the failure (its caller ends
// every placeholder).
func TestGroupRestore_NamespaceGroupOneFailureFailsAll(t *testing.T) {
	h, req, _ := dsRestoreBed(t, false)
	h.failCkpt = "ck-9" // a prefill rank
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
	if res == nil || !strings.Contains(err.Error(), req.Members[9].PlaceholderPodName) {
		t.Errorf("failure %v does not name the failed rank", err)
	}
}

// nsgRecord is a namespace group record of ns's capture: decode, two
// prefill configurations and a frontend, in state.
func nsgRecord(key, ns, scope, state string, uris []string) *corev1.ConfigMap {
	d := map[string]string{"state": state, "size": "4", namespaceGroupKey: "true", "companion.3": "true",
		"rankSlot.0": "dec-ldr/0", "rankSlot.1": "prefilla/0", "rankSlot.2": "prefillb/0",
		namespaceGroupConfigsKey: strings.Join(uris, ","), namespaceGroupScopeKey: scope, namespaceGroupSourceKey: ns}
	if state == criuGroupStateVerifying {
		d["sourceNamespace"] = ns
	}
	for i := 0; i < 4; i++ {
		d[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
	}
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Namespace: "nvsnap-system"}, Data: d}
}

// oldPool is a finished one-pod record under key, last used two hours ago.
func oldPool(key, ip string, id int64) *corev1.ConfigMap {
	cm := poolRecord(key, ip, id)
	cm.Data["startedAt"] = time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339)
	return cm
}

// publishBed is the namespace group record "nsg" of namespace ns in state,
// and one-pod records of its prefill configurations: prefilla's pool of two
// slots, prefillb's of one, the decode gang's own record (captured without
// companions) under decode's configuration.
func publishBed(t *testing.T, ns, state string, extra ...runtime.Object) (*criuAutoRestorer, *fake.Clientset, []string, func(string) string) {
	t.Helper()
	scope := "function-version/fv-" + ns
	uris := []string{"cache://decode", "cache://prefilla/role=prefill", "cache://prefillb/role=prefill", "cache://frontend"}
	base := func(u string) string { return criuGroupKeyDriver(u, scope, 0) }
	gang := oldPool(base(uris[0]), "10.0.9.1", 9)
	gang.Data["size"], gang.Data["checkpoint.1"] = "2", "gang-1"
	// Another instance of the same function version.
	other := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-other", Labels: map[string]string{"function-version-id": "fv-" + ns}}}
	objs := append([]runtime.Object{functionNamespace(ns), other, nsgRecord("nsg", ns, scope, state, uris),
		gang, oldPool(base(uris[1]), "10.0.0.1", 1), oldPool(base(uris[1])+"-s1", "10.0.0.2", 2), oldPool(base(uris[2]), "10.0.1.1", 3)}, extra...)
	for _, n := range []string{ns, "sr-other"} {
		nsLabelsCache.Delete(n)
		criuScopeCache.Delete(n)
	}
	kc := fake.NewSimpleClientset(objs...)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.NamespaceGroupCapture = true
	stampAdmittedInline = true
	t.Cleanup(func() { stampAdmittedInline = false })
	return a.criuRestorer(), kc, uris, base
}

// ageAdmissions dates the admissions stamped on records keys two hours
// back: time passes.
func (c *criuAutoRestorer) ageAdmissions(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		_ = c.updateGroupRecord(context.Background(), k, func(d map[string]string) bool {
			d[lastAdmittedKey] = time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339)
			return true
		})
	}
}

func (c *criuAutoRestorer) found(t *testing.T, ns, uri string) string {
	t.Helper()
	g, ok := c.a.lookupCRIUGroupFor(context.Background(), ns, uri, "")
	if !ok {
		return ""
	}
	return g.Key
}

// While a namespace group is verified, only the namespace it was captured
// in finds it; every other namespace keeps its records, none is retired.
// Once verified, every member's configuration in the scope finds it: the
// records that would hide it (prefill pools, the decode gang's own record)
// are retired, the verification aliases removed.
func TestNamespaceGroupPublished_AliasesAndRetirement(t *testing.T) {
	const ns = "sr-ds-publish"
	c, kc, uris, base := publishBed(t, ns, criuGroupStateVerifying)
	ctx := context.Background()
	scope := "function-version/fv-" + ns
	c.capturePublished(ctx, "nsg", scope, 0, uris, 3, ns, nil, nil, logrus.NewEntry(c.a.log))()
	for i, u := range uris {
		if got := c.found(t, ns, u); got != "nsg" {
			t.Errorf("verifying, its own namespace: %s found %q, want the group", u, got)
		}
		if got := c.found(t, "sr-other", u); got == "nsg" {
			t.Errorf("verifying, another namespace: %s found the group", u)
		} else if i == 1 && got != base(u) {
			t.Errorf("verifying, another namespace: prefilla found %q, want its pool %q", got, base(u))
		}
	}
	c.ageAdmissions(t, base(uris[0]), base(uris[1]), base(uris[1])+"-s1", base(uris[2]))
	c.settleNamespaceGroup(ctx, "nsg", true) // not complete: nothing
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(base(uris[1])+"-s1"), metav1.GetOptions{}); err != nil {
		t.Fatal("a pool was retired before the group was verified")
	}
	// Verified.
	if err := c.updateGroupRecord(ctx, "nsg", func(d map[string]string) bool {
		d["state"] = criuGroupStateComplete
		delete(d, "sourceNamespace")
		return true
	}); err != nil {
		t.Fatal(err)
	}
	c.settleNamespaceGroup(ctx, "nsg", true)
	for i, u := range uris {
		for _, n := range []string{ns, "sr-other"} {
			if got := c.found(t, n, u); got != "nsg" {
				t.Errorf("verified, %s: configuration %d found %q, want the group", n, i, got)
			}
		}
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(criuGroupKeyDriver(u, verifyScope(scope, ns), 0)), metav1.GetOptions{}); err == nil {
			t.Errorf("verification alias of %s kept", u)
		}
	}
	g, _ := c.a.lookupCRIUGroupFor(ctx, "sr-other", uris[3], "")
	if s := g.CompanionSlots(); len(s) != 1 || s[0] != 3 {
		t.Errorf("frontend: slots %v, want [3]", s)
	}
}

// Settling an older namespace group removes only the verification aliases
// it owns: a newer capture of the same configurations in the same
// namespace, being verified, keeps the aliases that lead its namespace's
// replacement pods to its checkpoint.
func TestNamespaceGroupSettle_KeepsNewerGroupsVerificationAlias(t *testing.T) {
	const ns = "sr-ds-newer"
	scope := "function-version/fv-" + ns
	c, kc, uris, _ := publishBed(t, ns, criuGroupStateComplete)
	ctx := context.Background()
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, nsgRecord("nsg-new", ns, scope, criuGroupStateVerifying, uris), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.capturePublished(ctx, "nsg-new", scope, 0, uris, 3, ns, nil, nil, logrus.NewEntry(c.a.log))()
	c.settleNamespaceGroup(ctx, "nsg", true)
	for i, u := range uris {
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(criuGroupKeyDriver(u, verifyScope(scope, ns), 0)), metav1.GetOptions{})
		if err != nil {
			t.Errorf("configuration %d: the newer group's verification alias was removed: %v", i, err)
			continue
		}
		if cm.Data["alias"] != "nsg-new" {
			t.Errorf("configuration %d: verification alias names %q, want nsg-new", i, cm.Data["alias"])
		}
		if got := c.found(t, ns, u); got != "nsg-new" {
			t.Errorf("configuration %d: its namespace found %q, want the newer group being verified", i, got)
		}
	}
	// The newer group, verified, removes its own aliases, each delete
	// conditional on the alias it read.
	verifyAlias := map[string]bool{}
	for _, u := range uris {
		verifyAlias[criuGroupConfigMapName(criuGroupKeyDriver(u, verifyScope(scope, ns), 0))] = true
	}
	var unconditional []string
	kc.PrependReactor("delete", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		del := act.(k8stesting.DeleteAction)
		if o := del.GetDeleteOptions(); verifyAlias[del.GetName()] && (o.Preconditions == nil || o.Preconditions.ResourceVersion == nil) {
			unconditional = append(unconditional, del.GetName())
		}
		return false, nil, nil
	})
	if err := c.updateGroupRecord(ctx, "nsg-new", func(d map[string]string) bool {
		d["state"] = criuGroupStateComplete
		delete(d, "sourceNamespace")
		return true
	}); err != nil {
		t.Fatal(err)
	}
	c.settleNamespaceGroup(ctx, "nsg-new", true)
	if len(unconditional) > 0 {
		t.Errorf("verification aliases deleted without a resourceVersion precondition: %v", unconditional)
	}
	for i, u := range uris {
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(criuGroupKeyDriver(u, verifyScope(scope, ns), 0)), metav1.GetOptions{}); err == nil {
			t.Errorf("configuration %d: the newer group kept its own verification alias once verified", i)
		}
	}
}

// A pool a placeholder still waits on, or one admitted from recently, is
// kept, and its configuration's pods keep restoring from it; a later
// settle retires it once it is free and idle.
func TestNamespaceGroupSettle_KeptPoolRetriedLater(t *testing.T) {
	const ns = "sr-ds-kept"
	waiting := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "sr-elsewhere",
		Labels: map[string]string{webhook.CRIUGroupLabel: criuGroupKeyDriver("cache://prefillb/role=prefill", "function-version/fv-"+ns, 0)}}}
	c, kc, uris, base := publishBed(t, ns, criuGroupStateComplete, waiting)
	ctx := context.Background()
	// prefilla's pool was admitted from a minute ago.
	if err := c.updateGroupRecord(ctx, base(uris[1]), func(d map[string]string) bool {
		d[lastAdmittedKey] = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	c.settleNamespaceGroup(ctx, "nsg", true)
	for _, i := range []int{1, 2} {
		if got := c.found(t, "sr-other", uris[i]); got == "nsg" {
			t.Errorf("configuration %d found the group although its records are in use", i)
		}
	}
	if got := c.found(t, "sr-other", uris[0]); got != "nsg" {
		t.Errorf("decode found %q; its gang's own record should be retired", got)
	}
	// Free and idle now.
	if err := kc.CoreV1().Pods("sr-elsewhere").Delete(ctx, "w", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	c.ageAdmissions(t, base(uris[1]), base(uris[1])+"-s1", base(uris[2]))
	// The next event's settle, namespaceGroupKeptRetry later (not forced:
	// a kept pool shortens the wait).
	at, _ := c.namespaceGroupSettled.Load("nsg")
	c.namespaceGroupSettled.Store("nsg", at.(time.Time).Add(-namespaceGroupKeptRetry))
	c.settleNamespaceGroup(ctx, "nsg", false)
	for _, i := range []int{1, 2} {
		if got := c.found(t, "sr-other", uris[i]); got != "nsg" {
			t.Errorf("configuration %d found %q after its pool was freed, want the group", i, got)
		}
	}
}

// An alias whose write failed is written by the next settle.
func TestNamespaceGroupSettle_AliasRetried(t *testing.T) {
	const ns = "sr-ds-retry"
	c, kc, uris, _ := publishBed(t, ns, criuGroupStateComplete)
	failOnce := true
	frontend := criuGroupConfigMapName(criuGroupKeyDriver(uris[3], "function-version/fv-"+ns, 0))
	kc.PrependReactor("create", "configmaps", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if cm := act.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap); cm.Name == frontend && failOnce {
			failOnce = false
			return true, nil, fmt.Errorf("etcd timeout")
		}
		return false, nil, nil
	})
	ctx := context.Background()
	c.settleNamespaceGroup(ctx, "nsg", true)
	if got := c.found(t, "sr-other", uris[3]); got == "nsg" {
		t.Fatal("the failed alias was written")
	}
	c.settleNamespaceGroup(ctx, "nsg", false) // the next event
	if got := c.found(t, "sr-other", uris[3]); got != "nsg" {
		t.Errorf("frontend found %q after the retry, want the group", got)
	}
}

// With the switch off a namespace group record is not used: lookups find
// nothing, the leader's restore ends as not run without counting against
// the record, and other placeholders are released.
func TestNamespaceGroup_SwitchOffUnused(t *testing.T) {
	const ns, key = "sr-ds-off-restore", "nsg"
	c, kc, uris, _ := publishBed(t, ns, criuGroupStateComplete)
	ctx := context.Background()
	c.settleNamespaceGroup(ctx, key, true)
	c.a.config.NamespaceGroupCapture = false
	for _, u := range uris {
		if got := c.found(t, "sr-other", u); got == key {
			t.Errorf("switch off: %s found the namespace group", u)
		}
	}
	ph := dsPlaceholders(t, ns, key)
	for _, p := range ph {
		if _, err := kc.CoreV1().Pods(ns).Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	c.restoreGroup(ctx, ph[0], key, len(ph))
	left, _ := kc.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if len(left.Items) != 0 {
		t.Errorf("switch off: %d placeholders kept", len(left.Items))
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if cm.Data["stalls"] != "" {
		t.Errorf("switch off counted against the record: stalls %q", cm.Data["stalls"])
	}
}

// A namespace group placeholder whose leader never drives the restore (its
// decode pod admitted cold, or from another record) is released past the
// wait limit with the rest of its group; one within it waits.
func TestNamespaceGroupPlaceholder_LeaderNeverCame(t *testing.T) {
	for _, tc := range []struct {
		name    string
		age     time.Duration
		release bool
	}{
		{"within the limit", time.Minute, false},
		{"past the limit", namespaceGroupPlaceholderWait + time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := "sr-ds-noleader-" + strconv.FormatBool(tc.release)
			const key = "nsg"
			ph := dsPlaceholders(t, ns, key)[1:] // no leader
			for _, p := range ph {
				p.CreationTimestamp = metav1.NewTime(time.Now().Add(-tc.age))
			}
			c, kc := nsGroupAgent(t, true, nil, nil, objects(functionNamespace(ns), ph)...)
			c.considerNamespaceGroupPlaceholder(context.Background(), ph[4])
			left, _ := kc.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
			if released := len(left.Items) == 0; released != tc.release {
				t.Errorf("released %v (%d left), want %v", released, len(left.Items), tc.release)
			}
		})
	}
}

// replaceColliding releases the slot claims of a namespace group's GPU
// ranks it replaces, as of its companions, so their replacements are
// admitted as the restore's placeholders.
func TestReplaceColliding_ReleasesGPUClaims(t *testing.T) {
	const ns, key = "sr-ds-collide", "nsg"
	ph := dsPlaceholders(t, ns, key)
	rec := nsgRecord(key, ns, "s", criuGroupStateComplete, nil)
	rec.Data["checkpoint.0"] = ph[0].Annotations[webhook.CRIURestoreAnnotation]
	rec.Data[claimKey(ns, 3)] = time.Now().UTC().Format(time.RFC3339Nano)
	rec.Data[claimKey(ns, 15)] = time.Now().UTC().Format(time.RFC3339Nano)
	c, kc := nsGroupAgent(t, true, nil, nil, append(objects(functionNamespace(ns), ph), rec)...)
	c.replaceColliding(context.Background(), ph[0], key, &addressCollision{Pods: []string{ns + "/" + ph[0].Name, ns + "/" + ph[3].Name, ns + "/" + ph[15].Name}}, logrus.NewEntry(c.a.log))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName(key), metav1.GetOptions{})
	if _, held := cm.Data[claimKey(ns, 3)]; held {
		t.Error("the replaced GPU rank's slot claim was kept")
	}
	if _, held := cm.Data[claimKey(ns, 15)]; held {
		t.Error("the replaced companion's slot claim was kept")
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

// The verification of a namespace group (its restore served) settles it:
// from then on every namespace of the scope finds it.
func TestNamespaceGroupVerifySettles(t *testing.T) {
	const ns = "sr-ds-verify"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "restored-0", Namespace: ns, UID: "r0"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-restoredServedFor - time.Minute))}}}}
	c, kc, uris, _ := publishBed(t, ns, criuGroupStateVerifying, pod)
	ctx := context.Background()
	if err := c.updateGroupRecord(ctx, "nsg", func(d map[string]string) bool {
		d[groupRestoredPodsKey] = "r0/main"
		return true
	}); err != nil {
		t.Fatal(err)
	}
	c.considerVerify(ctx, pod, restoredRef{group: "nsg"})
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("nsg"), metav1.GetOptions{})
	if cm.Data["state"] != criuGroupStateComplete {
		t.Fatalf("not verified: %v", cm.Data["state"])
	}
	if got := c.found(t, "sr-other", uris[3]); got != "nsg" {
		t.Errorf("after the verification another namespace's frontend found %q, want the group", got)
	}
}

// A new instance's leader finding its configuration's record complete
// settles what is left of it.
func TestNamespaceGroupCapturedGateSettles(t *testing.T) {
	const ns = "sr-ds-gate"
	pods := deepSeekPods(ns)
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	scope := "function-version/fv-" + ns
	key := namespaceGroupRecordKey(g, scope, 0)
	uris := []string{"cache://decode", "cache://frontend"}
	rec := nsgRecord(key, ns, scope, criuGroupStateComplete, uris)
	rec.Data["size"] = "2"
	delete(rec.Data, "companion.3")
	rec.Data["companion.1"] = "true"
	// The record of this namespace's own slots (namespaceGroupSlotsChanged).
	for i := 0; i < 3; i++ {
		rec.Data[fmt.Sprintf(rankSlotKey, i)] = g.slots[i].String()
	}
	other := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-other", Labels: map[string]string{"function-version-id": "fv-" + ns}}}
	c, _ := nsGroupAgent(t, true, nil, nil, functionNamespace(ns), other, rec)
	if !c.namespaceGroupCaptured(context.Background(), g, scope) {
		t.Fatal("a complete record is not taken as captured")
	}
	if got := c.found(t, "sr-other", uris[1]); got != key {
		t.Errorf("the frontend found %q, want the group %q", got, key)
	}
}

// A pod admitted from a one-pod record keeps it from being retired for a
// while (stampAdmitted): its restore is not left without its record.
func TestNamespaceGroupSettle_AdmissionKeepsPool(t *testing.T) {
	const ns = "sr-ds-admitted"
	c, _, uris, base := publishBed(t, ns, criuGroupStateComplete)
	if got := c.found(t, "sr-other", uris[2]); got != base(uris[2]) {
		t.Fatalf("prefillb admitted from %q, want its pool", got)
	}
	c.settleNamespaceGroup(context.Background(), "nsg", true)
	if got := c.found(t, "sr-other", uris[2]); got == "nsg" {
		t.Error("the pool a pod was just admitted from was retired")
	}
}

// A namespace group restore ended for its namespace's shape (a stray GPU
// pod, the switch off) is not counted against the capture; any other
// restore that did not run is, as before.
func TestRecordFailure_NamespaceGroupShapeNotCounted(t *testing.T) {
	d := map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "ck"}
	if recordFailure(d, "ck", false, fmt.Errorf("%w: GPU pod x runs outside", errNamespaceGroupShape)) || d["stalls"] != "" {
		t.Errorf("a namespace's shape counted a stall: %v", d)
	}
	if !recordFailure(d, "ck", false, fmt.Errorf("placeholders not running")) || d["stalls"] != "1" {
		t.Errorf("another restore that did not run was not counted: %v", d)
	}
}

// A placeholder other than the leader waits for a leader whose restore has
// started (up to the restore's own bound), for a leader not started within
// its own wait, and alone for its limit; past the hard bound it waits for
// nothing.
func TestNamespaceGroupWaitOver(t *testing.T) {
	now := time.Now()
	at := func(ago time.Duration) metav1.Time { return metav1.NewTime(now.Add(-ago)) }
	pod := func(age time.Duration) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: at(age)}}
	}
	leader := func(age, startedAgo time.Duration) *corev1.Pod {
		p := pod(age)
		p.Annotations = map[string]string{}
		if startedAgo >= 0 {
			p.Annotations[restoreStartedAnnotation] = now.Add(-startedAgo).UTC().Format(time.RFC3339)
		}
		return p
	}
	for _, tc := range []struct {
		name   string
		pod    *corev1.Pod
		leader *corev1.Pod
		over   bool
	}{
		{"no leader, young", pod(time.Minute), nil, false},
		{"no leader, past its limit", pod(namespaceGroupPlaceholderWait + time.Minute), nil, true},
		{"leader restoring for 20 minutes", pod(30 * time.Minute), leader(30*time.Minute, 20*time.Minute), false},
		{"leader restoring past its timeout", pod(70 * time.Minute), leader(70*time.Minute, criuAutoRestoreTimeout+6*time.Minute), true},
		{"leader not started, within its wait", pod(16 * time.Minute), leader(time.Minute, -1), false},
		{"leader not started past its wait", pod(16 * time.Minute), leader(16*time.Minute, -1), true},
		{"past the hard bound", pod(namespaceGroupRestoreBound + time.Minute), leader(time.Minute, 0), true},
	} {
		if got := namespaceGroupWaitOver(tc.pod, tc.leader, now) != ""; got != tc.over {
			t.Errorf("%s: over %v, want %v", tc.name, got, tc.over)
		}
	}
}

// Wiring: a placeholder past its own limit does not end a group whose
// leader's restore has started, and the leader marks the start before it
// restores.
func TestNamespaceGroupPlaceholder_LeaderRestoring(t *testing.T) {
	const ns, key = "sr-ds-restoring", "nsg"
	ph := dsPlaceholders(t, ns, key)
	for _, p := range ph {
		p.CreationTimestamp = metav1.NewTime(time.Now().Add(-20 * time.Minute))
		var env []corev1.EnvVar
		for _, e := range p.Spec.Containers[0].Env {
			if e.Name != "DYN_DISCOVERY_BACKEND" {
				env = append(env, e)
			}
		}
		p.Spec.Containers[0].Env = env
	}
	rec := nsgRecord(key, ns, "s", criuGroupStateComplete, nil)
	rec.Data["size"] = "16"
	delete(rec.Data, "companion.3")
	for i := 0; i < 16; i++ {
		rec.Data[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
		if i >= 14 {
			rec.Data[fmt.Sprintf("companion.%d", i)] = "true"
		}
	}
	c, kc := nsGroupAgent(t, true, nil, nil, append(objects(functionNamespace(ns), ph), rec)...)
	for _, p := range ph {
		c.verdicts.Store(string(p.UID)+"\x00"+p.Annotations[webhook.CRIURestoreAnnotation]+"\x00"+key, "") // trusted
	}
	// The leader restores (its targets never get addresses here: the
	// restore runs until the context ends).
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c.restoreGroup(ctx, ph[0], key, len(ph))
	cur, _ := kc.CoreV1().Pods(ns).Get(context.Background(), ph[0].Name, metav1.GetOptions{})
	if cur.Annotations[restoreStartedAnnotation] == "" {
		t.Fatal("the leader did not mark its restore started")
	}
	c.considerNamespaceGroupPlaceholder(context.Background(), ph[6])
	left, _ := kc.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
	if len(left.Items) != len(ph) {
		t.Errorf("%d of %d placeholders left: a placeholder ended a restore its leader runs", len(left.Items), len(ph))
	}
}

// A restore marks its pods restored one by one: a peer marked first is no
// stray, and a placeholder its record names as restored (its own mark
// failed) is not ended at its limit.
func TestNamespaceGroupPlaceholder_RestoredPeers(t *testing.T) {
	const ns, key = "sr-ds-marked", "nsg"
	ph := dsPlaceholders(t, ns, key)
	ph[3].Annotations[webhook.CRIURestoredAnnotation] = time.Now().UTC().Format(time.RFC3339)
	ph[5].CreationTimestamp = metav1.NewTime(time.Now().Add(-namespaceGroupRestoreBound - time.Minute))
	ph[5].UID = "uid-5" // as the API server makes them: no slash
	rec := nsgRecord(key, ns, "s", criuGroupStateComplete, nil)
	rec.Data["size"] = "16"
	for i := 0; i < 16; i++ {
		rec.Data[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
	}
	rec.Data[groupRestoredPodsKey] = string(ph[5].UID) + "/main"
	c, kc := nsGroupAgent(t, true, nil, nil, append(objects(functionNamespace(ns), ph), rec)...)
	ctx := context.Background()
	c.considerNamespaceGroupPlaceholder(ctx, ph[8]) // young, sees ph[3] marked
	c.considerNamespaceGroupPlaceholder(ctx, ph[5]) // past the bound, but restored
	left, _ := kc.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if len(left.Items) != len(ph) {
		t.Errorf("%d of %d left: a restored instance was ended", len(left.Items), len(ph))
	}
	// Admission still refuses to join a restored instance.
	g := webhook.CRIUGroup{Key: key, NamespaceGroup: true}
	if ok, _ := c.a.criuGroupAdmits(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "new", Namespace: ns}}, g); ok {
		t.Error("a pod was admitted into an instance its restore already restored")
	}
}

// A decode gang's own record is kept while a pod restored from it runs
// (its engines are watched through it); a one-pod record is not.
func TestNamespaceGroupSettle_KeepsGangWhileItRuns(t *testing.T) {
	const ns = "sr-ds-gangruns"
	scope := "function-version/fv-" + ns
	gangKey := criuGroupKeyDriver("cache://decode", scope, 0)
	running := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "gang-0", Namespace: "sr-old",
		Labels:      map[string]string{webhook.CRIUGroupLabel: gangKey},
		Annotations: map[string]string{webhook.CRIURestoredAnnotation: "2026-12-01T00:00:00Z"}}}
	poolRunning := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pa-0", Namespace: "sr-old",
		Labels:      map[string]string{webhook.CRIUGroupLabel: criuGroupKeyDriver("cache://prefilla/role=prefill", scope, 0)},
		Annotations: map[string]string{webhook.CRIURestoredAnnotation: "2026-12-01T00:00:00Z"}}}
	c, _, uris, _ := publishBed(t, ns, criuGroupStateComplete, running, poolRunning)
	c.settleNamespaceGroup(context.Background(), "nsg", true)
	if got := c.found(t, "sr-other", uris[0]); got == "nsg" {
		t.Error("the decode gang's record was retired while a pod restored from it runs")
	}
	if got := c.found(t, "sr-other", uris[1]); got != "nsg" {
		t.Errorf("prefilla found %q: a running lone restore kept its pool", got)
	}
}

// Admission from a record idle for nearly the retirement grace stamps it
// before it returns, and a record retired meanwhile starts the pod cold.
func TestNamespaceGroupStampAdmitted_Synchronous(t *testing.T) {
	const ns = "sr-ds-sync"
	c, kc, uris, base := publishBed(t, ns, criuGroupStateComplete)
	stampAdmittedInline = false // the asynchronous path, as in production
	ctx := context.Background()
	if got := c.found(t, "sr-other", uris[2]); got != base(uris[2]) {
		t.Fatalf("prefillb admitted from %q, want its pool", got)
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(base(uris[2])), metav1.GetOptions{})
	if cm.Data[lastAdmittedKey] == "" {
		t.Error("an idle record was handed out without a stamp on the admission's path")
	}
	if gone := c.a.stampAdmitted(ctx, "no-such-record"); !gone {
		t.Error("a record retired meanwhile was not reported gone")
	}
}

// A placeholder whose group could not be ended (its namespace's pods could
// not be listed) is tried again on its next event.
func TestNamespaceGroupPlaceholder_RetriedWhenNotEnded(t *testing.T) {
	const ns, key = "sr-ds-retryend", "nsg"
	ph := dsPlaceholders(t, ns, key)[1:] // no leader
	for _, p := range ph {
		p.CreationTimestamp = metav1.NewTime(time.Now().Add(-namespaceGroupPlaceholderWait - time.Minute))
	}
	c, kc := nsGroupAgent(t, true, nil, nil, objects(functionNamespace(ns), ph)...)
	lists := 0
	kc.PrependReactor("list", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.GetNamespace() != ns {
			return false, nil, nil
		}
		lists++
		if lists == 2 { // endGroup's
			return true, nil, fmt.Errorf("apiserver unavailable")
		}
		return false, nil, nil
	})
	c.considerNamespaceGroupPlaceholder(context.Background(), ph[4])
	if _, stuck := c.attempted.Load("nsgroup-wait/" + string(ph[4].UID)); stuck {
		t.Fatal("a placeholder whose group was not ended is never tried again")
	}
	c.considerNamespaceGroupPlaceholder(context.Background(), ph[4])
	left, _ := kc.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
	if len(left.Items) != 0 {
		t.Errorf("%d placeholders left after the retry", len(left.Items))
	}
}
