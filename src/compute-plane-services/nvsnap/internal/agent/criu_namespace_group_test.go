// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// The DeepSeek function as NVCA deploys it (ct4, 2026-11-30): a decode
// gang (a Grove scaling group of a leader and three workers), two plain
// PodCliques of five prefill pods each, eight frontends and NVCA's pods.
const (
	dsDecodeGroup = "dsv-0-decode"
	dsDecodeLdr   = "dsv-0-decode-0-decode-ldr"
	dsDecodeWkr   = "dsv-0-decode-0-decode-wkr"
	dsPrefillA    = "dsv-0-prefilla"
	dsPrefillB    = "dsv-0-prefillb"
	dsFrontend    = "dsv-0-frontend"
)

// dsCliques are the DeepSeek namespace's PodCliques.
func dsCliques() map[string]groveClique {
	return map[string]groveClique{
		dsDecodeLdr: {replicas: 1, gpu: true},
		dsDecodeWkr: {replicas: 3, gpu: true},
		dsPrefillA:  {replicas: 5, gpu: true},
		dsPrefillB:  {replicas: 5, gpu: true},
		dsFrontend:  {replicas: 8},
	}
}

func cliquesOf(m map[string]groveClique, err error) func(context.Context, string) (map[string]groveClique, error) {
	return func(context.Context, string) (map[string]groveClique, error) { return m, err }
}

// grovePod is a Ready pod of PodClique clique at index idx in ns, owned by
// the PodClique, admitted by nvsnap as rank ordinal of size with uri.
func grovePod(ns, clique string, idx int, uri string, ordinal, size int, gpu bool) *corev1.Pod {
	yes := true
	name := fmt.Sprintf("%s-%d", clique, idx)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/" + name),
			Labels:          map[string]string{groveCliqueLabel: clique, groveCliquePodIndexLabel: strconv.Itoa(idx)},
			OwnerReferences: []metav1.OwnerReference{{Kind: "PodClique", Name: clique, UID: types.UID(ns + "/" + clique), Controller: &yes}}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	if gpu {
		p.Annotations = map[string]string{cacheURIAnnotation: uri,
			modelvolume.CacheOrdinalAnnotation: strconv.Itoa(ordinal), modelvolume.CacheGroupSizeAnnotation: strconv.Itoa(size)}
		p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}
		p.Spec.Containers[0].Env = []corev1.EnvVar{
			{Name: "DYN_NAMESPACE", Value: "dynamo"},
			{Name: "DYN_DISCOVERY_BACKEND", Value: "kubernetes"},
			{Name: "VLLM_NIXL_SIDE_CHANNEL_HOST", Value: "0.0.0.0"},
		}
		p.Spec.Containers[0].Args = []string{"python3", "-m", "dynamo.vllm", "--data-parallel-size", "2"}
	}
	return p
}

// deepSeekPods is the DeepSeek namespace's pods.
func deepSeekPods(ns string) []*corev1.Pod {
	var pods []*corev1.Pod
	for i := 0; i < 4; i++ {
		clique, idx := dsDecodeLdr, 0
		if i > 0 {
			clique, idx = dsDecodeWkr, i-1
		}
		p := grovePod(ns, clique, idx, "cache://decode", i, 4, true)
		p.Labels[webhook.GroveScalingGroupLabel] = dsDecodeGroup
		p.Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
		p.Labels[webhook.GroveScalingGroupPodLabel] = strconv.Itoa(i)
		pods = append(pods, p)
	}
	for _, clique := range []string{dsPrefillA, dsPrefillB} {
		for i := 0; i < 5; i++ {
			p := grovePod(ns, clique, i, "cache://"+clique, 0, 1, true)
			p.Spec.Containers[0].Args = append(p.Spec.Containers[0].Args, "--is-prefill-worker")
			pods = append(pods, p)
		}
	}
	for i := 0; i < 8; i++ {
		pods = append(pods, grovePod(ns, dsFrontend, i, "", 0, 0, false))
	}
	for _, name := range []string{"grafana-alloy-x7k2p", nvcaSMBServerPodName, nvcaUtilsPodName} {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/" + name)},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "c"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}})
	}
	return pods
}

func podsOf(ps []*corev1.Pod) []corev1.Pod {
	out := make([]corev1.Pod, len(ps))
	for i, p := range ps {
		out[i] = *p
	}
	return out
}

func podNamed(ps []*corev1.Pod, name string) *corev1.Pod {
	for _, p := range ps {
		if p.Name == name {
			return p
		}
	}
	panic("no pod " + name)
}

// functionNamespace is an NVCF function namespace, as NVCA labels it.
func functionNamespace(ns string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{"function-version-id": "fv-" + ns}}}
}

// nsGroupAgent is an agent with the namespace group switch set to on, the
// namespace's PodCliques cliques and its scaling groups replicas, over a
// fake cluster holding objs.
func nsGroupAgent(t *testing.T, on bool, cliques map[string]groveClique, replicas map[string]int, objs ...runtime.Object) (*criuAutoRestorer, *fake.Clientset) {
	t.Helper()
	for _, o := range objs {
		if n, ok := o.(*corev1.Namespace); ok {
			nsLabelsCache.Delete(n.Name)
			criuScopeCache.Delete(n.Name)
			namespaceGroupCache.Delete(n.Name)
			t.Cleanup(func() {
				nsLabelsCache.Delete(n.Name)
				criuScopeCache.Delete(n.Name)
				namespaceGroupCache.Delete(n.Name)
			})
		}
	}
	kc := fake.NewSimpleClientset(objs...)
	a := &Agent{kubeClient: kc, log: logrus.New(), groveCliques: cliquesOf(cliques, nil), groveReplicas: replicasOf(replicas, nil)}
	a.config.NamespaceGroupCapture = on
	return a.criuRestorer(), kc
}

func objects(ns *corev1.Namespace, pods []*corev1.Pod) []runtime.Object {
	out := []runtime.Object{ns}
	for _, p := range pods {
		out = append(out, p)
	}
	return out
}

func gpuOf(pods []*corev1.Pod) []*corev1.Pod { return presentGPUPods(podsOf(pods)) }

// The DeepSeek namespace is one group: its 14 GPU pods, ordered by
// PodClique and index whatever order they are listed in, led by decode
// rank 0.
func TestNamespaceInstanceGroup_DeepSeek(t *testing.T) {
	const ns = "sr-ds-order"
	pods := deepSeekPods(ns)
	if !namespaceGroupWanted(ns, functionNamespace(ns).Labels, gpuOf(pods)) {
		t.Fatal("the DeepSeek namespace is not taken for one group")
	}
	var want []string
	want = append(want, dsDecodeLdr+"/0", dsDecodeWkr+"/0", dsDecodeWkr+"/1", dsDecodeWkr+"/2")
	for _, c := range []string{dsPrefillA, dsPrefillB} {
		for i := 0; i < 5; i++ {
			want = append(want, fmt.Sprintf("%s/%d", c, i))
		}
	}
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 5; round++ {
		shuffled := append([]*corev1.Pod{}, pods...)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		g, err := namespaceInstanceGroup(gpuOf(shuffled))
		if err != nil {
			t.Fatal(err)
		}
		if g.leader.Name != dsDecodeLdr+"-0" {
			t.Errorf("round %d: leader %s, want decode rank 0 (%s-0)", round, g.leader.Name, dsDecodeLdr)
		}
		got := make([]string, len(g.slots))
		for i, s := range g.slots {
			got[i] = s.String()
			if g.members[i].Labels[groveCliqueLabel] != s.template {
				t.Errorf("round %d: member %d is %s, slot %s", round, i, g.members[i].Name, s)
			}
		}
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("round %d: slots\n %v\nwant\n %v", round, got, want)
		}
	}
}

// With no scaling group the leader is the first pod in slot order; a
// prefill scaling group's rank 0 leads only when no other does.
func TestNamespaceInstanceGroup_Leader(t *testing.T) {
	const ns = "sr-ds-leader"
	var plain []*corev1.Pod
	for _, p := range deepSeekPods(ns) {
		if p.Labels[webhook.GroveScalingGroupLabel] == "" {
			plain = append(plain, p)
		}
	}
	g, err := namespaceInstanceGroup(gpuOf(plain))
	if err != nil {
		t.Fatalf("no scaling group: %v", err)
	}
	if g.leader.Name != dsPrefillA+"-0" {
		t.Fatalf("no scaling group: leader %s, want %s-0", g.leader.Name, dsPrefillA)
	}
	pre := grovePod(ns, "a-prefill-ldr", 0, "cache://p", 0, 1, true)
	pre.Spec.Containers[0].Args = append(pre.Spec.Containers[0].Args, "--is-prefill-worker")
	pre.Labels[webhook.GroveScalingGroupLabel] = "a-prefill"
	pre.Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
	pre.Labels[webhook.GroveScalingGroupPodLabel] = "0"
	g, err = namespaceInstanceGroup(gpuOf(append([]*corev1.Pod{pre}, deepSeekPods(ns)...)))
	if err != nil {
		t.Fatalf("prefill and decode scaling groups: %v", err)
	}
	if g.leader.Name != dsDecodeLdr+"-0" {
		t.Fatalf("prefill and decode scaling groups: leader %s, want decode rank 0", g.leader.Name)
	}
	// The leader holds slot 0, its record's rank 0, which drives the
	// restore; the others keep their order.
	if g.members[0] != g.leader || g.slots[0].String() != dsDecodeLdr+"/0" || g.slots[1].String() != "a-prefill-ldr/0" || g.slots[2].String() != dsDecodeWkr+"/0" {
		t.Errorf("slots %v; want the leader first, then PodClique order", g.slots[:3])
	}
	// No decode scaling group: a prefill scaling group's rank 0 leads,
	// though another pod sorts first.
	pre = grovePod(ns, "z-prefill-ldr", 0, "cache://p", 0, 1, true)
	pre.Spec.Containers[0].Args = append(pre.Spec.Containers[0].Args, "--is-prefill-worker")
	pre.Labels[webhook.GroveScalingGroupLabel] = "z-prefill"
	pre.Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
	pre.Labels[webhook.GroveScalingGroupPodLabel] = "0"
	var noDecode []*corev1.Pod
	for _, p := range append([]*corev1.Pod{pre}, deepSeekPods(ns)...) {
		if p.Labels[webhook.GroveScalingGroupLabel] != dsDecodeGroup {
			noDecode = append(noDecode, p)
		}
	}
	g, err = namespaceInstanceGroup(gpuOf(noDecode))
	if err != nil {
		t.Fatalf("prefill scaling group only: %v", err)
	}
	// The leader is moved to slot 0 (above); another pod sorts before it in
	// PodClique order.
	if g.leader.Name != pre.Name || g.members[0] != g.leader || g.slots[1].String() > g.slots[0].String() {
		t.Fatalf("prefill scaling group only: leader %s, slots %v; want the prefill scaling group's rank 0, though another pod sorts first", g.leader.Name, g.slots[:2])
	}
	// Two pods in one slot (a replacement beside its predecessor): no
	// group yet.
	dup := grovePod(ns, dsPrefillA, 0, "cache://"+dsPrefillA, 0, 1, true)
	dup.Name, dup.UID = "dup", "dup"
	if _, err := namespaceInstanceGroup(gpuOf(append(deepSeekPods(ns), dup))); err == nil {
		t.Error("two pods in one slot made a group")
	}
}

// The trigger: an NVCF function namespace of GPU pods of more than one
// role, slotted by one kind of controller, whatever KV transport their
// pod specs show. Anything else keeps today's rules.
func TestNamespaceGroupWanted(t *testing.T) {
	const ns = "sr-ds-want"
	labels := functionNamespace(ns).Labels
	mutate := func(f func([]*corev1.Pod) []*corev1.Pod) []*corev1.Pod { return gpuOf(f(deepSeekPods(ns))) }
	withoutNIXL := func(p *corev1.Pod) {
		var env []corev1.EnvVar
		for _, e := range p.Spec.Containers[0].Env {
			if !strings.HasPrefix(e.Name, "VLLM_NIXL") {
				env = append(env, e)
			}
		}
		p.Spec.Containers[0].Env = env
	}
	for _, tc := range []struct {
		name   string
		ns     string
		labels map[string]string
		gpu    []*corev1.Pod
		want   bool
	}{
		{"DeepSeek", ns, labels, mutate(func(p []*corev1.Pod) []*corev1.Pod { return p }), true},
		{"decode names its role", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod {
			for _, p := range ps[:4] {
				p.Spec.Containers[0].Args = append(p.Spec.Containers[0].Args, "--disaggregation-mode", "decode")
			}
			return ps
		}), true},
		{"not a function namespace", "dsv", labels, mutate(func(p []*corev1.Pod) []*corev1.Pod { return p }), false},
		{"no function label", ns, map[string]string{"other": "x"}, mutate(func(p []*corev1.Pod) []*corev1.Pod { return p }), false},
		// SGLang and TRT-LLM name their KV transport where a pod spec does
		// not show it (a flag of their own, an engine config file); the
		// companions are shared whatever it is.
		{"no pod names NIXL", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod {
			for _, p := range ps {
				withoutNIXL(p)
			}
			return ps
		}), true},
		{"a StatefulSet's GPU pod beside Grove's", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod {
			return append(ps, glmWorker(ns, glmPrefill, 0, "trtllm", "prefill"))
		}), false},
		{"one role", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod { return ps[:4] }), false},
		{"a GPU pod Grove did not create", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod {
			delete(ps[5].Labels, groveCliqueLabel)
			return ps
		}), false},
	} {
		if got := namespaceGroupWanted(tc.ns, tc.labels, tc.gpu); got != tc.want {
			t.Errorf("%s: wanted = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Regression: the Kimi gang (one StatefulSet engine, no roles, no NIXL)
// and MiniMax (identity-pool workers on one etcd, no NIXL) in function
// namespaces, and a lone pod, are no namespace group with the switch on.
func TestNamespaceGroupOf_OtherWorkloads(t *testing.T) {
	kimiNS, miniNS, loneNS := "sr-kimi", "sr-minimax", "sr-lone"
	inNS := func(p corev1.Pod, ns string) *corev1.Pod {
		p.Namespace, p.UID = ns, types.UID(ns+"/"+p.Name)
		return &p
	}
	kimi := []*corev1.Pod{inNS(stsRank("kimi-0", "0", "2", "sts-a", true), kimiNS), inNS(stsRank("kimi-1", "1", "2", "sts-a", true), kimiNS)}
	var mini []*corev1.Pod
	for i := 0; i < 4; i++ {
		p := grovePod(miniNS, "minimax-worker", i, "cache://mm", 0, 1, true)
		var env []corev1.EnvVar
		for _, e := range p.Spec.Containers[0].Env {
			if !strings.HasPrefix(e.Name, "VLLM_NIXL") {
				env = append(env, e)
			}
		}
		p.Spec.Containers[0].Env = env
		mini = append(mini, p)
	}
	lone := []*corev1.Pod{inNS(stsRank("lone", "0", "1", "rs-1", true), loneNS)}
	objs := []runtime.Object{functionNamespace(kimiNS), functionNamespace(miniNS), functionNamespace(loneNS)}
	for _, ps := range [][]*corev1.Pod{kimi, mini, lone} {
		for _, p := range ps {
			objs = append(objs, p)
		}
	}
	c, _ := nsGroupAgent(t, true, nil, nil, objs...)
	for _, p := range append(append(append([]*corev1.Pod{}, kimi...), mini...), lone...) {
		g, err := c.a.namespaceGroupOf(context.Background(), p, nil)
		if err != nil || g != nil {
			t.Errorf("%s/%s: group %v err %v; want none", p.Namespace, p.Name, g, err)
		}
	}
}

// With the switch off nothing is a namespace group, and nothing is read
// to tell.
func TestNamespaceGroupOf_SwitchOff(t *testing.T) {
	const ns = "sr-ds-off"
	pods := deepSeekPods(ns)
	c, kc := nsGroupAgent(t, false, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
	kc.ClearActions()
	for _, p := range pods {
		if g, err := c.a.namespaceGroupOf(context.Background(), p, nil); g != nil || err != nil {
			t.Fatalf("%s: group %v err %v with the switch off", p.Name, g, err)
		}
	}
	if n := len(kc.Actions()); n != 0 {
		t.Errorf("the switch off made %d API calls", n)
	}
	c.a.config.NamespaceGroupCapture = true
	for _, p := range pods {
		g, err := c.a.namespaceGroupOf(context.Background(), p, nil)
		if err != nil {
			t.Fatal(err)
		}
		if (g != nil) != hasGPU(p) {
			t.Errorf("%s: group %v; want one for the GPU pods only", p.Name, g)
		}
	}
}

// The capture waits for every pod of every PodClique with GPUs, each
// ready, and fails closed when the PodCliques cannot be read.
func TestNamespaceGroupRanks(t *testing.T) {
	const ns = "sr-ds-ranks"
	pods := deepSeekPods(ns)
	ready := func(p *corev1.Pod) bool {
		return p.Annotations[webhook.CRIURestoreAnnotation] == "" && p.Status.Conditions[0].Status == corev1.ConditionTrue
	}
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	a := &Agent{groveCliques: cliquesOf(dsCliques(), nil)}
	ranks, err := a.namespaceGroupRanks(context.Background(), g, ready)
	if err != nil || len(ranks) != 14 || ranks[0].UID != g.leader.UID {
		t.Fatalf("whole namespace: %d ranks (err %v), want 14 led by decode rank 0", len(ranks), err)
	}
	// A prefill pod not created yet.
	var short []*corev1.Pod
	for _, p := range pods {
		if p.Name != dsPrefillB+"-3" {
			short = append(short, p)
		}
	}
	gs, _ := namespaceInstanceGroup(gpuOf(short))
	if _, err := a.namespaceGroupRanks(context.Background(), gs, ready); err == nil || !strings.Contains(err.Error(), dsPrefillB+" runs 4 of its 5") {
		t.Errorf("a missing prefill pod: err %v", err)
	}
	// A member not ready.
	podNamed(pods, dsPrefillA+"-2").Status.Conditions[0].Status = corev1.ConditionFalse
	if _, err := a.namespaceGroupRanks(context.Background(), g, ready); err == nil || !strings.Contains(err.Error(), dsPrefillA+"-2") {
		t.Errorf("a member not ready: err %v", err)
	}
	podNamed(pods, dsPrefillA+"-2").Status.Conditions[0].Status = corev1.ConditionTrue
	// A member being deleted (Ready until it stops).
	now := metav1.Now()
	podNamed(g.members, dsPrefillA+"-4").DeletionTimestamp = &now
	if _, err := a.namespaceGroupRanks(context.Background(), g, ready); err == nil || !strings.Contains(err.Error(), "being deleted") {
		t.Errorf("a member being deleted: err %v", err)
	}
	podNamed(g.members, dsPrefillA+"-4").DeletionTimestamp = nil
	// PodCliques unreadable, or a GPU pod of a PodClique not listed.
	a.groveCliques = cliquesOf(nil, errors.New("forbidden"))
	if _, err := a.namespaceGroupRanks(context.Background(), g, ready); err == nil {
		t.Error("unreadable PodCliques: the capture went ahead")
	}
	partial := dsCliques()
	delete(partial, dsPrefillB)
	a.groveCliques = cliquesOf(partial, nil)
	if _, err := a.namespaceGroupRanks(context.Background(), g, ready); err == nil {
		t.Error("a GPU pod of an unlisted PodClique: the capture went ahead")
	}
}

// The PodCliques are read from the API: replicas (1 by default) and
// whether their pods request GPUs.
func TestGroveCliqueReplicas(t *testing.T) {
	pclq := func(name string, replicas any, gpu bool) *unstructured.Unstructured {
		limits := map[string]any{"cpu": "4"}
		if gpu {
			limits["nvidia.com/gpu"] = "4"
		}
		spec := map[string]any{"podSpec": map[string]any{"containers": []any{
			map[string]any{"name": "sidecar"},
			map[string]any{"name": "main", "resources": map[string]any{"limits": limits}},
		}}}
		if replicas != nil {
			spec["replicas"] = replicas
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "grove.io/v1alpha1", "kind": "PodClique",
			"metadata": map[string]any{"name": name, "namespace": "sr-x"}, "spec": spec}}
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{grovePodCliques: "PodCliqueList"},
		pclq("prefill", int64(5), true), pclq("frontend", int64(8), false), pclq("ldr", nil, true))
	got, err := (&Agent{dynClient: dyn}).groveCliqueReplicas(context.Background(), "sr-x")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]groveClique{"prefill": {5, true}, "frontend": {8, false}, "ldr": {1, true}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if _, err := (&Agent{}).groveCliqueReplicas(context.Background(), "sr-x"); err == nil {
		t.Error("no client read as no PodCliques; it must fail closed")
	}
}

// The agent lists PodCliques through the dynamic client, which
// rbac_test.go does not see: its rule is checked here.
func TestAgentRBACAllowsListingGrovePodCliques(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/helm/nvsnap/templates/agent-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`apiGroups: \["grove.io"\]\s+resources: \["podcliques"\]\s+verbs: \[[^\]]*"list"`).Match(raw) {
		t.Error(`the agent ClusterRole does not allow list on grove.io podcliques`)
	}
}

// heldDeepSeek is the DeepSeek namespace with every GPU pod held for its
// capture, warm since now.
func heldDeepSeek(ns string) []*corev1.Pod {
	pods := deepSeekPods(ns)
	for i, p := range pods {
		if hasGPU(p) {
			pods[i] = held(*p, time.Now())
		}
	}
	return pods
}

// Wiring (capture_hold.go): with the switch on, a prefill pod stays held
// until the namespace's leader decides, and the leader's decision
// releases every GPU pod of the namespace. With it off, a prefill pod is
// its own instance and is released on its own decision, as before.
func TestCaptureHold_NamespaceGroup(t *testing.T) {
	ctx := context.Background()
	t.Run("on", func(t *testing.T) {
		const ns = "sr-ds-hold-on"
		pods := heldDeepSeek(ns)
		c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
		prefill, worker, leader := podNamed(pods, dsPrefillB+"-4"), podNamed(pods, dsDecodeWkr+"-1"), podNamed(pods, dsDecodeLdr+"-0")
		c.considerCaptureHold(ctx, prefill, false)
		c.considerCaptureHold(ctx, worker, false)
		if settled(t, kc, prefill) || settled(t, kc, worker) {
			t.Fatal("a GPU pod of the namespace was released before its leader decided")
		}
		c.considerCaptureHold(ctx, leader, false)
		for _, p := range pods {
			if hasGPU(p) && !settled(t, kc, p) {
				t.Errorf("%s: not released with the namespace's leader", p.Name)
			}
		}
	})
	t.Run("off", func(t *testing.T) {
		const ns = "sr-ds-hold-off"
		pods := heldDeepSeek(ns)
		c, kc := nsGroupAgent(t, false, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
		prefill := podNamed(pods, dsPrefillB+"-4")
		c.considerCaptureHold(ctx, prefill, false)
		if !settled(t, kc, prefill) {
			t.Error("switch off: a decided prefill pod stays held")
		}
		c.considerCaptureHold(ctx, podNamed(pods, dsDecodeLdr+"-0"), false)
		if settled(t, kc, podNamed(pods, dsPrefillA+"-0")) {
			t.Error("switch off: the decode leader released a prefill pod")
		}
	})
	// A pod whose namespace leader is not held (serving, or admitted
	// without the gate) has nothing to wait for.
	t.Run("leader serves", func(t *testing.T) {
		const ns = "sr-ds-hold-serves"
		pods := heldDeepSeek(ns)
		for i, p := range pods {
			if p.Name == dsDecodeLdr+"-0" {
				pods[i] = grovePod(ns, dsDecodeLdr, 0, "cache://decode", 0, 4, true)
				pods[i].Labels[webhook.GroveScalingGroupLabel] = dsDecodeGroup
				pods[i].Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
				pods[i].Labels[webhook.GroveScalingGroupPodLabel] = "0"
			}
		}
		c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
		prefill := podNamed(pods, dsPrefillA+"-1")
		c.considerCaptureHold(ctx, prefill, true)
		if !settled(t, kc, prefill) {
			t.Error("a pod whose namespace leader serves stays held")
		}
	})
}

// Wiring (considerGroupCapture): with the switch on, a prefill pod starts
// no capture of its own (no identity-pool record) and stays undecided;
// with it off it starts its own capture, as before.
func TestConsiderGroupCapture_NamespaceGroup(t *testing.T) {
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("switch %v", on), func(t *testing.T) {
			ns := fmt.Sprintf("sr-ds-consider-%v", on)
			pods := heldDeepSeek(ns)
			c, kc := nsGroupAgent(t, on, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
			c.a.seedDrivers(610)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prefill := podNamed(pods, dsPrefillA+"-3")
			if !on {
				// The capture it starts waits out its warmup; cancelled, it
				// ends and releases the pod. Waited for, so that it does not
				// outlive the test.
				defer func() {
					cancel()
					for deadline := time.Now().Add(10 * time.Second); !settled(t, kc, prefill); time.Sleep(10 * time.Millisecond) {
						if time.Now().After(deadline) {
							t.Fatal("the capture started with the switch off did not end")
						}
					}
				}()
			}
			undecided := c.considerGroupCapture(ctx, prefill)
			_, started := c.attempted.Load("capture/" + string(prefill.UID))
			if on && (!undecided || started) {
				t.Errorf("switch on: undecided %v, own capture started %v; want held, no capture of its own", undecided, started)
			}
			if !on && (!undecided || !started) {
				t.Errorf("switch off: undecided %v, own capture started %v; want its own capture, as before", undecided, started)
			}
			cms, _ := kc.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).List(context.Background(), metav1.ListOptions{})
			if on && len(cms.Items) != 0 {
				t.Errorf("switch on: %d records written for a prefill pod", len(cms.Items))
			}
		})
	}
}

// Wiring (captureGroup): with the switch on, the decode leader takes all
// 14 GPU pods as its ranks, past the shared-companions guard, which would
// refuse the namespace (its scaling groups run several replicas here); a
// prefill pod captures nothing. With it off the guard refuses, as before.
func TestCaptureGroup_NamespaceGroup(t *testing.T) {
	saved := groupWarmupWait
	groupWarmupWait = 0
	t.Cleanup(func() { groupWarmupWait = saved })
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("switch %v", on), func(t *testing.T) {
			ns := fmt.Sprintf("sr-ds-capture-%v", on)
			pods := deepSeekPods(ns)
			c, kc := nsGroupAgent(t, on, dsCliques(), map[string]int{dsDecodeGroup: 2}, objects(functionNamespace(ns), pods)...)
			var buf bytes.Buffer
			c.a.log.SetOutput(&buf)
			leader := podNamed(pods, dsDecodeLdr+"-0")
			retry := c.captureGroup(context.Background(), leader, "function-version/fv-"+ns, 4)
			out := buf.String()
			grouped := strings.Contains(out, "captured as one group of every GPU pod") && strings.Contains(out, "ranks=14")
			guarded := strings.Contains(out, "Grove scaling group replicas")
			if on && (!grouped || guarded || !retry) {
				t.Errorf("switch on: grouped %v, guard consulted %v, retry %v (nodes are absent, so companions are tried again); log:\n%s", grouped, guarded, retry, out)
			}
			if !on && (grouped || !guarded || retry) {
				t.Errorf("switch off: grouped %v, guard refused %v, retry %v; want the guard to refuse; log:\n%s", grouped, guarded, retry, out)
			}
			if on {
				buf.Reset()
				if !c.captureGroup(context.Background(), podNamed(pods, dsPrefillA+"-0"), "function-version/fv-"+ns, 1) ||
					!strings.Contains(buf.String(), "which another pod leads") {
					t.Errorf("a prefill pod led a capture of its own; log:\n%s", buf.String())
				}
			}
			cms, _ := kc.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).List(context.Background(), metav1.ListOptions{})
			if len(cms.Items) != 0 {
				t.Errorf("%d records written", len(cms.Items))
			}
		})
	}
}

// A namespace group's record names its slots, and with 25 members
// (14 GPU ranks, 11 companions) at their budgets it fits a ConfigMap.
func TestRecordCaptured_NamespaceGroupFits(t *testing.T) {
	const ns = "sr-ds-record"
	pods := deepSeekPods(ns)
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	ranks := g.members
	var companions []*corev1.Pod
	for _, p := range pods {
		if !hasGPU(p) {
			companions = append(companions, p)
		}
	}
	members := append(append([]*corev1.Pod{}, ranks...), companions...)
	if len(members) != 25 {
		t.Fatalf("%d members, want 25", len(members))
	}
	big := func(n int) string { return strings.Repeat("x", n) }
	containers := map[string]string{}
	results := make([]*CheckpointResult, len(members))
	entrypoints := make([]string, len(ranks))
	for i, m := range members {
		m = m.DeepCopy()
		m.Spec.NodeName = "gb300-node-" + strconv.Itoa(i) + "-" + big(40)
		// Each member's process configuration at its whole share of the
		// budget (larger ones are kept as a digest).
		m.Annotations = map[string]string{webhook.ProcessConfigAnnotation: "v1 main/args=" + big(processConfigRecordBudget/len(members)-64)}
		members[i] = m
		results[i] = &CheckpointResult{CheckpointID: "criu-" + big(80)}
		if i < len(ranks) {
			ranks[i] = m
			entrypoints[i] = `["/bin/sh","-c",` + strconv.Quote(big(2048)) + `]`
		} else {
			containers[m.Name] = "c"
		}
	}
	regs := map[string]string{}
	for i := range ranks {
		regs[fmt.Sprintf(kubeRegistrationKey, i)] = big(kubeRegistrationBudget / len(ranks))
	}
	data := map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": ns, "size": strconv.Itoa(len(members)),
		"startedAt": time.Now().UTC().Format(time.RFC3339), "reason": big(groupReasonMax)}
	recordCaptured(data, captureOutcome{ranks: ranks, members: members, results: results, entrypoints: entrypoints,
		companionContainers: containers, gpushare: true, serviceAddrs: big(8 << 10), registrations: regs, namespaceGroup: g},
		logrus.NewEntry(logrus.New()))
	if data[namespaceGroupKey] != "true" {
		t.Error("the record does not say it is a namespace group")
	}
	for i, s := range g.slots {
		if got := data[fmt.Sprintf(rankSlotKey, i)]; got != s.String() {
			t.Errorf("rankSlot.%d = %q, want %q", i, got, s)
		}
	}
	if _, ok := data[fmt.Sprintf(rankSlotKey, len(ranks))]; ok {
		t.Error("a companion has a rank slot")
	}
	raw, err := json.Marshal(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("0123456789abcdef")}, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) >= 1<<20 {
		t.Errorf("a 25-member namespace group record is %d bytes; a ConfigMap holds under 1 MiB", len(raw))
	}
	t.Logf("25-member namespace group record at its budgets: %d bytes", len(raw))
}

// Regression, with the switch on: a Kimi gang's ranks follow their own
// leader, and a lone pod is released on its own decision, in function
// namespaces.
func TestCaptureHold_SwitchOnOtherWorkloads(t *testing.T) {
	ctx := context.Background()
	const ns = "sr-kimi-hold"
	inNS := func(p corev1.Pod) *corev1.Pod {
		p.Namespace, p.UID = ns, types.UID(ns+"/"+p.Name)
		return held(p, time.Now())
	}
	r0, r1 := inNS(stsRank("kimi-0", "0", "2", "sts-a", false)), inNS(stsRank("kimi-1", "1", "2", "sts-a", false))
	lone := inNS(stsRank("lone", "0", "1", "rs-1", false))
	c, kc := nsGroupAgent(t, true, nil, nil, functionNamespace(ns), r0, r1, lone)
	c.considerCaptureHold(ctx, r1, false)
	if settled(t, kc, r1) {
		t.Fatal("a Kimi rank was released before its leader decided")
	}
	c.considerCaptureHold(ctx, r0, false)
	if !settled(t, kc, r0) || !settled(t, kc, r1) {
		t.Error("the Kimi leader's decision did not release its instance")
	}
	if settled(t, kc, lone) {
		t.Error("the Kimi leader released a lone pod of its namespace")
	}
	c.considerCaptureHold(ctx, lone, false)
	if !settled(t, kc, lone) {
		t.Error("a lone pod was not released on its own decision")
	}
}

// Companions come from the existing discovery, applied to every GPU
// member: the frontend a prefill pod uses is a companion of the namespace
// group, which decode's ranks alone (its group today) do not find; no GPU
// pod and no NVCA pod is one, and a pod that only connects to the ranks
// (grafana-alloy scraping them) is a client, not a companion.
func TestNamespaceGroupCompanions(t *testing.T) {
	const ns = "sr-ds-companions"
	pods := deepSeekPods(ns)
	ips := map[string]string{}
	for i, p := range pods {
		p.Spec.NodeName = fmt.Sprintf("node-%d", i)
		p.Status.PodIP = fmt.Sprintf("10.0.%d.%d", i/200, i%200+1)
		ips[p.Name] = p.Status.PodIP
		for _, c := range p.Spec.Containers {
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses,
				corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
		}
		if !hasGPU(p) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
	}
	peers := map[string][]string{
		dsDecodeLdr + "-0":    {ips[dsFrontend+"-0"]},
		dsPrefillA + "-2":     {ips[dsFrontend+"-5"], ips[dsDecodeWkr+"-1"]},
		"grafana-alloy-x7k2p": {ips[dsDecodeLdr+"-0"], ips[dsPrefillB+"-1"]},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for name, ps := range peers {
			if strings.Contains(r.URL.Path, "/"+ns+"/"+name+"/") {
				_ = json.NewEncoder(w).Encode(ps)
				return
			}
		}
		_ = json.NewEncoder(w).Encode([]string{})
	}))
	defer srv.Close()
	_, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	objs := objects(functionNamespace(ns), pods)
	for i := range pods {
		objs = append(objs,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)},
				Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "127.0.0.1"}}}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("nvsnap-agent-%d", i), Namespace: "nvsnap-system",
				Labels: map[string]string{"app": "nvsnap-agent"}}, Spec: corev1.PodSpec{NodeName: fmt.Sprintf("node-%d", i)}})
	}
	c, _ := nsGroupAgent(t, true, dsCliques(), nil, objs...)
	c.a.config.ListenAddr = ":" + port
	c.a.specCacheURI = func(*corev1.Pod) (string, bool) { return "cache://frontend", true }
	log := logrus.NewEntry(c.a.log)
	ctx := context.Background()

	g, err := c.a.namespaceGroupOf(ctx, podNamed(pods, dsDecodeLdr+"-0"), nil)
	if err != nil || g == nil {
		t.Fatalf("no namespace group: %v", err)
	}
	names := func(ps []*corev1.Pod) string {
		var out []string
		for _, p := range ps {
			out = append(out, p.Name)
		}
		return strings.Join(out, ",")
	}
	companions, containers, err := c.a.discoverCompanions(ctx, g.members, log)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := names(companions), dsFrontend+"-0,"+dsFrontend+"-5"; got != want {
		t.Errorf("namespace group companions %s, want %s", got, want)
	}
	if containers[dsFrontend+"-5"] != "main" {
		t.Errorf("companion containers %v", containers)
	}
	// Decode's gang alone, as it is captured today.
	companions, _, err = c.a.discoverCompanions(ctx, g.members[:4], log)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(companions); got != dsFrontend+"-0" {
		t.Errorf("decode gang companions %s, want only %s-0", got, dsFrontend)
	}
}

// captureBed is a namespace whose pods run on nodes whose agents all answer
// from one test server: connections (peers), and the host preflight.
type captureBed struct {
	c    *criuAutoRestorer
	kc   *fake.Clientset
	pods []*corev1.Pod
	logs *bytes.Buffer
}

// newCaptureBed sets pods of ns on nodes with settled agents; peers are
// the connections of the named pods, and onPreflight runs at the first
// host preflight request, between companion discovery and the hold.
func newCaptureBed(t *testing.T, ns string, pods []*corev1.Pod, peers map[string][]string, onPreflight func(*fake.Clientset)) *captureBed {
	t.Helper()
	saved := groupWarmupWait
	groupWarmupWait = 0
	t.Cleanup(func() { groupWarmupWait = saved })
	for i, p := range pods {
		p.Spec.NodeName = fmt.Sprintf("node-%d", i)
		p.Status.PodIP = fmt.Sprintf("10.0.%d.%d", i/200, i%200+1)
		p.Status.ContainerStatuses = nil
		for _, c := range p.Spec.Containers {
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses,
				corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
		}
		if hasGPU(p) {
			var env []corev1.EnvVar
			for _, e := range p.Spec.Containers[0].Env {
				if e.Name != "DYN_DISCOVERY_BACKEND" {
					env = append(env, e)
				}
			}
			p.Spec.Containers[0].Env = append(env, corev1.EnvVar{Name: "LD_PRELOAD", Value: webhook.GPUShareLibPath})
		}
	}
	ip := map[string]string{}
	for _, p := range pods {
		ip[p.Name] = p.Status.PodIP
	}
	var bed *captureBed
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/v1/capture-preflight/") {
			once.Do(func() {
				if onPreflight != nil {
					onPreflight(bed.kc)
				}
			})
			_ = json.NewEncoder(w).Encode([]PreflightFinding{})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/peers") {
			for name, ps := range peers {
				if strings.Contains(r.URL.Path, "/"+ns+"/"+name+"/") {
					var out []string
					for _, p := range ps {
						out = append(out, ip[p])
					}
					_ = json.NewEncoder(w).Encode(out)
					return
				}
			}
			_ = json.NewEncoder(w).Encode([]string{})
			return
		}
		http.Error(w, "not in this test", http.StatusNotImplemented)
	}))
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	objs := objects(functionNamespace(ns), pods)
	for i := range pods {
		node := fmt.Sprintf("node-%d", i)
		objs = append(objs,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node},
				Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "127.0.0.1"}}}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "nvsnap-agent-" + node, Namespace: "nvsnap-system",
				Labels: map[string]string{"app": "nvsnap-agent", "controller-revision-hash": "r1"}},
				Spec:   corev1.PodSpec{NodeName: node},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}})
	}
	c, kc := nsGroupAgent(t, true, dsCliques(), map[string]int{dsDecodeGroup: 1}, objs...)
	c.a.config.ListenAddr = ":" + port
	c.a.specCacheURI = func(*corev1.Pod) (string, bool) { return "cache://frontend", true }
	c.a.seedDrivers(610)
	bed = &captureBed{c: c, kc: kc, pods: pods, logs: &bytes.Buffer{}}
	c.a.log.SetOutput(bed.logs)
	return bed
}

func (b *captureBed) records(t *testing.T) map[string]map[string]string {
	t.Helper()
	cms, err := b.kc.CoreV1().ConfigMaps("nvsnap-system").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]string{}
	for _, cm := range cms.Items {
		out[strings.TrimPrefix(cm.Name, criuGroupConfigMapPrefix)] = cm.Data
	}
	return out
}

// Wiring past companion discovery: the DeepSeek leader holds and claims
// the namespace's own record (keyed by its GPU ranks), 14 ranks and a
// frontend, and writes no alias; a namespace whose GPU pods changed after
// discovery is not held, and is tried again.
func TestCaptureGroup_NamespaceGroupPastDiscovery(t *testing.T) {
	peers := map[string][]string{dsDecodeLdr + "-0": {dsFrontend + "-0"}}
	t.Run("same pods", func(t *testing.T) {
		const ns = "sr-ds-past"
		pods := heldDeepSeek(ns)
		b := newCaptureBed(t, ns, pods, peers, nil)
		leader := podNamed(pods, dsDecodeLdr+"-0")
		g, err := namespaceInstanceGroup(gpuOf(pods))
		if err != nil {
			t.Fatal(err)
		}
		b.c.captureGroup(context.Background(), leader, "function-version/fv-"+ns, 4)
		recs := b.records(t)
		key := namespaceGroupRecordKey(g, "function-version/fv-"+ns, 610)
		if len(recs) != 1 || recs[key] == nil || recs[key]["size"] != "15" || recs[key]["companion.14"] != "true" {
			t.Fatalf("records %v; want only the namespace's own, %s, of 14 ranks and a frontend", keysOf(recs), key)
		}
		p, err := b.kc.CoreV1().Pods(ns).Get(context.Background(), dsPrefillB+"-4", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if cond := capturehold.Get(p); cond == nil || cond.Reason != capturehold.CapturingReason {
			t.Errorf("a prefill pod was not held for the capture: %+v", cond)
		}
	})
	t.Run("pods changed", func(t *testing.T) {
		const ns = "sr-ds-changed"
		pods := heldDeepSeek(ns)
		extra := grovePod(ns, dsPrefillB, 5, "cache://"+dsPrefillB, 0, 1, true)
		b := newCaptureBed(t, ns, pods, peers, func(kc *fake.Clientset) {
			if _, err := kc.CoreV1().Pods(ns).Create(context.Background(), extra, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		})
		retry := b.c.captureGroup(context.Background(), podNamed(pods, dsDecodeLdr+"-0"), "function-version/fv-"+ns, 4)
		if !retry || !strings.Contains(b.logs.String(), "GPU pods changed") || len(b.records(t)) != 0 {
			t.Errorf("retry %v, records %v; want tried again, no record; log:\n%s", retry, keysOf(b.records(t)), b.logs.String())
		}
	})
}

// A scaling up while the namespace warms (a PodClique's desired replicas
// raised after the group was told, before its new pod exists) leaves the
// pods the leader knows unchanged: the capture must still see the rank
// that is missing, and stop before anything is held or claimed rather
// than capture the namespace without it.
func TestCaptureGroup_NamespaceGroupScaledUpBeforeTheNewPodExists(t *testing.T) {
	for _, during := range []string{"warmup", "hold"} {
		t.Run(during, func(t *testing.T) {
			ns := "sr-ds-scaled-" + during
			pods := heldDeepSeek(ns)
			var mu sync.Mutex
			cliques := dsCliques()
			scale := func() {
				mu.Lock()
				defer mu.Unlock()
				grown := dsCliques()
				cl := grown[dsPrefillB]
				cl.replicas++
				grown[dsPrefillB] = cl
				cliques = grown
			}
			var onPreflight func(*fake.Clientset)
			if during == "warmup" {
				onPreflight = func(*fake.Clientset) { scale() }
			}
			b := newCaptureBed(t, ns, pods, map[string][]string{dsDecodeLdr + "-0": {dsFrontend + "-0"}}, onPreflight)
			b.c.a.groveCliques = func(context.Context, string) (map[string]groveClique, error) {
				mu.Lock()
				defer mu.Unlock()
				return cliques, nil
			}
			if during == "hold" {
				// The first pod the hold marks scales the namespace up.
				var once sync.Once
				b.kc.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					once.Do(scale)
					return false, nil, nil
				})
			}
			// Every pod the capture marks as being captured. A scaling
			// seen during warmup stops the capture before the hold
			// (the pre-hold check): no pod is marked, not even for a
			// moment.
			var markedMu sync.Mutex
			var marked []string
			b.kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if pa, ok := act.(k8stesting.PatchAction); ok && strings.Contains(string(pa.GetPatch()), capturehold.CapturingReason) {
					markedMu.Lock()
					marked = append(marked, pa.GetName())
					markedMu.Unlock()
				}
				return false, nil, nil
			})
			retry := b.c.captureGroup(context.Background(), podNamed(pods, dsDecodeLdr+"-0"), "function-version/fv-"+ns, 4)
			if !retry || len(b.records(t)) != 0 || !strings.Contains(b.logs.String(), "wants another number of pods") {
				t.Errorf("retry %v, records %v; want tried again, no record, the change logged; log:\n%s", retry, keysOf(b.records(t)), b.logs.String())
			}
			list, err := b.kc.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range list.Items {
				if cond := capturehold.Get(&list.Items[i]); cond != nil && cond.Reason == capturehold.CapturingReason {
					t.Errorf("pod %s is left marked as being captured for a namespace missing a rank", list.Items[i].Name)
				}
			}
			if during == "warmup" && len(marked) > 0 {
				t.Errorf("pods %v were marked as being captured; a scaling seen during warmup stops the capture before the hold", marked)
			}
		})
	}
}

// A capture of one instance that began before its namespace became one
// group (its other roles came up meanwhile) stops before the hold, and is
// tried again as the namespace's.
func TestCaptureGroup_BecameNamespaceGroup(t *testing.T) {
	const ns = "sr-ds-became"
	var pods []*corev1.Pod
	for _, p := range heldDeepSeek(ns) {
		if p.Name == dsPrefillA+"-0" || p.Labels[groveCliqueLabel] == dsFrontend {
			pods = append(pods, p)
		}
	}
	decode := deepSeekPods(ns)[:4]
	b := newCaptureBed(t, ns, pods, map[string][]string{dsPrefillA + "-0": {dsFrontend + "-0"}}, func(kc *fake.Clientset) {
		for _, p := range decode {
			if _, err := kc.CoreV1().Pods(ns).Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
				t.Error(err)
			}
		}
	})
	retry := b.c.captureGroup(context.Background(), podNamed(pods, dsPrefillA+"-0"), "function-version/fv-"+ns, 1)
	if !retry || !strings.Contains(b.logs.String(), "became one group") || len(b.records(t)) != 0 {
		t.Errorf("retry %v, records %v; want tried again as the namespace's, no record; log:\n%s", retry, keysOf(b.records(t)), b.logs.String())
	}
}

// A capture that began with one role (no namespace group: the other
// roles' PodCliques want no pods) and whose namespace then scales another
// GPU role up from zero, before that role's pod exists, is not captured as
// one instance: it would stop the frontend the new role shares. The
// PodCliques' desired counts are read again, before the hold and once the
// instance is held, for every role, including one that had none.
func TestCaptureGroup_RoleScaledFromZeroBeforeItsPodExists(t *testing.T) {
	for _, during := range []string{"warmup", "hold", "new PodClique"} {
		t.Run(during, func(t *testing.T) {
			ns := "sr-ds-zero-" + strings.ReplaceAll(strings.ToLower(during), " ", "-")
			var pods []*corev1.Pod
			for _, p := range heldDeepSeek(ns) {
				if p.Name == dsPrefillA+"-0" || p.Labels[groveCliqueLabel] == dsFrontend {
					pods = append(pods, p)
				}
			}
			var mu sync.Mutex
			cliques := map[string]groveClique{
				dsDecodeLdr: {replicas: 0, gpu: true},
				dsDecodeWkr: {replicas: 0, gpu: true},
				dsPrefillA:  {replicas: 1, gpu: true},
				dsPrefillB:  {replicas: 0, gpu: true},
				dsFrontend:  {replicas: 8},
			}
			if during == "new PodClique" {
				// The role's PodClique is created after the capture began.
				delete(cliques, dsDecodeLdr)
			}
			scale := func() {
				mu.Lock()
				defer mu.Unlock()
				grown := maps.Clone(cliques)
				grown[dsDecodeLdr] = groveClique{replicas: 1, gpu: true}
				cliques = grown
			}
			var onPreflight func(*fake.Clientset)
			if during != "hold" {
				onPreflight = func(*fake.Clientset) { scale() }
			}
			b := newCaptureBed(t, ns, pods, map[string][]string{dsPrefillA + "-0": {dsFrontend + "-0"}}, onPreflight)
			b.c.a.groveCliques = func(context.Context, string) (map[string]groveClique, error) {
				mu.Lock()
				defer mu.Unlock()
				return cliques, nil
			}
			var markedMu sync.Mutex
			var marked []string
			var once sync.Once
			b.kc.PrependReactor("patch", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
				if pa, ok := act.(k8stesting.PatchAction); ok && strings.Contains(string(pa.GetPatch()), capturehold.CapturingReason) {
					markedMu.Lock()
					marked = append(marked, pa.GetName())
					markedMu.Unlock()
					if during == "hold" {
						once.Do(scale)
					}
				}
				return false, nil, nil
			})
			retry := b.c.captureGroup(context.Background(), podNamed(pods, dsPrefillA+"-0"), "function-version/fv-"+ns, 1)
			if !retry || len(b.records(t)) != 0 {
				t.Errorf("retry %v, records %v; want tried again, no record; log:\n%s", retry, keysOf(b.records(t)), b.logs.String())
			}
			if during != "hold" && len(marked) > 0 {
				t.Errorf("pods %v were marked as being captured; a role scaled up during warmup stops the capture before the hold", marked)
			}
			list, err := b.kc.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range list.Items {
				if cond := capturehold.Get(&list.Items[i]); cond != nil && cond.Reason == capturehold.CapturingReason {
					t.Errorf("pod %s is left marked as being captured", list.Items[i].Name)
				}
			}
		})
	}
}

func keysOf(m map[string]map[string]string) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// A namespace whose configuration is already captured is not held for a
// capture again: its leader decides at once and releases every GPU pod.
func TestConsiderGroupCapture_NamespaceGroupAlreadyCaptured(t *testing.T) {
	const ns = "sr-ds-captured"
	pods := heldDeepSeek(ns)
	leader := podNamed(pods, dsDecodeLdr+"-0")
	leader.Annotations[criuCaptureAnnotation] = "true"
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	key := namespaceGroupRecordKey(g, "function-version/fv-"+ns, 610)
	rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": criuGroupStateComplete, "size": "15", "captures": "1", namespaceGroupKey: "true"}}
	c, kc := nsGroupAgent(t, true, dsCliques(), nil, append(objects(functionNamespace(ns), pods), rec)...)
	c.a.seedDrivers(610)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	undecided := c.considerGroupCapture(ctx, leader)
	if undecided {
		t.Fatal("the leader of a captured configuration is held for a capture")
	}
	c.considerCaptureHold(ctx, leader, undecided)
	for _, p := range pods {
		if hasGPU(p) && !settled(t, kc, p) {
			t.Errorf("%s: held although its configuration is captured", p.Name)
		}
	}
}

// The leader waits for the whole namespace for a short time only: past
// namespaceGroupCompleteWait every GPU pod of the group is released.
func TestCaptureGroup_NamespaceIncomplete(t *testing.T) {
	saved := groupWarmupWait
	groupWarmupWait = 0
	t.Cleanup(func() { groupWarmupWait = saved })
	for _, tc := range []struct {
		name     string
		warmAgo  time.Duration
		released bool
	}{
		{"within the wait", time.Minute, false},
		{"past the wait", namespaceGroupCompleteWait + time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := "sr-ds-incomplete-" + strconv.FormatBool(tc.released)
			var pods []*corev1.Pod
			for _, p := range deepSeekPods(ns) {
				if p.Name == dsPrefillB+"-2" {
					continue // not scheduled
				}
				if hasGPU(p) {
					p = held(*p, time.Now().Add(-tc.warmAgo))
				}
				pods = append(pods, p)
			}
			c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
			retry := c.captureGroup(context.Background(), podNamed(pods, dsDecodeLdr+"-0"), "function-version/fv-"+ns, 4)
			if retry == tc.released {
				t.Errorf("retry %v", retry)
			}
			for _, p := range pods {
				if hasGPU(p) && settled(t, kc, p) != tc.released {
					t.Errorf("%s: released %v, want %v", p.Name, !tc.released, tc.released)
				}
			}
		})
	}
}

// A pod whose namespace group cannot be told (two pods in one slot) stays
// held, whatever its own capture's verdict.
func TestCaptureHold_NamespaceGroupUnknownKeepsHeld(t *testing.T) {
	const ns = "sr-ds-unknown"
	pods := heldDeepSeek(ns)
	dup := held(*grovePod(ns, dsPrefillA, 1, "cache://"+dsPrefillA, 0, 1, true), time.Now())
	dup.Name, dup.UID = "dup", "dup"
	c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), append(pods, dup))...)
	prefill := podNamed(pods, dsPrefillA+"-3")
	c.considerCaptureHold(context.Background(), prefill, false)
	if settled(t, kc, prefill) {
		t.Error("released although its namespace's group cannot be told")
	}
}

// While decode's pods are deleted (a captured instance torn down, decode
// first) the namespace stays one group: decode rank 0, being deleted, still
// leads, never a decode worker or a prefill pod, and the prefill pods stay
// held; its replacement takes over once it runs.
func TestNamespaceGroup_DecodeLeaderDeleting(t *testing.T) {
	const ns = "sr-ds-deleting"
	pods := heldDeepSeek(ns)
	now := metav1.Now()
	for _, p := range pods[:4] {
		p.DeletionTimestamp = &now
		p.Finalizers = []string{"test/keep"} // the fake deletes a pod with a deletion timestamp and no finalizer
	}
	c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
	ctx := context.Background()
	prefill := podNamed(pods, dsPrefillA+"-0")
	g, err := c.a.namespaceGroupOf(ctx, prefill, nil)
	if err != nil || g == nil {
		t.Fatalf("decode being deleted: no group (%v); prefill would fall back to a lone pod's rules", err)
	}
	if g.leader.Name != dsDecodeLdr+"-0" || len(g.members) != 14 {
		t.Errorf("leader %s of %d members; want decode rank 0, being deleted, of 14", g.leader.Name, len(g.members))
	}
	c.considerCaptureHold(ctx, prefill, false)
	if settled(t, kc, prefill) {
		t.Error("a prefill pod was released while its leader, held, is being deleted")
	}
	repl := held(*grovePod(ns, dsDecodeLdr, 0, "cache://decode", 0, 4, true), time.Now())
	repl.Name, repl.UID = dsDecodeLdr+"-new", types.UID(ns+"/ldr-new")
	repl.Labels[webhook.GroveScalingGroupLabel] = dsDecodeGroup
	repl.Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
	repl.Labels[webhook.GroveScalingGroupPodLabel] = "0"
	g, err = namespaceInstanceGroup(gpuOf(append(pods, repl)))
	if err != nil || g.leader.UID != repl.UID || len(g.members) != 14 {
		t.Errorf("with its replacement: leader %v (err %v); want the replacement", g, err)
	}
}

// Past the hold limit a group pod is released, though its leader still
// holds the namespace.
func TestCaptureHold_NamespaceGroupHoldExpires(t *testing.T) {
	const ns = "sr-ds-expired"
	pods := heldDeepSeek(ns)
	for i, p := range pods {
		if p.Name == dsPrefillA+"-1" {
			pods[i] = held(*p, time.Now().Add(-captureHoldLimit-time.Minute))
		}
	}
	c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
	c.considerCaptureHold(context.Background(), podNamed(pods, dsPrefillA+"-1"), true)
	if !settled(t, kc, podNamed(pods, dsPrefillA+"-1")) {
		t.Error("a group pod held past the limit stays held")
	}
}

// The events of a namespace's pods share one read of it for a few seconds;
// a pod created since is read anew, and is a member, not a lone pod.
func TestNamespaceGroupCached(t *testing.T) {
	const ns = "sr-ds-cached"
	pods := heldDeepSeek(ns)
	c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
	ctx := context.Background()
	kc.ClearActions()
	for _, p := range pods {
		if hasGPU(p) && p.Name != dsDecodeLdr+"-0" {
			c.considerCaptureHold(ctx, p, true)
		}
	}
	lists := 0
	for _, act := range kc.Actions() {
		if act.GetVerb() == "list" && act.GetResource().Resource == "pods" {
			lists++
		}
	}
	if lists != 1 {
		t.Errorf("13 pods' events listed the namespace %d times, want once", lists)
	}
	late := held(*grovePod(ns, dsPrefillA, 5, "cache://"+dsPrefillA, 0, 1, true), time.Now())
	if _, err := kc.CoreV1().Pods(ns).Create(ctx, late, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	g, err := c.a.namespaceGroupCached(ctx, late)
	if err != nil || g == nil || !g.has(late) {
		t.Errorf("a pod created after the read: group %v (err %v); want it a member", g, err)
	}
}

// The GLM-5.3 disaggregated functions as NVCA deploys them (2026-12-06):
// prefill and decode are StatefulSets NVCA makes from the Dynamo workers
// config, every pod a whole engine (an instance of one pod by its own
// annotations), in one namespace with one etcd, one NATS and a frontend
// StatefulSet. No Grove. vLLM names NixlConnector on its command line;
// SGLang names its KV transfer backend with a flag of its own, and TRT-LLM
// in its engine config file, so neither shows NIXL in its pod spec.
const (
	glmDecode   = "dynamo-worker-glm-decode"
	glmPrefill  = "dynamo-worker-glm-prefill"
	glmFrontend = "dynamo-frontend"
)

// glmEngineArgs is the engine command of each GLM function, by engine.
var glmEngineArgs = map[string]string{
	"vllm":   `python3 -m dynamo.vllm --model /config/models/glm --kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_both"}' --disaggregation-mode %s`,
	"sglang": `python3 -m dynamo.sglang --model-path /config/models/glm --disaggregation-transfer-backend nixl --disaggregation-mode %s`,
	"trtllm": `python3 -m dynamo.trtllm --model /config/models/glm --extra-engine-args /config/engine/engine_config.yaml --disaggregation-mode %s`,
}

// glmStatefulSet is StatefulSet name of ns, of replicas pods that request
// GPUs or not, created in parallel, as NVCA makes them.
func glmStatefulSet(ns, name string, replicas int32, gpu bool) *appsv1.StatefulSet {
	c := corev1.Container{Name: "main"}
	if gpu {
		c.Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}
	}
	return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/sts/" + name)},
		Spec: appsv1.StatefulSetSpec{Replicas: &replicas, PodManagementPolicy: appsv1.ParallelPodManagement,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{c}}}}}
}

// stsPod is pod ordinal of StatefulSet sts in ns, Ready, with the labels
// the StatefulSet controller gives it.
func stsPod(ns, sts string, ordinal int) *corev1.Pod {
	yes := true
	name := fmt.Sprintf("%s-%d", sts, ordinal)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/" + name),
			Labels: map[string]string{"statefulset.kubernetes.io/pod-name": name, "apps.kubernetes.io/pod-index": strconv.Itoa(ordinal)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: sts,
				UID: types.UID(ns + "/sts/" + sts), Controller: &yes}}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

// glmWorker is GPU pod ordinal of worker StatefulSet sts, of role (prefill
// or decode), running engine, admitted by nvsnap as an instance of one pod.
func glmWorker(ns, sts string, ordinal int, engine, role string) *corev1.Pod {
	p := stsPod(ns, sts, ordinal)
	p.Labels["dynamo.nvidia.com/worker-name"] = strings.TrimPrefix(sts, "dynamo-worker-")
	p.Labels["dynamo.nvidia.com/replica-slot"] = "0"
	p.Labels["worker-group"] = "dynamo-workers"
	p.Annotations = map[string]string{cacheURIAnnotation: "cache://" + sts,
		modelvolume.CacheOrdinalAnnotation: "0", modelvolume.CacheGroupSizeAnnotation: "1"}
	c := &p.Spec.Containers[0]
	c.Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}
	c.Env = []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "dynamo"}, {Name: "ETCD_ENDPOINTS", Value: "mini-service-etcd:2379"}}
	c.Command = []string{"sh", "-c"}
	c.Args = []string{fmt.Sprintf(glmEngineArgs[engine], role)}
	return p
}

// glmPods is a GLM function's namespace: four decode pods, one prefill
// pod, the frontend, etcd, NATS and NVCA's pods.
func glmPods(ns, engine string) []*corev1.Pod {
	var pods []*corev1.Pod
	for i := 0; i < 4; i++ {
		pods = append(pods, glmWorker(ns, glmDecode, i, engine, "decode"))
	}
	pods = append(pods, glmWorker(ns, glmPrefill, 0, engine, "prefill"))
	pods = append(pods, stsPod(ns, glmFrontend, 0))
	yes := true
	for _, name := range []string{"mini-service-etcd-84d7897bfd-c46ck", "mini-service-nats-fcd667794-5x2kf"} {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/" + name),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name[:strings.LastIndexByte(name, '-')], Controller: &yes}}},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "c"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}})
	}
	for _, name := range []string{nvcaSMBServerPodName, nvcaUtilsPodName} {
		pods = append(pods, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(ns + "/" + name)},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "c"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}})
	}
	return pods
}

// glmObjects is the GLM namespace ns with pods and its StatefulSets.
func glmObjects(ns string, pods []*corev1.Pod) []runtime.Object {
	return append(objects(functionNamespace(ns), pods),
		glmStatefulSet(ns, glmDecode, 4, true), glmStatefulSet(ns, glmPrefill, 1, true), glmStatefulSet(ns, glmFrontend, 1, false))
}

// stsSlots is the slots of StatefulSet name's ordinals.
func stsSlots(name string, ordinals ...int) []string {
	var out []string
	for _, o := range ordinals {
		out = append(out, fmt.Sprintf("StatefulSet/%s/%d", name, o))
	}
	return out
}

// A disaggregated namespace of StatefulSet workers is one group, whatever
// its engine's KV transport and whether or not its pods carry Dynamo's
// labels: every GPU pod of it, with one leader.
func TestNamespaceGroup_StatefulSetDisaggFormsGroup(t *testing.T) {
	for _, engine := range []string{"vllm", "sglang", "trtllm"} {
		for _, dynamoLabels := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s dynamo-labels=%v", engine, dynamoLabels), func(t *testing.T) {
				ns := fmt.Sprintf("sr-glm-%s-%v", engine, dynamoLabels)
				pods := glmPods(ns, engine)
				if !dynamoLabels {
					for _, p := range pods {
						for k := range p.Labels {
							if strings.HasPrefix(k, "dynamo.nvidia.com/") || k == "worker-group" {
								delete(p.Labels, k)
							}
						}
					}
				}
				if !namespaceGroupWanted(ns, functionNamespace(ns).Labels, gpuOf(pods)) {
					t.Fatal("the namespace is not taken for one group")
				}
				c, _ := nsGroupAgent(t, true, nil, nil, glmObjects(ns, pods)...)
				var leader types.UID
				for _, p := range pods {
					g, err := c.a.namespaceGroupOf(context.Background(), p, nil)
					if err != nil {
						t.Fatalf("%s: %v", p.Name, err)
					}
					if !hasGPU(p) {
						if g != nil {
							t.Errorf("%s, no GPU, is in the group", p.Name)
						}
						continue
					}
					if g == nil || len(g.members) != 5 {
						t.Fatalf("%s: group %v; want all 5 GPU pods", p.Name, g)
					}
					if leader == "" {
						leader = g.leader.UID
					} else if g.leader.UID != leader {
						t.Errorf("%s: leader %s, another pod's group has %s", p.Name, g.leader.UID, leader)
					}
				}
			})
		}
	}
}

// The leader of a StatefulSet namespace is decode's pod 0, in slot 0,
// whatever order the pods are listed in and however the StatefulSets'
// names sort; the others follow by StatefulSet name and ordinal.
func TestNamespaceInstanceGroup_StatefulSetLeaderAndOrder(t *testing.T) {
	const ns = "sr-glm-order"
	rng := rand.New(rand.NewSource(2))
	for _, names := range [][2]string{{glmDecode, glmPrefill}, {"b-decode", "a-prefill"}} {
		dec, pre := names[0], names[1]
		var pods []*corev1.Pod
		for i := 0; i < 4; i++ {
			pods = append(pods, glmWorker(ns, dec, i, "trtllm", "decode"))
		}
		pods = append(pods, glmWorker(ns, pre, 0, "trtllm", "prefill"), glmWorker(ns, pre, 1, "trtllm", "prefill"))
		var want []string
		if dec < pre {
			want = append(append(want, stsSlots(dec, 0, 1, 2, 3)...), stsSlots(pre, 0, 1)...)
		} else {
			want = append(append(append(want, stsSlots(dec, 0)...), stsSlots(pre, 0, 1)...), stsSlots(dec, 1, 2, 3)...)
		}
		for round := 0; round < 5; round++ {
			shuffled := append([]*corev1.Pod{}, pods...)
			rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			g, err := namespaceInstanceGroup(gpuOf(shuffled))
			if err != nil {
				t.Fatal(err)
			}
			if g.leader.Name != dec+"-0" || g.members[0] != g.leader {
				t.Errorf("%v round %d: leader %s, want %s-0 in slot 0", names, round, g.leader.Name, dec)
			}
			got := make([]string, len(g.slots))
			for i, s := range g.slots {
				got[i] = s.String()
				if g.members[i].Name != fmt.Sprintf("%s-%d", s.template, s.ordinal) {
					t.Errorf("%v round %d: member %d is %s, slot %s", names, round, i, g.members[i].Name, s)
				}
			}
			if strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("%v round %d: slots\n %v\nwant\n %v", names, round, got, want)
			}
		}
	}
}

// The capture of a StatefulSet namespace waits for every pod of every
// StatefulSet with GPUs, read from the API, and fails closed when they
// cannot be read.
func TestNamespaceGroupRanks_StatefulSet(t *testing.T) {
	const ns = "sr-glm-ranks"
	ctx := context.Background()
	ready := func(p *corev1.Pod) bool { return p.Status.Conditions[0].Status == corev1.ConditionTrue }
	pods := glmPods(ns, "sglang")
	group := func(pods []*corev1.Pod) *namespaceGroup {
		g, err := namespaceInstanceGroup(gpuOf(pods))
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	agent := func(objs ...runtime.Object) *Agent {
		return &Agent{kubeClient: fake.NewSimpleClientset(objs...), groveCliques: cliquesOf(nil, errors.New("no Grove here"))}
	}
	sts := func(decode int32) []runtime.Object {
		return []runtime.Object{glmStatefulSet(ns, glmDecode, decode, true), glmStatefulSet(ns, glmPrefill, 1, true), glmStatefulSet(ns, glmFrontend, 1, false)}
	}
	g := group(pods)
	ranks, err := agent(sts(4)...).namespaceGroupRanks(ctx, g, ready)
	if err != nil || len(ranks) != 5 || ranks[0].Name != glmDecode+"-0" {
		t.Fatalf("whole namespace: %d ranks (err %v), want 5 led by decode pod 0", len(ranks), err)
	}
	// A decode pod not created yet (or deleted and not yet replaced).
	var short []*corev1.Pod
	for _, p := range pods {
		if p.Name != glmDecode+"-2" {
			short = append(short, p)
		}
	}
	if _, err := agent(sts(4)...).namespaceGroupRanks(ctx, group(short), ready); err == nil || !strings.Contains(err.Error(), "StatefulSet "+glmDecode+" runs 3 of its 4 GPU pods") {
		t.Errorf("a missing decode pod: err %v", err)
	}
	// A StatefulSet with GPUs none of whose pods runs yet.
	if _, err := agent(append(sts(4), glmStatefulSet(ns, "dynamo-worker-glm-extra", 1, true))...).namespaceGroupRanks(ctx, g, ready); err == nil || !strings.Contains(err.Error(), "dynamo-worker-glm-extra runs 0 of its 1") {
		t.Errorf("a GPU StatefulSet with no pod: err %v", err)
	}
	// Scaled down to 3, pod 3 not deleted yet, or scaled up past the pods.
	if _, err := agent(sts(3)...).namespaceGroupRanks(ctx, g, ready); err == nil {
		t.Error("decode scaled to 3 with 4 pods: the capture went ahead")
	}
	if _, err := agent(sts(5)...).namespaceGroupRanks(ctx, g, ready); err == nil {
		t.Error("decode scaled to 5 with 4 pods: the capture went ahead")
	}
	// Numbered from 1: no rank 0 to lead; refused, not waited on.
	numbered := sts(4)
	numbered[0].(*appsv1.StatefulSet).Spec.Ordinals = &appsv1.StatefulSetOrdinals{Start: 1}
	if _, err := agent(numbered...).namespaceGroupRanks(ctx, g, ready); !errors.Is(err, errNamespaceGroupRefused) {
		t.Errorf("a StatefulSet numbered from 1: err %v; want a refusal", err)
	}
	// Ordinals 0, 1, 2 and 7 of a StatefulSet of 4: four pods, not its four.
	odd := append([]*corev1.Pod{}, short...)
	odd = append(odd, glmWorker(ns, glmDecode, 7, "sglang", "decode"))
	if _, err := agent(sts(4)...).namespaceGroupRanks(ctx, group(odd), ready); err == nil || !strings.Contains(err.Error(), glmDecode+"-7") {
		t.Errorf("a pod past its StatefulSet's ordinals: err %v", err)
	}
	// Decode created one pod at a time (OrderedReady, the API default):
	// refused, not waited on; a prefill StatefulSet of one pod so is not.
	ordered := sts(4)
	ordered[0].(*appsv1.StatefulSet).Spec.PodManagementPolicy = ""
	if _, err := agent(ordered...).namespaceGroupRanks(ctx, g, ready); !errors.Is(err, errNamespaceGroupRefused) || !strings.Contains(err.Error(), "OrderedReady") {
		t.Errorf("an OrderedReady decode StatefulSet: err %v; want a refusal", err)
	}
	ordered = sts(4)
	ordered[1].(*appsv1.StatefulSet).Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
	if _, err := agent(ordered...).namespaceGroupRanks(ctx, g, ready); err != nil {
		t.Errorf("an OrderedReady prefill StatefulSet of one pod: err %v", err)
	}
	// A member's StatefulSet not listed, or the StatefulSets unreadable.
	if _, err := agent(sts(4)[1:]...).namespaceGroupRanks(ctx, g, ready); err == nil {
		t.Error("a GPU pod of an unlisted StatefulSet: the capture went ahead")
	}
	kc := fake.NewSimpleClientset(sts(4)...)
	kc.PrependReactor("list", "statefulsets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	if _, err := (&Agent{kubeClient: kc}).namespaceGroupRanks(ctx, g, ready); err == nil {
		t.Error("unreadable StatefulSets: the capture went ahead")
	}
	// A member not ready.
	podNamed(g.members, glmPrefill+"-0").Status.Conditions[0].Status = corev1.ConditionFalse
	if _, err := agent(sts(4)...).namespaceGroupRanks(ctx, g, ready); err == nil || !strings.Contains(err.Error(), glmPrefill+"-0") {
		t.Errorf("a member not ready: err %v", err)
	}
}

// Wiring (captureGroup): with the switch on, the leader of a StatefulSet
// namespace takes its 5 GPU pods as its ranks, past the shared-companions
// guard that refused it before (another Dynamo worker shares the
// companions); a prefill pod captures nothing of its own; a missing decode
// pod makes the capture wait. With the switch off the guard refuses, as
// before.
func TestCaptureGroup_StatefulSetNamespaceGroup(t *testing.T) {
	saved := groupWarmupWait
	groupWarmupWait = 0
	t.Cleanup(func() { groupWarmupWait = saved })
	run := func(t *testing.T, on bool, pods []*corev1.Pod, ns, leader string) (bool, string, *fake.Clientset) {
		c, kc := nsGroupAgent(t, on, nil, nil, glmObjects(ns, pods)...)
		var buf bytes.Buffer
		c.a.log.SetOutput(&buf)
		retry := c.captureGroup(context.Background(), podNamed(pods, leader), "function-version/fv-"+ns, 1)
		return retry, buf.String(), kc
	}
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("switch %v", on), func(t *testing.T) {
			ns := fmt.Sprintf("sr-glm-capture-%v", on)
			pods := glmPods(ns, "trtllm")
			retry, out, kc := run(t, on, pods, ns, glmDecode+"-0")
			grouped := strings.Contains(out, "captured as one group of every GPU pod") && strings.Contains(out, "ranks=5")
			guarded := strings.Contains(out, "of another instance")
			if on && (!grouped || guarded || !retry) {
				t.Errorf("switch on: grouped %v, guard refused %v, retry %v (nodes are absent, so companions are tried again); log:\n%s", grouped, guarded, retry, out)
			}
			if !on && (grouped || !guarded || retry) {
				t.Errorf("switch off: grouped %v, guard refused %v, retry %v; want the guard to refuse; log:\n%s", grouped, guarded, retry, out)
			}
			if cms, _ := kc.CoreV1().ConfigMaps("").List(context.Background(), metav1.ListOptions{}); len(cms.Items) != 0 {
				t.Errorf("%d records written", len(cms.Items))
			}
		})
	}
	t.Run("prefill pod", func(t *testing.T) {
		const ns = "sr-glm-capture-prefill"
		retry, out, _ := run(t, true, glmPods(ns, "trtllm"), ns, glmPrefill+"-0")
		if !retry || !strings.Contains(out, "which another pod leads") {
			t.Errorf("a prefill pod led a capture of its own (retry %v); log:\n%s", retry, out)
		}
	})
	t.Run("OrderedReady decode", func(t *testing.T) {
		const ns = "sr-glm-capture-ordered"
		pods := glmPods(ns, "trtllm")
		objs := glmObjects(ns, pods)
		for _, o := range objs {
			if s, ok := o.(*appsv1.StatefulSet); ok && s.Name == glmDecode {
				s.Spec.PodManagementPolicy = appsv1.OrderedReadyPodManagement
			}
		}
		c, kc := nsGroupAgent(t, true, nil, nil, objs...)
		var buf bytes.Buffer
		c.a.log.SetOutput(&buf)
		retry := c.captureGroup(context.Background(), podNamed(pods, glmDecode+"-0"), "function-version/fv-"+ns, 1)
		if out := buf.String(); retry || !strings.Contains(out, "cannot be captured as one group") || !strings.Contains(out, "OrderedReady") {
			t.Errorf("retry %v; want a refusal naming OrderedReady; log:\n%s", retry, out)
		}
		if cms, _ := kc.CoreV1().ConfigMaps("").List(context.Background(), metav1.ListOptions{}); len(cms.Items) != 0 {
			t.Errorf("%d records written", len(cms.Items))
		}
	})
	t.Run("missing decode pod", func(t *testing.T) {
		const ns = "sr-glm-capture-missing"
		var pods []*corev1.Pod
		for _, p := range glmPods(ns, "trtllm") {
			if p.Name != glmDecode+"-3" {
				pods = append(pods, p)
			}
		}
		retry, out, _ := run(t, true, pods, ns, glmDecode+"-0")
		if !retry || !strings.Contains(out, "waiting for the whole instance") || !strings.Contains(out, "runs 3 of its 4 GPU pods") {
			t.Errorf("a missing decode pod: retry %v; want a wait for it; log:\n%s", retry, out)
		}
	})
}

// A disaggregated namespace whose GPU pods cannot be one group (a GPU pod
// of no controller, of a controller with no stable slot, of a
// LeaderWorkerSet, or of two kinds of controller) is refused as a whole,
// with the reason, and never captured piecemeal; its pods are released
// into service on the decision, not held.
func TestCaptureGroup_NamespaceGroupRefused(t *testing.T) {
	saved := groupWarmupWait
	groupWarmupWait = 0
	t.Cleanup(func() { groupWarmupWait = saved })
	yes := true
	for name, tc := range map[string]struct {
		mutate func(ns string, pods []*corev1.Pod) []*corev1.Pod
		reason string
	}{
		"Grove beside StatefulSets": {func(ns string, pods []*corev1.Pod) []*corev1.Pod {
			p := grovePod(ns, "glm-prefill-b", 0, "cache://pb", 0, 1, true)
			p.Spec.Containers[0].Args = append(p.Spec.Containers[0].Args, "--disaggregation-mode", "prefill")
			return append(pods, p)
		}, "PodClique and StatefulSet"},
		"a ReplicaSet's GPU pod": {func(ns string, pods []*corev1.Pod) []*corev1.Pod {
			p := glmWorker(ns, glmPrefill, 0, "trtllm", "prefill")
			p.Name, p.UID = "dynamo-worker-glm-prefill-7c9d-x2x4q", "rs-prefill"
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "dynamo-worker-glm-prefill-7c9d", Controller: &yes}}
			return append(pods, p)
		}, "ReplicaSet"},
		"a GPU pod of no controller": {func(ns string, pods []*corev1.Pod) []*corev1.Pod {
			p := glmWorker(ns, glmPrefill, 0, "trtllm", "prefill")
			p.Name, p.UID, p.OwnerReferences = "bare-prefill", "bare", nil
			delete(p.Labels, "apps.kubernetes.io/pod-index")
			return append(pods, p)
		}, "no controller"},
		"LeaderWorkerSet": {func(ns string, pods []*corev1.Pod) []*corev1.Pod {
			for _, p := range pods {
				if hasGPU(p) {
					p.Labels["leaderworkerset.sigs.k8s.io/name"] = "glm"
				}
			}
			return pods
		}, "LeaderWorkerSet"},
	} {
		t.Run(name, func(t *testing.T) {
			ns := "sr-glm-refused-" + strings.ToLower(strings.ReplaceAll(name, " ", "-"))
			ns = strings.ReplaceAll(strings.ReplaceAll(ns, "'", ""), "--", "-")
			pods := tc.mutate(ns, glmPods(ns, "trtllm"))
			c, kc := nsGroupAgent(t, true, nil, nil, glmObjects(ns, pods)...)
			var buf bytes.Buffer
			c.a.log.SetOutput(&buf)
			leader := podNamed(pods, glmDecode+"-0")
			retry := c.captureGroup(context.Background(), leader, "function-version/fv-"+ns, 1)
			out := buf.String()
			if retry || strings.Contains(out, "captured as one group of every GPU pod") || !strings.Contains(out, "cannot be captured as one group") || !strings.Contains(out, tc.reason) {
				t.Errorf("retry %v; want a refusal naming %q; log:\n%s", retry, tc.reason, out)
			}
			if cms, _ := kc.CoreV1().ConfigMaps("").List(context.Background(), metav1.ListOptions{}); len(cms.Items) != 0 {
				t.Errorf("%d records written", len(cms.Items))
			}
			// No GPU pod of it is a group, so none waits on a leader: a
			// held pod is released on its own decision.
			for _, p := range pods {
				if !hasGPU(p) {
					continue
				}
				if g, err := c.a.namespaceGroupOf(context.Background(), p, nil); g != nil || err != nil {
					t.Errorf("%s: group %v err %v; want none", p.Name, g, err)
				}
			}
			h := held(*podNamed(pods, glmPrefill+"-0"), time.Now())
			if _, err := kc.CoreV1().Pods(ns).Update(context.Background(), h, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			c.considerCaptureHold(context.Background(), h, false)
			if !settled(t, kc, h) {
				t.Error("a decided pod of a refused namespace stays held")
			}
		})
	}
}

// A namespace group of StatefulSets restores into a new namespace (the
// next instance of the function): each GPU pod there, listed in any order,
// restores the rank its own StatefulSet and ordinal had in the capture, as
// the record names it; a pod of another slot, or of a Grove PodClique of
// the same name, restores none.
func TestNamespaceGroupRestore_StatefulSetSlotsMapIntoNewNamespace(t *testing.T) {
	const from, to = "sr-glm-captured", "sr-glm-next"
	g, err := namespaceInstanceGroup(gpuOf(glmPods(from, "vllm")))
	if err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateComplete, "size": strconv.Itoa(len(g.members) + 1)}
	for i := 0; i <= len(g.members); i++ {
		data[fmt.Sprintf("checkpoint.%d", i)] = fmt.Sprintf("ck-%d", i)
	}
	data[fmt.Sprintf("companion.%d", len(g.members))] = "true"
	recordNamespaceGroup(data, g)
	rec, ok := parseCRIUGroup("nsg-key", data)
	if !ok || !rec.NamespaceGroup {
		t.Fatalf("record not read as a namespace group: %v", rec)
	}
	next := gpuOf(glmPods(to, "vllm"))
	rand.New(rand.NewSource(3)).Shuffle(len(next), func(i, j int) { next[i], next[j] = next[j], next[i] })
	for _, p := range next {
		want := -1
		for i, m := range g.members {
			if m.Name == p.Name {
				want = i
			}
		}
		if got := rec.RankSlot(p); got != want || want < 0 {
			t.Errorf("%s/%s restores rank %d, want %d (its slot in the capture)", p.Namespace, p.Name, got, want)
		}
	}
	if got := rec.RankSlot(glmWorker(to, glmDecode, 4, "vllm", "decode")); got != -1 {
		t.Errorf("a fifth decode pod restores rank %d", got)
	}
	if got := rec.RankSlot(grovePod(to, glmDecode, 0, "cache://"+glmDecode, 0, 1, true)); got != -1 {
		t.Errorf("a Grove pod of a PodClique named as the StatefulSet restores rank %d", got)
	}
}

// Wiring (considerCaptureHold): a StatefulSet namespace group's member
// waits for its leader while the leader is warm (the leader's own wait
// bounds it), and while the member is warm for less than
// namespaceGroupCompleteWait; past that, with a leader that is not warm
// (Pending, failing) or gone, it is released into service rather than held
// until the hold limit.
func TestCaptureHold_StatefulSetMemberLeaderNotWarm(t *testing.T) {
	ctx := context.Background()
	long := time.Now().Add(-namespaceGroupCompleteWait - time.Minute)
	for _, tc := range []struct {
		name         string
		memberWarm   time.Time
		leaderWarm   bool
		leaderAbsent bool
		release      bool
	}{
		{"leader warm", long, true, false, false},
		{"member warm briefly", time.Now().Add(-time.Minute), false, false, false},
		{"leader not warm", long, false, false, true},
		{"leader gone", long, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := "sr-glm-hold-" + strings.ReplaceAll(tc.name, " ", "-")
			pods := glmPods(ns, "trtllm")
			var objs []runtime.Object
			for i, p := range pods {
				if !hasGPU(p) {
					continue
				}
				warmAt := tc.memberWarm
				pods[i] = held(*p, warmAt)
				if p.Name == glmDecode+"-0" && !tc.leaderWarm {
					pods[i].Status.Conditions[1].Status = corev1.ConditionFalse
				}
			}
			for _, o := range glmObjects(ns, pods) {
				if p, ok := o.(*corev1.Pod); ok && tc.leaderAbsent && p.Name == glmDecode+"-0" {
					continue
				}
				objs = append(objs, o)
			}
			c, kc := nsGroupAgent(t, true, nil, nil, objs...)
			// The group as told before the leader went (cached).
			if _, err := c.a.namespaceGroupCached(ctx, podNamed(pods, glmPrefill+"-0")); err != nil && !tc.leaderAbsent {
				t.Fatal(err)
			}
			if tc.leaderAbsent {
				g, err := namespaceInstanceGroup(gpuOf(pods))
				if err != nil {
					t.Fatal(err)
				}
				e := namespaceGroupEntry{g: g, gpu: map[string]bool{}, at: time.Now()}
				for _, p := range gpuOf(pods) {
					e.gpu[string(p.UID)] = true
				}
				namespaceGroupCache.Store(ns, e)
			}
			member := podNamed(pods, glmPrefill+"-0")
			c.considerCaptureHold(ctx, member, false)
			if got := settled(t, kc, member); got != tc.release {
				t.Errorf("member released %v, want %v", got, tc.release)
			}
		})
	}
}

// A namespace group record whose GPU ranks name other slots (a PodClique
// renamed, its configuration kept) is another configuration: the namespace
// is not taken for captured, and the record is replaced.
func TestNamespaceGroupSlotsChanged(t *testing.T) {
	const ns = "sr-ds-slots"
	pods := heldDeepSeek(ns)
	g, err := namespaceInstanceGroup(gpuOf(pods))
	if err != nil {
		t.Fatal(err)
	}
	same := map[string]string{}
	recordNamespaceGroup(same, g)
	renamed := map[string]string{}
	recordNamespaceGroup(renamed, g)
	renamed[fmt.Sprintf(rankSlotKey, 5)] = "dsv-0-prefill-old/1"
	if namespaceGroupSlotsChanged(same, g) || namespaceGroupSlotsChanged(map[string]string{}, g) {
		t.Error("a record of the same slots, or of none yet, reads as changed")
	}
	if !namespaceGroupSlotsChanged(renamed, g) {
		t.Error("a record naming another slot reads as unchanged")
	}
	old := time.Now().Add(-recordReplaceCooldown - time.Minute).UTC().Format(time.RFC3339)
	recent := time.Now().UTC().Format(time.RFC3339)
	for _, tc := range []struct {
		name, state, startedAt string
		slots                  map[string]string
		captured               bool
	}{
		{"same slots", criuGroupStateComplete, old, same, true},
		{"renamed PodClique", criuGroupStateComplete, old, renamed, false},
		// As production leaves it: verifying, with no restore to verify it.
		{"renamed PodClique, verifying", criuGroupStateVerifying, old, renamed, false},
		{"renamed PodClique, verifying within the cooldown", criuGroupStateVerifying, recent, renamed, true},
		{"renamed PodClique, being captured", criuGroupStateCapturing, old, renamed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := namespaceGroupRecordKey(g, "function-version/fv-"+ns, 610)
			data := map[string]string{"state": tc.state, "startedAt": tc.startedAt, "size": "15", "captures": "1",
				namespaceGroupKey: "true", "sourceNamespace": ns}
			for k, v := range tc.slots {
				data[k] = v
			}
			rec := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(key), Namespace: "nvsnap-system"}, Data: data}
			c, _ := nsGroupAgent(t, true, dsCliques(), nil, append(objects(functionNamespace(ns), pods), rec)...)
			c.a.seedDrivers(610)
			if got := c.namespaceGroupCaptured(context.Background(), g, "function-version/fv-"+ns); got != tc.captured {
				t.Errorf("captured %v, want %v", got, tc.captured)
			}
		})
	}
}

// A namespace whose other roles are not created yet (prefill pods only,
// the decode PodCliques wanting pods) is not decided as lone pods: no
// group verdict is cached, and a prefill pod stays held, until the
// namespace is whole or namespaceGroupCompleteWait has passed since the
// pod warmed.
func TestNamespaceGroupCached_PartialNamespace(t *testing.T) {
	var prefill []*corev1.Pod
	for _, p := range heldDeepSeek("sr-ds-partial") {
		if p.Labels[groveCliqueLabel] == dsPrefillA || p.Labels[groveCliqueLabel] == dsPrefillB || p.Labels[groveCliqueLabel] == dsFrontend {
			prefill = append(prefill, p)
		}
	}
	ctx := context.Background()
	t.Run("pending", func(t *testing.T) {
		const ns = "sr-ds-partial"
		c, kc := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), prefill)...)
		p := podNamed(prefill, dsPrefillA+"-2")
		g, err := c.a.namespaceGroupCached(ctx, p)
		if err == nil || g != nil || !strings.Contains(err.Error(), dsDecodeLdr) {
			t.Fatalf("group %v, err %v; want not told yet, naming the decode PodClique", g, err)
		}
		if _, cached := namespaceGroupCache.Load(ns); cached {
			t.Error("a verdict of a namespace still coming up was cached")
		}
		if c.considerGroupCapture(ctx, p) != true {
			t.Error("a prefill pod's capture was decided while its namespace comes up")
		}
		c.considerCaptureHold(ctx, p, false)
		if settled(t, kc, p) {
			t.Error("a prefill pod was released while its namespace comes up")
		}
		// The decode gang comes: one group, the prefill pod a member.
		createPods(t, kc, heldDeepSeek(ns)[:4]...)
		g, err = c.a.namespaceGroupCached(ctx, p)
		if err != nil || g == nil || len(g.members) != 14 {
			t.Errorf("whole namespace: group %v, err %v; want 14 members", g, err)
		}
	})
	t.Run("one pod past the wait", func(t *testing.T) {
		// A pod warm past the wait is decided for itself; a pod warm
		// since a minute still waits.
		const ns = "sr-ds-partial-mixed"
		pods := make([]*corev1.Pod, 0, len(prefill))
		for _, p := range prefill {
			q := p.DeepCopy()
			q.Namespace, q.UID = ns, types.UID(ns+"/"+q.Name)
			if q.Name == dsPrefillA+"-0" {
				q = held(*q, time.Now().Add(-namespaceGroupCompleteWait-time.Minute))
			}
			pods = append(pods, q)
		}
		c, _ := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
		if g, err := c.a.namespaceGroupCached(ctx, podNamed(pods, dsPrefillA+"-0")); err != nil || g != nil {
			t.Errorf("the pod past the wait: group %v, err %v; want no group", g, err)
		}
		if _, cached := namespaceGroupCache.Load(ns); cached {
			t.Error("one pod's final verdict was cached for the namespace")
		}
		if _, err := c.a.namespaceGroupCached(ctx, podNamed(pods, dsPrefillA+"-1")); err == nil {
			t.Error("a pod within its wait took another pod's final verdict")
		}
	})
	t.Run("past the wait", func(t *testing.T) {
		const ns = "sr-ds-partial-late"
		pods := make([]*corev1.Pod, 0, len(prefill))
		for _, p := range prefill {
			q := p.DeepCopy()
			q.Namespace, q.UID = ns, types.UID(ns+"/"+q.Name)
			if hasGPU(q) {
				q = held(*q, time.Now().Add(-namespaceGroupCompleteWait-time.Minute))
			}
			pods = append(pods, q)
		}
		c, _ := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
		g, err := c.a.namespaceGroupCached(ctx, podNamed(pods, dsPrefillA+"-2"))
		if err != nil || g != nil {
			t.Errorf("group %v, err %v; want no group, final", g, err)
		}
	})
	t.Run("whole single-role namespace", func(t *testing.T) {
		const ns = "sr-ds-partial-whole"
		pods := make([]*corev1.Pod, 0, len(prefill))
		for _, p := range prefill {
			q := p.DeepCopy()
			q.Namespace, q.UID = ns, types.UID(ns+"/"+q.Name)
			pods = append(pods, q)
		}
		cliques := dsCliques()
		delete(cliques, dsDecodeLdr)
		delete(cliques, dsDecodeWkr)
		c, _ := nsGroupAgent(t, true, cliques, nil, objects(functionNamespace(ns), pods)...)
		g, err := c.a.namespaceGroupCached(ctx, podNamed(pods, dsPrefillA+"-2"))
		if err != nil || g != nil {
			t.Errorf("group %v, err %v; want no group", g, err)
		}
		if _, cached := namespaceGroupCache.Load(ns); !cached {
			t.Error("a final verdict was not cached")
		}
	})
}

// Storing a namespace's group drops the entries of other namespaces past
// their use, so namespaces that are gone are not kept.
func TestNamespaceGroupCached_DropsExpired(t *testing.T) {
	const ns, gone = "sr-ds-prune", "sr-ds-prune-gone"
	namespaceGroupCache.Store(gone, namespaceGroupEntry{at: time.Now().Add(-namespaceGroupCacheTTL - time.Second)})
	t.Cleanup(func() { namespaceGroupCache.Delete(gone) })
	pods := heldDeepSeek(ns)
	c, _ := nsGroupAgent(t, true, dsCliques(), nil, objects(functionNamespace(ns), pods)...)
	if _, err := c.a.namespaceGroupCached(context.Background(), podNamed(pods, dsPrefillA+"-0")); err != nil {
		t.Fatal(err)
	}
	if _, kept := namespaceGroupCache.Load(gone); kept {
		t.Error("an expired entry was kept")
	}
	if _, cached := namespaceGroupCache.Load(ns); !cached {
		t.Error("the namespace read was not cached")
	}
}

// Wiring through captureGroup's commit path: a namespace group's
// successful capture publishes its record with aliases for its own
// namespace only (verifyScope) and says it restores to verify; a lone
// pod's publishes its alias and says it restores to verify, as before.
func TestCaptureGroup_PublishedAliases(t *testing.T) {
	stub := func(_ context.Context, ranks, companions []*corev1.Pod, _ map[string]string, _ *logrus.Entry) ([]*CheckpointResult, bool, error) {
		out := make([]*CheckpointResult, 0, len(ranks)+len(companions))
		for _, p := range append(append([]*corev1.Pod{}, ranks...), companions...) {
			out = append(out, &CheckpointResult{CheckpointID: "ckpt-" + p.Name})
		}
		return out, true, nil
	}
	aliasCount := func(recs map[string]map[string]string) int {
		n := 0
		for _, d := range recs {
			if d["state"] == criuGroupStateAlias {
				n++
			}
		}
		return n
	}
	t.Run("namespace group", func(t *testing.T) {
		const ns = "sr-ds-publish"
		pods := heldDeepSeek(ns)
		b := newCaptureBed(t, ns, pods, map[string][]string{dsDecodeLdr + "-0": {dsFrontend + "-0"}}, nil)
		b.c.checkpoint = stub
		g, err := namespaceInstanceGroup(gpuOf(pods))
		if err != nil {
			t.Fatal(err)
		}
		if retry := b.c.captureGroup(context.Background(), podNamed(pods, dsDecodeLdr+"-0"), "function-version/fv-"+ns, 4); retry {
			t.Fatalf("tried again; log:\n%s", b.logs.String())
		}
		recs := b.records(t)
		key := namespaceGroupRecordKey(g, "function-version/fv-"+ns, 610)
		if recs[key]["state"] != criuGroupStateVerifying || recs[key][namespaceGroupKey] != "true" {
			t.Fatalf("record %v; want the namespace's, verifying; log:\n%s", recs[key], b.logs.String())
		}
		// While it is verified, only its own namespace is led to it
		// (verifyScope): no alias under the function version's scope.
		if n := aliasCount(recs); n == 0 || n != len(recs)-1 {
			t.Errorf("%d aliases among %d records; want the namespace's record and its verification aliases", n, len(recs))
		}
		for _, u := range []string{"cache://decode", "cache://" + dsPrefillA, "cache://" + dsPrefillB} {
			if d, ok := recs[criuGroupKeyDriver(u, "function-version/fv-"+ns, 610)]; ok {
				t.Errorf("%s has a record under the function version's scope before verification: %v", u, d)
			}
		}
		if got := b.c.found(t, ns, "cache://decode"); got != key {
			t.Errorf("the captured namespace's decode finds %q, want the group %q", got, key)
		}
		if strings.Contains(b.logs.String(), "no namespace group restore is built yet") || !strings.Contains(b.logs.String(), "restores from it to verify it") {
			t.Errorf("the log does not announce the namespace group's verifying restore; log:\n%s", b.logs.String())
		}
	})
	t.Run("lone pod", func(t *testing.T) {
		const ns = "sr-ds-publish-lone"
		var pods []*corev1.Pod
		for _, p := range heldDeepSeek(ns) {
			if p.Name == dsPrefillA+"-0" || p.Labels[groveCliqueLabel] == dsFrontend {
				pods = append(pods, p)
			}
		}
		b := newCaptureBed(t, ns, pods, map[string][]string{dsPrefillA + "-0": {dsFrontend + "-0"}}, nil)
		b.c.checkpoint = stub
		if retry := b.c.captureGroup(context.Background(), podNamed(pods, dsPrefillA+"-0"), "function-version/fv-"+ns, 1); retry {
			t.Fatalf("tried again; log:\n%s", b.logs.String())
		}
		recs := b.records(t)
		if n := aliasCount(recs); n == 0 {
			t.Errorf("records %v; want the instance's aliases written as before; log:\n%s", keysOf(recs), b.logs.String())
		}
		if !strings.Contains(b.logs.String(), "restores from it to verify it") {
			t.Errorf("the verification message is gone for an ordinary group; log:\n%s", b.logs.String())
		}
	})
}

// A StatefulSet namespace whose decode StatefulSet has not run its pods
// yet (the prefill pod alone) is pending, naming it, as a PodClique
// namespace is; whole, it is not. A capture that began as one instance
// sees a StatefulSet with GPUs scaled since (gpuWorkloadCounts).
func TestNamespaceGroupPending_StatefulSet(t *testing.T) {
	const ns = "sr-glm-pending"
	ctx := context.Background()
	all := glmPods(ns, "sglang")
	prefill := podNamed(all, glmPrefill+"-0")
	labels := functionNamespace(ns).Labels
	agent := func(pods []*corev1.Pod) *Agent {
		a := &Agent{kubeClient: fake.NewSimpleClientset(glmObjects(ns, pods)...), groveCliques: cliquesOf(nil, errors.New("no Grove here"))}
		a.config.NamespaceGroupCapture = true
		return a
	}
	err := agent([]*corev1.Pod{prefill}).namespaceGroupPending(ctx, prefill, labels, gpuOf([]*corev1.Pod{prefill}))
	if err == nil || !strings.Contains(err.Error(), glmDecode) || !strings.Contains(err.Error(), "runs 0 of its 4") {
		t.Errorf("prefill alone: %v; want pending on the decode StatefulSet", err)
	}
	if err := agent(all).namespaceGroupPending(ctx, prefill, labels, gpuOf(all)); err != nil {
		t.Errorf("whole namespace: %v; want not pending", err)
	}
	a := agent(all)
	counts, err := a.gpuWorkloadCounts(ctx, prefill)
	if err != nil || counts[glmDecode] != 4 || counts[glmPrefill] != 1 || len(counts) != 2 {
		t.Fatalf("counts %v, err %v; want the two GPU StatefulSets", counts, err)
	}
	five := int32(5)
	sts, err := a.kubeClient.AppsV1().StatefulSets(ns).Get(ctx, glmDecode, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sts.Spec.Replicas = &five
	if _, err := a.kubeClient.AppsV1().StatefulSets(ns).Update(ctx, sts, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if now, _ := a.gpuWorkloadCounts(ctx, prefill); now[glmDecode] != 5 {
		t.Errorf("after the scale-up: %v; want decode at 5", now)
	}
}
