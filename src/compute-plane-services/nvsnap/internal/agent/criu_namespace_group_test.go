// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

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
			t.Cleanup(func() { nsLabelsCache.Delete(n.Name); criuScopeCache.Delete(n.Name) })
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

func gpuOf(pods []*corev1.Pod) []*corev1.Pod { return liveGPUPods(podsOf(pods)) }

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
	if err != nil || g.leader.Name != dsPrefillA+"-0" {
		t.Fatalf("no scaling group: leader %v (err %v), want %s-0", g, err, dsPrefillA)
	}
	pre := grovePod(ns, "a-prefill-ldr", 0, "cache://p", 0, 1, true)
	pre.Spec.Containers[0].Args = append(pre.Spec.Containers[0].Args, "--is-prefill-worker")
	pre.Labels[webhook.GroveScalingGroupLabel] = "a-prefill"
	pre.Labels[webhook.GroveScalingGroupReplicaLabel] = "0"
	pre.Labels[webhook.GroveScalingGroupPodLabel] = "0"
	g, err = namespaceInstanceGroup(gpuOf(append([]*corev1.Pod{pre}, deepSeekPods(ns)...)))
	if err != nil || g.leader.Name != dsDecodeLdr+"-0" {
		t.Fatalf("prefill and decode scaling groups: leader %v (err %v), want decode rank 0", g.leader.Name, err)
	}
	// Two pods in one slot (a replacement beside its predecessor): no
	// group yet.
	dup := grovePod(ns, dsPrefillA, 0, "cache://"+dsPrefillA, 0, 1, true)
	dup.Name, dup.UID = "dup", "dup"
	if _, err := namespaceInstanceGroup(gpuOf(append(deepSeekPods(ns), dup))); err == nil {
		t.Error("two pods in one slot made a group")
	}
}

// The trigger: an NVCF function namespace of Grove GPU pods, two or more
// using NIXL, of more than one role. Anything else keeps today's rules.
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
		{"one pod uses NIXL", ns, labels, mutate(func(ps []*corev1.Pod) []*corev1.Pod {
			for _, p := range ps[1:] {
				withoutNIXL(p)
			}
			return ps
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

// Once a namespace group is published, the finished one-pod records under
// its ranks' configurations (a prefill pod's identity pool) are retired
// whole, so the group's aliases are written there; a pool with a slot in
// use, an alias and the group's own record are left alone.
func TestRetirePooledRecords(t *testing.T) {
	pool := []*corev1.ConfigMap{poolRecord("pa", "10.0.0.1", 1), poolRecord("pa-s1", "10.0.0.2", 2), poolRecord("pa-s2", "10.0.0.3", 3)}
	busy := []*corev1.ConfigMap{poolRecord("pb", "10.0.1.1", 4), poolRecord("pb-s1", "10.0.1.2", 5)}
	busy[1].Data["state"] = criuGroupStateVerifying
	alias := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName("dec"), Namespace: "nvsnap-system"},
		Data: map[string]string{"state": criuGroupStateAlias, "alias": "grp"}}
	group := poolRecord("grp", "10.0.2.1", 6) // one rank, as a pooled record looks: still never retired
	objs := []runtime.Object{alias, group}
	for _, cm := range append(pool, busy...) {
		objs = append(objs, cm)
	}
	kc := fake.NewSimpleClientset(objs...)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	c := a.criuRestorer()
	c.retirePooledRecords(context.Background(), "grp", []string{"dec", "pa", "pa", "pb", "grp", "none"}, logrus.NewEntry(a.log))
	cms, _ := kc.CoreV1().ConfigMaps("nvsnap-system").List(context.Background(), metav1.ListOptions{})
	left := map[string]bool{}
	for _, cm := range cms.Items {
		left[strings.TrimPrefix(cm.Name, criuGroupConfigMapPrefix)] = true
	}
	for _, k := range []string{"pa", "pa-s1", "pa-s2"} {
		if left[k] {
			t.Errorf("pooled record %s was not retired", k)
		}
	}
	for _, k := range []string{"pb", "pb-s1", "dec", "grp"} {
		if !left[k] {
			t.Errorf("record %s was retired", k)
		}
	}
}

// pooledRecord tells a finished one-pod record from the rest.
func TestPooledRecord(t *testing.T) {
	one := poolRecord("k", "10.0.0.1", 1).Data
	if !pooledRecord(one) {
		t.Fatal("a complete one-pod record is not taken for a pooled one")
	}
	for name, change := range map[string]func(map[string]string){
		"two ranks":       func(d map[string]string) { d["size"] = "2" },
		"with companions": func(d map[string]string) { d["size"], d["companion.1"] = "2", "true" },
		"capturing":       func(d map[string]string) { d["state"] = criuGroupStateCapturing },
		"alias":           func(d map[string]string) { d["state"] = criuGroupStateAlias },
		"namespace group": func(d map[string]string) { d[namespaceGroupKey] = "true" },
	} {
		d := map[string]string{}
		for k, v := range one {
			d[k] = v
		}
		change(d)
		if pooledRecord(d) {
			t.Errorf("%s: taken for a pooled record", name)
		}
	}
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
