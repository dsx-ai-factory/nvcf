// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"

	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// sglangPrefillSpec is workerSpec as an SGLang disaggregated prefill
// worker registers it: its model card names the pod's address as the
// host a decode worker bootstraps the KV transfer from.
func sglangPrefillSpec(ip, bootstrapHost string, id int64) map[string]any {
	spec := workerSpecID(ip, id)
	card := spec["data"].(map[string]any)["model_cards"].(map[string]any)["qwen/backend/generate/1c4c"].(map[string]any)["card_json"].(map[string]any)
	card["runtime_config"] = map[string]any{"disaggregated_endpoint": map[string]any{
		"bootstrap_host": bootstrapHost, "bootstrap_port": int64(8998),
	}}
	return spec
}

func bootstrapHostOf(t *testing.T, spec map[string]any) string {
	t.Helper()
	h, _, err := unstructured.NestedString(spec, "data", "model_cards", "qwen/backend/generate/1c4c", "card_json",
		"runtime_config", "disaggregated_endpoint", "bootstrap_host")
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// An SGLang prefill worker's bootstrap host (a host leaf) moves when it
// is the captured pod's own, bare or with its port; anything else in it
// refuses the restore, and the capture.
func TestMovePodAddressesMovesABootstrapHost(t *testing.T) {
	raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", "10.0.0.5", 1))
	got, err := movePodAddresses(raw, []string{"10.0.0.5"}, []string{"10.0.1.5"})
	if err != nil {
		t.Fatal(err)
	}
	if h := bootstrapHostOf(t, got); h != "10.0.1.5" {
		t.Errorf("bootstrap_host = %q after the move, want 10.0.1.5: decode would bootstrap from the captured pod", h)
	}
	old, nw := []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5", "fd00::7"}
	for _, tc := range []struct{ in, want string }{
		{"fd00::5", "fd00::7"},
		{"[fd00:0::5]:8998", "[fd00::7]:8998"},
		{"::ffff:10.0.0.5", "::ffff:10.0.1.5"},
		{"10.0.0.5:8998", "10.0.1.5:8998"},
		{"10.0.0.5:8998/bootstrap", "10.0.1.5:8998/bootstrap"},
	} {
		raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", tc.in, 1))
		got, err := movePodAddresses(raw, old, nw)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if s := bootstrapHostOf(t, got); s != tc.want {
			t.Errorf("moved %q = %q, want %q", tc.in, s, tc.want)
		}
	}
	for _, in := range []string{
		"10.0.0.50", "worker10.0.0.5", "1.10.0.0.5", "host=10.0.0.5,port=8998", "see 10.0.0.5.", "10.0.0.5:",
		"host:10.0.0.5", "addr:10.0.0.5:8998", "ip:fd00::5", "10.0.0.5:10.0.0.5", "fd00::5:8998", "bootstrap at fd00::5",
		"http://10.0.0.9:8998", "fe80::1%eth0",
	} {
		raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", in, 1))
		if _, err := movePodAddresses(raw, old, nw); err == nil {
			t.Errorf("%q: restored; want refused", in)
		}
		pod := dualStack(kubeRank("a", "w-old", "u-old", "10.0.0.5", "kubernetes"), "fd00::5")
		if _, err := registrationsIn(pod, []unstructured.Unstructured{*workerCR("a", "w-old", "w-old", "u-old", true, sglangPrefillSpec("10.0.0.5", in, 1))}); err == nil {
			t.Errorf("%q: captured; want refused", in)
		}
	}
	// The placeholder has no address of the family: refused.
	raw, _ = json.Marshal(sglangPrefillSpec("10.0.0.5", "fd00::5", 1))
	if _, err := movePodAddresses(raw, old, []string{"10.0.1.5"}); err == nil {
		t.Error("an IPv6 bootstrap host restored into an IPv4-only pod")
	}
}

// The wiring: a group restore of SGLang disaggregated prefill ranks into
// another namespace writes each rank's registration with its bootstrap
// host moved to the rank's new address; none still names the captured
// pod.
func TestRestoreGroup_MovesAnSGLangPrefillBootstrapHost(t *testing.T) {
	noServiceAccount(t)
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	dynEnv := []corev1.EnvVar{{Name: "DYN_NAMESPACE", Value: "qwen"}, {Name: "DYN_DISCOVERY_BACKEND", Value: "kubernetes"}, {Name: "DYN_KUBE_DISCOVERY_MODE", Value: "container"}}
	ips := []string{"10.0.1.5", "10.0.1.6"}
	srcDyn := fakeDyn()
	sources := make([]*corev1.Pod, 0, 2)
	for i, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		p.Spec.Containers[1].Env = dynEnv
		p.Spec.Containers[1].ReadinessProbe = &corev1.Probe{}
		p.Annotations[webhook.CRIURestoreContainerAnnotation] = "engine"
		p.Annotations[webhook.CRIUGroupOrdinalAnnotation] = strconv.Itoa(i)
		p.Annotations[webhook.CRIUGroupSizeAnnotation] = "2"
		p.Spec.NodeName = "node-" + name
		p.Status.Phase, p.Status.PodIP = corev1.PodRunning, ips[i]
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "engine", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		if p, err = kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			leader = p
		}
		src := p.DeepCopy()
		src.Namespace, src.UID, src.Status.PodIP = "src", types.UID("src-"+name), "10.0.0."+strconv.Itoa(i+5)
		sources = append(sources, src)
		if _, err := srcDyn.Resource(dynamoWorkerMetadata).Namespace("src").Create(ctx,
			workerCR("src", name, name, string(src.UID), true, sglangPrefillSpec(src.Status.PodIP, src.Status.PodIP, int64(1000+i))), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	data, err := (&Agent{kubeClient: noServices(), dynClient: srcDyn}).recordRegistrations(ctx, sources)
	if err != nil {
		t.Fatal(err)
	}
	setRecord(t, kc, data)
	dyn := fakeDyn()
	c.a.dynClient = dyn
	ran := false
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		ran = true
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	c.restoreGroup(rctx, leader, "k1", 2)

	if !ran {
		t.Fatal("the group restore did not run")
	}
	for i, name := range []string{"kimi-0", "kimi-1"} {
		got, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Errorf("%s: no registration after the restore: %v", name, err)
			continue
		}
		spec := got.Object["spec"].(map[string]any)
		if h := bootstrapHostOf(t, spec); h != ips[i] {
			t.Errorf("%s: bootstrap_host %q, want its new address %s", name, h, ips[i])
		}
		sb, _ := json.Marshal(spec)
		if old := "10.0.0." + strconv.Itoa(i+5); strings.Contains(string(sb), old) {
			t.Errorf("%s still names the captured pod %s: %s", name, old, sb)
		}
	}
}

// The capture records the pod's names, and a restore into another
// namespace moves them to the placeholder's: its hostname, subdomain and
// namespace in an addr.
func TestWriteRegistrationsMovesThePodsNames(t *testing.T) {
	ctx := context.Background()
	spec := workerSpec("10.0.0.5")
	for _, e := range spec["data"].(map[string]any)["endpoints"].(map[string]any) {
		e.(map[string]any)["transport"] = map[string]any{"tcp": "wkr-old.grp.a.svc.cluster.local:5600/x/generate"}
	}
	srcPod := kubeRank("a", "wkr-old", "u-w", "10.0.0.5", "kubernetes")
	srcPod.Spec.Subdomain, srcPod.Spec.NodeName = "grp", "node-a"
	src := &Agent{kubeClient: noServices(), dynClient: fakeDyn(workerCR("a", "wkr-old", "wkr-old", "u-w", true, spec))}
	record, err := src.recordRegistrations(ctx, []*corev1.Pod{srcPod})
	if err != nil {
		t.Fatal(err)
	}
	dyn := fakeDyn()
	dst := &Agent{dynClient: dyn, kubeClient: k8sfake.NewSimpleClientset(), log: logrus.New()}
	ph := kubeRank("b", "wkr-new", "u-W", "10.0.1.5", "kubernetes")
	ph.Spec.Subdomain, ph.Spec.NodeName = "grp", "node-b"
	later, err := dst.writeRegistrations(ctx, "attempt-1", record, []*corev1.Pod{ph})
	if err == nil {
		err = dst.writeRestoredRegistrations(ctx, later)
	}
	if err != nil {
		t.Fatal(err)
	}
	got, err := dyn.Resource(dynamoWorkerMetadata).Namespace("b").Get(ctx, "wkr-new", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tcp, _, _ := unstructured.NestedString(got.Object, "spec", "data", "endpoints", "qwen/backend/generate/1c4c", "transport", "tcp")
	if want := "wkr-new.grp.b.svc.cluster.local:5600/x/generate"; tcp != want {
		t.Errorf("transport %q, want %q", tcp, want)
	}
	// The old node's name where a peer connects refuses the capture.
	for _, e := range spec["data"].(map[string]any)["endpoints"].(map[string]any) {
		e.(map[string]any)["transport"] = map[string]any{"tcp": "node-a:5600"}
	}
	src = &Agent{kubeClient: noServices(), dynClient: fakeDyn(workerCR("a", "wkr-old", "wkr-old", "u-w", true, spec))}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{srcPod}); err == nil {
		t.Error("a registration naming its node was captured")
	}
}

// A pod's DNS name spells its address with dashes (10-0-0-5.ns.pod.<domain>,
// fd00--5.ns.pod.<domain>): it resolves to the captured pod. A restore
// moves it to the placeholder's dashed address and namespace; another
// pod's, or one of another namespace, is refused.
func TestMovePodAddressesMovesADashedPodName(t *testing.T) {
	old := podIdentity{IPs: []string{"10.0.0.5", "fd00::5"}, Hostname: "w-0", Namespace: "a"}
	nw := podIdentity{IPs: []string{"10.0.1.5", "fd00:1::7"}, Hostname: "w-9", Namespace: "b"}
	for _, tc := range []struct{ in, want string }{
		{"10-0-0-5.a.pod.cluster.local:1/x", "10-0-1-5.b.pod.cluster.local:1/x"},
		{"fd00--5.a.pod.cluster.local:1/x", "fd00-1--7.b.pod.cluster.local:1/x"},
		{"10-0-0-5.a.pod:1", "10-0-1-5.b.pod:1"},
	} {
		got, err := moveRegistration(withTransport("10.0.0.5", tc.in), old, nw)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if s := transportOf(got); s != tc.want {
			t.Errorf("moved %q = %q, want %q", tc.in, s, tc.want)
		}
	}
	for _, in := range []string{"10-0-0-6.a.pod.cluster.local:1", "10-0-0-5.c.pod.cluster.local:1", "10-0-0-5-1.a.pod:1"} {
		if _, err := moveRegistration(withTransport("10.0.0.5", in), old, nw); err == nil {
			t.Errorf("%q: restored; want refused", in)
		}
	}
}
