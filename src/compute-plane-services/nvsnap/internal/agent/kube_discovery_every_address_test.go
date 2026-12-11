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

// A captured pod address moves wherever it stands as a whole address,
// not only where a transport or a file URL names it: an SGLang prefill
// worker's bootstrap host is a bare address under its model card.
func TestMovePodAddressesMovesABootstrapHost(t *testing.T) {
	raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", "10.0.0.5", 1))
	got, err := movePodAddresses(raw, []string{"10.0.0.5"}, []string{"10.0.1.5"})
	if err != nil {
		t.Fatal(err)
	}
	if h := bootstrapHostOf(t, got); h != "10.0.1.5" {
		t.Errorf("bootstrap_host = %q after the move, want 10.0.1.5: decode would bootstrap from the captured pod", h)
	}
	// IPv6 too, in its bracketed and mapped forms, in any string.
	for _, tc := range []struct{ in, want string }{
		{"fd00::5", "fd00::7"},
		{"[fd00:0::5]:8998", "[fd00::7]:8998"},
		{"host=10.0.0.5,port=8998", "host=10.0.1.5,port=8998"},
		{"::ffff:10.0.0.5", "::ffff:10.0.1.5"},
		{"see 10.0.0.5.", "see 10.0.1.5."},
		{"10.0.0.5:", "10.0.1.5:"},
		// After a word and a colon, as a key=value or scheme-less form.
		{"host:10.0.0.5", "host:10.0.1.5"},
		{"addr:10.0.0.5:8998", "addr:10.0.1.5:8998"},
		{"bad:10.0.0.5", "bad:10.0.1.5"},
		{"ip:fd00::5", "ip:fd00::7"},
		{"10.0.0.5:10.0.0.5", "10.0.1.5:10.0.1.5"},
		{"10.0.0.50", "10.0.0.50"},           // a longer address
		{"worker10.0.0.5", "worker10.0.0.5"}, // part of a word
		{"1.10.0.0.5", "1.10.0.0.5"},         // not an address
	} {
		raw, _ := json.Marshal(map[string]any{"bootstrap_host": tc.in})
		got, err := movePodAddresses(raw, []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5", "fd00::7", "10.0.0.50"})
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if s := got["bootstrap_host"].(string); s != tc.want {
			t.Errorf("moved %q = %q, want %q", tc.in, s, tc.want)
		}
	}
}

// A captured address the restore cannot move (the placeholder has no
// address of its family) is refused wherever it stands, so the pod starts
// cold instead of advertising the captured pod.
func TestMovePodAddressesRefusesAnUnmovableLeftover(t *testing.T) {
	// An unbracketed IPv6 address with its port reads as another address:
	// refused too.
	for _, host := range []string{"fd00::5", "[fd00::5]:8998", "bootstrap at fd00::5", "fd00::5:8998"} {
		raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", host, 1))
		if got, err := movePodAddresses(raw, []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5"}); err == nil {
			t.Errorf("bootstrap_host %q: moved to %q; want the restore refused", host, bootstrapHostOf(t, got))
		}
	}
}

// The capture judges every string: a registration naming an address that
// is not its pod's anywhere, a bootstrap host included, is refused, as the
// restore could not move it.
func TestForeignAddressJudgesEveryString(t *testing.T) {
	raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", "10.0.0.5", 1))
	if other := foreignAddress(raw, []string{"10.0.0.5"}); other != "" {
		t.Errorf("the pod's own bootstrap host refused: %s", other)
	}
	for _, host := range []string{"10.0.0.9", "fd00::9", "[fd00::9]:8998", "http://10.0.0.9:8998", "host:10.0.0.9"} {
		raw, _ := json.Marshal(sglangPrefillSpec("10.0.0.5", host, 1))
		if other := foreignAddress(raw, []string{"10.0.0.5"}); other == "" {
			t.Errorf("bootstrap_host %q passed the capture: the restore cannot move it", host)
		}
	}
	// Text that holds no address is no reason to refuse.
	// Nor is a URL naming a host outside a transport or a file path, such
	// as a model hub's: a restore moves addresses, and a name there is not
	// where a peer connects to the worker.
	for _, s := range []string{"Qwen 1.2.3", "v0.6.3.post1", "dynamo::llm::Model", "at 12:34:56", "1c4c47d2f1de51",
		"hf://Qwen/Qwen3-0.6B", "https://huggingface.co/Qwen/Qwen3"} {
		raw, _ := json.Marshal(map[string]any{"display_name": s})
		if other := foreignAddress(raw, []string{"10.0.0.5"}); other != "" {
			t.Errorf("%q refused as %q", s, other)
		}
	}
}

// The wiring: a group restore of SGLang disaggregated prefill ranks
// writes each rank's registration with its bootstrap host moved to the
// rank's new address; none still names the captured pod.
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
	data, err := (&Agent{dynClient: srcDyn}).recordRegistrations(ctx, sources)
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
