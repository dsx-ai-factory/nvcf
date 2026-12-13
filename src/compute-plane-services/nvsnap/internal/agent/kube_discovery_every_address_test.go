// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"slices"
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
	// IPv6 too, in its bracketed and mapped forms, as a whole host.
	for _, tc := range []struct{ in, want string }{
		{"fd00::5", "fd00::7"},
		{"[fd00:0::5]:8998", "[fd00::7]:8998"},
		{"::ffff:10.0.0.5", "::ffff:10.0.1.5"},
		{"10.0.0.5:8998", "10.0.1.5:8998"},
		{"10.0.0.5:8998/bootstrap", "10.0.1.5:8998/bootstrap"},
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
	// Text that holds the address but is no host is neither moved nor
	// published: which part is the host is a guess, so the restore refuses.
	for _, in := range []string{
		"host=10.0.0.5,port=8998", "see 10.0.0.5.", "10.0.0.5:", "host:10.0.0.5",
		"addr:10.0.0.5:8998", "bad:10.0.0.5", "ip:fd00::5", "10.0.0.5:10.0.0.5",
	} {
		raw, _ := json.Marshal(map[string]any{"bootstrap_host": in})
		if _, err := movePodAddresses(raw, []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5", "fd00::7", "10.0.0.50"}); err == nil {
			t.Errorf("%q: restored with the captured address in text that is no host", in)
		}
		if other := foreignAddress(raw, []string{"10.0.0.5", "fd00::5"}); other == "" {
			t.Errorf("%q: captured with its address in text that is no host", in)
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

// A pod's DNS name spells its address with dashes (10-0-0-5.ns.pod.<domain>,
// fd00--5.ns.pod.<domain>): it resolves to the captured pod. The restore
// moves it to the placeholder's dashed address; one it cannot move, or
// another pod's, is refused, at capture and at restore.
func TestMovePodAddressesMovesADashedPodName(t *testing.T) {
	from, to := []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5", "fd00::7"}
	for _, tc := range []struct{ in, want string }{
		{"10-0-0-5.a.pod.cluster.local", "10-0-1-5.a.pod.cluster.local"},
		{"http://10-0-0-5.a.pod.cluster.local:8998/x", "http://10-0-1-5.a.pod.cluster.local:8998/x"},
		{"fd00--5.a.pod.cluster.local", "fd00--7.a.pod.cluster.local"},
		{"10-0-0-5.svc-a.a.svc.cluster.local:1", "10-0-1-5.svc-a.a.svc.cluster.local:1"},
		{"2026-12-11", "2026-12-11"},           // a date, no DNS name
		{"x10-0-0-5.a.pod", "x10-0-0-5.a.pod"}, // part of a label
	} {
		raw, _ := json.Marshal(map[string]any{"bootstrap_host": tc.in})
		got, err := movePodAddresses(raw, from, to)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if s := got["bootstrap_host"].(string); s != tc.want {
			t.Errorf("moved %q = %q, want %q", tc.in, s, tc.want)
		}
	}
	// No IPv6 address on the placeholder: the dashed IPv6 name is refused.
	raw, _ := json.Marshal(map[string]any{"bootstrap_host": "fd00--5.a.pod.cluster.local"})
	if _, err := movePodAddresses(raw, from, []string{"10.0.1.5"}); err == nil {
		t.Error("a dashed IPv6 pod name with no IPv6 destination was restored")
	}
	// The capture refuses another pod's dashed name.
	for _, s := range []string{"10-0-0-9.a.pod.cluster.local", "http://10-0-0-9.a.pod.cluster.local:8998"} {
		b, _ := json.Marshal(map[string]any{"bootstrap_host": s})
		if other := foreignAddress(b, []string{"10.0.0.5"}); other == "" {
			t.Errorf("%q passed the capture", s)
		}
	}
	raw, _ = json.Marshal(map[string]any{"bootstrap_host": "10-0-0-5.a.pod.cluster.local"})
	if other := foreignAddress(raw, []string{"10.0.0.5"}); other != "" {
		t.Errorf("the pod's own dashed name refused as %q", other)
	}
}

// The scan of a string stays linear with a small constant: each piece is
// walked once from its start, and parsed only where shaped as an address
// (longestAddr). Counted, not timed: at most 4 bytes walked and 1 parse
// per byte of text, on runs that hold no address or one every few bytes.
// (Parsing every right bound up to maxAddrText bytes from every colon,
// as before, was 45 parses per byte of a run of colons.)
func TestAddressTokensLinear(t *testing.T) {
	for _, unit := range []string{":", "1:", "1::", "::1::", "ffff:", ":1", "f:f::", "1.1.", "0.0.0.0:", "1:2:3:4:5:6:7:", "::ffff:1.2.3.4:", "1:2:3:4:5:6:1.2.3.4:", "fffff:", "1.1.1.1:1:"} {
		for _, n := range []int{100000, 400000} {
			s := strings.Repeat(unit, n/len(unit))
			_, cost := scanAddresses(s)
			if cost.steps > 4*len(s) || cost.parses > len(s) {
				t.Errorf("%q x %d bytes: walked %d bytes and parsed %d pieces, want at most %d and %d", unit, len(s), cost.steps, cost.parses, 4*len(s), len(s))
			}
		}
	}
	got := addressTokens(strings.Repeat(":", 400000) + "10.0.0.5")
	if len(got) != 1 || got[0].addr.String() != "10.0.0.5" {
		t.Errorf("%d tokens, want 10.0.0.5 only", len(got))
	}
}

// A pod's own DNS name where a peer connects (a transport, a model card
// file path) is the pod's address: the capture keeps it and the restore
// moves it. Another pod's, or a name that is not a pod's, is refused.
func TestPodDNSNameWhereAPeerConnects(t *testing.T) {
	own, to := []string{"10.0.0.5", "fd00::5"}, []string{"10.0.1.5", "fd00::7"}
	transport := func(s string) json.RawMessage {
		b, _ := json.Marshal(map[string]any{"transport": map[string]any{"tcp": s}})
		return b
	}
	path := func(s string) json.RawMessage {
		b, _ := json.Marshal(map[string]any{"model_card": map[string]any{"extra_files": []any{map[string]any{"path": s}}}})
		return b
	}
	pathOf := func(v map[string]any) string {
		return v["model_card"].(map[string]any)["extra_files"].([]any)[0].(map[string]any)["path"].(string)
	}
	for _, tc := range []struct{ in, want string }{
		{"tcp://10-0-0-5.a.pod.cluster.local:8998", "tcp://10-0-1-5.a.pod.cluster.local:8998"},
		{"10-0-0-5.a.pod.cluster.local:8998", "10-0-1-5.a.pod.cluster.local:8998"},
		{"http://fd00--5.a.pod.cluster.local:8998/x", "http://fd00--7.a.pod.cluster.local:8998/x"},
	} {
		if other := foreignAddress(transport(tc.in), own); other != "" {
			t.Errorf("capture refused the pod's own transport %q as %q", tc.in, other)
		}
		got, err := movePodAddresses(transport(tc.in), own, to)
		if err != nil {
			t.Errorf("restore refused the transport %q: %v", tc.in, err)
		} else if s := got["transport"].(map[string]any)["tcp"].(string); s != tc.want {
			t.Errorf("transport %q moved to %q, want %q", tc.in, s, tc.want)
		}
	}
	in, want := "http://10-0-0-5.a.pod.cluster.local:9090/v1/metadata/qwen/tokenizer.json", "http://10-0-1-5.a.pod.cluster.local:9090/v1/metadata/qwen/tokenizer.json"
	if other := foreignAddress(path(in), own); other != "" {
		t.Errorf("capture refused the pod's own path %q as %q", in, other)
	}
	if got, err := movePodAddresses(path(in), own, to); err != nil {
		t.Errorf("restore refused the path %q: %v", in, err)
	} else if s := pathOf(got); s != want {
		t.Errorf("path moved to %q, want %q", s, want)
	}
	for _, s := range []string{
		"tcp://10-0-0-9.a.pod.cluster.local:8998",   // another pod
		"tcp://10-0-0-5.a.svc.cluster.local:8998",   // not a pod's name
		"tcp://10-0-0-5.example.com:8998",           // not a pod's name
		"tcp://worker-0.a.svc.cluster.local:8998",   // a name
		"tcp://x10-0-0-5.a.pod.cluster.local:8998",  // not a dashed address
		"tcp://10-0-0-5-x.a.pod.cluster.local:8998", // not a dashed address
	} {
		if other := foreignAddress(transport(s), own); other == "" {
			t.Errorf("capture kept %q", s)
		}
		if other := foreignAddress(path("http://"+strings.TrimPrefix(s, "tcp://")+"/x"), own); other == "" {
			t.Errorf("capture kept the path for %q", s)
		}
		if _, err := movePodAddresses(transport(s), own, to); err == nil {
			t.Errorf("restore wrote %q", s)
		}
	}
}

// Many pod DNS names in one string are scanned in linear time.
func TestPodAddressesLinearInDashedNames(t *testing.T) {
	long := strings.Repeat("10-0-0-5.a.pod.cluster.local ", 200000)
	done := make(chan []endpoint, 1)
	go func() { done <- podAddresses(long) }()
	select {
	case got := <-done:
		if len(got) != 200000 {
			t.Errorf("%d addresses, want 200000", len(got))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("podAddresses took more than 5s on 200000 pod DNS names")
	}
}

// Where an address and a dashed name overlap, the address is taken; the
// rest stay in order.
func TestPodAddressesOverlapKeepsTheAddress(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want []string
	}{
		{"10-0-0-5.a.pod 10.0.0.6 10-0-0-7.b.pod", []string{"10.0.0.5", "10.0.0.6", "10.0.0.7"}},
		{"10.0.0.6-0-0-7.a.pod", []string{"10.0.0.6"}}, // the dashed label starts inside the address
		{"10.0.0.6 10-0-0-5.", []string{"10.0.0.6", "10.0.0.5"}},
	} {
		var got []string
		for _, e := range podAddresses(tc.in) {
			got = append(got, e.addr.String())
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("podAddresses(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// The capture records the pod's names, and a cross-namespace restore
// moves them to the placeholder's.
func TestWriteRegistrationsMovesThePodsNames(t *testing.T) {
	ctx := context.Background()
	spec := workerSpec("10.0.0.5")
	spec["data"].(map[string]any)["runtime_config"] = map[string]any{"runtime_data": map[string]any{"kv_hint": "tcp://wkr-old.grp.a.svc.cluster.local:5600"}}
	srcPod := kubeRank("a", "wkr-old", "u-w", "10.0.0.5", "kubernetes")
	srcPod.Spec.Subdomain, srcPod.Spec.NodeName = "grp", "node-a"
	src := &Agent{kubeClient: noServices(), dynClient: fakeDyn(workerCR("a", "wkr-old", "wkr-old", "u-w", true, spec))}
	record, err := src.recordRegistrations(ctx, []*corev1.Pod{srcPod})
	if err != nil {
		t.Fatal(err)
	}
	dyn := fakeDyn()
	dst := &Agent{dynClient: dyn, kubeClient: k8sfake.NewSimpleClientset(service("b", "grp", "None")), log: logrus.New()}
	ph := kubeRank("b", "wkr-new", "u-W", "10.0.1.5", "kubernetes")
	ph.Spec.Subdomain, ph.Spec.NodeName = "grp", "node-b"
	later, err := dst.writeRegistrations(ctx, record, []*corev1.Pod{ph})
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
	hint, _, _ := unstructured.NestedString(got.Object, "spec", "data", "runtime_config", "runtime_data", "kv_hint")
	if want := "tcp://wkr-new.grp.b.svc.cluster.local:5600"; hint != want {
		t.Errorf("kv_hint %q, want %q", hint, want)
	}
	// The old node's name in a registration refuses the capture.
	spec["data"].(map[string]any)["runtime_config"] = map[string]any{"runtime_data": map[string]any{"kv_hint": "tcp://node-a:5600"}}
	src = &Agent{kubeClient: noServices(), dynClient: fakeDyn(workerCR("a", "wkr-old", "wkr-old", "u-w", true, spec))}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{srcPod}); err == nil {
		t.Error("a registration naming its node was captured")
	}
}

// A loopback address never reaches the captured pod: it passes, as it is.
func TestLoopbackAddressesPass(t *testing.T) {
	own := []string{"10.0.0.5"}
	for _, s := range []string{"127.0.0.1", "127.0.0.53", "::1"} {
		b, _ := json.Marshal(map[string]any{"bootstrap_host": s, "transport": map[string]any{"tcp": "tcp://" + netJoin(s) + ":8998"}})
		if other := foreignAddress(b, own); other != "" {
			t.Errorf("capture refused loopback %q as %q", s, other)
		}
		got, err := movePodAddresses(b, own, []string{"10.0.1.5"})
		if err != nil {
			t.Errorf("restore refused loopback %q: %v", s, err)
			continue
		}
		if got["bootstrap_host"] != s {
			t.Errorf("loopback %q moved to %q", s, got["bootstrap_host"])
		}
	}
}

func netJoin(host string) string {
	if strings.Contains(host, ":") {
		return "[" + host + "]"
	}
	return host
}

// An address followed by a dot and a word (a file name) is still an
// address. In a URL's path it is not moved (the path is the server's) and
// it is no host: the capture and the restore refuse it.
func TestAddressBeforeAFileExtension(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"path": "http://10.0.0.5:8080/models/10.0.0.5.json"})
	if _, err := movePodAddresses(raw, []string{"10.0.0.5"}, []string{"10.0.1.5"}); err == nil {
		t.Error("restored with the captured address in a path")
	}
	if other := foreignAddress(raw, []string{"10.0.0.5"}); other != "10.0.0.5" {
		t.Errorf("an address in a path: judged %q", other)
	}
	if other := foreignAddress([]byte(`{"k":"see 10.0.0.5.json"}`), []string{"10.0.0.5"}); other != "10.0.0.5" {
		t.Errorf("an address before an extension in text: judged %q", other)
	}
	if got := addressTokens("10.0.0.5.9"); len(got) != 0 {
		t.Errorf("10.0.0.5.9 read as %v", got)
	}
}

// An extension that starts with hex letters (.bin, .csv, .dat) does not
// hide the address before it from the judgment of text, in a path too; an
// address inside a longer word, or a fifth number, is still not one.
func TestAddressBeforeAHexLetterExtension(t *testing.T) {
	for _, ext := range []string{"bin", "csv", "dat", "f"} {
		raw, _ := json.Marshal(map[string]any{"path": "http://10.0.0.5:8080/models/10.0.0.5." + ext})
		if _, err := movePodAddresses(raw, []string{"10.0.0.5"}, []string{"10.0.1.5"}); err == nil {
			t.Errorf("%s: restored with the captured address in a path", ext)
		}
		if err := foreignAddress([]byte(`{"k":"see 10.9.9.9.`+ext+`"}`), []string{"10.0.0.5"}); err == "" {
			t.Errorf("%s: a foreign address before the extension passed", ext)
		}
	}
	for _, s := range []string{"10.0.0.5.9", "fd00::facex", "x10.0.0.5"} {
		if got := addressTokens(s); len(got) != 0 {
			t.Errorf("%s read as %v", s, got)
		}
	}
}
