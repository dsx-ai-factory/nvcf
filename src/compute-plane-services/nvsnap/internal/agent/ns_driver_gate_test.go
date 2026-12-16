// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// driverGateBed is an agent of a function namespace ns on a cluster whose
// agents report driver major 580, below the CRIU minimum.
func driverGateBed(t *testing.T, ns string) (*Agent, *fake.Clientset) {
	t.Helper()
	noServiceAccount(t)
	t.Setenv("NVSNAP_DEFAULT_CAPTURE_PATH", "criu")
	t.Cleanup(func() { nsLabelsCache.Delete(ns); criuScopeCache.Delete(ns) })
	kc := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, UID: "ns-uid",
		Labels: map[string]string{"function-version-id": "version"}}})
	a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{CheckpointDir: t.TempDir(), NodeName: "node-1"}}
	driverAgentPod(t, kc, a.criuFailedNamespace(), "node-1", 580)
	if a.driverGate(context.Background()) == "" {
		t.Fatal("the bed needs a driver below the CRIU minimum")
	}
	return a, kc
}

func gatedPod(ns, name string, containers ...corev1.Container) *corev1.Pod {
	yes := true
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name, UID: "rs-" + types.UID(name), Controller: &yes}}},
		Spec: corev1.PodSpec{Containers: containers}}
}

func gateGPUContainer() corev1.Container {
	return corev1.Container{Name: "main", Image: "registry.example/engine:1.0", Command: []string{"serve"},
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}
}

// Under drivers CRIU cannot serve, admission holds nothing: a GPU pod
// falls back to the cachedir without a capture hold, and a worker pod
// gets no worker hold. Before, both were held until the hold limit
// (review F38).
func TestDriverGateAdmissionHoldsNothing(t *testing.T) {
	ctx := context.Background()
	const ns = "sr-driver-admit"
	a, kc := driverGateBed(t, ns)
	local, err := checkpointstore.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mut := webhook.Mutator{Backend: local, Kube: kc, Composer: &rootfsonly.HashInputComposer{CUDADriverMajor: 580}, CRIUCapture: true,
		NamespaceCapture: a.namespaceCaptureAdmission(), CacheDir: "/opt/nvsnap", GPUShareByDefault: true, GPUShareHostRoot: "/test/gpushare",
		CaptureCandidate: a.captureCandidate}
	a.wireCRIUAdmission(&mut)

	// admit returns the pod's admission patches, each as JSON: what they
	// add is read from them (readiness gates, annotations).
	admit := func(p *corev1.Pod) string {
		t.Helper()
		ops, err := mut.Mutate(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(ops)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	annotation := func(key string) string { return strings.ReplaceAll(key, "/", "~1") }
	has := func(ops, s string) bool { return strings.Contains(ops, s) }

	engine := admit(gatedPod(ns, "engine", gateGPUContainer()))
	if has(engine, `"conditionType":"`+string(capturehold.Condition)+`"`) {
		t.Errorf("a GPU pod under an ineligible driver got the capture hold's readiness gate: %s", engine)
	}
	if !has(engine, `"`+webhook.FallbackDriver+`"`) || !(has(engine, annotation(webhook.FallbackReasonAnnotation)) || has(engine, `"`+webhook.FallbackReasonAnnotation+`"`)) {
		t.Errorf("no driver fallback reason on the GPU pod: %s", engine)
	}
	if !has(engine, annotation(nscapture.FingerprintAnnotation)) && !has(engine, `"`+nscapture.FingerprintAnnotation+`"`) {
		t.Errorf("the pod lost its fingerprint stamp: %s", engine)
	}

	worker := admit(gatedPod(ns, "worker", corev1.Container{Name: "utils", Image: "registry.example/utils:1.0",
		Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i-1"}}}))
	if has(worker, annotation(nscapture.HoldAnnotation)) || has(worker, `"`+nscapture.HoldAnnotation+`"`) {
		t.Errorf("a worker pod under an ineligible driver got the worker hold: %s", worker)
	}
	if has(worker, `"conditionType":"`+string(capturehold.Condition)+`"`) {
		t.Errorf("a worker pod under an ineligible driver got the capture hold's readiness gate: %s", worker)
	}
}

// A hold installed while the drivers were eligible is released once they
// are not: no capture would ever decide it.
func TestDriverGateReleasesExistingHolds(t *testing.T) {
	ctx := context.Background()
	const ns = "sr-driver-release"
	a, kc := driverGateBed(t, ns)
	edge := gateHeldPod(t, kc, ns, "edge", false, false)
	worker := gateHeldPod(t, kc, ns, "worker", false, true)
	for _, p := range []*corev1.Pod{edge, worker} {
		if !a.criuRestorer().considerNamespace(ctx, p) {
			t.Fatalf("%s: not namespace capture's", p.Name)
		}
	}
	if p := gateGetPod(t, kc, ns, "edge"); capturehold.Held(p) {
		t.Error("the edge pod held before the drivers changed is still held")
	} else if cond := capturehold.Get(p); cond == nil || cond.Reason != driverGateReason {
		t.Errorf("edge release reason %+v, want %s", cond, driverGateReason)
	}
	if _, ok := gateGetPod(t, kc, ns, "worker").Annotations[nscapture.HoldAnnotation]; ok {
		t.Error("the worker hold installed before the drivers changed is still in place")
	}
}

// A capture that started before the drivers changed keeps its
// namespace's holds, edge and worker: released, its members would serve,
// or be routed work, frozen. Its end, or the hold limit, releases them.
func TestDriverGateKeepsHoldsOfARunningCapture(t *testing.T) {
	ctx := context.Background()

	t.Run("an edge pod marked as being captured", func(t *testing.T) {
		const ns = "sr-driver-marked"
		a, kc := driverGateBed(t, ns)
		marked := gateHeldPod(t, kc, ns, "marked", true, true)
		other := gateHeldPod(t, kc, ns, "other", false, true)
		for _, p := range []*corev1.Pod{marked, other} {
			a.criuRestorer().considerNamespace(ctx, p)
		}
		for _, name := range []string{"marked", "other"} {
			p := gateGetPod(t, kc, ns, name)
			if !capturehold.Held(p) {
				t.Errorf("%s: edge hold released during a capture", name)
			}
			if _, ok := p.Annotations[nscapture.HoldAnnotation]; !ok {
				t.Errorf("%s: worker hold released during a capture", name)
			}
		}
	})

	t.Run("a record still capturing the namespace", func(t *testing.T) {
		const ns = "sr-driver-claimed"
		a, kc := driverGateBed(t, ns)
		record := func(name, source string) {
			t.Helper()
			if _, err := kc.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: criuGroupConfigMapName(name), Labels: map[string]string{"app.kubernetes.io/managed-by": "nvsnap"}},
				Data:       map[string]string{"state": criuGroupStateCapturing, "source": source},
			}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		// Another namespace's capture, one whose name ns prefixes, does
		// not count.
		record("other", ns+"-2/leader")
		worker := gateHeldPod(t, kc, ns, "worker", false, true)
		record("mine", ns+"/leader")
		a.criuRestorer().considerNamespace(ctx, worker)
		if _, ok := gateGetPod(t, kc, ns, "worker").Annotations[nscapture.HoldAnnotation]; !ok {
			t.Error("worker hold released while a record still captures the namespace")
		}
		if err := kc.CoreV1().ConfigMaps(a.criuFailedNamespace()).Delete(ctx, criuGroupConfigMapName("mine"), metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		a.criuRestorer().considerNamespace(ctx, gateGetPod(t, kc, ns, "worker"))
		if _, ok := gateGetPod(t, kc, ns, "worker").Annotations[nscapture.HoldAnnotation]; ok {
			t.Error("worker hold kept after the capture ended")
		}
	})
}

// gateHeldPod creates a pod of ns on this node with the capture hold's
// readiness gate (marked: as being captured), and, if worker, a worker
// hold an hour ahead.
func gateHeldPod(t *testing.T, kc *fake.Clientset, ns, name string, marked, worker bool) *corev1.Pod {
	t.Helper()
	p := gatedPod(ns, name, gateGPUContainer())
	if worker {
		p = gatedPod(ns, name, corev1.Container{Name: "utils", Image: "registry.example/utils:1.0",
			Env: []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "i-" + name}}})
		p.Annotations = map[string]string{nscapture.HoldAnnotation: nscapture.FormatHold(time.Now().Add(time.Hour))}
	}
	p.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: capturehold.Condition}}
	if marked {
		p.Status.Conditions = []corev1.PodCondition{{Type: capturehold.Condition, Status: corev1.ConditionFalse, Reason: capturehold.CapturingReason}}
	}
	p.Spec.NodeName = "node-1"
	p.UID = types.UID(ns + "/" + name)
	p.CreationTimestamp = metav1.NewTime(time.Now().Add(-5 * time.Minute))
	got, err := kc.CoreV1().Pods(ns).Create(context.Background(), p, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func gateGetPod(t *testing.T, kc *fake.Clientset, ns, name string) *corev1.Pod {
	t.Helper()
	p, err := kc.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}
