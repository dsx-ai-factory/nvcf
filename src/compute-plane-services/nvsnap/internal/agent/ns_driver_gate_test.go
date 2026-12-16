// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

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
