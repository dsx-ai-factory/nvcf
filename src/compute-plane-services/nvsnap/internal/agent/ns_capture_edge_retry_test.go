// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/capturehold"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// A decided namespace whose held edge pod could not be released (its read
// or its status patch failed, every try of the decision) is decided again
// until the release lands: the edge is on a node without an agent, so
// nothing else ever ends its hold. A status patch that failed without the
// API server's answer leaves the namespace lock to expire first. Once released, the decision stands and
// the edge is not touched again.
func TestDecidedNamespaceRetriesAnEdgeReleaseThatFailed(t *testing.T) {
	for _, fail := range []struct {
		name, verb, sub string
		times           int
	}{
		{"read", "get", "", 2},
		{"status patch", "patch", "status", 6},
	} {
		t.Run(fail.name, func(t *testing.T) {
			lockTimes(t, 100*time.Millisecond, 10*time.Millisecond, 50*time.Millisecond)
			ctx := t.Context()
			const ns = "sr-a"
			ctrl := true
			gpu := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "engine", UID: "engine-uid",
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "engine", UID: "rs", Controller: &ctrl}}},
				Spec: corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "main", Image: "example/engine", Command: []string{"serve"},
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			gpu.Annotations = map[string]string{nscapture.FingerprintAnnotation: nscapture.Fingerprint(&gpu.Spec, ns)}
			edge := gpu.DeepCopy()
			edge.Name, edge.UID, edge.Spec.NodeName = "a-frontend", "a-frontend-uid", "n2"
			edge.OwnerReferences[0].Name = "a-frontend"
			edge.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
			edge.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: capturehold.Condition}}
			edge.Status.Conditions = []corev1.PodCondition{{Type: capturehold.Condition, Status: corev1.ConditionFalse, Reason: capturehold.AwaitingReason}}
			edge.Annotations[nscapture.FingerprintAnnotation] = nscapture.Fingerprint(&edge.Spec, ns)
			// n1, a GPU node, runs the agent; n2, a CPU node, does not.
			gpuNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"},
				Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}
			kc := fake.NewSimpleClientset(gpu, edge, gpuNode, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2"}},
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, UID: "ns-uid", Labels: map[string]string{"function-version-id": "version"}}})
			a := &Agent{kubeClient: kc, log: quietLog(), config: Config{CheckpointDir: t.TempDir(), NodeName: "n1"}}
			n := a.namespaceCapture()
			failed, touched := 0, 0
			kc.PrependReactor(fail.verb, "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
				var name string
				switch act := act.(type) {
				case k8stesting.GetAction:
					name = act.GetName()
				case k8stesting.PatchAction:
					name = act.GetName()
				}
				if name != edge.Name || act.GetSubresource() != fail.sub {
					return false, nil, nil
				}
				touched++
				if failed < fail.times {
					failed++
					return true, nil, errors.New("the API is unavailable")
				}
				return false, nil, nil
			})
			held := func() bool {
				p, err := kc.CoreV1().Pods(ns).Get(ctx, edge.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				return capturehold.Held(p)
			}
			n.attempt(ctx, ns)
			if !held() {
				t.Fatalf("fixture: the first decision's release must fail (%d failures)", failed)
			}
			if fail.verb == "patch" {
				// A status patch that failed without the API server's
				// answer may still land: the namespace lock is left to
				// expire, so the next attempt waits on it and touches
				// nothing until then.
				before := touched
				n.attempt(ctx, ns)
				if touched != before {
					t.Fatalf("the edge was touched again under a lock left to expire (%d more)", touched-before)
				}
			}
			for i := 0; i < 20 && held(); i++ {
				time.Sleep(2 * nsLockDuration / 3)
				n.attempt(ctx, ns)
			}
			if held() {
				t.Fatalf("edge still held after the API recovered (%d failures, %d tries)", failed, touched)
			}
			before := touched
			for i := 0; i < 3; i++ {
				n.attempt(ctx, ns)
			}
			if touched != before {
				t.Fatalf("a released edge touched again by the standing decision (%d more)", touched-before)
			}
		})
	}
}

// A decided namespace whose edge pod is left marked as being captured (a
// capture lost its lock and its unmark did not land) with no capture of
// the namespace running is decided again: the edge is on a node without
// an agent, so no capturing hold limit ever ends that mark. The next
// decision ends the mark and releases the edge; then the decision stands.
func TestDecidedNamespaceEndsACapturingMarkNoCaptureBacks(t *testing.T) {
	ctx := t.Context()
	const ns = "sr-a"
	ctrl := true
	gpu := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "engine", UID: "engine-uid",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "engine", UID: "rs", Controller: &ctrl}}},
		Spec: corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "main", Image: "example/engine", Command: []string{"serve"},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	gpu.Annotations = map[string]string{nscapture.FingerprintAnnotation: nscapture.Fingerprint(&gpu.Spec, ns)}
	edge := gpu.DeepCopy()
	edge.Name, edge.UID, edge.Spec.NodeName = "a-frontend", "a-frontend-uid", "n2"
	edge.OwnerReferences[0].Name = "a-frontend"
	edge.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
	edge.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: capturehold.Condition}}
	edge.Status.Conditions = []corev1.PodCondition{{Type: capturehold.Condition, Status: corev1.ConditionFalse, Reason: capturehold.AwaitingReason}}
	edge.Annotations[nscapture.FingerprintAnnotation] = nscapture.Fingerprint(&edge.Spec, ns)
	// n1, a GPU node, runs the agent; n2, a CPU node, does not.
	gpuNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}
	kc := fake.NewSimpleClientset(gpu, edge, gpuNode, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, UID: "ns-uid", Labels: map[string]string{"function-version-id": "version"}}})
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{CheckpointDir: t.TempDir(), NodeName: "n1"}}
	n := a.namespaceCapture()
	held := func() bool {
		p, err := kc.CoreV1().Pods(ns).Get(ctx, edge.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return capturehold.Held(p)
	}
	n.attempt(ctx, ns)
	if held() {
		t.Fatal("fixture: the first decision must release the edge")
	}
	// The mark a lost capture left behind.
	p, err := kc.CoreV1().Pods(ns).Get(ctx, edge.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p.Status.Conditions = []corev1.PodCondition{{Type: capturehold.Condition, Status: corev1.ConditionFalse, Reason: capturehold.CapturingReason}}
	if _, err := kc.CoreV1().Pods(ns).UpdateStatus(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3 && held(); i++ {
		n.attempt(ctx, ns)
	}
	if held() {
		t.Fatal("an edge left marked as being captured, no capture running, is never released")
	}
}
