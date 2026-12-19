// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// The namespace capture's placement: a GPU node is one the agent runs on
// (no configured placement), a CPU node is not; each answer is kept for a
// while, an error is not, and a node that is gone is an error, never
// "no agent".
func TestNSEngineAgentPlaced(t *testing.T) {
	gpuNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}}}
	cpuNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-1"}}
	kc := fake.NewSimpleClientset(gpuNode, cpuNode)
	gets := 0
	kc.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	e := &nsEngine{n: &nsCapture{a: &Agent{kubeClient: kc, log: logrus.New()}}}
	ctx := context.Background()

	for node, want := range map[string]bool{"gpu-1": true, "cpu-1": false} {
		for i := 0; i < 3; i++ {
			got, err := e.AgentPlaced(ctx, node)
			if err != nil || got != want {
				t.Fatalf("%s: placed %v err %v; want %v", node, got, err, want)
			}
		}
	}
	if gets != 2 {
		t.Fatalf("%d node reads for 6 asks of 2 nodes; want each node read once (cached)", gets)
	}
	if _, err := e.AgentPlaced(ctx, "gone"); err == nil {
		t.Fatalf("a node that cannot be read: no error")
	}
	if _, err := e.AgentPlaced(ctx, "gone"); err == nil || gets != 4 {
		t.Fatalf("an error was kept (reads %d, err %v)", gets, err)
	}
}

// With the chart's placement (here a node selector): a labelled node is
// one the agent runs on, an unlabelled one is not, unless an agent pod
// runs on it all the same (a taint added after the agent started); a
// terminating agent pod does not count. An answer is read again once
// placedTTL has passed.
func TestNSEngineAgentPlacedConfiguredPlacementAndRunningAgent(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	placedNow = func() time.Time { return now }
	t.Cleanup(func() { placedNow = time.Now })

	labelled := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1", Labels: map[string]string{"nvidia.com/gpu.present": "true"}}}
	tainted := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-2", Labels: map[string]string{"nvidia.com/gpu.present": "true"}},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: "maintenance", Effect: corev1.TaintEffectNoSchedule}}}}
	cpu := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-1"}}
	cpu2 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cpu-2"}}
	agentOn := func(name, node string, terminating bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "nvsnap-system", Name: name, Labels: map[string]string{"app": "nvsnap-agent"}},
			Spec: corev1.PodSpec{NodeName: node}}
		if terminating {
			p.DeletionTimestamp = &metav1.Time{Time: now}
			p.Finalizers = []string{"test"}
		}
		return p
	}
	kc := fake.NewSimpleClientset(labelled, tainted, cpu, cpu2, agentOn("agent-a", "gpu-2", false), agentOn("agent-b", "cpu-2", true))
	gets := 0
	kc.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.Webhook.AgentPlacement = `{"nodeSelector":{"nvidia.com/gpu.present":"true"}}`
	e := &nsEngine{n: &nsCapture{a: a}}
	ctx := context.Background()

	for node, want := range map[string]bool{
		"gpu-1": true,  // in the placement
		"gpu-2": true,  // tainted since, its agent still runs
		"cpu-1": false, // outside, no agent
		"cpu-2": false, // outside, its agent pod terminating
	} {
		if got, err := e.AgentPlaced(ctx, node); err != nil || got != want {
			t.Errorf("%s: placed %v err %v; want %v", node, got, err, want)
		}
	}
	if gets != 4 {
		t.Fatalf("%d node reads; want 4", gets)
	}
	now = now.Add(placedTTL - time.Second)
	_, _ = e.AgentPlaced(ctx, "cpu-1")
	if gets != 4 {
		t.Fatalf("read again within placedTTL (%d reads)", gets)
	}
	now = now.Add(2 * time.Second)
	_, _ = e.AgentPlaced(ctx, "cpu-1")
	if gets != 5 {
		t.Fatalf("not read again past placedTTL (%d reads)", gets)
	}
}
