// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// The namespace capture's placement: a GPU node is one the agent runs on
// (no configured placement), a CPU node is not; "placed" is kept for a
// while, "not placed" and an error are not, and a node that is gone is an
// error, never "no agent".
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
	if gets != 4 {
		t.Fatalf("%d node reads for 3 asks of each of 2 nodes; want the GPU node read once (kept), the CPU node each time", gets)
	}
	if _, err := e.AgentPlaced(ctx, "gone"); err == nil {
		t.Fatalf("a node that cannot be read: no error")
	}
	if _, err := e.AgentPlaced(ctx, "gone"); err == nil || gets != 6 {
		t.Fatalf("an error was kept (reads %d, err %v)", gets, err)
	}
}

// With the chart's placement (here a node selector): a labelled node is
// one the agent runs on, an unlabelled one is not, unless an agent pod
// runs on it all the same (a taint added after the agent started); a
// terminating agent pod does not count. "Placed" is read again once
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
	_, _ = e.AgentPlaced(ctx, "gpu-1")
	if gets != 4 {
		t.Fatalf("read again within placedTTL (%d reads)", gets)
	}
	now = now.Add(2 * time.Second)
	_, _ = e.AgentPlaced(ctx, "gpu-1")
	if gets != 5 {
		t.Fatalf("not read again past placedTTL (%d reads)", gets)
	}
}

// A node read as outside the placement is read again at the next ask, not
// kept: an agent that starts there, and may lead a capture at once, is
// seen by every other agent's next attempt. Kept, the stale "no agent"
// would let another agent pass over that node's member (leaderNode),
// take the lead itself and refuse the namespace (no-node-agent), clearing
// the worker holds of the capture that agent runs.
func TestNSEngineAgentPlacedRereadsANodeWithoutAnAgent(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	placedNow = func() time.Time { return now }
	t.Cleanup(func() { placedNow = time.Now })

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-new"}}
	kc := fake.NewSimpleClientset(node)
	a := &Agent{kubeClient: kc, log: logrus.New()}
	a.config.Webhook.AgentPlacement = `{"nodeSelector":{"nvidia.com/gpu.present":"true"}}`
	e := &nsEngine{n: &nsCapture{a: a}}
	ctx := context.Background()

	if got, err := e.AgentPlaced(ctx, "gpu-new"); err != nil || got {
		t.Fatalf("before its agent: placed %v err %v; want false", got, err)
	}
	agent := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "nvsnap-system", Name: "agent-new", Labels: map[string]string{"app": "nvsnap-agent"}},
		Spec: corev1.PodSpec{NodeName: "gpu-new"}}
	if _, err := kc.CoreV1().Pods("nvsnap-system").Create(ctx, agent, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if got, err := e.AgentPlaced(ctx, "gpu-new"); err != nil || !got {
		t.Fatalf("its agent started a second later: placed %v err %v; want true (a node without an agent is not kept)", got, err)
	}
}

// LiveCapture names the namespace and claim of the capture writing a
// record (its source, its claim) only while it may not be taken over:
// none for a record ended, past its time, or absent.
func TestNSEngineLiveCapture(t *testing.T) {
	ctx := context.Background()
	kc := fake.NewSimpleClientset()
	a := &Agent{kubeClient: kc, log: quietLog(), config: Config{CheckpointDir: t.TempDir(), NodeName: "n1"}}
	n := a.namespaceCapture()
	e := &nsEngine{n: n, log: logrus.NewEntry(a.log)}
	const key = "ns2-live"
	put := func(d map[string]string) {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: a.criuFailedNamespace(), Name: criuGroupConfigMapName(key)}, Data: d}
		_ = kc.CoreV1().ConfigMaps(cm.Namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{})
		if _, err := kc.CoreV1().ConfigMaps(cm.Namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if ns, claim, err := e.LiveCapture(ctx, key); err != nil || ns != "" || claim != "" {
		t.Fatalf("no record: %q %q %v", ns, claim, err)
	}
	live := func(started time.Time, state string) map[string]string {
		return map[string]string{nscapture.SchemaVersionKey: nscapture.SchemaVersion, "state": state, "source": "sr-a/engine-0",
			"startedAt": started.UTC().Format(time.RFC3339Nano), nsClaimKey: "claim-1", "captures": "1", "size": "2"}
	}
	put(live(time.Now(), criuGroupStateCapturing))
	if ns, claim, err := e.LiveCapture(ctx, key); err != nil || ns != "sr-a" || claim != "claim-1" {
		t.Fatalf("capturing: %q %q %v; want sr-a claim-1", ns, claim, err)
	}
	put(live(time.Now(), criuGroupStateComplete))
	if ns, _, err := e.LiveCapture(ctx, key); err != nil || ns != "" {
		t.Fatalf("complete: %q %v; want none", ns, err)
	}
	put(live(time.Now().Add(-48*time.Hour), criuGroupStateCapturing))
	if ns, _, err := e.LiveCapture(ctx, key); err != nil || ns != "" {
		t.Fatalf("capturing past its time: %q %v; want none (taken over)", ns, err)
	}
	// The configuration's last capture, its agent gone mid-dump: no
	// attempt is left to take it over, but it is no less dead.
	spent := live(time.Now().Add(-48*time.Hour), criuGroupStateCapturing)
	spent["captures"] = strconv.Itoa(criuGroupMaxCaptures)
	put(spent)
	if ns, _, err := e.LiveCapture(ctx, key); err != nil || ns != "" {
		t.Fatalf("last capture past its time: %q %v; want none (dead, though no attempt is left)", ns, err)
	}
}
