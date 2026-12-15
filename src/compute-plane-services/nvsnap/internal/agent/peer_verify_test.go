// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

// The agent sends its token to every peer it fetches from, so a catalog
// peer is used only while its URL is still the agent on its node.
func TestFetchCheckpointSourcesDropsPeersThatAreNotTheNodesAgent(t *testing.T) {
	catalogURL, _ := fakeCatalog(t, []map[string]string{
		{"node_name": "node-A", "agent_url": "http://10.0.0.1:8081"},    // node address
		{"node_name": "node-B", "agent_url": "http://10.1.0.7:8081"},    // agent pod on node-B
		{"node_name": "node-A", "agent_url": "http://203.0.113.9:8081"}, // elsewhere
		{"node_name": "node-A", "agent_url": "http://10.0.0.1:9999"},    // another port
		{"node_name": "node-B", "agent_url": "http://10.0.0.1:8081"},    // node-A's address
		{"node_name": "node-Z", "agent_url": "http://10.0.0.1:8081"},    // no such node
	})
	a, _ := receiverAgent(t, catalogURL)
	a.peerURLCheck = nil
	a.kubeClient = fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-A"},
			Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}}}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-B"},
			Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.2"}}}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: a.agentNamespace(), Name: "agent-b", Labels: map[string]string{"app": "nvsnap-agent"}},
			Spec: corev1.PodSpec{NodeName: "node-B"}, Status: corev1.PodStatus{PodIP: "10.1.0.7"}},
	)

	got, err := a.fetchCheckpointSources(t.Context(), "ckpt")
	if err != nil {
		t.Fatal(err)
	}
	want := []peerInfo{{"node-A", "http://10.0.0.1:8081"}, {"node-B", "http://10.1.0.7:8081"}}
	if len(got.Peers) != len(want) || got.Peers[0] != want[0] || got.Peers[1] != want[1] {
		t.Fatalf("peers = %+v, want %+v", got.Peers, want)
	}
}

// The agent's shared client exists only when rootfs capture is on, but
// any agent with a catalog fetches from peers. Without rootfs capture the
// peer check builds its own client rather than dropping every peer.
func TestFetchCheckpointSourcesVerifiesPeersWithoutRootfsCapture(t *testing.T) {
	catalogURL, _ := fakeCatalog(t, []map[string]string{
		{"node_name": "node-A", "agent_url": "http://10.0.0.1:8081"},    // node address
		{"node_name": "node-A", "agent_url": "http://203.0.113.9:8081"}, // elsewhere
	})
	kube := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-A"},
			Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}}}},
	)
	prev := buildKubeClient
	buildKubeClient = func() (kubernetes.Interface, error) { return kube, nil }
	defer func() { buildKubeClient = prev }()
	a, _ := receiverAgent(t, catalogURL)
	a.peerURLCheck = nil
	a.kubeClient = nil // --rootfs-capture off: startRootfsCapture built none

	got, err := a.fetchCheckpointSources(t.Context(), "ckpt")
	if err != nil {
		t.Fatal(err)
	}
	want := peerInfo{"node-A", "http://10.0.0.1:8081"}
	if len(got.Peers) != 1 || got.Peers[0] != want {
		t.Fatalf("peers = %+v, want [%+v]", got.Peers, want)
	}
}

// With no client at all the check still fails closed (invariant 5).
func TestFetchCheckpointSourcesDropsPeersWithoutAnyClient(t *testing.T) {
	catalogURL, _ := fakeCatalog(t, []map[string]string{
		{"node_name": "node-A", "agent_url": "http://10.0.0.1:8081"},
	})
	prev := buildKubeClient
	buildKubeClient = func() (kubernetes.Interface, error) { return nil, errors.New("not in a cluster") }
	defer func() { buildKubeClient = prev }()
	a, _ := receiverAgent(t, catalogURL)
	a.peerURLCheck = nil

	got, err := a.fetchCheckpointSources(t.Context(), "ckpt")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Peers) != 0 {
		t.Fatalf("peers = %+v, want none", got.Peers)
	}
}
