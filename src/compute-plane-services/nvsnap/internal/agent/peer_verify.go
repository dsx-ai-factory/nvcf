// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"net"
	"net/url"
	"strconv"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
)

// This agent sends the shared agent token to every peer it fetches from.
// The catalog's peer list is only as good as the moment each URL was
// registered: a node's address or its agent pod changes, and a URL that
// was right then may now reach something else. Each peer is checked
// against the cluster before use.

// verifiedPeers returns the peers whose URL is, now, the agent on the
// node they are listed for: an address of that node, or of an agent pod
// running there, on this agent's port. Others are dropped and logged.
func (a *Agent) verifiedPeers(ctx context.Context, peers []peerInfo) []peerInfo {
	out := peers[:0:0]
	check := a.peerURLMismatch
	if a.peerURLCheck != nil {
		check = a.peerURLCheck
	}
	for _, p := range peers {
		if why := check(ctx, p.NodeName, p.AgentURL); why != "" {
			a.log.WithField("peer_node", p.NodeName).WithField("reason", why).Warn("catalog peer is not the agent on its node; not fetching from it")
			continue
		}
		out = append(out, p)
	}
	return out
}

// peerVerifyClient returns the client that checks catalog peers. The
// agent's shared client exists only with --rootfs-capture, but any agent
// with a catalog fetches from peers, so without it the check builds its
// own. Nil when none can be built: every peer is then refused.
func (a *Agent) peerVerifyClient() kubernetes.Interface {
	if a.kubeClient != nil {
		return a.kubeClient
	}
	a.peerKubeOnce.Do(func() {
		kube, err := buildKubeClient()
		if err != nil {
			a.log.WithError(err).Warn("no Kubernetes client to verify catalog peers; peer fetch is off")
			return
		}
		a.peerKube = kube
	})
	return a.peerKube
}

// peerURLMismatch returns why agentURL is not the agent on node nodeName
// now, or "".
func (a *Agent) peerURLMismatch(ctx context.Context, nodeName, agentURL string) string {
	u, err := url.Parse(agentURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "not a plain http(s) URL"
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil {
		return "host is not an IP address"
	}
	port := "8081"
	if addr := a.config.ListenAddr; len(addr) > 1 && addr[0] == ':' {
		port = addr[1:]
	}
	if p, perr := strconv.Atoi(u.Port()); perr != nil || strconv.Itoa(p) != port {
		return "not the agent port"
	}
	kube := a.peerVerifyClient()
	if kube == nil {
		return "no Kubernetes client to verify the node"
	}
	node, err := kube.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return "node " + nodeName + ": " + err.Error()
	}
	for _, addr := range node.Status.Addresses {
		if n := net.ParseIP(addr.Address); n != nil && n.Equal(ip) {
			return ""
		}
	}
	pods, err := kube.CoreV1().Pods(a.agentNamespace()).List(ctx, metav1.ListOptions{
		LabelSelector: "app=nvsnap-agent",
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return "list agent pods: " + err.Error()
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		ips := []string{pod.Status.PodIP}
		for _, pip := range pod.Status.PodIPs {
			ips = append(ips, pip.IP)
		}
		for _, s := range ips {
			if n := net.ParseIP(s); n != nil && n.Equal(ip) {
				return ""
			}
		}
	}
	return "neither an address of the node nor of an agent pod on it"
}
