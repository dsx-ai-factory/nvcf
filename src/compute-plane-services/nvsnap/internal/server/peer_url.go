// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
)

// agentPodLabel selects the nvsnap-agent DaemonSet's pods.
const agentPodLabel = "app=nvsnap-agent"

// Agents fetch a checkpoint from the peers the catalog lists, and send the
// shared agent token with each request. A peer URL is therefore accepted
// only when it is the agent on the node it is registered for: an address
// of that node (hostNetwork agents) or of the agent pod running there, on
// the agent port.

// peerURLMismatch returns why agentURL is not the agent on node nodeName,
// or "" when it is.
func (s *Server) peerURLMismatch(ctx context.Context, nodeName, agentURL string) string {
	u, err := url.Parse(agentURL)
	switch {
	case err != nil:
		return fmt.Sprintf("unparseable: %v", err)
	case u.Scheme != "http" && u.Scheme != "https":
		return "scheme is not http or https"
	case u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/"):
		return "carries more than a scheme, host and port"
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil {
		return "host is not an IP address"
	}
	if port, perr := strconv.Atoi(u.Port()); perr != nil || port != s.config.AgentPort {
		return fmt.Sprintf("port is not the agent port %d", s.config.AgentPort)
	}
	if s.kubeClient == nil {
		return "no Kubernetes client to verify the node"
	}
	node, err := s.kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return fmt.Sprintf("node %s: %v", nodeName, err)
	}
	for _, a := range node.Status.Addresses {
		if addr := net.ParseIP(a.Address); addr != nil && addr.Equal(ip) {
			return ""
		}
	}
	pods, err := s.kubeClient.CoreV1().Pods(s.agentNamespace()).List(ctx, metav1.ListOptions{
		LabelSelector: agentPodLabel,
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return fmt.Sprintf("list agent pods on %s: %v", nodeName, err)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != nodeName {
			continue
		}
		ips := []string{p.Status.PodIP}
		for _, pip := range p.Status.PodIPs {
			ips = append(ips, pip.IP)
		}
		for _, a := range ips {
			if addr := net.ParseIP(a); addr != nil && addr.Equal(ip) {
				return ""
			}
		}
	}
	return fmt.Sprintf("%s is neither an address of node %s nor of an agent pod on it", ip, nodeName)
}

// agentNamespace is the namespace the agent DaemonSet runs in: the
// configured one, else the namespace the agent writes its manifests to.
func (s *Server) agentNamespace() string {
	if s.config.AgentNamespace != "" {
		return s.config.AgentNamespace
	}
	if s.config.ManifestNamespace != "" {
		return s.config.ManifestNamespace
	}
	return "nvsnap-system"
}
