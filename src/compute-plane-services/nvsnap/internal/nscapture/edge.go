// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"fmt"
	"net"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// EdgeServices are the Services of a namespace the configuration names as
// the ones traffic enters by. None without a configured selector.
func (c Config) EdgeServices(svcs []corev1.Service) []*corev1.Service {
	if c.EdgeServiceSelector == "" {
		return nil
	}
	sel, err := labels.Parse(c.EdgeServiceSelector)
	if err != nil {
		return nil
	}
	var out []*corev1.Service
	for i := range svcs {
		if sel.Matches(labels.Set(svcs[i].Labels)) && len(svcs[i].Spec.Selector) > 0 {
			out = append(out, &svcs[i])
		}
	}
	return out
}

// selects reports whether Service s selects pod p.
func selects(s *corev1.Service, p *corev1.Pod) bool {
	if len(s.Spec.Selector) == 0 {
		return false
	}
	return labels.SelectorFromSet(s.Spec.Selector).Matches(labels.Set(p.Labels))
}

// IsEdge reports whether pod p (being admitted, or running) is an edge
// pod: one an edge Service selects. known is false when the namespace has
// no edge Service: then every pod that may be captured is held
// (edge-unknown, today's behaviour).
func (c Config) IsEdge(p *corev1.Pod, svcs []corev1.Service) (edge, known bool) {
	es := c.EdgeServices(svcs)
	if len(es) == 0 {
		return false, false
	}
	for _, s := range es {
		if selects(s, p) {
			return true, true
		}
	}
	return false, true
}

// Edge returns the members the edge Services select. known is false when
// none does (no edge Service, or one that selects no member): every
// member is the edge then.
func (c Config) Edge(members []*corev1.Pod, svcs []corev1.Service) (edge []*corev1.Pod, known bool) {
	es := c.EdgeServices(svcs)
	for _, p := range members {
		for _, s := range es {
			if selects(s, p) {
				edge = append(edge, p)
				break
			}
		}
	}
	if len(edge) == 0 {
		return members, false
	}
	return edge, true
}

// EdgeDependency reports a member that waits on the held edge: the edge's
// own containers have been ready for wait while that member has not
// started (rev 9, R7-4). The hold is released then (edge-dependency); the
// namespace is not captured.
func EdgeDependency(members, edge []*corev1.Pod, now time.Time, wait time.Duration) (string, bool) {
	isEdge := map[*corev1.Pod]bool{}
	var latest time.Time
	for _, e := range edge {
		isEdge[e] = true
		since, notReady := containersReadySince(e)
		if notReady {
			return "", false // the edge itself is not ready: nothing waits on it yet
		}
		if since.After(latest) {
			latest = since
		}
	}
	if now.Sub(latest) < wait {
		return "", false
	}
	for _, p := range members {
		if isEdge[p] {
			continue
		}
		if !started(p) {
			return p.Name, true
		}
	}
	return "", false
}

// containersReadySince is when p's containers became ready; notReady
// when they are not.
func containersReadySince(p *corev1.Pod) (since time.Time, notReady bool) {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.ContainersReady && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.Time, false
		}
	}
	return time.Time{}, true
}

func started(p *corev1.Pod) bool {
	if p.Status.Phase != corev1.PodRunning || len(p.Status.ContainerStatuses) < len(p.Spec.Containers) {
		return false
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Started == nil || !*cs.Started {
			return false
		}
	}
	return true
}

// MemberAddrs are the addresses a member's connection may lead to and
// still be inside the namespace's capture: every member's pod IPs, and the
// cluster IPs of every Service whose selected pods are all members (a
// connection through it reaches a member; rev 9, R7-2). pods are all the
// namespace's live pods, excluded ones too.
func MemberAddrs(members []*corev1.Pod, pods []corev1.Pod, svcs []corev1.Service) []string {
	isMember := map[string]bool{}
	set := map[string]bool{}
	for _, m := range members {
		isMember[m.Namespace+"/"+m.Name] = true
		for _, ip := range podIPs(m) {
			set[ip] = true
		}
	}
	for i := range svcs {
		s := &svcs[i]
		if s.Spec.ClusterIP == "" || s.Spec.ClusterIP == corev1.ClusterIPNone || len(s.Spec.Selector) == 0 {
			continue
		}
		any, all := false, true
		for j := range pods {
			p := &pods[j]
			if p.DeletionTimestamp != nil || Terminal(p) || !selects(s, p) {
				continue
			}
			any = true
			if !isMember[p.Namespace+"/"+p.Name] {
				all = false
				break
			}
		}
		if !any || !all {
			continue
		}
		ips := s.Spec.ClusterIPs
		if len(ips) == 0 {
			ips = []string{s.Spec.ClusterIP}
		}
		for _, ip := range ips {
			set[ip] = true
		}
	}
	out := make([]string, 0, len(set))
	for ip := range set {
		out = append(out, ip)
	}
	sort.Strings(out)
	return out
}

func podIPs(p *corev1.Pod) []string {
	var out []string
	for _, ip := range p.Status.PodIPs {
		if ip.IP != "" {
			out = append(out, ip.IP)
		}
	}
	if len(out) == 0 && p.Status.PodIP != "" {
		out = append(out, p.Status.PodIP)
	}
	return out
}

// Conn is one TCP connection of a member's network namespace, as its
// node's agent sampled it.
type Conn struct {
	Local  string `json:"local"`  // ip:port
	Remote string `json:"remote"` // ip:port
	// Inbound: the local port is one the namespace listens on.
	Inbound bool `json:"inbound"`
	// BytesReceived is the connection's tcpi_bytes_received; RecvQ the
	// bytes queued and not yet read.
	BytesReceived uint64 `json:"bytesReceived"`
	RecvQ         uint32 `json:"recvQ"`
}

// ActiveInbound returns the inbound connections from peers that are not
// members that carried data between two samples, or hold unread data: the
// edge is serving, so the routing gate did not keep traffic out (rev 9,
// R7-1). The capture aborts (edge-not-held); it would freeze requests in
// flight. Loopback peers are the pod's own.
func ActiveInbound(before, after []Conn, memberAddrs []string) []Conn {
	member := map[string]bool{}
	for _, ip := range memberAddrs {
		member[ip] = true
	}
	prev := map[string]uint64{}
	for _, c := range before {
		prev[c.Local+"|"+c.Remote] = c.BytesReceived
	}
	var out []Conn
	for _, c := range after {
		if !c.Inbound {
			continue
		}
		host, _, err := net.SplitHostPort(c.Remote)
		if err != nil {
			host = c.Remote
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			continue
		}
		if member[host] {
			continue
		}
		was, seen := prev[c.Local+"|"+c.Remote]
		if c.RecvQ > 0 || (seen && c.BytesReceived > was) || (!seen && c.BytesReceived > 0) {
			out = append(out, c)
		}
	}
	return out
}

// DescribeConns lists connections for a log line.
func DescribeConns(cs []Conn) string {
	s := ""
	for i, c := range cs {
		if i > 0 {
			s += ", "
		}
		s += fmt.Sprintf("%s<-%s", c.Local, c.Remote)
	}
	return s
}
