// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func clusterIPService(ns, name, ip string) corev1.Service {
	return corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: corev1.ServiceSpec{ClusterIP: ip}}
}

// A worker read its namespace from the service-account namespace file at
// startup and keeps backend.<namespace>.svc in memory. Restored into
// another namespace, that name (and the address it resolved to) must lead
// to the new namespace's backend, never to the captured instance's: the
// restore points every captured Service's names and cluster address at
// the same-named Service of the new namespace.
func TestCrossNamespaceServicesFollowTheNewNamespace(t *testing.T) {
	captured := []string{"backend=10.96.0.10", "frontend=10.96.0.11"}
	target := []corev1.Service{clusterIPService("sr-b", "backend", "10.96.1.10"), clusterIPService("sr-b", "frontend", "10.96.1.11"),
		{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: "workers"}, Spec: corev1.ServiceSpec{ClusterIP: corev1.ClusterIPNone}}}
	moves, names, err := crossNamespaceServices("sr-a", "sr-b", captured, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	if moves != "10.96.0.10=10.96.1.10,10.96.0.11=10.96.1.11" {
		t.Errorf("address moves %q: the captured cluster addresses do not lead to the new namespace's", moves)
	}
	want := []serviceName{{IPs: []string{"10.96.1.10"}, Base: "backend.sr-a"}, {IPs: []string{"10.96.1.11"}, Base: "frontend.sr-a"}}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("names %+v, want %+v", names, want)
	}
	got := serviceHostAliases(names, "cluster.local")
	if len(got) != 2 || !reflect.DeepEqual(got[0].Names, []string{"backend.sr-a", "backend.sr-a.svc", "backend.sr-a.svc.cluster.local"}) || got[0].IP != "10.96.1.10" {
		t.Errorf("host aliases %+v: backend.sr-a.svc does not resolve to the new namespace's backend", got)
	}

	// A captured Service the new namespace lacks: its name would resolve to
	// the captured instance. The restore is refused, named.
	if _, _, err := crossNamespaceServices("sr-a", "sr-b", append(captured, "router=10.96.0.12"), target, nil); err == nil || !strings.Contains(err.Error(), "router") {
		t.Errorf("a captured Service missing in the new namespace: %v, want a refusal naming it", err)
	}
	// Into the captured namespace: nothing moves.
	if moves, names, err := crossNamespaceServices("sr-a", "sr-a", captured, target, nil); moves != "" || names != nil || err != nil {
		t.Errorf("same namespace: %q %v %v", moves, names, err)
	}
}

// A dual-stack Service's process may hold either address. Both captured
// addresses move to the counterpart's of their family; a counterpart
// without one of them refuses the restore, naming the family, since the
// captured address would still reach the captured instance.
func TestCrossNamespaceServicesMoveEveryAddressFamily(t *testing.T) {
	dual := func(ns string, ips ...string) corev1.Service {
		return corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "backend"}, Spec: corev1.ServiceSpec{ClusterIP: ips[0], ClusterIPs: ips}}
	}
	captured := []string{"backend=10.96.0.10/fd00::10"}
	moves, names, err := crossNamespaceServices("sr-a", "sr-b", captured, []corev1.Service{dual("sr-b", "fd00::20", "10.96.1.10")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if moves != "10.96.0.10=10.96.1.10,fd00::10=fd00::20" {
		t.Errorf("moves %q: the IPv6 address is not moved to the counterpart's", moves)
	}
	if len(names) != 1 || !reflect.DeepEqual(names[0].IPs, []string{"10.96.1.10", "fd00::20"}) {
		t.Errorf("names %+v", names)
	}
	if _, _, err := crossNamespaceServices("sr-a", "sr-b", captured, []corev1.Service{dual("sr-b", "10.96.1.10")}, nil); err == nil || !strings.Contains(err.Error(), "IPv6") {
		t.Errorf("a single-stack counterpart of a dual-stack Service: %v, want a refusal naming IPv6", err)
	}
}

// A headless Service's own name (workers.sr-a.svc) resolves to its
// endpoints. Restored elsewhere it leads to the same-named headless
// Service's endpoints in the new namespace (the restore's own pods, not
// ready yet), never to the captured namespace's. A counterpart that is not
// headless, or has no endpoint, refuses the restore.
func TestCrossNamespaceServicesPointAHeadlessNameAtTheNewEndpoints(t *testing.T) {
	headless := corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: "workers"}, Spec: corev1.ServiceSpec{ClusterIP: corev1.ClusterIPNone}}
	no, yes := false, true
	slices := []discoveryv1.EndpointSlice{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: "workers-x", Labels: map[string]string{discoveryv1.LabelServiceName: "workers"}},
			Endpoints: []discoveryv1.Endpoint{
				{Addresses: []string{"10.1.0.7"}, Conditions: discoveryv1.EndpointConditions{Ready: &no}},
				{Addresses: []string{"10.1.0.6"}, Conditions: discoveryv1.EndpointConditions{Ready: &yes}},
				{Addresses: []string{"10.1.0.9"}, Conditions: discoveryv1.EndpointConditions{Terminating: &yes}}}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: "other-x", Labels: map[string]string{discoveryv1.LabelServiceName: "other"}},
			Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.1.0.8"}}}},
	}
	moves, names, err := crossNamespaceServices("sr-a", "sr-b", []string{"workers=None"}, []corev1.Service{headless}, slices)
	if err != nil {
		t.Fatal(err)
	}
	if moves != "" || len(names) != 1 || names[0].Base != "workers.sr-a" || !reflect.DeepEqual(names[0].IPs, []string{"10.1.0.6", "10.1.0.7"}) {
		t.Fatalf("moves %q names %+v: workers.sr-a.svc does not lead to the new namespace's endpoints", moves, names)
	}
	if got := serviceHostAliases(names, "cluster.local"); len(got) != 2 || got[0].IP != "10.1.0.6" || got[1].IP != "10.1.0.7" {
		t.Errorf("host aliases %+v", got)
	}
	if _, _, err := crossNamespaceServices("sr-a", "sr-b", []string{"workers=None"}, []corev1.Service{headless}, nil); err == nil || !strings.Contains(err.Error(), "endpoint") {
		t.Errorf("a headless counterpart without endpoints: %v, want a refusal", err)
	}
	notHeadless := clusterIPService("sr-b", "workers", "10.96.1.5")
	if _, _, err := crossNamespaceServices("sr-a", "sr-b", []string{"workers=None"}, []corev1.Service{notHeadless}, slices); err == nil || !strings.Contains(err.Error(), "headless") {
		t.Errorf("a counterpart with a cluster address: %v, want a refusal", err)
	}
}

// The cluster domain is the one kubelet's lines carry in the captured
// names. When none says, it is never guessed: the Service's name under the
// domain is left to the restoring agent (InClusterDomain).
func TestRestoreClusterDomain(t *testing.T) {
	if d := restoreClusterDomain([][]string{nil, {"ldr-0.dsv-0.sr-a.svc.example.org", "ldr-0"}}); d != "example.org" {
		t.Errorf("domain %q", d)
	}
	if d := restoreClusterDomain([][]string{{"fe-0"}}); d != "" {
		t.Errorf("a domain %q read from names that carry none", d)
	}
	got := serviceHostAliases([]serviceName{{IPs: []string{"10.96.1.10"}, Base: "backend.sr-a"}}, "")
	if len(got) != 1 || !reflect.DeepEqual(got[0].Names, []string{"backend.sr-a", "backend.sr-a.svc"}) || !reflect.DeepEqual(got[0].InClusterDomain, []string{"backend.sr-a.svc"}) {
		t.Errorf("aliases %+v: the name under an unknown domain is not left to the restoring agent", got)
	}
}
