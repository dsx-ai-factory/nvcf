// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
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
	moves, names, err := crossNamespaceServices("sr-a", "sr-b", captured, target)
	if err != nil {
		t.Fatal(err)
	}
	if moves != "10.96.0.10=10.96.1.10,10.96.0.11=10.96.1.11" {
		t.Errorf("address moves %q: the captured cluster addresses do not lead to the new namespace's", moves)
	}
	want := []serviceName{{IP: "10.96.1.10", Base: "backend.sr-a"}, {IP: "10.96.1.11", Base: "frontend.sr-a"}}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("names %+v, want %+v", names, want)
	}
	got := serviceHostAliases(names, "cluster.local")
	if len(got) != 2 || !reflect.DeepEqual(got[0].Names, []string{"backend.sr-a", "backend.sr-a.svc", "backend.sr-a.svc.cluster.local"}) || got[0].IP != "10.96.1.10" {
		t.Errorf("host aliases %+v: backend.sr-a.svc does not resolve to the new namespace's backend", got)
	}

	// A captured Service the new namespace lacks: its name would resolve to
	// the captured instance. The restore is refused, named.
	if _, _, err := crossNamespaceServices("sr-a", "sr-b", append(captured, "router=10.96.0.12"), target); err == nil || !strings.Contains(err.Error(), "router") {
		t.Errorf("a captured Service missing in the new namespace: %v, want a refusal naming it", err)
	}
	// Into the captured namespace: nothing moves.
	if moves, names, err := crossNamespaceServices("sr-a", "sr-a", captured, target); moves != "" || names != nil || err != nil {
		t.Errorf("same namespace: %q %v %v", moves, names, err)
	}
}

// The cluster domain is the one kubelet's lines carry in the captured
// names, cluster.local when none says.
func TestRestoreClusterDomain(t *testing.T) {
	if d := restoreClusterDomain([][]string{nil, {"ldr-0.dsv-0.sr-a.svc.example.org", "ldr-0"}}); d != "example.org" {
		t.Errorf("domain %q", d)
	}
	if d := restoreClusterDomain(nil); d != "cluster.local" {
		t.Errorf("default domain %q", d)
	}
}
