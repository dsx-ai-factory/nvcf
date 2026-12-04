/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clustervalidator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func protocolPtr(p corev1.Protocol) *corev1.Protocol { return &p }

func makeNamespace(name string) *corev1.Namespace {
	return &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{"kubernetes.io/metadata.name": name},
		},
	}
}

func makeNetworkPolicy(
	name, namespace string,
	podSelector map[string]string,
	policyTypes []networkingv1.PolicyType,
	ingress []networkingv1.NetworkPolicyIngressRule,
	egress []networkingv1.NetworkPolicyEgressRule,
) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: podSelector},
			PolicyTypes: policyTypes,
			Ingress:     ingress,
			Egress:      egress,
		},
	}
}

// configuredPods models an endpoint with no live pods, where only the
// configured selector is known.
func configuredPods(sel map[string]string) endpointPods {
	return endpointPods{Pods: []podLabels{{Labels: sel, Partial: true}}, AnyPod: len(sel) == 0}
}

func makeRunningPod(name, namespace string, podLabels map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: podLabels},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func withIPs(p podLabels, ips ...string) podLabels {
	p.IPs = ips
	return p
}

func nsSelector(ns string) *metav1.LabelSelector {
	return &metav1.LabelSelector{
		MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns},
	}
}

// ---------------------------------------------------------------------------
// egressAllowsTraffic
// ---------------------------------------------------------------------------

func TestEgressAllowsTraffic(t *testing.T) {
	ctx := context.Background()
	dstLabels := map[string]string{"kubernetes.io/metadata.name": "dst-ns"}

	t.Run("no policies means not isolated, all egress allowed", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("egress policy with no rules blocks everything", func(t *testing.T) {
		np := makeNetworkPolicy("deny-all-egress", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{})
		client := fake.NewSimpleClientset(np)
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("egress rule with matching namespace selector", func(t *testing.T) {
		np := makeNetworkPolicy("allow-egress-dst", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("dst-ns"),
				}},
			}})
		client := fake.NewSimpleClientset(np)
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("egress rule with non-matching namespace selector", func(t *testing.T) {
		np := makeNetworkPolicy("allow-egress-other", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("other-ns"),
				}},
			}})
		client := fake.NewSimpleClientset(np)
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("egress rule with empty to matches all destinations", func(t *testing.T) {
		np := makeNetworkPolicy("allow-all-egress", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: nil,
			}})
		client := fake.NewSimpleClientset(np)
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("egress rule with port restriction blocks wrong port", func(t *testing.T) {
		port := intstr.FromInt32(9090)
		np := makeNetworkPolicy("allow-egress-port", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("dst-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}})
		client := fake.NewSimpleClientset(np)
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 9090, corev1.ProtocolTCP))
	})

	t.Run("ipBlock-only peer does not match namespace", func(t *testing.T) {
		np := makeNetworkPolicy("egress-ipblock", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8"},
				}},
			}})
		client := fake.NewSimpleClientset(np)
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress-only policy does not isolate egress", func(t *testing.T) {
		np := makeNetworkPolicy("ingress-only", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, nil, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("pod selector filtering", func(t *testing.T) {
		np := makeNetworkPolicy("app-egress", "src-ns",
			map[string]string{"app": "web"},
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{})
		client := fake.NewSimpleClientset(np)
		// Pods matching "app: web" are isolated and denied
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns",
			configuredPods(map[string]string{"app": "web"}), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
		// Pods matching "app: api" are NOT isolated → all allowed
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns",
			configuredPods(map[string]string{"app": "api"}), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("same-namespace peer without namespaceSelector", func(t *testing.T) {
		np := makeNetworkPolicy("intra-ns-egress", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{},
				}},
			}})
		client := fake.NewSimpleClientset(np)
		srcLabels := map[string]string{"kubernetes.io/metadata.name": "src-ns"}
		// Same namespace → matches
		assert.True(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
		// Different namespace → does not match
		assert.False(t, egressAllowsTraffic(ctx, client, "src-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})
}

// ---------------------------------------------------------------------------
// ingressAllowsTraffic
// ---------------------------------------------------------------------------

func TestIngressAllowsTraffic(t *testing.T) {
	ctx := context.Background()
	srcLabels := map[string]string{"kubernetes.io/metadata.name": "src-ns"}

	t.Run("no policies means not isolated, all ingress allowed", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress policy with no rules blocks everything", func(t *testing.T) {
		np := makeNetworkPolicy("deny-all-ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{}, nil)
		client := fake.NewSimpleClientset(np)
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress from matching namespace on matching port", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		np := makeNetworkPolicy("allow-from-src", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress from non-matching namespace", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		np := makeNetworkPolicy("allow-from-other", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("monitoring"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress on wrong port", func(t *testing.T) {
		port := intstr.FromInt32(9090)
		np := makeNetworkPolicy("allow-from-src-wrong-port", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress rule with empty from matches all sources", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		np := makeNetworkPolicy("allow-all-sources", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: nil,
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("ingress rule with empty ports matches all ports", func(t *testing.T) {
		np := makeNetworkPolicy("allow-all-ports", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("port range", func(t *testing.T) {
		startPort := intstr.FromInt32(8000)
		endPort := int32(9000)
		np := makeNetworkPolicy("range-ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &startPort,
					EndPort:  &endPort,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 9999, corev1.ProtocolTCP))
	})

	t.Run("nil protocol defaults to TCP", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		np := makeNetworkPolicy("default-proto", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("wrong protocol", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		np := makeNetworkPolicy("udp-ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolUDP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})

	t.Run("same-namespace peer without namespaceSelector", func(t *testing.T) {
		np := makeNetworkPolicy("intra-ns-ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{},
				}},
			}}, nil)
		client := fake.NewSimpleClientset(np)
		dstLabels := map[string]string{"kubernetes.io/metadata.name": "dst-ns"}
		// Same namespace → matches
		assert.True(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), dstLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
		// Different namespace → does not match
		assert.False(t, ingressAllowsTraffic(ctx, client, "dst-ns", configuredPods(nil), srcLabels, configuredPods(nil), 8080, corev1.ProtocolTCP))
	})
}

// ---------------------------------------------------------------------------
// checkDirection (integration of egress + ingress + namespace existence)
// ---------------------------------------------------------------------------

func TestCheckDirection(t *testing.T) {
	ctx := context.Background()

	t.Run("namespace does not exist returns false", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeNamespace("src-ns"))
		result := checkDirection(ctx, client,
			"src-ns", nil, "nonexistent", nil, 8080, corev1.ProtocolTCP)
		assert.False(t, result.Allowed)
	})

	t.Run("source namespace does not exist returns false", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeNamespace("dst-ns"))
		result := checkDirection(ctx, client,
			"nonexistent", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.False(t, result.Allowed)
	})

	t.Run("no policies in either namespace allows all", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"))
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, result.Allowed)
	})

	t.Run("egress allows dst and ingress allows src on port", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		egressNP := makeNetworkPolicy("egress", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("dst-ns"),
				}},
			}})
		ingressNP := makeNetworkPolicy("ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"),
			egressNP, ingressNP)
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, result.Allowed)
	})

	t.Run("egress targets wrong namespace", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		egressNP := makeNetworkPolicy("egress", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("other-ns"),
				}},
			}})
		ingressNP := makeNetworkPolicy("ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("src-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"),
			egressNP, ingressNP)
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.False(t, result.Allowed)
	})

	t.Run("ingress allows wrong source namespace", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		ingressNP := makeNetworkPolicy("ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("monitoring"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"),
			ingressNP)
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.False(t, result.Allowed)
	})

	t.Run("no egress policy and no ingress policy allows traffic", func(t *testing.T) {
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"))
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, result.Allowed)
	})

	t.Run("no egress policy but ingress blocks source namespace", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		ingressNP := makeNetworkPolicy("ingress", "dst-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector("other-ns"),
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: protocolPtr(corev1.ProtocolTCP),
					Port:     &port,
				}},
			}}, nil)
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"),
			ingressNP)
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.False(t, result.Allowed)
		// Directional breakdown: egress is unrestricted, ingress is the
		// blocked side. This is what the directional metric surfaces.
		assert.True(t, result.EgressAllowed, "no egress policy means egress is open")
		assert.False(t, result.IngressAllowed, "ingress policy blocks the source namespace")
	})

	t.Run("both sides open reports both allowed", func(t *testing.T) {
		client := fake.NewSimpleClientset(
			makeNamespace("src-ns"), makeNamespace("dst-ns"))
		result := checkDirection(ctx, client,
			"src-ns", nil, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, result.Allowed)
		assert.True(t, result.EgressAllowed)
		assert.True(t, result.IngressAllowed)
	})
}

// ---------------------------------------------------------------------------
// checkConfigurableNetworkPolicies (end-to-end)
// ---------------------------------------------------------------------------

func TestCheckConfigurableNetworkPolicies(t *testing.T) {
	ctx := context.Background()

	t.Run("all pairs pass with proper namespace selectors", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		objects := []runtime.Object{
			makeNamespace("ns-a"),
			makeNamespace("ns-b"),
			makeNetworkPolicy("a-egress", "ns-a", nil,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress, networkingv1.PolicyTypeIngress},
				[]networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("ns-b"),
					}},
					Ports: []networkingv1.NetworkPolicyPort{{
						Protocol: protocolPtr(corev1.ProtocolTCP),
						Port:     &port,
					}},
				}},
				[]networkingv1.NetworkPolicyEgressRule{{
					To: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("ns-b"),
					}},
				}}),
			makeNetworkPolicy("b-egress", "ns-b", nil,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress, networkingv1.PolicyTypeIngress},
				[]networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("ns-a"),
					}},
					Ports: []networkingv1.NetworkPolicyPort{{
						Protocol: protocolPtr(corev1.ProtocolTCP),
						Port:     &port,
					}},
				}},
				[]networkingv1.NetworkPolicyEgressRule{{
					To: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("ns-a"),
					}},
				}}),
		}
		client := fake.NewSimpleClientset(objects...)
		state := &ValidationState{Log: testLog()}
		cfg := &NetworkPoliciesConfig{
			Pairs: []NetworkPolicyPair{{
				Name:     "A to B",
				A:        NetworkPolicyEndpoint{Namespace: "ns-a"},
				B:        NetworkPolicyEndpoint{Namespace: "ns-b"},
				Port:     8080,
				Protocol: "TCP",
			}},
		}
		checkConfigurableNetworkPolicies(ctx, client, state, cfg)
		require.NotNil(t, state.ConfigurableNetPolOK)
		assert.True(t, *state.ConfigurableNetPolOK)
	})

	t.Run("missing namespace fails", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeNamespace("ns-a"))
		state := &ValidationState{Log: testLog()}
		cfg := &NetworkPoliciesConfig{
			Pairs: []NetworkPolicyPair{{
				Name:     "A to B",
				A:        NetworkPolicyEndpoint{Namespace: "ns-a"},
				B:        NetworkPolicyEndpoint{Namespace: "ns-b"},
				Port:     8080,
				Protocol: "TCP",
			}},
		}
		checkConfigurableNetworkPolicies(ctx, client, state, cfg)
		require.NotNil(t, state.ConfigurableNetPolOK)
		assert.False(t, *state.ConfigurableNetPolOK)

		// ns-b is missing, so neither direction could be evaluated. The pair
		// must record NO per-direction status: emitting EgressAllowed=false /
		// IngressAllowed=false would misreport a policy block when the real
		// cause is the missing namespace. The metric is absent for this pair
		// instead; the failure still shows via ConfigurableNetPolOK=false.
		pair, ok := state.NetpolPairResults["A to B"]
		require.True(t, ok)
		assert.Empty(t, pair.Directions,
			"unevaluated directions must be omitted, not recorded as false")
	})

	t.Run("ingress from wrong namespace fails", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		objects := []runtime.Object{
			makeNamespace("ns-a"),
			makeNamespace("ns-b"),
			makeNetworkPolicy("b-ingress", "ns-b", nil,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				[]networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("monitoring"),
					}},
					Ports: []networkingv1.NetworkPolicyPort{{
						Protocol: protocolPtr(corev1.ProtocolTCP),
						Port:     &port,
					}},
				}}, nil),
		}
		client := fake.NewSimpleClientset(objects...)
		state := &ValidationState{Log: testLog()}
		cfg := &NetworkPoliciesConfig{
			Pairs: []NetworkPolicyPair{{
				Name:     "A to B",
				A:        NetworkPolicyEndpoint{Namespace: "ns-a"},
				B:        NetworkPolicyEndpoint{Namespace: "ns-b"},
				Port:     8080,
				Protocol: "TCP",
			}},
		}
		checkConfigurableNetworkPolicies(ctx, client, state, cfg)
		require.NotNil(t, state.ConfigurableNetPolOK)
		assert.False(t, *state.ConfigurableNetPolOK)
		assert.NotEmpty(t, state.Warnings)

		// The pair result must carry the per-direction breakdown so the
		// agent can publish the directional metric. ns-b's ingress only
		// admits "monitoring", so A→B ingress is the blocked side while
		// egress (no policy on ns-a) stays open.
		pair, ok := state.NetpolPairResults["A to B"]
		require.True(t, ok)
		require.NotNil(t, pair.Directions)
		aToB := pair.Directions[NetpolDirectionAToB]
		assert.True(t, aToB.EgressAllowed, "ns-a has no egress policy")
		assert.False(t, aToB.IngressAllowed, "ns-b ingress admits only monitoring")
	})

	t.Run("critical pair failure yields a per-side recommendation", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		objects := []runtime.Object{
			makeNamespace("ns-a"),
			makeNamespace("ns-b"),
			// ns-b ingress admits only "monitoring" → A→B ingress is blocked,
			// egress from ns-a stays open. The recommendation must name that
			// exact side ("ingress into ns-b"), not blame egress generically.
			makeNetworkPolicy("b-ingress", "ns-b", nil,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				[]networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						NamespaceSelector: nsSelector("monitoring"),
					}},
					Ports: []networkingv1.NetworkPolicyPort{{
						Protocol: protocolPtr(corev1.ProtocolTCP),
						Port:     &port,
					}},
				}}, nil),
		}
		client := fake.NewSimpleClientset(objects...)
		state := &ValidationState{Log: testLog()}
		cfg := &NetworkPoliciesConfig{
			Pairs: []NetworkPolicyPair{{
				Name:     "agent-to-api",
				A:        NetworkPolicyEndpoint{Namespace: "ns-a"},
				B:        NetworkPolicyEndpoint{Namespace: "ns-b"},
				Port:     8080,
				Protocol: "TCP",
				Critical: true,
			}},
		}
		checkConfigurableNetworkPolicies(ctx, client, state, cfg)

		require.NotEmpty(t, state.Recommendations, "a failing critical pair must yield a recommendation")
		rec := state.Recommendations[0]
		assert.Contains(t, rec, `"agent-to-api"`, "names the failing pair")
		assert.Contains(t, rec, "TCP/8080", "names the protocol/port")
		assert.Contains(t, rec, `ingress into "ns-b"`, "names the exact blocked side")
		assert.NotContains(t, rec, "egress from", "egress from ns-a is allowed; must not be blamed")
	})
}

// ---------------------------------------------------------------------------
// Helper unit tests
// ---------------------------------------------------------------------------

func TestSelectorMatch(t *testing.T) {
	inExpr := func(key string, values ...string) metav1.LabelSelectorRequirement {
		return metav1.LabelSelectorRequirement{Key: key, Operator: metav1.LabelSelectorOpIn, Values: values}
	}
	tests := []struct {
		name string
		sel  *metav1.LabelSelector
		pod  podLabels
		want selectorMatchResult
	}{
		{
			name: "nil selector never matches",
			sel:  nil,
			pod:  podLabels{Labels: map[string]string{"app": "web"}},
			want: matchNever,
		},
		{
			name: "empty selector matches a live pod",
			sel:  &metav1.LabelSelector{},
			pod:  podLabels{Labels: map[string]string{"app": "web"}},
			want: matchDefinite,
		},
		{
			name: "empty selector matches a partial label set",
			sel:  &metav1.LabelSelector{},
			pod:  podLabels{Partial: true},
			want: matchDefinite,
		},
		{
			name: "live pod subset match",
			sel:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			pod:  podLabels{Labels: map[string]string{"app": "web", "tier": "frontend"}},
			want: matchDefinite,
		},
		{
			name: "live pod missing label",
			sel:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web", "lockdown": "true"}},
			pod:  podLabels{Labels: map[string]string{"app": "web"}},
			want: matchNever,
		},
		{
			name: "partial set with extra selector label is possible",
			sel:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web", "lockdown": "true"}},
			pod:  podLabels{Labels: map[string]string{"app": "web"}, Partial: true},
			want: matchPossible,
		},
		{
			name: "partial set with conflicting value never matches",
			sel:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api", "lockdown": "true"}},
			pod:  podLabels{Labels: map[string]string{"app": "web"}, Partial: true},
			want: matchNever,
		},
		{
			name: "empty partial set makes any requirement possible",
			sel:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			pod:  podLabels{Partial: true},
			want: matchPossible,
		},
		{
			name: "partial set expression on known key",
			sel: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{inExpr("app", "web", "api")},
			},
			pod:  podLabels{Labels: map[string]string{"app": "web"}, Partial: true},
			want: matchDefinite,
		},
		{
			name: "partial set expression on unknown key is possible",
			sel: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: "tier", Operator: metav1.LabelSelectorOpDoesNotExist,
				}},
			},
			pod:  podLabels{Labels: map[string]string{"app": "web"}, Partial: true},
			want: matchPossible,
		},
		{
			name: "partial set expression rejects known key",
			sel: &metav1.LabelSelector{
				MatchLabels:      map[string]string{"role": "x"},
				MatchExpressions: []metav1.LabelSelectorRequirement{inExpr("app", "api")},
			},
			pod:  podLabels{Labels: map[string]string{"app": "web"}, Partial: true},
			want: matchNever,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, selectorMatch(tt.sel, tt.pod))
		})
	}
}

func TestLabelSelectorMatches(t *testing.T) {
	t.Run("nil selector", func(t *testing.T) {
		assert.False(t, labelSelectorMatches(nil, map[string]string{"a": "b"}))
	})

	t.Run("empty selector matches everything", func(t *testing.T) {
		assert.True(t, labelSelectorMatches(&metav1.LabelSelector{}, map[string]string{"a": "b"}))
	})

	t.Run("matchLabels match", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchLabels: map[string]string{"kubernetes.io/metadata.name": "monitoring"},
		}
		assert.True(t, labelSelectorMatches(sel, map[string]string{
			"kubernetes.io/metadata.name": "monitoring",
		}))
	})

	t.Run("matchLabels mismatch", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchLabels: map[string]string{"kubernetes.io/metadata.name": "monitoring"},
		}
		assert.False(t, labelSelectorMatches(sel, map[string]string{
			"kubernetes.io/metadata.name": "nvcf-backend",
		}))
	})

	t.Run("matchExpressions In", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "env",
				Operator: metav1.LabelSelectorOpIn,
				Values:   []string{"prod", "staging"},
			}},
		}
		assert.True(t, labelSelectorMatches(sel, map[string]string{"env": "prod"}))
		assert.False(t, labelSelectorMatches(sel, map[string]string{"env": "dev"}))
		assert.False(t, labelSelectorMatches(sel, map[string]string{}))
	})

	t.Run("matchExpressions NotIn", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "env",
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   []string{"dev"},
			}},
		}
		assert.True(t, labelSelectorMatches(sel, map[string]string{"env": "prod"}))
		assert.False(t, labelSelectorMatches(sel, map[string]string{"env": "dev"}))
		assert.True(t, labelSelectorMatches(sel, map[string]string{}))
	})

	t.Run("matchExpressions Exists", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "tier",
				Operator: metav1.LabelSelectorOpExists,
			}},
		}
		assert.True(t, labelSelectorMatches(sel, map[string]string{"tier": "frontend"}))
		assert.False(t, labelSelectorMatches(sel, map[string]string{}))
	})

	t.Run("matchExpressions DoesNotExist", func(t *testing.T) {
		sel := &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "tier",
				Operator: metav1.LabelSelectorOpDoesNotExist,
			}},
		}
		assert.False(t, labelSelectorMatches(sel, map[string]string{"tier": "frontend"}))
		assert.True(t, labelSelectorMatches(sel, map[string]string{}))
	})
}

func TestPeerMatches(t *testing.T) {
	anyPod := podLabels{Labels: map[string]string{}}
	nsLabels := map[string]string{"kubernetes.io/metadata.name": "monitoring"}

	t.Run("ipBlock with no pod IPs returns false", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8"},
		}
		assert.False(t, peerMatches(peer, "dst-ns", nsLabels, anyPod))
	})

	t.Run("ipBlock matches pod IP in CIDR", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: "10.244.0.0/16"},
		}
		assert.True(t, peerMatches(peer, "dst-ns", nsLabels, withIPs(anyPod, "10.244.1.15")))
	})

	t.Run("ipBlock does not match pod IP outside CIDR", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{CIDR: "192.168.0.0/16"},
		}
		assert.False(t, peerMatches(peer, "dst-ns", nsLabels, withIPs(anyPod, "10.244.1.15")))
	})

	t.Run("ipBlock excludes pod IP via except", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{
				CIDR:   "0.0.0.0/0",
				Except: []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"},
			},
		}
		// Pod IP 10.244.1.15 is in 0.0.0.0/0 but excluded by 10.0.0.0/8
		assert.False(t, peerMatches(peer, "dst-ns", nsLabels, withIPs(anyPod, "10.244.1.15")))
	})

	t.Run("ipBlock allows public IP not in except", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			IPBlock: &networkingv1.IPBlock{
				CIDR:   "0.0.0.0/0",
				Except: []string{"10.0.0.0/8"},
			},
		}
		assert.True(t, peerMatches(peer, "dst-ns", nsLabels, withIPs(anyPod, "8.8.8.8")))
	})

	t.Run("namespaceSelector matching", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			NamespaceSelector: nsSelector("monitoring"),
		}
		assert.True(t, peerMatches(peer, "dst-ns", nsLabels, anyPod))
	})

	t.Run("namespaceSelector non-matching", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			NamespaceSelector: nsSelector("other-ns"),
		}
		assert.False(t, peerMatches(peer, "dst-ns", nsLabels, anyPod))
	})

	t.Run("empty namespaceSelector matches all namespaces", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			NamespaceSelector: &metav1.LabelSelector{},
		}
		assert.True(t, peerMatches(peer, "dst-ns", nsLabels, anyPod))
	})

	t.Run("podSelector only matches same namespace", func(t *testing.T) {
		peer := &networkingv1.NetworkPolicyPeer{
			PodSelector: &metav1.LabelSelector{},
		}
		sameNSLabels := map[string]string{"kubernetes.io/metadata.name": "dst-ns"}
		assert.True(t, peerMatches(peer, "dst-ns", sameNSLabels, anyPod))
		assert.False(t, peerMatches(peer, "dst-ns", nsLabels, anyPod))
	})
}

func TestLabelSelectorMatches_AbsentLabelIsNotEmptyValue(t *testing.T) {
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{"role": ""}}
	assert.False(t, labelSelectorMatches(sel, map[string]string{"app": "agent"}))
	assert.True(t, labelSelectorMatches(sel, map[string]string{"app": "agent", "role": ""}))
}

func TestMatchExpression_UnknownOperator(t *testing.T) {
	expr := metav1.LabelSelectorRequirement{
		Key:      "env",
		Operator: metav1.LabelSelectorOperator("FooBarOp"),
		Values:   []string{"x"},
	}
	assert.False(t, matchExpression(expr, map[string]string{"env": "x"}))
}

func TestPoliciesAllowTraffic_ListError(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "networkpolicies", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("injected error")
	})
	got := egressAllowsTraffic(context.Background(), client, "ns", configuredPods(nil),
		map[string]string{"kubernetes.io/metadata.name": "dst"}, configuredPods(nil), 80, corev1.ProtocolTCP)
	assert.False(t, got)
}

func TestPodIPs(t *testing.T) {
	t.Run("collects all IPs from a dual-stack pod", func(t *testing.T) {
		pod := &corev1.Pod{Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIP:  "10.244.1.5",
			PodIPs: []corev1.PodIP{{IP: "10.244.1.5"}, {IP: "fd00::5"}},
		}}
		assert.ElementsMatch(t, []string{"10.244.1.5", "fd00::5"}, podIPs(pod))
	})

	t.Run("ignores empty IPs", func(t *testing.T) {
		pod := &corev1.Pod{Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIPs: []corev1.PodIP{{IP: "10.244.1.5"}, {IP: ""}},
		}}
		assert.Equal(t, []string{"10.244.1.5"}, podIPs(pod))
	})

	t.Run("keeps allocated IPs for pods that are not running yet", func(t *testing.T) {
		pod := &corev1.Pod{Status: corev1.PodStatus{
			Phase:  corev1.PodPending,
			PodIPs: []corev1.PodIP{{IP: "10.244.1.6"}},
		}}
		assert.Equal(t, []string{"10.244.1.6"}, podIPs(pod))
	})

	t.Run("falls back to PodIP when PodIPs is empty", func(t *testing.T) {
		pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, PodIP: "10.244.1.7"}}
		assert.Equal(t, []string{"10.244.1.7"}, podIPs(pod))
	})

	t.Run("returns nothing without an allocated IP", func(t *testing.T) {
		pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
		assert.Empty(t, podIPs(pod))
	})
}

func TestCheckDirection_IPBlockUsesPendingPodIPs(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	pending := makeRunningPod("agent-0", "src-ns", agentSel)
	pending.Status.Phase = corev1.PodPending
	pending.Status.PodIP = "10.1.0.7"
	pending.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.7"}}
	allowFromCIDR := makeNetworkPolicy("allow-cidr", "dst-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		[]networkingv1.NetworkPolicyIngressRule{{
			From: []networkingv1.NetworkPolicyPeer{{
				IPBlock: &networkingv1.IPBlock{CIDR: "10.1.0.0/16"},
			}},
		}}, nil)
	client := fake.NewSimpleClientset(
		makeNamespace("src-ns"), makeNamespace("dst-ns"),
		pending, makeRunningPod("api-0", "dst-ns", apiSel), allowFromCIDR,
	)

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
	assert.True(t, got.IngressAllowed, got.Reason)
	assert.True(t, got.Allowed, got.Reason)
}

func TestCheckDirection_IPBlockUsesRemotePodIPs(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	withIP := func(pod *corev1.Pod, ip string) *corev1.Pod {
		pod.Status.PodIP = ip
		pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
		return pod
	}
	allowFromCIDR := makeNetworkPolicy("allow-cidr", "dst-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		[]networkingv1.NetworkPolicyIngressRule{{
			From: []networkingv1.NetworkPolicyPeer{{
				IPBlock: &networkingv1.IPBlock{CIDR: "10.1.0.0/16"},
			}},
		}}, nil)

	tests := []struct {
		name        string
		objects     []runtime.Object
		wantIngress bool
	}{
		{
			name: "another pod in the source namespace inside the CIDR does not allow the endpoint",
			objects: []runtime.Object{
				withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.2.0.5"),
				withIP(makeRunningPod("other-0", "src-ns", map[string]string{"app": "other"}), "10.1.0.5"),
				withIP(makeRunningPod("api-0", "dst-ns", apiSel), "10.3.0.5"),
				allowFromCIDR,
			},
			wantIngress: false,
		},
		{
			name: "endpoint pod inside the CIDR is allowed",
			objects: []runtime.Object{
				withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.1.0.7"),
				withIP(makeRunningPod("api-0", "dst-ns", apiSel), "10.3.0.5"),
				allowFromCIDR,
			},
			wantIngress: true,
		},
		{
			name: "one endpoint pod outside the CIDR fails the direction",
			objects: []runtime.Object{
				withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.1.0.7"),
				withIP(makeRunningPod("agent-1", "src-ns", agentSel), "10.2.0.7"),
				withIP(makeRunningPod("api-0", "dst-ns", apiSel), "10.3.0.5"),
				allowFromCIDR,
			},
			wantIngress: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects := append([]runtime.Object{makeNamespace("src-ns"), makeNamespace("dst-ns")}, tt.objects...)
			client := fake.NewSimpleClientset(objects...)
			got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
			assert.True(t, got.Evaluated, got.Reason)
			assert.True(t, got.EgressAllowed, got.Reason)
			assert.Equal(t, tt.wantIngress, got.IngressAllowed, got.Reason)
			assert.Equal(t, tt.wantIngress, got.Allowed, got.Reason)
		})
	}
}

func TestCheckDirection_IPBlockNoteOnlyForDenyingSide(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	pending := makeRunningPod("api-0", "dst-ns", apiSel)
	pending.Status.Phase = corev1.PodPending
	// Egress allows everything and also carries a CIDR rule; the destination
	// pod has no IP yet. Only ingress denies the traffic.
	egressAllowAll := makeNetworkPolicy("egress-all", "src-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{
			{},
			{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.1.0.0/16"}}}},
		})
	ingressDenyAll := makeNetworkPolicy("deny-all", "dst-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, nil, nil)
	client := fake.NewSimpleClientset(
		makeNamespace("src-ns"), makeNamespace("dst-ns"),
		makeRunningPod("agent-0", "src-ns", agentSel), pending,
		egressAllowAll, ingressDenyAll,
	)

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
	assert.True(t, got.EgressAllowed, got.Reason)
	assert.False(t, got.IngressAllowed, got.Reason)
	assert.False(t, got.HasIPBlock, "egress passed, so its CIDR rule cannot explain the denial")
}

func TestPortsMatch(t *testing.T) {
	t.Run("empty ports matches all", func(t *testing.T) {
		assert.True(t, portsMatch(nil, 8080, corev1.ProtocolTCP))
	})

	t.Run("exact port match", func(t *testing.T) {
		port := intstr.FromInt32(8080)
		ports := []networkingv1.NetworkPolicyPort{{
			Protocol: protocolPtr(corev1.ProtocolTCP),
			Port:     &port,
		}}
		assert.True(t, portsMatch(ports, 8080, corev1.ProtocolTCP))
		assert.False(t, portsMatch(ports, 9090, corev1.ProtocolTCP))
	})

	t.Run("nil port in rule allows all ports for protocol", func(t *testing.T) {
		ports := []networkingv1.NetworkPolicyPort{{
			Protocol: protocolPtr(corev1.ProtocolTCP),
		}}
		assert.True(t, portsMatch(ports, 8080, corev1.ProtocolTCP))
		assert.False(t, portsMatch(ports, 8080, corev1.ProtocolUDP))
	})

	t.Run("port range", func(t *testing.T) {
		startPort := intstr.FromInt32(8000)
		endPort := int32(9000)
		ports := []networkingv1.NetworkPolicyPort{{
			Protocol: protocolPtr(corev1.ProtocolTCP),
			Port:     &startPort,
			EndPort:  &endPort,
		}}
		assert.True(t, portsMatch(ports, 8500, corev1.ProtocolTCP))
		assert.False(t, portsMatch(ports, 9999, corev1.ProtocolTCP))
	})
}

// ---------------------------------------------------------------------------
// Endpoint pod resolution and peer pod selectors
// ---------------------------------------------------------------------------

func TestCheckDirection_EndpointPodLabels(t *testing.T) {
	ctx := context.Background()
	port := intstr.FromInt32(8080)
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}

	allowFromNSAndPods := func(srcNS string, podSel *metav1.LabelSelector) *networkingv1.NetworkPolicy {
		return makeNetworkPolicy("api-ingress", "dst-ns", apiSel,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: nsSelector(srcNS),
					PodSelector:       podSel,
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: protocolPtr(corev1.ProtocolTCP), Port: &port}},
			}}, nil)
	}
	lockdownEgress := makeNetworkPolicy("lockdown", "src-ns",
		map[string]string{"app": "agent", "lockdown": "true"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{})
	maintenanceOnly := &metav1.LabelSelector{MatchLabels: map[string]string{"role": "maintenance"}}

	tests := []struct {
		name        string
		objects     []runtime.Object
		wantAllowed bool
		wantEgress  bool
		wantIngress bool
	}{
		{
			name: "policy selecting extra labels on live pods isolates them",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", map[string]string{"app": "agent", "lockdown": "true"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: false, wantEgress: false, wantIngress: true,
		},
		{
			name: "one blocked pod among several fails the direction",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", agentSel),
				makeRunningPod("agent-1", "src-ns", map[string]string{"app": "agent", "lockdown": "true"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: false, wantEgress: false, wantIngress: true,
		},
		{
			name: "policy selecting extra labels absent from live pods does not isolate",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", agentSel),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: true, wantEgress: true, wantIngress: true,
		},
		{
			name:        "without live pods a possibly selecting policy fails closed",
			objects:     []runtime.Object{lockdownEgress},
			wantAllowed: false, wantEgress: false, wantIngress: true,
		},
		{
			name: "peer pod selector excluding the source pods blocks ingress",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", agentSel),
				makeRunningPod("api-0", "dst-ns", apiSel),
				allowFromNSAndPods("src-ns", maintenanceOnly),
			},
			wantAllowed: false, wantEgress: true, wantIngress: false,
		},
		{
			name: "peer pod selector matching the source pods allows ingress",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", map[string]string{"app": "agent", "role": "maintenance"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				allowFromNSAndPods("src-ns", maintenanceOnly),
			},
			wantAllowed: true, wantEgress: true, wantIngress: true,
		},
		{
			name: "peer pod selector without live source pods fails closed",
			objects: []runtime.Object{
				makeRunningPod("api-0", "dst-ns", apiSel),
				allowFromNSAndPods("src-ns", maintenanceOnly),
			},
			wantAllowed: false, wantEgress: true, wantIngress: false,
		},
		{
			name: "peer pod selector for an empty label value does not match an absent label",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", agentSel),
				makeRunningPod("api-0", "dst-ns", apiSel),
				allowFromNSAndPods("src-ns", &metav1.LabelSelector{MatchLabels: map[string]string{"role": ""}}),
			},
			wantAllowed: false, wantEgress: true, wantIngress: false,
		},
		{
			name: "empty peer pod selector allows the whole namespace",
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", agentSel),
				makeRunningPod("api-0", "dst-ns", apiSel),
				allowFromNSAndPods("src-ns", &metav1.LabelSelector{}),
			},
			wantAllowed: true, wantEgress: true, wantIngress: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects := append([]runtime.Object{makeNamespace("src-ns"), makeNamespace("dst-ns")}, tt.objects...)
			client := fake.NewSimpleClientset(objects...)
			got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
			assert.Equal(t, tt.wantAllowed, got.Allowed, got.Reason)
			assert.Equal(t, tt.wantEgress, got.EgressAllowed, "egress")
			assert.Equal(t, tt.wantIngress, got.IngressAllowed, "ingress")
		})
	}
}

func TestEndpointPodLabels(t *testing.T) {
	ctx := context.Background()
	sel := map[string]string{"app": "agent"}

	t.Run("falls back to the configured selector without matching pods", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeRunningPod("other", "ns", map[string]string{"app": "other"}))
		assert.Equal(t, endpointPods{Pods: []podLabels{{Labels: sel, Partial: true}}}, endpointPodLabels(ctx, client, "ns", sel))
	})

	t.Run("returns deduplicated live label sets and skips finished pods", func(t *testing.T) {
		done := makeRunningPod("done", "ns", map[string]string{"app": "agent", "job": "x"})
		done.Status.Phase = corev1.PodSucceeded
		client := fake.NewSimpleClientset(
			makeRunningPod("a", "ns", sel),
			makeRunningPod("b", "ns", sel),
			makeRunningPod("c", "ns", map[string]string{"app": "agent", "lockdown": "true"}),
			done,
		)
		got := endpointPodLabels(ctx, client, "ns", sel)
		assert.False(t, got.AnyPod)
		var labelSets []map[string]string
		for _, p := range got.Pods {
			assert.NotEmpty(t, p.Name)
			labelSets = append(labelSets, p.Labels)
		}
		assert.ElementsMatch(t, []map[string]string{
			sel,
			{"app": "agent", "lockdown": "true"},
		}, labelSets)
	})

	t.Run("marks an endpoint without a pod selector as any pod", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeRunningPod("a", "ns", sel))
		assert.True(t, endpointPodLabels(ctx, client, "ns", nil).AnyPod)
	})
}

func TestCheckDirection_EmptyEndpointSelectorPassesWhenAnyPodIsAllowed(t *testing.T) {
	ctx := context.Background()
	port := intstr.FromInt32(8080)
	apiSel := map[string]string{"app": "api"}
	lockdownEgress := makeNetworkPolicy("lockdown", "src-ns",
		map[string]string{"lockdown": "true"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{})
	egressToAPIPodsOnly := makeNetworkPolicy("egress-api", "src-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{{
			To: []networkingv1.NetworkPolicyPeer{{
				NamespaceSelector: nsSelector("dst-ns"),
				PodSelector:       &metav1.LabelSelector{MatchLabels: apiSel},
			}},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: protocolPtr(corev1.ProtocolTCP), Port: &port}},
		}})

	tests := []struct {
		name        string
		srcSel      map[string]string
		dstSel      map[string]string
		objects     []runtime.Object
		wantAllowed bool
	}{
		{
			name:   "empty source selector passes when one source pod is allowed",
			srcSel: nil,
			dstSel: apiSel,
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", map[string]string{"app": "agent"}),
				makeRunningPod("agent-1", "src-ns", map[string]string{"app": "agent", "lockdown": "true"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: true,
		},
		{
			name:   "empty source selector fails when no source pod is allowed",
			srcSel: nil,
			dstSel: apiSel,
			objects: []runtime.Object{
				makeRunningPod("agent-1", "src-ns", map[string]string{"app": "agent", "lockdown": "true"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: false,
		},
		{
			name:   "empty destination selector passes when one destination pod is allowed",
			srcSel: map[string]string{"app": "agent"},
			dstSel: nil,
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", map[string]string{"app": "agent"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				makeRunningPod("other-0", "dst-ns", map[string]string{"app": "other"}),
				egressToAPIPodsOnly,
			},
			wantAllowed: true,
		},
		{
			name:   "non-empty selector still requires every selected pod",
			srcSel: map[string]string{"app": "agent"},
			dstSel: apiSel,
			objects: []runtime.Object{
				makeRunningPod("agent-0", "src-ns", map[string]string{"app": "agent"}),
				makeRunningPod("agent-1", "src-ns", map[string]string{"app": "agent", "lockdown": "true"}),
				makeRunningPod("api-0", "dst-ns", apiSel),
				lockdownEgress,
			},
			wantAllowed: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects := append([]runtime.Object{makeNamespace("src-ns"), makeNamespace("dst-ns")}, tt.objects...)
			client := fake.NewSimpleClientset(objects...)
			got := checkDirection(ctx, client, "src-ns", tt.srcSel, "dst-ns", tt.dstSel, 8080, corev1.ProtocolTCP)
			assert.True(t, got.Evaluated, got.Reason)
			assert.Equal(t, tt.wantAllowed, got.Allowed, got.Reason)
		})
	}
}

func TestCheckDirection_EmptySelectorNeedsOnePodPairAllowedByBothSides(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	withIP := func(pod *corev1.Pod, ip string) *corev1.Pod {
		pod.Status.PodIP = ip
		pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
		return pod
	}
	// Egress from the source allows only d1's IP. d1 denies all ingress, and
	// d2 allows ingress from the source namespace. Each side has a witness,
	// but no single destination pod is allowed by both sides.
	egressToD1 := makeNetworkPolicy("egress-d1", "src-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{{
			To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.3.0.1/32"}}},
		}})
	d1DenyIngress := makeNetworkPolicy("d1-deny", "dst-ns", map[string]string{"pod": "d1"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, nil, nil)
	d2AllowFromSrc := makeNetworkPolicy("d2-allow", "dst-ns", map[string]string{"pod": "d2"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		[]networkingv1.NetworkPolicyIngressRule{{
			From: []networkingv1.NetworkPolicyPeer{{NamespaceSelector: nsSelector("src-ns")}},
		}}, nil)
	d1 := withIP(makeRunningPod("d1", "dst-ns", map[string]string{"pod": "d1"}), "10.3.0.1")
	d2 := withIP(makeRunningPod("d2", "dst-ns", map[string]string{"pod": "d2"}), "10.3.0.2")
	src := withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.1.0.1")

	t.Run("disjoint egress and ingress witnesses fail the direction", func(t *testing.T) {
		client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"),
			src, d1, d2, egressToD1, d1DenyIngress, d2AllowFromSrc)
		got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, got.Evaluated, got.Reason)
		assert.False(t, got.Allowed, "no destination pod is allowed by both egress and ingress")
		assert.True(t, got.EgressAllowed, "egress alone allows d1")
		assert.True(t, got.IngressAllowed, "ingress alone allows d2")
		assert.Contains(t, got.Reason, `1 of 1 source pods (for example "agent-0") has no destination pod that both egress`)
		assert.Contains(t, netpolDirectionFix("A→B", "src-ns", "dst-ns", got), "has no destination pod that both egress")
	})

	t.Run("one pod pair allowed by both sides passes", func(t *testing.T) {
		d2AllowedByEgress := makeNetworkPolicy("egress-d1", "src-ns", nil,
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.3.0.0/30"}}},
			}})
		client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"),
			src, d1, d2, d2AllowedByEgress, d1DenyIngress, d2AllowFromSrc)
		got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", nil, 8080, corev1.ProtocolTCP)
		assert.True(t, got.Allowed, got.Reason)
	})
}

func TestCheckDirection_IgnoresTerminatingEndpointPods(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	withIP := func(pod *corev1.Pod, ip string) *corev1.Pod {
		pod.Status.PodIP = ip
		pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
		return pod
	}
	// The terminating pod's IP is outside the CIDR and may already belong to
	// another pod. Only the live pod decides the direction.
	terminating := withIP(makeRunningPod("agent-old", "src-ns", agentSel), "10.2.0.9")
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	terminating.Finalizers = []string{"example.test/hold"}
	allowFromCIDR := makeNetworkPolicy("allow-cidr", "dst-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		[]networkingv1.NetworkPolicyIngressRule{{
			From: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.1.0.0/16"}}},
		}}, nil)
	client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"),
		withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.1.0.7"), terminating,
		makeRunningPod("api-0", "dst-ns", apiSel), allowFromCIDR)

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
	assert.True(t, got.Allowed, got.Reason)
}

func TestCheckDirection_StopsWhenContextIsCanceled(t *testing.T) {
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"),
		makeRunningPod("agent-0", "src-ns", agentSel), makeRunningPod("api-0", "dst-ns", apiSel))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
	assert.False(t, got.Evaluated, "a canceled check must not report a policy verdict")
	assert.False(t, got.Allowed)
	assert.Contains(t, got.Reason, "context canceled")
}

func TestCheckDirection_LargeEndpointsFinishQuickly(t *testing.T) {
	const pods, policies = 1000, 100
	agentSel := map[string]string{"app": "agent"}
	apiSel := map[string]string{"app": "api"}
	objects := []runtime.Object{makeNamespace("src-ns"), makeNamespace("dst-ns")}
	for i := range pods {
		src := makeRunningPod(fmt.Sprintf("agent-%d", i), "src-ns", agentSel)
		src.Status.PodIPs = []corev1.PodIP{{IP: fmt.Sprintf("10.1.%d.%d", i/256, i%256)}}
		dst := makeRunningPod(fmt.Sprintf("api-%d", i), "dst-ns", apiSel)
		dst.Status.PodIPs = []corev1.PodIP{{IP: fmt.Sprintf("10.2.%d.%d", i/256, i%256)}}
		objects = append(objects, src, dst)
	}
	never := &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "never"}}
	// Every pod is selected by every policy, and only the last policy on each
	// side allows the traffic, so every pair must be checked.
	for p := range policies {
		egressPeer := networkingv1.NetworkPolicyPeer{NamespaceSelector: nsSelector("dst-ns"), PodSelector: never}
		ingressPeer := networkingv1.NetworkPolicyPeer{NamespaceSelector: nsSelector("src-ns"), PodSelector: never}
		if p == policies-1 {
			egressPeer.PodSelector = nil
			ingressPeer.PodSelector = nil
		}
		objects = append(objects,
			makeNetworkPolicy(fmt.Sprintf("egress-%d", p), "src-ns", agentSel,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
				[]networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{egressPeer}}}),
			makeNetworkPolicy(fmt.Sprintf("ingress-%d", p), "dst-ns", apiSel,
				[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				[]networkingv1.NetworkPolicyIngressRule{{From: []networkingv1.NetworkPolicyPeer{ingressPeer}}}, nil))
	}
	client := fake.NewSimpleClientset(objects...)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := time.Now()
	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", apiSel, 8080, corev1.ProtocolTCP)
	elapsed := time.Since(start)
	assert.True(t, got.Allowed, got.Reason)
	assert.Less(t, elapsed, 10*time.Second, "1000x1000 pods with 100 policies per side must not be evaluated per pair from scratch")
}

func TestCheckDirection_DisjointWitnessReasonNamesFailingSources(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	withIP := func(pod *corev1.Pod, ip string) *corev1.Pod {
		pod.Status.PodIP = ip
		pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
		return pod
	}
	s1 := withIP(makeRunningPod("agent-1", "src-ns", map[string]string{"app": "agent", "role": "a"}), "10.1.0.1")
	s2 := withIP(makeRunningPod("agent-2", "src-ns", map[string]string{"app": "agent", "role": "b"}), "10.1.0.2")
	d1 := withIP(makeRunningPod("d1", "dst-ns", map[string]string{"pod": "d1"}), "10.3.0.1")
	d2 := withIP(makeRunningPod("d2", "dst-ns", map[string]string{"pod": "d2"}), "10.3.0.2")
	egressTo := func(role, cidr string) *networkingv1.NetworkPolicy {
		return makeNetworkPolicy("egress-"+role, "src-ns", map[string]string{"role": role},
			[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
			[]networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: cidr}}},
			}})
	}
	ingressFrom := func(pod, cidr string) *networkingv1.NetworkPolicy {
		return makeNetworkPolicy("ingress-"+pod, "dst-ns", map[string]string{"pod": pod},
			[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			[]networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: cidr}}},
			}}, nil)
	}
	// agent-1 reaches d1 on both sides. agent-2 is allowed egress only to d2
	// and ingress only by d1, so it has no pair, while each side alone passes.
	client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"), s1, s2, d1, d2,
		egressTo("a", "10.3.0.1/32"), egressTo("b", "10.3.0.2/32"),
		ingressFrom("d1", "10.1.0.0/30"), ingressFrom("d2", "10.1.0.1/32"))

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", nil, 8080, corev1.ProtocolTCP)
	assert.False(t, got.Allowed)
	assert.True(t, got.EgressAllowed)
	assert.True(t, got.IngressAllowed)
	assert.Contains(t, got.Reason, `1 of 2 source pods (for example "agent-2") has no destination pod`)
	assert.False(t, got.HasIPBlock, "every pod has an IP, so CIDR rules were evaluated")
}

func TestCheckDirection_DisjointWitnessReportsUnevaluatedIPBlock(t *testing.T) {
	ctx := context.Background()
	agentSel := map[string]string{"app": "agent"}
	withIP := func(pod *corev1.Pod, ip string) *corev1.Pod {
		pod.Status.PodIP = ip
		pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
		return pod
	}
	// As in the disjoint-witness case, but a third destination pod has no IP
	// yet, so egress could not evaluate its CIDR rule for it.
	egressToD1 := makeNetworkPolicy("egress-d1", "src-ns", nil,
		[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, nil,
		[]networkingv1.NetworkPolicyEgressRule{{
			To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.3.0.0/24"}}},
		}})
	denyD1 := makeNetworkPolicy("deny-d1", "dst-ns", map[string]string{"pod": "d1"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, nil, nil)
	allowD2 := makeNetworkPolicy("allow-d2", "dst-ns", map[string]string{"pod": "d2"},
		[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
		[]networkingv1.NetworkPolicyIngressRule{{
			From: []networkingv1.NetworkPolicyPeer{{NamespaceSelector: nsSelector("src-ns")}},
		}}, nil)
	client := fake.NewSimpleClientset(makeNamespace("src-ns"), makeNamespace("dst-ns"),
		withIP(makeRunningPod("agent-0", "src-ns", agentSel), "10.1.0.1"),
		withIP(makeRunningPod("d1", "dst-ns", map[string]string{"pod": "d1"}), "10.3.0.1"),
		withIP(makeRunningPod("d2", "dst-ns", map[string]string{"pod": "d2"}), "10.9.0.2"),
		makeRunningPod("d3", "dst-ns", map[string]string{"pod": "d2"}),
		egressToD1, denyD1, allowD2)

	got := checkDirection(ctx, client, "src-ns", agentSel, "dst-ns", nil, 8080, corev1.ProtocolTCP)
	assert.False(t, got.Allowed)
	assert.True(t, got.EgressAllowed)
	assert.True(t, got.IngressAllowed)
	assert.True(t, got.HasIPBlock, "egress denied d3 only because its IP is unknown")
}
