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
	"net"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
)

// checkConfigurableNetworkPolicies inspects NetworkPolicy objects for each
// configured pair, verifying bidirectional coverage (A→B and B→A).
func checkConfigurableNetworkPolicies(
	ctx context.Context, client kubernetes.Interface,
	state *ValidationState, cfg *NetworkPoliciesConfig,
) {
	log := state.Log
	printHeader(log, "Configurable Network Policy Validation")

	allOK := true
	allCriticalOK := true
	hasCritical := false

	// Per-pair results for the metrics pipeline. Keyed by user-supplied
	// pair name; the agent emits one Prometheus gauge per entry with
	// `pair=<name>` as the label value.
	if state.NetpolPairResults == nil {
		state.NetpolPairResults = make(map[string]NetpolPairResult, len(cfg.Pairs))
	}

	for i, pair := range cfg.Pairs {
		proto := corev1.Protocol(strings.ToUpper(pair.Protocol))
		port := pair.Port

		if i > 0 {
			log.Info("")
		}
		criticalLabel := ""
		if pair.Critical {
			criticalLabel = " [CRITICAL]"
			hasCritical = true
		}
		log.Infof("Pair: %s%s", pair.Name, criticalLabel)

		pairOK := true

		printFail := printWarning
		if pair.Critical {
			printFail = printError
		}

		hasIPBlock := false

		aToB := checkDirection(ctx, client,
			pair.A.Namespace, pair.A.PodSelector,
			pair.B.Namespace, pair.B.PodSelector,
			port, proto)
		if aToB.Allowed {
			printSuccess(log, fmt.Sprintf(
				"  A → B (%s → %s:%d/%s): Policies allow traffic",
				pair.A.Namespace, pair.B.Namespace, port, proto))
		} else {
			printFail(log, fmt.Sprintf(
				"  A → B (%s → %s:%d/%s): %s",
				pair.A.Namespace, pair.B.Namespace, port, proto, aToB.Reason))
			pairOK = false
			if aToB.HasIPBlock {
				hasIPBlock = true
			}
		}

		bToA := checkDirection(ctx, client,
			pair.B.Namespace, pair.B.PodSelector,
			pair.A.Namespace, pair.A.PodSelector,
			port, proto)
		if bToA.Allowed {
			printSuccess(log, fmt.Sprintf(
				"  B → A (%s → %s:%d/%s): Policies allow traffic",
				pair.B.Namespace, pair.A.Namespace, port, proto))
		} else {
			printFail(log, fmt.Sprintf(
				"  B → A (%s → %s:%d/%s): %s",
				pair.B.Namespace, pair.A.Namespace, port, proto, bToA.Reason))
			pairOK = false
			if bToA.HasIPBlock {
				hasIPBlock = true
			}
		}

		if !pairOK && hasIPBlock {
			printInfo(log, "  Note: IPBlock (CIDR) rules exist but cannot be evaluated statically — verify manually")
		}

		if !pairOK {
			allOK = false
			if pair.Critical {
				allCriticalOK = false
				// Name the exact failing side(s) so the operator can edit the
				// right NetworkPolicy instead of auditing both namespaces.
				state.Recommendations = append(state.Recommendations,
					netpolPairRecommendation(pair, aToB, bToA, hasIPBlock))
			}
		}

		// Only record a direction's per-side status when checkDirection
		// actually evaluated policies. On a pre-policy short-circuit (missing
		// namespace, API error) the per-side booleans are zero-valued, so
		// emitting them would misreport "blocked by policy on both sides".
		// Omitting the direction leaves the metric absent for it instead; the
		// real cause is still surfaced via the recommendation and the
		// configurable_netpol check status.
		directions := map[string]DirectionStatus{}
		if aToB.Evaluated {
			directions[NetpolDirectionAToB] = DirectionStatus{EgressAllowed: aToB.EgressAllowed, IngressAllowed: aToB.IngressAllowed}
		}
		if bToA.Evaluated {
			directions[NetpolDirectionBToA] = DirectionStatus{EgressAllowed: bToA.EgressAllowed, IngressAllowed: bToA.IngressAllowed}
		}
		state.NetpolPairResults[pair.Name] = NetpolPairResult{
			Passed:     pairOK,
			Critical:   pair.Critical,
			Directions: directions,
		}
	}

	result := allOK
	state.ConfigurableNetPolOK = &result
	if hasCritical {
		state.ConfigurableNetPolCriticalOK = &allCriticalOK
	}

	log.Info("")
	if allOK {
		printSuccess(log, "All configurable network policy checks passed")
	} else {
		if !allCriticalOK {
			printError(log, "Critical network policy checks failed — cluster readiness affected")
			// Per-pair, per-side recommendations were already appended in the
			// loop above (see netpolPairRecommendation).
		}
		printWarning(log, "One or more configurable network policy checks failed")
		state.Warnings = append(state.Warnings,
			"Configurable Network Policies: One or more bidirectional policy checks did not pass")
	}
}

// directionResult holds the outcome of a single direction check.
type directionResult struct {
	Allowed    bool
	HasIPBlock bool
	// EgressAllowed / IngressAllowed are the per-policy-side outcomes that
	// compose Allowed (Allowed == EgressAllowed && IngressAllowed). They are
	// surfaced so the directional metric can pinpoint which side is missing.
	// Both are false when the check short-circuits before evaluation (e.g. a
	// namespace does not exist) — Evaluated reports whether they are meaningful.
	EgressAllowed  bool
	IngressAllowed bool
	// Evaluated is true only when egress and ingress were actually checked.
	// It is false on early returns (namespace missing / API error), where the
	// per-side booleans are zero-valued and must not be read as "blocked by a
	// policy" — the recommendation uses Reason instead in that case.
	Evaluated bool
	// Reason provides additional context when Allowed is false.
	// Empty when Allowed is true.
	Reason string
}

// netpolDirectionFix describes, for one failing direction, which policy side
// blocks the traffic — egress in the source namespace, ingress in the
// destination namespace, or both — phrased so the operator knows exactly which
// NetworkPolicy to edit. Returns "" when the direction is allowed.
func netpolDirectionFix(label, srcNS, dstNS string, d directionResult) string {
	if d.Allowed {
		return ""
	}
	if !d.Evaluated {
		// Short-circuited before policy evaluation (e.g. a namespace is
		// missing) — surface that cause verbatim rather than blaming a policy.
		return fmt.Sprintf("%s: %s", label, d.Reason)
	}
	if d.EgressAllowed && d.IngressAllowed {
		// Each side allows some pods, but not the same pod pair.
		return fmt.Sprintf("%s blocked: no source and destination pod pair is allowed by both egress from %q and ingress into %q",
			label, srcNS, dstNS)
	}
	var sides []string
	if !d.EgressAllowed {
		sides = append(sides, fmt.Sprintf("egress from %q", srcNS))
	}
	if !d.IngressAllowed {
		sides = append(sides, fmt.Sprintf("ingress into %q", dstNS))
	}
	return fmt.Sprintf("%s blocked by %s", label, strings.Join(sides, " and "))
}

// netpolPairRecommendation builds a per-pair, per-side operator recommendation
// from the directional results, so the operator can go straight to the
// offending NetworkPolicy instead of auditing every policy in both namespaces.
func netpolPairRecommendation(pair NetworkPolicyPair, aToB, bToA directionResult, hasIPBlock bool) string {
	var dirs []string
	if s := netpolDirectionFix("A→B", pair.A.Namespace, pair.B.Namespace, aToB); s != "" {
		dirs = append(dirs, s)
	}
	if s := netpolDirectionFix("B→A", pair.B.Namespace, pair.A.Namespace, bToA); s != "" {
		dirs = append(dirs, s)
	}
	rec := fmt.Sprintf("Network policy %q (%s/%d): %s — update the NetworkPolicy in the named namespace(s) to allow the traffic.",
		pair.Name, strings.ToUpper(pair.Protocol), pair.Port, strings.Join(dirs, "; "))
	if hasIPBlock {
		rec += " (IPBlock/CIDR rules are present and could not be evaluated statically — verify manually.)"
	}
	return rec
}

// checkDirection evaluates whether Kubernetes NetworkPolicies permit traffic
// from srcNS to dstNS on the given port/protocol. It verifies:
//  1. Both namespaces exist
//  2. Egress from srcNS is not blocked (either not isolated or a rule allows dstNS)
//  3. Ingress to dstNS allows traffic from srcNS on the port
//
// It also reports whether any IPBlock (CIDR) rules were encountered but could
// not be evaluated, which may cause false positives.
func checkDirection(ctx context.Context, client kubernetes.Interface,
	srcNS string, srcSelector map[string]string,
	dstNS string, dstSelector map[string]string,
	port int, proto corev1.Protocol,
) directionResult {
	srcNSObj, err := client.CoreV1().Namespaces().Get(ctx, srcNS, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return directionResult{Reason: fmt.Sprintf("namespace %q does not exist", srcNS)}
		}
		return directionResult{Reason: fmt.Sprintf("failed to get namespace %q: %v", srcNS, err)}
	}
	dstNSObj, err := client.CoreV1().Namespaces().Get(ctx, dstNS, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return directionResult{Reason: fmt.Sprintf("namespace %q does not exist", dstNS)}
		}
		return directionResult{Reason: fmt.Sprintf("failed to get namespace %q: %v", dstNS, err)}
	}

	srcPods := endpointPodLabels(ctx, client, srcNS, srcSelector)
	dstPods := endpointPodLabels(ctx, client, dstNS, dstSelector)

	egress := egressPairCheck(ctx, client, srcNS, dstNSObj.Labels, port, proto)
	ingress := ingressPairCheck(ctx, client, dstNS, srcNSObj.Labels, port, proto)

	// Traffic flows only when egress and ingress allow the same (source,
	// destination) pod pair, so the direction is decided per pair. The
	// per-side results use the same quantifiers and only say which side
	// blocks when the direction fails.
	allowed := pairsAllowed(srcPods, dstPods, func(src, dst podLabels) bool {
		return egress(src, dst) && ingress(dst, src)
	})
	egressOK := pairsAllowed(srcPods, dstPods, egress)
	ingressOK := pairsAllowed(srcPods, dstPods, func(src, dst podLabels) bool {
		return ingress(dst, src)
	})

	if allowed {
		return directionResult{Allowed: true, EgressAllowed: true, IngressAllowed: true, Evaluated: true}
	}

	// Only flag HasIPBlock for a side that denied the traffic, when IPBlock
	// rules exist on that side AND some remote endpoint pod has no known IP
	// (so the CIDR could not be evaluated for it). When every remote pod has
	// IPs, IPBlock rules were evaluated per pod, and a side that already
	// allows the traffic cannot be changed by a CIDR rule.
	// Order matters: the cheap checks short-circuit the additional
	// NetworkPolicy List call.
	ipBlock := (!egressOK && !allPodsHaveIPs(dstPods.Pods) && hasIPBlockPeers(ctx, client, srcNS, networkingv1.PolicyTypeEgress)) ||
		(!ingressOK && !allPodsHaveIPs(srcPods.Pods) && hasIPBlockPeers(ctx, client, dstNS, networkingv1.PolicyTypeIngress))

	var reason string
	switch {
	case !egressOK && !ingressOK:
		reason = "blocked by both egress and ingress policies"
	case !egressOK:
		reason = "blocked by egress policy in " + srcNS
	case !ingressOK:
		reason = "blocked by ingress policy in " + dstNS
	default:
		reason = fmt.Sprintf("no source and destination pod pair is allowed by both egress from %q and ingress into %q",
			srcNS, dstNS)
	}

	return directionResult{
		Allowed:        false,
		HasIPBlock:     ipBlock,
		EgressAllowed:  egressOK,
		IngressAllowed: ingressOK,
		Evaluated:      true,
		Reason:         reason,
	}
}

// egressAllowsTraffic returns true when the source pods in srcPods are
// permitted to send traffic to the destination pods in dstPods on port/proto.
// See pairsAllowed for how endpoints without a pod selector are quantified.
//
// Kubernetes semantics: if no egress policy selects the pod, all egress is
// allowed. Once any egress policy selects the pod, only explicitly allowed
// destinations are reachable.
//
// IPBlock (CIDR) rules are evaluated against the IPs of each destination pod.
func egressAllowsTraffic(
	ctx context.Context, client kubernetes.Interface,
	srcNS string, srcPods endpointPods,
	dstNSLabels map[string]string, dstPods endpointPods,
	port int, proto corev1.Protocol,
) bool {
	return pairsAllowed(srcPods, dstPods, egressPairCheck(ctx, client, srcNS, dstNSLabels, port, proto))
}

// egressPairCheck returns the egress decision for one (source, destination)
// pod pair, from the NetworkPolicies in srcNS.
func egressPairCheck(
	ctx context.Context, client kubernetes.Interface,
	srcNS string, dstNSLabels map[string]string,
	port int, proto corev1.Protocol,
) pairCheck {
	return policyPairCheck(ctx, client, srcNS,
		networkingv1.PolicyTypeEgress, func(np *networkingv1.NetworkPolicy, remote podLabels) bool {
			for _, rule := range np.Spec.Egress {
				if peersMatch(rule.To, srcNS, dstNSLabels, remote) &&
					portsMatch(rule.Ports, port, proto) {
					return true
				}
			}
			return false
		})
}

// ingressAllowsTraffic returns true when the destination pods in dstPods are
// permitted to receive traffic from the source pods in srcPods on port/proto.
// See pairsAllowed for how endpoints without a pod selector are quantified.
//
// Kubernetes semantics: if no ingress policy selects the pod, all ingress is
// allowed. Once any ingress policy selects the pod, only explicitly allowed
// sources are accepted.
//
// IPBlock (CIDR) rules are evaluated against the IPs of each source pod.
func ingressAllowsTraffic(
	ctx context.Context, client kubernetes.Interface,
	dstNS string, dstPods endpointPods,
	srcNSLabels map[string]string, srcPods endpointPods,
	port int, proto corev1.Protocol,
) bool {
	ingress := ingressPairCheck(ctx, client, dstNS, srcNSLabels, port, proto)
	return pairsAllowed(srcPods, dstPods, func(src, dst podLabels) bool { return ingress(dst, src) })
}

// ingressPairCheck returns the ingress decision for one (destination, source)
// pod pair, from the NetworkPolicies in dstNS.
func ingressPairCheck(
	ctx context.Context, client kubernetes.Interface,
	dstNS string, srcNSLabels map[string]string,
	port int, proto corev1.Protocol,
) pairCheck {
	return policyPairCheck(ctx, client, dstNS,
		networkingv1.PolicyTypeIngress, func(np *networkingv1.NetworkPolicy, remote podLabels) bool {
			for _, rule := range np.Spec.Ingress {
				if peersMatch(rule.From, dstNS, srcNSLabels, remote) &&
					portsMatch(rule.Ports, port, proto) {
					return true
				}
			}
			return false
		})
}

// pairCheck reports whether one side's NetworkPolicies allow traffic between
// a local endpoint pod and a remote endpoint pod.
type pairCheck func(local, remote podLabels) bool

// pairsAllowed applies the endpoint quantifiers to (source, destination) pod
// pairs. An endpoint with a pod selector requires every one of its pods to
// pass. An endpoint without a pod selector stands for its whole namespace and
// passes when any one of its pods passes. Sources are quantified first, so
// with a destination namespace endpoint each source pod needs one destination
// pod that it can reach.
func pairsAllowed(srcPods, dstPods endpointPods, allowed func(src, dst podLabels) bool) bool {
	return srcPods.allowed(func(src podLabels) bool {
		return dstPods.allowed(func(dst podLabels) bool { return allowed(src, dst) })
	})
}

// policyPairCheck lists the NetworkPolicies in ns once and returns the
// decision for one (local, remote) pod pair. Traffic is allowed when either:
//   - no policy of policyType can select the local pod (not isolated), or
//   - a policy that definitely selects the local pod has a rule matched by
//     ruleAllows for the remote pod.
//
// A policy that only possibly selects the pod (its selector depends on labels
// the configured endpoint selector does not pin down) still isolates it, but
// its allow rules are not credited, so an unknown result fails closed. When
// the policies cannot be listed, every pair is denied.
func policyPairCheck(
	ctx context.Context, client kubernetes.Interface,
	ns string, policyType networkingv1.PolicyType,
	ruleAllows func(*networkingv1.NetworkPolicy, podLabels) bool,
) pairCheck {
	policies, err := client.NetworkingV1().NetworkPolicies(ns).List(
		ctx, metav1.ListOptions{})
	if err != nil {
		return func(podLabels, podLabels) bool { return false }
	}

	return func(local, remote podLabels) bool {
		isolated := false
		var selecting []*networkingv1.NetworkPolicy
		for i := range policies.Items {
			np := &policies.Items[i]
			if !hasPolicyType(np, policyType) {
				continue
			}
			switch selectorMatch(&np.Spec.PodSelector, local) {
			case matchDefinite:
				isolated = true
				selecting = append(selecting, np)
			case matchPossible:
				isolated = true
			case matchNever:
			}
		}
		if !isolated {
			return true
		}
		return anyPolicyAllows(selecting, remote, ruleAllows)
	}
}

func anyPolicyAllows(
	policies []*networkingv1.NetworkPolicy, remote podLabels,
	ruleAllows func(*networkingv1.NetworkPolicy, podLabels) bool,
) bool {
	for _, np := range policies {
		if ruleAllows(np, remote) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Peer matching
// ---------------------------------------------------------------------------

// peersMatch checks whether at least one peer in the list matches the
// remote pod. An empty/nil list matches everything (K8s semantics: empty
// "to"/"from" means all destinations/sources).
func peersMatch(
	peers []networkingv1.NetworkPolicyPeer,
	policyNS string, targetNSLabels map[string]string,
	remote podLabels,
) bool {
	if len(peers) == 0 {
		return true
	}
	for i := range peers {
		if peerMatches(&peers[i], policyNS, targetNSLabels, remote) {
			return true
		}
	}
	return false
}

// peerMatches returns true when a single NetworkPolicyPeer would permit
// traffic to/from the remote pod in the namespace identified by
// targetNSLabels.
//
//   - IPBlock peers are evaluated against the remote pod's own IPs. When
//     the remote pod's IPs are unknown, IPBlock cannot be evaluated and
//     returns false.
//   - A peer with only a PodSelector (no NamespaceSelector) applies to the
//     policy's own namespace only.
//   - A peer with a NamespaceSelector is matched against targetNSLabels.
//   - When the peer also has a PodSelector, Kubernetes ANDs it with the
//     namespace match, so it must definitely select the remote pod.
func peerMatches(
	peer *networkingv1.NetworkPolicyPeer,
	policyNS string, targetNSLabels map[string]string,
	remote podLabels,
) bool {
	if peer.IPBlock != nil {
		return ipBlockMatchesAnyIP(peer.IPBlock, remote.IPs)
	}

	if peer.NamespaceSelector == nil {
		if targetNSLabels[k8sNameLabel] != policyNS {
			return false
		}
	} else if !labelSelectorMatches(peer.NamespaceSelector, targetNSLabels) {
		return false
	}

	if peer.PodSelector == nil {
		return true
	}
	return selectorMatch(peer.PodSelector, remote) == matchDefinite
}

// ipBlockMatchesAnyIP checks whether at least one of one pod's IPs is allowed
// by the IPBlock rule (within CIDR and not in any except range). Returns false
// when the pod has no known IPs.
func ipBlockMatchesAnyIP(ipBlock *networkingv1.IPBlock, podIPs []string) bool {
	if len(podIPs) == 0 {
		return false
	}

	_, cidr, err := net.ParseCIDR(ipBlock.CIDR)
	if err != nil {
		return false
	}

	excepts := make([]*net.IPNet, 0, len(ipBlock.Except))
	for _, e := range ipBlock.Except {
		_, exceptNet, err := net.ParseCIDR(e)
		if err != nil {
			continue
		}
		excepts = append(excepts, exceptNet)
	}

	for _, ipStr := range podIPs {
		ip := net.ParseIP(ipStr)
		if ip == nil {
			continue
		}
		if !cidr.Contains(ip) {
			continue
		}
		excluded := false
		for _, exceptNet := range excepts {
			if exceptNet.Contains(ip) {
				excluded = true
				break
			}
		}
		if !excluded {
			return true
		}
	}
	return false
}

// podIPs returns the IPs allocated to a pod. Reads Status.PodIPs to capture
// all addresses (IPv4 and IPv6 in dual-stack clusters) and falls back to
// Status.PodIP. A pod can have an allocated IP before it is Running, for
// example while init containers run, so the phase is not checked here.
// Callers skip finished and terminating pods.
func podIPs(pod *corev1.Pod) []string {
	var ips []string
	for _, podIP := range pod.Status.PodIPs {
		if podIP.IP != "" {
			ips = append(ips, podIP.IP)
		}
	}
	if len(ips) == 0 && pod.Status.PodIP != "" {
		ips = append(ips, pod.Status.PodIP)
	}
	return ips
}

// allPodsHaveIPs reports whether every endpoint pod has at least one known IP.
func allPodsHaveIPs(pods []podLabels) bool {
	for _, p := range pods {
		if len(p.IPs) == 0 {
			return false
		}
	}
	return true
}

const k8sNameLabel = "kubernetes.io/metadata.name"

// labelSelectorMatches evaluates a LabelSelector against a set of labels.
// A nil selector never matches. An empty selector (no matchLabels, no
// matchExpressions) matches everything.
func labelSelectorMatches(sel *metav1.LabelSelector, labels map[string]string) bool {
	if sel == nil {
		return false
	}
	for k, v := range sel.MatchLabels {
		// An absent label never matches, even when the selector value is "".
		got, ok := labels[k]
		if !ok || got != v {
			return false
		}
	}
	for _, expr := range sel.MatchExpressions {
		if !matchExpression(expr, labels) {
			return false
		}
	}
	return true
}

func matchExpression(expr metav1.LabelSelectorRequirement, labels map[string]string) bool {
	val, exists := labels[expr.Key]
	switch expr.Operator {
	case metav1.LabelSelectorOpIn:
		if !exists {
			return false
		}
		for _, v := range expr.Values {
			if v == val {
				return true
			}
		}
		return false
	case metav1.LabelSelectorOpNotIn:
		if !exists {
			return true
		}
		for _, v := range expr.Values {
			if v == val {
				return false
			}
		}
		return true
	case metav1.LabelSelectorOpExists:
		return exists
	case metav1.LabelSelectorOpDoesNotExist:
		return !exists
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Pod selector matching
// ---------------------------------------------------------------------------

// podLabels is the label set and IPs of one endpoint pod. When Partial is true
// the set is the configured endpoint selector rather than a live pod's labels,
// so the real pod may carry additional labels that are not known here, and its
// IPs are unknown.
type podLabels struct {
	Labels  map[string]string
	Partial bool
	IPs     []string
}

// endpointPods is the set of pods one configured endpoint resolves to.
type endpointPods struct {
	Pods []podLabels
	// AnyPod is true when the endpoint has no pod selector. The endpoint then
	// stands for its namespace, and it passes when any one of its pods passes.
	AnyPod bool
}

// allowed reports whether the endpoint passes: any pod passes when AnyPod is
// set, otherwise every pod passes.
func (e endpointPods) allowed(podAllowed func(podLabels) bool) bool {
	for _, p := range e.Pods {
		if podAllowed(p) == e.AnyPod {
			return e.AnyPod
		}
	}
	return !e.AnyPod
}

// selectorMatchResult is the outcome of evaluating a label selector against
// a possibly partial label set.
type selectorMatchResult int

const (
	matchNever selectorMatchResult = iota
	matchPossible
	matchDefinite
)

// endpointPodLabels resolves the label sets of the pods an endpoint selects.
// Pods in ns that match selector and are neither finished nor terminating are
// used, deduplicated by label set and IPs. When no such pod matches, the
// configured selector is returned as a single partial label set so the static
// check still runs and treats labels it cannot see as unknown. An empty
// selector sets AnyPod.
func endpointPodLabels(
	ctx context.Context, client kubernetes.Interface,
	ns string, selector map[string]string,
) endpointPods {
	return endpointPods{Pods: endpointPodLabelSets(ctx, client, ns, selector), AnyPod: len(selector) == 0}
}

func endpointPodLabelSets(
	ctx context.Context, client kubernetes.Interface,
	ns string, selector map[string]string,
) []podLabels {
	pods, err := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(selector).String(),
	})
	if err == nil {
		seen := make(map[string]bool)
		var out []podLabels
		for i := range pods.Items {
			pod := &pods.Items[i]
			// Finished and terminating pods are skipped: their IPs can
			// already be reused by another pod.
			if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed ||
				pod.DeletionTimestamp != nil {
				continue
			}
			ips := podIPs(pod)
			key := labels.Set(pod.Labels).String() + "|" + strings.Join(ips, ",")
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, podLabels{Labels: pod.Labels, IPs: ips})
		}
		if len(out) > 0 {
			return out
		}
	}
	return []podLabels{{Labels: selector, Partial: true}}
}

// selectorMatch evaluates sel against pod. For a complete label set the
// result is matchDefinite or matchNever. For a partial label set, a
// requirement on a key the set does not contain cannot be decided, so the
// result is matchPossible unless another requirement already rules it out.
func selectorMatch(sel *metav1.LabelSelector, pod podLabels) selectorMatchResult {
	if sel == nil {
		return matchNever
	}
	if !pod.Partial {
		if labelSelectorMatches(sel, pod.Labels) {
			return matchDefinite
		}
		return matchNever
	}

	result := matchDefinite
	for k, v := range sel.MatchLabels {
		got, ok := pod.Labels[k]
		switch {
		case !ok:
			result = matchPossible
		case got != v:
			return matchNever
		}
	}
	for _, expr := range sel.MatchExpressions {
		if _, ok := pod.Labels[expr.Key]; !ok {
			result = matchPossible
			continue
		}
		if !matchExpression(expr, pod.Labels) {
			return matchNever
		}
	}
	return result
}

func hasPolicyType(np *networkingv1.NetworkPolicy, pt networkingv1.PolicyType) bool {
	for _, t := range np.Spec.PolicyTypes {
		if t == pt {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Port matching (shared by ingress and egress)
// ---------------------------------------------------------------------------

// hasIPBlockPeers checks whether any NetworkPolicy in the namespace contains
// IPBlock (CIDR) rules for the given policy type. This is used to detect
// potential false positives — the static analysis skips IPBlock peers because
// pod CIDRs are not known at analysis time.
func hasIPBlockPeers(ctx context.Context, client kubernetes.Interface,
	ns string, policyType networkingv1.PolicyType,
) bool {
	policies, err := client.NetworkingV1().NetworkPolicies(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false
	}
	for i := range policies.Items {
		np := &policies.Items[i]
		if !hasPolicyType(np, policyType) {
			continue
		}
		if policyType == networkingv1.PolicyTypeEgress {
			for _, rule := range np.Spec.Egress {
				for j := range rule.To {
					if rule.To[j].IPBlock != nil {
						return true
					}
				}
			}
		} else {
			for _, rule := range np.Spec.Ingress {
				for j := range rule.From {
					if rule.From[j].IPBlock != nil {
						return true
					}
				}
			}
		}
	}
	return false
}

// portsMatch checks whether the given port/protocol is allowed by the list
// of NetworkPolicyPort entries. An empty/nil list allows all ports.
func portsMatch(ports []networkingv1.NetworkPolicyPort, port int, proto corev1.Protocol) bool {
	if len(ports) == 0 {
		return true
	}
	for _, p := range ports {
		ruleProto := corev1.ProtocolTCP
		if p.Protocol != nil {
			ruleProto = *p.Protocol
		}
		if ruleProto != proto {
			continue
		}
		if p.Port == nil {
			return true
		}
		if p.Port.Type == intstr.Int && p.Port.IntValue() == port {
			return true
		}
		if p.EndPort != nil && p.Port.Type == intstr.Int {
			if port >= p.Port.IntValue() && port <= int(*p.EndPort) {
				return true
			}
		}
	}
	return false
}
