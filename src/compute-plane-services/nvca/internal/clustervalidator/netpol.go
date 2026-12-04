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
		// Each side allows some pods, but not the same pod pair. The reason
		// names the source pods that fail.
		return fmt.Sprintf("%s blocked: %s", label, d.Reason)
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
//  2. Egress from srcNS allows the destination pods
//  3. Ingress to dstNS allows the source pods on the port
//
// Traffic flows only when egress and ingress allow the same (source,
// destination) pod pair, so the direction is decided per pair. See
// pairsAllowed for how endpoints without a pod selector are quantified.
//
// It also reports whether IPBlock (CIDR) rules could not be evaluated for a
// failing pair because the remote pod has no known IP.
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

	egress := egressSide(ctx, client, srcNS, dstNSObj.Labels, port, proto).evaluate(srcPods.Pods, dstPods.Pods)
	ingress := ingressSide(ctx, client, dstNS, srcNSObj.Labels, port, proto).evaluate(dstPods.Pods, srcPods.Pods)
	pairOK := func(src, dst int) bool { return egress.allows(src, dst) && ingress.allows(dst, src) }

	allowed, err := pairsAllowed(ctx, srcPods, dstPods, pairOK)
	if err != nil {
		return directionResult{Reason: fmt.Sprintf("network policy evaluation stopped: %v", err)}
	}
	if allowed {
		return directionResult{Allowed: true, EgressAllowed: true, IngressAllowed: true, Evaluated: true}
	}

	// The per-side results use the same quantifiers and only say which side
	// blocks the direction.
	egressOK, err := pairsAllowed(ctx, srcPods, dstPods, egress.allows)
	if err != nil {
		return directionResult{Reason: fmt.Sprintf("network policy evaluation stopped: %v", err)}
	}
	ingressOK, err := pairsAllowed(ctx, srcPods, dstPods, func(src, dst int) bool { return ingress.allows(dst, src) })
	if err != nil {
		return directionResult{Reason: fmt.Sprintf("network policy evaluation stopped: %v", err)}
	}

	failing, err := failingSources(ctx, srcPods, dstPods, pairOK)
	if err != nil {
		return directionResult{Reason: fmt.Sprintf("network policy evaluation stopped: %v", err)}
	}

	// Flag HasIPBlock when a failing pair was denied by a side that has
	// IPBlock rules and the pair's remote pod has no known IP, so the CIDR
	// could not be evaluated for it.
	ipBlock := false
	for _, src := range failing {
		for dst := range dstPods.Pods {
			if pairOK(src, dst) {
				continue
			}
			if (!egress.allows(src, dst) && egress.hasIPBlock && len(dstPods.Pods[dst].IPs) == 0) ||
				(!ingress.allows(dst, src) && ingress.hasIPBlock && len(srcPods.Pods[src].IPs) == 0) {
				ipBlock = true
				break
			}
		}
		if ipBlock {
			break
		}
	}

	var reason string
	switch {
	case !egressOK && !ingressOK:
		reason = "blocked by both egress and ingress policies"
	case !egressOK:
		reason = "blocked by egress policy in " + srcNS
	case !ingressOK:
		reason = "blocked by ingress policy in " + dstNS
	default:
		reason = fmt.Sprintf("%s no destination pod that both egress from %q and ingress into %q allow",
			describeFailingSources(srcPods.Pods, failing), srcNS, dstNS)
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

// failingSources returns the indexes of the source pods that fail the
// destination quantifier for pairOK.
func failingSources(ctx context.Context, srcPods, dstPods endpointPods, pairOK func(src, dst int) bool) ([]int, error) {
	var failing []int
	for src := range srcPods.Pods {
		ok, err := quantify(ctx, dstPods, func(dst int) bool { return pairOK(src, dst) })
		if err != nil {
			return nil, err
		}
		if !ok {
			failing = append(failing, src)
		}
	}
	return failing, nil
}

// describeFailingSources names the failing source pods for a reason, for
// example `1 of 3 source pods ("agent-1") has`.
func describeFailingSources(pods []podLabels, failing []int) string {
	example := ""
	for _, i := range failing {
		if pods[i].Name != "" {
			example = fmt.Sprintf(" (for example %q)", pods[i].Name)
			break
		}
	}
	verb := "have"
	if len(failing) == 1 {
		verb = "has"
	}
	return fmt.Sprintf("%d of %d source pods%s %s", len(failing), len(pods), example, verb)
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
	egress := egressSide(ctx, client, srcNS, dstNSLabels, port, proto).evaluate(srcPods.Pods, dstPods.Pods)
	ok, err := pairsAllowed(ctx, srcPods, dstPods, egress.allows)
	return err == nil && ok
}

// egressSide returns the egress NetworkPolicies of srcNS and how their rules
// match a destination pod.
func egressSide(
	ctx context.Context, client kubernetes.Interface,
	srcNS string, dstNSLabels map[string]string,
	port int, proto corev1.Protocol,
) sidePolicies {
	return listSidePolicies(ctx, client, srcNS,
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
	ingress := ingressSide(ctx, client, dstNS, srcNSLabels, port, proto).evaluate(dstPods.Pods, srcPods.Pods)
	ok, err := pairsAllowed(ctx, srcPods, dstPods, func(src, dst int) bool { return ingress.allows(dst, src) })
	return err == nil && ok
}

// ingressSide returns the ingress NetworkPolicies of dstNS and how their rules
// match a source pod.
func ingressSide(
	ctx context.Context, client kubernetes.Interface,
	dstNS string, srcNSLabels map[string]string,
	port int, proto corev1.Protocol,
) sidePolicies {
	return listSidePolicies(ctx, client, dstNS,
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

// pairsAllowed applies the endpoint quantifiers to (source, destination) pod
// index pairs. An endpoint with a pod selector requires every one of its pods
// to pass. An endpoint without a pod selector stands for its whole namespace
// and passes when any one of its pods passes. Sources are quantified first,
// so with a destination namespace endpoint each source pod needs one
// destination pod that it can reach. Evaluation stops as soon as the result
// is decided, and returns ctx's error when ctx is done.
func pairsAllowed(ctx context.Context, srcPods, dstPods endpointPods, allowed func(src, dst int) bool) (bool, error) {
	var inner error
	ok, err := quantify(ctx, srcPods, func(src int) bool {
		dstOK, err := quantify(ctx, dstPods, func(dst int) bool { return allowed(src, dst) })
		if err != nil {
			inner = err
			return srcPods.AnyPod // decide the outer loop at once
		}
		return dstOK
	})
	if inner != nil {
		return false, inner
	}
	return ok, err
}

// quantify reports whether endpoint e passes for podOK: any pod passes when
// AnyPod is set, otherwise every pod passes. It returns ctx's error when ctx is
// done.
func quantify(ctx context.Context, e endpointPods, podOK func(int) bool) (bool, error) {
	for i := range e.Pods {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if podOK(i) == e.AnyPod {
			return e.AnyPod, nil
		}
	}
	return !e.AnyPod, nil
}

// sidePolicies is the NetworkPolicies of one type in one namespace.
type sidePolicies struct {
	listed     bool
	policies   []*networkingv1.NetworkPolicy
	ruleAllows func(*networkingv1.NetworkPolicy, podLabels) bool
	hasIPBlock bool
}

// listSidePolicies lists the NetworkPolicies of policyType in ns once. When
// they cannot be listed, every pair is denied.
func listSidePolicies(
	ctx context.Context, client kubernetes.Interface,
	ns string, policyType networkingv1.PolicyType,
	ruleAllows func(*networkingv1.NetworkPolicy, podLabels) bool,
) sidePolicies {
	list, err := client.NetworkingV1().NetworkPolicies(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return sidePolicies{}
	}
	s := sidePolicies{listed: true, ruleAllows: ruleAllows}
	for i := range list.Items {
		np := &list.Items[i]
		if !hasPolicyType(np, policyType) {
			continue
		}
		s.policies = append(s.policies, np)
		s.hasIPBlock = s.hasIPBlock || hasIPBlockPeer(np, policyType)
	}
	return s
}

// evaluate precomputes, for each local pod, the policies that isolate and
// definitely select it, and for each remote pod, the policies whose rules
// allow it. A pair is then decided by intersecting two bitsets.
//
// A policy that only possibly selects the local pod (its selector depends on
// labels the configured endpoint selector does not pin down) still isolates
// it, but its allow rules are not credited, so an unknown result fails closed.
func (s sidePolicies) evaluate(localPods, remotePods []podLabels) sideDecisions {
	d := sideDecisions{
		listed:     s.listed,
		hasIPBlock: s.hasIPBlock,
		isolated:   make([]bool, len(localPods)),
		selecting:  make([]policySet, len(localPods)),
		allowedBy:  make([]policySet, len(remotePods)),
	}
	if !s.listed {
		return d
	}
	for i, local := range localPods {
		d.selecting[i] = newPolicySet(len(s.policies))
		for p, np := range s.policies {
			switch selectorMatch(&np.Spec.PodSelector, local) {
			case matchDefinite:
				d.isolated[i] = true
				d.selecting[i].add(p)
			case matchPossible:
				d.isolated[i] = true
			case matchNever:
			}
		}
	}
	for j, remote := range remotePods {
		d.allowedBy[j] = newPolicySet(len(s.policies))
		for p, np := range s.policies {
			if s.ruleAllows(np, remote) {
				d.allowedBy[j].add(p)
			}
		}
	}
	return d
}

// sideDecisions holds one side's precomputed per-pod policy matches.
type sideDecisions struct {
	listed     bool
	hasIPBlock bool
	isolated   []bool
	selecting  []policySet
	allowedBy  []policySet
}

// allows reports whether this side allows traffic between local pod i and
// remote pod j: the local pod is not isolated, or a policy that definitely
// selects it has a rule that allows the remote pod.
func (d sideDecisions) allows(i, j int) bool {
	if !d.listed {
		return false
	}
	if !d.isolated[i] {
		return true
	}
	return d.selecting[i].intersects(d.allowedBy[j])
}

// policySet is a bitset of policy indexes.
type policySet []uint64

func newPolicySet(n int) policySet { return make(policySet, (n+63)/64) }

func (s policySet) add(i int) { s[i/64] |= 1 << (uint(i) % 64) }

func (s policySet) intersects(o policySet) bool {
	for w := range s {
		if s[w]&o[w] != 0 {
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
	// Name is one pod with this label set and IPs, for messages. It is empty
	// for a partial label set.
	Name string
}

// endpointPods is the set of pods one configured endpoint resolves to.
type endpointPods struct {
	Pods []podLabels
	// AnyPod is true when the endpoint has no pod selector. The endpoint then
	// stands for its namespace, and it passes when any one of its pods passes.
	AnyPod bool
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
			out = append(out, podLabels{Labels: pod.Labels, IPs: ips, Name: pod.Name})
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

// hasIPBlockPeer reports whether np has an IPBlock (CIDR) peer in its rules of
// policyType.
func hasIPBlockPeer(np *networkingv1.NetworkPolicy, policyType networkingv1.PolicyType) bool {
	if policyType == networkingv1.PolicyTypeEgress {
		for _, rule := range np.Spec.Egress {
			for j := range rule.To {
				if rule.To[j].IPBlock != nil {
					return true
				}
			}
		}
		return false
	}
	for _, rule := range np.Spec.Ingress {
		for j := range rule.From {
			if rule.From[j].IPBlock != nil {
				return true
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
