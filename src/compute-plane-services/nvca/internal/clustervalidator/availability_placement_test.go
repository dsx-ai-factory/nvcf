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
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// separationCase is a pod template and how firmly it keeps its own pods off
// each other's nodes and spreads them over zones.
type separationCase struct {
	tpl            *corev1.PodTemplateSpec
	hostname, zone separation
}

// separationCases are the pod templates hostnameSeparation and zoneSpread
// are judged on. Terms against other pods do not count.
func separationCases() map[string]separationCase {
	own := map[string]string{haInstanceLabel: "api"}
	term := func(key string, sel map[string]string) corev1.PodAffinityTerm {
		return corev1.PodAffinityTerm{LabelSelector: &metav1.LabelSelector{MatchLabels: sel}, TopologyKey: key}
	}
	spread := func(key string, skew int32, when corev1.UnsatisfiableConstraintAction) corev1.TopologySpreadConstraint {
		return corev1.TopologySpreadConstraint{MaxSkew: skew, TopologyKey: key, WhenUnsatisfiable: when,
			LabelSelector: &metav1.LabelSelector{MatchLabels: own}}
	}
	required := func(ts ...corev1.PodAffinityTerm) *corev1.Affinity {
		return &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: ts}}
	}
	preferred := func(ts ...corev1.PodAffinityTerm) *corev1.Affinity {
		aa := &corev1.PodAntiAffinity{}
		for _, tm := range ts {
			aa.PreferredDuringSchedulingIgnoredDuringExecution = append(
				aa.PreferredDuringSchedulingIgnoredDuringExecution,
				corev1.WeightedPodAffinityTerm{Weight: 100, PodAffinityTerm: tm})
		}
		return &corev1.Affinity{PodAntiAffinity: aa}
	}
	spreads := func(cs ...corev1.TopologySpreadConstraint) []corev1.TopologySpreadConstraint { return cs }
	out := map[string]separationCase{}
	for name, tc := range map[string]struct {
		affinity       *corev1.Affinity
		spreads        []corev1.TopologySpreadConstraint
		hostname, zone separation
	}{
		"nothing":                 {},
		"required hostname term":  {affinity: required(term(corev1.LabelHostname, own)), hostname: separationHard},
		"preferred hostname term": {affinity: preferred(term(corev1.LabelHostname, own)), hostname: separationSoft},
		"both hostname terms": {affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: required(term(corev1.LabelHostname, own)).PodAntiAffinity.
				RequiredDuringSchedulingIgnoredDuringExecution,
			PreferredDuringSchedulingIgnoredDuringExecution: preferred(term(corev1.LabelHostname, own)).PodAntiAffinity.
				PreferredDuringSchedulingIgnoredDuringExecution,
		}}, hostname: separationHard},
		"another app's term":      {affinity: required(term(corev1.LabelHostname, map[string]string{"app": "x"}))},
		"zone anti-affinity only": {affinity: required(term(corev1.LabelTopologyZone, own))},
		"hard hostname spread": {spreads: spreads(spread(corev1.LabelHostname, 1, corev1.DoNotSchedule)),
			hostname: separationSoft},
		"hostname spread with skew 2": {spreads: spreads(spread(corev1.LabelHostname, 2, corev1.DoNotSchedule)),
			hostname: separationSoft},
		"soft hostname spread": {spreads: spreads(spread(corev1.LabelHostname, 1, corev1.ScheduleAnyway)),
			hostname: separationSoft},
		"hard zone spread": {spreads: spreads(spread(corev1.LabelTopologyZone, 1, corev1.DoNotSchedule)),
			zone: separationHard},
		"soft zone spread": {spreads: spreads(spread(corev1.LabelTopologyZone, 1, corev1.ScheduleAnyway)),
			zone: separationSoft},
		"zone spread with skew 2": {spreads: spreads(spread(corev1.LabelTopologyZone, 2, corev1.DoNotSchedule)),
			zone: separationSoft},
		"required term and hard hostname spread": {affinity: required(term(corev1.LabelHostname, own)),
			spreads: spreads(spread(corev1.LabelHostname, 1, corev1.DoNotSchedule)), hostname: separationHard},
		"enforced render": {affinity: required(term(corev1.LabelHostname, own)),
			spreads:  spreads(spread(corev1.LabelTopologyZone, 1, corev1.DoNotSchedule)),
			hostname: separationHard, zone: separationHard},
	} {
		out[name] = separationCase{tpl: &corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: own},
			Spec:       corev1.PodSpec{Affinity: tc.affinity, TopologySpreadConstraints: tc.spreads},
		}, hostname: tc.hostname, zone: tc.zone}
	}
	return out
}

// A required hostname pod anti-affinity term against a template's own pods is
// hard; a preferred one or a hostname spread is soft.
func TestHostnameSeparation(t *testing.T) {
	for name, tc := range separationCases() {
		assert.Equal(t, tc.hostname, hostnameSeparation(tc.tpl, "nvcf", ownerDeployment), name)
	}
}

// A DoNotSchedule zone spread of maxSkew 1 over a template's own pods is
// hard; a wider skew or ScheduleAnyway is soft.
func TestZoneSpread(t *testing.T) {
	for name, tc := range separationCases() {
		assert.Equal(t, tc.zone, zoneSpread(tc.tpl, ownerDeployment), name)
	}
}

// A node is one a pod template can use when it is Ready and not cordoned, its
// labels meet the node selector and one required node affinity term, and every
// NoSchedule or NoExecute taint is tolerated.
func TestSchedulableFor(t *testing.T) {
	node := func() *corev1.Node {
		n := haNode("node-a", "zone-a")
		n.Labels["pool"], n.Labels["gen"] = "nvcf", "5"
		return n
	}
	term := func(reqs ...corev1.NodeSelectorRequirement) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchExpressions: reqs}
	}
	req := func(key string, op corev1.NodeSelectorOperator, values ...string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: key, Operator: op, Values: values}
	}
	field := func(op corev1.NodeSelectorOperator, values ...string) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{
			{Key: metav1.ObjectNameField, Operator: op, Values: values}}}
	}
	for name, tc := range map[string]struct {
		node  func(*corev1.Node)
		spec  corev1.PodSpec
		terms []corev1.NodeSelectorTerm
		want  bool
	}{
		"plain":            {want: true},
		"cordoned":         {node: func(n *corev1.Node) { n.Spec.Unschedulable = true }},
		"NotReady":         {node: func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse }},
		"selector met":     {spec: corev1.PodSpec{NodeSelector: map[string]string{"pool": "nvcf"}}, want: true},
		"selector not met": {spec: corev1.PodSpec{NodeSelector: map[string]string{"pool": "gpu"}}},
		"In":               {terms: []corev1.NodeSelectorTerm{term(req("pool", "In", "nvcf"))}, want: true},
		"NotIn":            {terms: []corev1.NodeSelectorTerm{term(req("pool", "NotIn", "nvcf"))}},
		"Exists":           {terms: []corev1.NodeSelectorTerm{term(req("pool", "Exists"))}, want: true},
		"DoesNotExist":     {terms: []corev1.NodeSelectorTerm{term(req("pool", "DoesNotExist"))}},
		"Gt":               {terms: []corev1.NodeSelectorTerm{term(req("gen", "Gt", "4"))}, want: true},
		"Lt":               {terms: []corev1.NodeSelectorTerm{term(req("gen", "Lt", "4"))}},
		"unknown operator": {terms: []corev1.NodeSelectorTerm{term(req("pool", "Like", "nvcf"))}},
		"one term of two": {terms: []corev1.NodeSelectorTerm{term(req("pool", "In", "gpu")), field("In", "node-a")},
			want: true},
		"empty term":           {terms: []corev1.NodeSelectorTerm{{}}},
		"no terms":             {terms: []corev1.NodeSelectorTerm{}},
		"named":                {terms: []corev1.NodeSelectorTerm{field("In", "node-a")}, want: true},
		"named out":            {terms: []corev1.NodeSelectorTerm{field("NotIn", "node-a")}},
		"other name":           {terms: []corev1.NodeSelectorTerm{field("In", "node-b")}},
		"other name, NotIn":    {terms: []corev1.NodeSelectorTerm{field("NotIn", "node-b")}, want: true},
		"untolerated taint":    {node: taint(corev1.TaintEffectNoSchedule)},
		"untolerated NoExec":   {node: taint(corev1.TaintEffectNoExecute)},
		"soft taint":           {node: taint(corev1.TaintEffectPreferNoSchedule), want: true},
		"tolerated by key":     {node: taint(corev1.TaintEffectNoSchedule), spec: tolerating("dedicated"), want: true},
		"tolerated by Exists":  {node: taint(corev1.TaintEffectNoExecute), spec: tolerating(""), want: true},
		"tolerating other key": {node: taint(corev1.TaintEffectNoSchedule), spec: tolerating("gpu")},
	} {
		n := node()
		if tc.node != nil {
			tc.node(n)
		}
		spec := tc.spec
		if tc.terms != nil {
			spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: tc.terms}}}
		}
		assert.Equal(t, tc.want, schedulableFor(n, &corev1.PodTemplateSpec{Spec: spec}), name)
	}
}

func taint(effect corev1.TaintEffect) func(*corev1.Node) {
	return func(n *corev1.Node) {
		n.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "nvcf", Effect: effect}}
	}
}

// tolerating tolerates key with any value, or every taint when key is empty.
func tolerating(key string) corev1.PodSpec {
	return corev1.PodSpec{Tolerations: []corev1.Toleration{{Key: key, Operator: corev1.TolerationOpExists}}}
}

// A pod anti-affinity term whose namespace selector reads a label other than
// the namespace's name does not show it covers the workload's own namespace.
func TestSeparatesPeers_NamespaceSelectorOnOtherLabelsIsUnproven(t *testing.T) {
	own := labels.Set{haInstanceLabel: "reval"}
	term := func(sel *metav1.LabelSelector, namespaces ...string) *corev1.PodAffinityTerm {
		return &corev1.PodAffinityTerm{TopologyKey: corev1.LabelHostname, Namespaces: namespaces,
			NamespaceSelector: sel, LabelSelector: &metav1.LabelSelector{MatchLabels: own}}
	}
	notProd := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "environment",
		Operator: metav1.LabelSelectorOpNotIn, Values: []string{"prod"}}}}
	byName := &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: "nvcf"}}
	assert.False(t, separatesPeers("nvcf", own, term(notProd), ownerDeployment), "another label is not known here")
	assert.True(t, separatesPeers("nvcf", own, term(notProd, "nvcf"), ownerDeployment), "listed by name")
	assert.True(t, separatesPeers("nvcf", own, term(&metav1.LabelSelector{}), ownerDeployment), "every namespace")
	assert.True(t, separatesPeers("nvcf", own, term(byName), ownerDeployment), "selected by name")
	assert.True(t, separatesPeers("nvcf", own, term(nil), ownerDeployment), "its own namespace")
}

// A required term whose mismatchLabelKeys leaves out the peers sharing a
// pod's value can leave out all of its own replicas: it is not proven hard.
func TestSeparatesPeers_MismatchLabelKeysIsUnproven(t *testing.T) {
	own := labels.Set{haInstanceLabel: "reval", "ha-role": "server"}
	term := &corev1.PodAffinityTerm{TopologyKey: corev1.LabelHostname,
		LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "reval"}}}
	assert.True(t, separatesPeers("nvcf", own, term, ownerDeployment))
	term.MismatchLabelKeys = []string{"ha-role"}
	assert.False(t, separatesPeers("nvcf", own, term, ownerDeployment))
	// The scheduler ignores a mismatch key the pod does not carry.
	term.MismatchLabelKeys = []string{"tenant"}
	assert.True(t, separatesPeers("nvcf", own, term, ownerDeployment))
}

// Label keys a workload's controller sets are read for that kind: a match key
// on its revision or member label scopes a term to one revision or member; a
// mismatch key on its revision label leaves out same-revision peers, while one
// on a StatefulSet's member label leaves every other member in. A key the
// kind's controller does not set, and the template lacks, is ignored.
func TestPeersAcrossRevisions_ByWorkloadKind(t *testing.T) {
	own := labels.Set{haInstanceLabel: "reval"}
	for name, tc := range map[string]struct {
		kind            podOwnerKind
		match, mismatch []string
		want            bool
	}{
		"plain":                             {ownerDeployment, nil, nil, true},
		"Deployment match on its revision":  {ownerDeployment, []string{appsv1.DefaultDeploymentUniqueLabelKey}, nil, false},
		"Deployment match on a member key":  {ownerDeployment, []string{appsv1.PodIndexLabel}, nil, true},
		"StatefulSet match on its revision": {ownerStatefulSet, []string{appsv1.ControllerRevisionHashLabelKey}, nil, false},
		"StatefulSet match on its member":   {ownerStatefulSet, []string{appsv1.PodIndexLabel}, nil, false},
		"StatefulSet mismatch on its revision": {ownerStatefulSet, nil,
			[]string{appsv1.ControllerRevisionHashLabelKey}, false},
		"StatefulSet mismatch on its member": {ownerStatefulSet, nil, []string{appsv1.PodIndexLabel}, true},
		"StatefulSet mismatch on pod name":   {ownerStatefulSet, nil, []string{appsv1.StatefulSetPodNameLabel}, true},
		"mismatch on a template label":       {ownerStatefulSet, nil, []string{haInstanceLabel}, false},
		"mismatch on a label no pod carries": {ownerDeployment, nil, []string{"tenant"}, true},
	} {
		assert.Equal(t, tc.want, peersAcrossRevisions(tc.match, tc.mismatch, own, tc.kind), name)
	}

	// A zone spread scoped to the revision does not count, and its skew is
	// not the one reported.
	tpl := &corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: own}, Spec: corev1.PodSpec{
		TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{MaxSkew: 3,
			TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:  &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "reval"}},
			MatchLabelKeys: []string{appsv1.ControllerRevisionHashLabelKey}}}}}
	assert.Equal(t, separationNone, zoneSpread(tpl, ownerStatefulSet))
	assert.Zero(t, zoneSpreadSkew(tpl, ownerStatefulSet))
}

// A base selector is read against the pods the controller creates: a
// requirement on a label it sets on each pod holds for Exists, fails for
// DoesNotExist, and is unproven for a value. A Deployment template that sets
// a StatefulSet-style key itself is read as it sets it.
func TestSelectsOwnPods_ControllerSetLabels(t *testing.T) {
	own := labels.Set{haInstanceLabel: "nats"}
	sel := func(op metav1.LabelSelectorOperator, values ...string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"},
			MatchExpressions: []metav1.LabelSelectorRequirement{{Key: appsv1.PodIndexLabel, Operator: op,
				Values: values}}}
	}
	assert.True(t, selectsOwnPods(sel(metav1.LabelSelectorOpExists), own, ownerStatefulSet), "Exists")
	assert.False(t, selectsOwnPods(sel(metav1.LabelSelectorOpDoesNotExist), own, ownerStatefulSet), "DoesNotExist")
	assert.False(t, selectsOwnPods(sel(metav1.LabelSelectorOpIn, "0"), own, ownerStatefulSet), "a value")
	assert.True(t, selectsOwnPods(&metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"}},
		own, ownerStatefulSet), "plain")

	explicit := labels.Set{haInstanceLabel: "nats", appsv1.PodIndexLabel: "a"}
	assert.True(t, selectsOwnPods(sel(metav1.LabelSelectorOpIn, "a"), explicit, ownerDeployment),
		"a Deployment's own template value")
	assert.False(t, selectsOwnPods(sel(metav1.LabelSelectorOpDoesNotExist), explicit, ownerDeployment))
}

// A StatefulSet mismatch key on its member label leaves every other member in,
// read from the template, which lacks the label, or from a live member, which
// carries it. On a Deployment that sets the key in its template, every
// replica shares the value, so it leaves none in.
func TestPeersAcrossRevisions_MemberMismatchOnLivePods(t *testing.T) {
	tpl := labels.Set{haInstanceLabel: "nats"}
	live := labels.Set{haInstanceLabel: "nats", appsv1.PodIndexLabel: "2",
		appsv1.ControllerRevisionHashLabelKey: "nats-r1"}
	mismatch := []string{appsv1.PodIndexLabel}
	assert.True(t, peersAcrossRevisions(nil, mismatch, tpl, ownerStatefulSet), "template")
	assert.True(t, peersAcrossRevisions(nil, mismatch, live, ownerStatefulSet), "live member")
	assert.False(t, peersAcrossRevisions(nil, mismatch, labels.Set{haInstanceLabel: "reval",
		appsv1.PodIndexLabel: "a"}, ownerDeployment), "a Deployment's template value")
}

// A live member's term carries the NotIn on its own index the scheduler adds
// for a mismatchLabelKeys entry, which still selects every other member; a
// NotIn on another index does not.
func TestSelectsOwnPods_OwnIndexNotIn(t *testing.T) {
	live := labels.Set{haInstanceLabel: "nats", appsv1.PodIndexLabel: "2"}
	notIn := func(v string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"},
			MatchExpressions: []metav1.LabelSelectorRequirement{{Key: appsv1.PodIndexLabel,
				Operator: metav1.LabelSelectorOpNotIn, Values: []string{v}}}}
	}
	assert.True(t, selectsOwnPods(notIn("2"), live, ownerStatefulSet), "its own index")
	assert.False(t, selectsOwnPods(notIn("0"), live, ownerStatefulSet), "another member's index")
}

// Only one member-identity NotIn is a live member's own: a template that sets
// both identity labels to different members excludes two of them.
func TestSelectsOwnPods_TwoIdentityExclusions(t *testing.T) {
	own := labels.Set{haInstanceLabel: "nats", appsv1.PodIndexLabel: "0",
		appsv1.StatefulSetPodNameLabel: "nats-1"}
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: appsv1.PodIndexLabel, Operator: metav1.LabelSelectorOpNotIn, Values: []string{"0"}},
			{Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpNotIn, Values: []string{"nats-1"}},
		}}
	assert.False(t, selectsOwnPods(sel, own, ownerStatefulSet))
	sel.MatchExpressions = sel.MatchExpressions[:1]
	assert.True(t, selectsOwnPods(sel, own, ownerStatefulSet), "one exclusion of its own")
}

// A pod index and a pod name that name the same member, as a live member's
// term carries both for two mismatchLabelKeys entries, exclude that member
// alone.
func TestSelectsOwnPods_IndexAndNameOfOneMember(t *testing.T) {
	own := labels.Set{haInstanceLabel: "nats", appsv1.PodIndexLabel: "0", appsv1.StatefulSetPodNameLabel: "nats-0"}
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: appsv1.PodIndexLabel, Operator: metav1.LabelSelectorOpNotIn, Values: []string{"0"}},
			{Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpNotIn, Values: []string{"nats-0"}},
		}}
	assert.True(t, selectsOwnPods(sel, own, ownerStatefulSet))
}

// A StatefulSet counts as spread for Tier-2's quorum floor only by a hostname
// spread placement would credit: one scoped to its revision is not.
func TestSpreadsAcrossNodes_RevisionScopedSpread(t *testing.T) {
	sts := func(keys ...string) *appsv1.StatefulSet {
		own := map[string]string{haInstanceLabel: "nats"}
		return &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: own}, Spec: corev1.PodSpec{TopologySpreadConstraints: []corev1.
					TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: corev1.LabelHostname,
				WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: &metav1.LabelSelector{MatchLabels: own},
				MatchLabelKeys: keys}}}}}}
	}
	assert.True(t, spreadsAcrossNodes(sts()))
	assert.False(t, spreadsAcrossNodes(sts(appsv1.ControllerRevisionHashLabelKey)))
}

// A match key reads as "k In (v)" and a mismatch key as "k NotIn (v)", with
// p's value v: a peer that lacks k is not one whose k is empty, so it fails
// the match and passes the mismatch.
func TestPeerSelects_AbsentLabelIsNotEmpty(t *testing.T) {
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{haInstanceLabel: "nats"}}
	pod := func(labels map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: labels}}
	}
	p := pod(map[string]string{haInstanceLabel: "nats", "track": ""})
	lacks := pod(map[string]string{haInstanceLabel: "nats"})
	empty := pod(map[string]string{haInstanceLabel: "nats", "track": ""})
	assert.False(t, peerSelects(sel, []string{"track"}, nil, p, lacks), "match: absent")
	assert.True(t, peerSelects(sel, []string{"track"}, nil, p, empty), "match: same empty value")
	assert.True(t, peerSelects(sel, nil, []string{"track"}, p, lacks), "mismatch: absent")
	assert.False(t, peerSelects(sel, nil, []string{"track"}, p, empty), "mismatch: same empty value")
}
