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
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// revise moves release's StatefulSet to update revision <name>-r2 and leaves
// the members at the ordinals in behind on <name>-r1, with its status counts
// as the pods' revisions give them. Members on r2 carry its template's
// placement terms; those behind carry them only when keepTerms. A test that
// needs a stale status sets the counts after it.
func (f *haFixture) revise(release string, strategy appsv1.StatefulSetUpdateStrategyType, keepTerms bool,
	behind ...int) {
	s := f.sets[release]
	s.Spec.UpdateStrategy.Type = strategy
	s.Status.CurrentRevision, s.Status.UpdateRevision = s.Name+"-r1", s.Name+"-r2"
	for i, p := range f.pods[release] {
		p.Labels[appsv1.ControllerRevisionHashLabelKey] = s.Name + "-r2"
		lagging := false
		for _, b := range behind {
			lagging = lagging || b == i
		}
		if lagging {
			p.Labels[appsv1.ControllerRevisionHashLabelKey] = s.Name + "-r1"
		}
		if !lagging || keepTerms {
			p.Spec.Affinity = s.Spec.Template.Spec.Affinity.DeepCopy()
			p.Spec.TopologySpreadConstraints = s.Spec.Template.Spec.TopologySpreadConstraints
		}
	}
	behindCount := int32(len(behind))
	s.Status.UpdatedReplicas = int32(len(f.pods[release])) - behindCount
	s.Status.CurrentReplicas = behindCount
}

// partition holds release's RollingUpdate at partition n.
func (f *haFixture) partition(release string, n int32) {
	f.sets[release].Spec.UpdateStrategy.RollingUpdate = &appsv1.RollingUpdateStatefulSetStrategy{Partition: &n}
}

// Under OnDelete the controller replaces a member only once it is deleted,
// and never moves its current revision: members left on an older revision are
// found by their pods. Those that lack the placement terms the template
// renders fail under enforced and warn under preferred; those that only lag
// warn under both. Each finding names the members and how to move them.
func TestCheckHAGuarantee_MembersBehindTheUpdateRevision(t *testing.T) {
	const onDelete = "; under updateStrategy OnDelete a member moves to it only once deleted: with every member " +
		"Ready, delete such members one at a time, standbys first, and wait for each to be Ready before the next"
	lacks := map[HAMode]string{
		HAModeEnforced: "the required hostname pod anti-affinity and the DoNotSchedule zone spread of maxSkew 1",
		HAModePreferred: "the preferred hostname pod anti-affinity or hostname spread and the ScheduleAnyway zone " +
			"spread",
	}
	for _, mode := range haModes {
		f := newHAFixture(t, mode)
		f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, false, 0, 1)
		state, log := f.run(t, false, nil)
		want := "vault-system/openbao-server: members openbao-server-0 and openbao-server-1 are not on update " +
			"revision openbao-server-r2 and lack " + lacks[mode] + " its template renders, " +
			haAsk(mode, "that placement in effect on every member") + onDelete
		if mode == HAModeEnforced {
			haOutcome(t, "lacking/enforced", state, log, false, []string{want}, nil)
			assert.Contains(t, state.Recommendations, haRevisionAdvice)
		} else {
			haOutcome(t, "lacking/preferred", state, log, true, nil, []string{want})
		}

		f = newHAFixture(t, mode)
		f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true, 2)
		state, log = f.run(t, false, nil)
		haOutcome(t, "behind only/"+string(mode), state, log, true, nil, []string{"vault-system/openbao-server: " +
			"member openbao-server-2 is not on update revision openbao-server-r2" + onDelete})
	}

	// Members behind on different revisions, as an upgrade that went through
	// preferred leaves OpenBao: -0 and -1 on a revision with no terms, -2 on
	// one with the preferred terms. Only the members that lack a term are
	// named as lacking it.
	const who = "vault-system/openbao-server: members openbao-server-0, openbao-server-1 and openbao-server-2 " +
		"are not on update revision openbao-server-r2"
	mixed := func(mode HAMode, aff HAMode, spread HAMode) *haFixture {
		f := newHAFixture(t, mode)
		f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, false, 0, 1, 2)
		sel := map[string]string{haInstanceLabel: "openbao-server"}
		p := f.pods["openbao-server"][2]
		p.Labels[appsv1.ControllerRevisionHashLabelKey] = "openbao-server-r1b"
		p.Spec.Affinity, _ = haPlacement(aff, sel)
		_, p.Spec.TopologySpreadConstraints = haPlacement(spread, sel)
		return f
	}
	state, log := mixed(HAModePreferred, HAModePreferred, HAModePreferred).run(t, false, nil)
	haOutcome(t, "mixed/preferred", state, log, true, nil, []string{who + "; openbao-server-0 and " +
		"openbao-server-1 lack " + lacks[HAModePreferred] + " its template renders, " +
		haAsk(HAModePreferred, "that placement in effect on every member") + onDelete})

	state, log = mixed(HAModeEnforced, HAModePreferred, HAModePreferred).run(t, false, nil)
	haOutcome(t, "mixed/enforced, all short", state, log, false, []string{who + " and lack " +
		lacks[HAModeEnforced] + " its template renders, "}, nil)

	state, log = mixed(HAModeEnforced, HAModeEnforced, HAModePreferred).run(t, false, nil)
	haOutcome(t, "mixed/enforced, short apart", state, log, false, []string{who + "; openbao-server-0 and " +
		"openbao-server-1 lack " + lacks[HAModeEnforced] + ", and openbao-server-2 lacks the DoNotSchedule zone " +
		"spread of maxSkew 1 its template renders, " +
		haAsk(HAModeEnforced, "that placement in effect on every member")}, nil)

	// Every member recreated: OnDelete never moves the current revision, so
	// the mismatch alone says nothing.
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, false)
	state, log = f.run(t, false, nil)
	haOutcome(t, "all recreated", state, log, true, nil, nil)
}

// A RollingUpdate replaces its members itself, so members behind its update
// revision are judged only where no rollout is in progress: held at its
// partition with every member Ready. A rollout under way, one past the
// partition, and one with a member down are the Tier-2 row's to judge.
func TestCheckHAGuarantee_MembersHeldBelowAPartition(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("nats", appsv1.RollingUpdateStatefulSetStrategyType, false, 0, 1)
	f.partition("nats", 2)
	state, log := f.run(t, false, nil)
	const behind = "nats-system/nats: members nats-0 and nats-1 are not on update revision nats-r2 and lack the " +
		"required hostname pod anti-affinity and the DoNotSchedule zone spread of maxSkew 1 its template " +
		"renders, mode enforced requires that placement in effect on every member; "
	haOutcome(t, "held", state, log, false, []string{behind + "rollingUpdate partition 2 holds such members " +
		"there: with rollingUpdate.maxUnavailable at 1, lower the partition to 0 so the rollout replaces them one at a time"},
		nil)

	// With maxUnavailable above 1, lowering the partition alone would replace
	// more than one member at once, so the advice sets it to 1 first.
	f = newHAFixture(t, HAModeEnforced)
	f.revise("nats", appsv1.RollingUpdateStatefulSetStrategyType, false, 0, 1)
	f.partition("nats", 2)
	two := intstr.FromInt32(2)
	f.sets["nats"].Spec.UpdateStrategy.RollingUpdate.MaxUnavailable = &two
	state, log = f.run(t, false, nil)
	haOutcome(t, "held, maxUnavailable 2", state, log, false, []string{behind + "rollingUpdate partition 2 holds " +
		"such members there: set rollingUpdate.maxUnavailable to 1, then lower the partition to 0 so the rollout " +
		"replaces them one at a time (maxUnavailable 2 replaces up to 2 at once)"}, nil)

	for name, change := range map[string]func(*haFixture){
		"rolling":            func(*haFixture) {},
		"past the partition": func(f *haFixture) { f.partition("nats", 1) },
		"a member down": func(f *haFixture) {
			f.partition("nats", 2)
			f.pods["nats"][2].Status = readyPodStatus(false)
		},
	} {
		f := newHAFixture(t, HAModeEnforced)
		f.revise("nats", appsv1.RollingUpdateStatefulSetStrategyType, false, 0, 1)
		change(f)
		state, log := f.run(t, false, nil)
		assert.NotContains(t, log, "are not on update revision", name)
		for _, w := range state.Warnings {
			assert.NotContains(t, w, "are not on update revision", name)
		}
	}
}

// A RollingUpdate partition and the replica count are compared with a pod's
// replica index, its ordinal less spec.ordinals.start, not its ordinal.
func TestReplicaIndex_SubtractsTheStartOrdinal(t *testing.T) {
	replicas, partition := int32(3), int32(2)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "db"}, Spec: appsv1.StatefulSetSpec{
		Replicas: &replicas, Ordinals: &appsv1.StatefulSetOrdinals{Start: 5},
		UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType,
			RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: &partition}},
	}, Status: appsv1.StatefulSetStatus{UpdateRevision: "db-r2"}}
	pod := func(name string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name,
			Labels: map[string]string{appsv1.ControllerRevisionHashLabelKey: "db-r1"}}}
	}
	for name, want := range map[string]int{"db-4": -1, "db-5": 0, "db-7": 2, "db-8": 3, "other-1": -1} {
		assert.Equal(t, want, replicaIndex(sts, pod(name)), name)
	}
	assert.True(t, desiredMember(sts, pod("db-7")))
	assert.False(t, desiredMember(sts, pod("db-8")), "surplus after the replica count")
	assert.False(t, desiredMember(sts, pod("db-4")), "below the start ordinal")
	assert.Contains(t, stalledPodReason(sts, pod("db-6")), "below the rollout partition 2",
		"db-6 is replica 1, below partition 2")
	assert.Empty(t, stalledPodReason(sts, pod("db-7")), "db-7 is replica 2, at the partition")
}

// Under OnDelete a rollback leaves both status revisions equal while a member
// replaced in between stays on the other one: its pod still tells.
func TestCheckHAGuarantee_OnDeleteRollbackLeavesAMemberBehind(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, false, 0)
	s := f.sets["openbao-server"]
	s.Status.CurrentRevision = s.Status.UpdateRevision
	state, log := f.run(t, false, nil)
	haOutcome(t, "rolled back", state, log, false, []string{"vault-system/openbao-server: member " +
		"openbao-server-0 is not on update revision openbao-server-r2 and lacks"}, nil)
}

// A partitioned rollback can leave both status revisions equal while a member
// below the partition stays on the revision rolled back from.
func TestCheckHAGuarantee_PartitionedRollbackLeavesAMemberBehind(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("nats", appsv1.RollingUpdateStatefulSetStrategyType, false, 1)
	f.partition("nats", 2)
	s := f.sets["nats"]
	s.Status.CurrentRevision = s.Status.UpdateRevision
	state, log := f.run(t, false, nil)
	haOutcome(t, "rolled back", state, log, false, []string{"nats-system/nats: member nats-1 is not on update " +
		"revision nats-r2 and lacks"}, nil)
	assert.Contains(t, state.Recommendations, haRevisionAdvice, "the operator gets the partition guidance")
	assert.Contains(t, haRevisionAdvice, "set rollingUpdate.maxUnavailable to 1 if it is higher, then lower the "+
		"partition to 0")
}

// Revisions of an older spec than the template are not graded: the row is
// unknown until the StatefulSet's status catches up.
func TestCheckHAGuarantee_StaleRevisionStatusIsUnknown(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, false, 0)
	f.sets["openbao-server"].Generation = 2
	state, log := f.run(t, false, nil)
	assert.Nil(t, state.HAGuaranteeOK, log)
	assert.Contains(t, strings.Join(state.Warnings, "; "), "its status has not caught up with its spec")
}

// Equal status revisions of an older spec are not trusted: the row is
// unknown until the StatefulSet's status catches up.
func TestCheckHAGuarantee_StaleEqualRevisionsAreUnknown(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.sets["nats"].Generation = 2
	state, log := f.run(t, false, nil)
	assert.Nil(t, state.HAGuaranteeOK, log)
}

// Whether a partition holds is decided by the wanted members: a surplus pod a
// scale-down has not removed yet does not hide those held below it.
func TestCheckHAGuarantee_SurplusPodDoesNotHideAHold(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.nodes = append(f.nodes, haNode("node-a2", "zone-a"))
	f.addMembers("nats", "node-a2")
	f.revise("nats", appsv1.RollingUpdateStatefulSetStrategyType, false, 0, 1, 3)
	f.partition("nats", 2)
	three := int32(3)
	f.sets["nats"].Spec.Replicas = &three
	f.pods["nats"][3].Status = readyPodStatus(false)
	state, log := f.run(t, false, nil)
	haOutcome(t, "scaled down", state, log, false, []string{"nats-system/nats: members nats-0 and nats-1 are " +
		"not on update revision nats-r2 and lack"}, nil)
}

// Status not yet written for a recreated StatefulSet, with an empty update
// revision, is not trusted either.
func TestCheckHAGuarantee_EmptyRevisionOfAStaleStatusIsUnknown(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	s := f.sets["nats"]
	s.Status.ObservedGeneration, s.Status.CurrentRevision, s.Status.UpdateRevision = 0, "", ""
	state, log := f.run(t, false, nil)
	assert.Nil(t, state.HAGuaranteeOK, log)
}

// An OnDelete member whose pod carries no revision label runs an unknown
// revision, so its placement terms are not known: the row is unknown.
func TestCheckHAGuarantee_MemberWithoutRevisionIsUnknown(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true)
	delete(f.pods["openbao-server"][1].Labels, appsv1.ControllerRevisionHashLabelKey)
	state, log := f.run(t, false, nil)
	assert.Nil(t, state.HAGuaranteeOK, log)
	assert.Contains(t, strings.Join(state.Warnings, "; "), "carries no controller-revision-hash label")
}

// Under OnDelete, a member kept on an older revision and the members on the
// new one each carry rules scoped by matchLabelKeys to a label that changed
// between the revisions: each rule keeps its own revision's members apart
// but not the other's, so the row fails.
func TestCheckHAGuarantee_RevisionsMustCoverEachOther(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true, 0)
	tpl := f.template("openbao-server")
	tpl.Labels["phase"] = "v2"
	tpl.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].MatchLabelKeys =
		[]string{"phase"}
	for i, p := range f.pods["openbao-server"] {
		p.Labels["phase"] = map[bool]string{true: "v1", false: "v2"}[i == 0]
		p.Spec.Affinity = tpl.Spec.Affinity.DeepCopy()
	}
	state, log := f.run(t, false, nil)
	require.NotNil(t, state.HAGuaranteeOK)
	assert.False(t, *state.HAGuaranteeOK)
	assert.Contains(t, log, "vault-system/openbao-server: openbao-server-0 and openbao-server-1 are kept apart by "+
		"neither one's hostname pod anti-affinity")
	assert.Contains(t, log, "vault-system/openbao-server: openbao-server-0 and openbao-server-2 are kept apart by "+
		"neither one's hostname pod anti-affinity")
}

// The next member comes from the update template: under OnDelete with every
// member still on the old revision, old rules scoped to the old value and a
// template scoped to the new one each leave the other out, so the first
// replacement would not be kept apart. A template that keeps the old value
// covers them.
func TestCheckHAGuarantee_UpdateTemplateMustCoverOldMembers(t *testing.T) {
	setup := func(templateTrack string) *haFixture {
		f := newHAFixture(t, HAModeEnforced)
		f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true, 0, 1, 2)
		tpl := f.template("openbao-server")
		tpl.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].MatchLabelKeys =
			[]string{"track"}
		for _, p := range f.pods["openbao-server"] {
			p.Labels["track"] = "blue"
			p.Spec.Affinity = tpl.Spec.Affinity.DeepCopy()
		}
		tpl.Labels["track"] = templateTrack
		return f
	}
	_, log := setup("green").run(t, false, nil)
	assert.Contains(t, log, "vault-system/openbao-server: a member from the update template and openbao-server-")
	_, log = setup("blue").run(t, false, nil)
	assert.NotContains(t, log, "kept apart by neither")
}

// The scheduler honours an existing pod's required anti-affinity against an
// incoming one, so old members whose rule selects the whole release keep a
// new member off their nodes, though the update template's rule selects only
// its own revision: that rollout is safe.
func TestCheckHAGuarantee_OldMembersRulesProtectNewOnes(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true, 0, 1, 2)
	tpl := f.template("openbao-server")
	for _, p := range f.pods["openbao-server"] {
		p.Labels["track"] = "blue"
		p.Spec.Affinity = tpl.Spec.Affinity.DeepCopy()
	}
	tpl.Labels["track"] = "green"
	tpl.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].MatchLabelKeys =
		[]string{"track"}
	state, log := f.run(t, false, nil)
	require.NotNil(t, state.HAGuaranteeOK)
	assert.True(t, *state.HAGuaranteeOK, "the members only lag the update revision: %s", log)
}

// The members the controller creates next carry the labels it sets, so rules
// that require them with Exists still select them: a StatefulSet's pod index
// and name, and a Deployment's template hash.
func TestCheckHAGuarantee_NextMembersCarryControllerLabels(t *testing.T) {
	exists := func(key string) metav1.LabelSelectorRequirement {
		return metav1.LabelSelectorRequirement{Key: key, Operator: metav1.LabelSelectorOpExists}
	}
	for release, keys := range map[string][]string{
		"openbao-server": {appsv1.PodIndexLabel, appsv1.StatefulSetPodNameLabel},
		"reval":          {appsv1.DefaultDeploymentUniqueLabelKey},
	} {
		f := newHAFixture(t, HAModeEnforced)
		tpl := f.template(release)
		term := &tpl.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
		for _, k := range keys {
			term.LabelSelector.MatchExpressions = append(term.LabelSelector.MatchExpressions, exists(k))
		}
		for i, p := range f.pods[release] {
			p.Spec.Affinity = tpl.Spec.Affinity.DeepCopy()
			if f.sets[release] != nil {
				p.Labels[appsv1.PodIndexLabel] = strconv.Itoa(i)
				p.Labels[appsv1.StatefulSetPodNameLabel] = p.Name
			}
		}
		state, log := f.run(t, false, nil)
		assert.NotContains(t, log, "kept apart by neither", release)
		require.NotNil(t, state.HAGuaranteeOK, release)
		assert.True(t, *state.HAGuaranteeOK, "%s: %s", release, log)
	}
}

// Old members that lack track, with required anti-affinity on DoesNotExist
// track, and an update template that carries an empty track with
// matchLabelKeys track, select none of each other: a missing label is not an
// empty one, so neither side keeps the next member apart.
func TestCheckHAGuarantee_AbsentLabelDoesNotCoverAnEmptyOne(t *testing.T) {
	f := newHAFixture(t, HAModeEnforced)
	f.revise("openbao-server", appsv1.OnDeleteStatefulSetStrategyType, true, 0, 1, 2)
	tpl := f.template("openbao-server")
	old := tpl.Spec.Affinity.DeepCopy()
	old.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].LabelSelector.MatchExpressions =
		[]metav1.LabelSelectorRequirement{{Key: "track", Operator: metav1.LabelSelectorOpDoesNotExist}}
	for _, p := range f.pods["openbao-server"] {
		p.Spec.Affinity = old.DeepCopy()
	}
	tpl.Labels["track"] = ""
	tpl.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].MatchLabelKeys =
		[]string{"track"}
	_, log := f.run(t, false, nil)
	assert.Contains(t, log, "vault-system/openbao-server: a member from the update template and openbao-server-")
}
