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
	"errors"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// haRevisionAdvice is the advice for quorum members behind their update
// revision.
const haRevisionAdvice = "Bring each quorum member onto its StatefulSet's update revision, one at a time and only " +
	"with every member Ready: restore a member that is down first. Under updateStrategy OnDelete delete a member, " +
	"standbys before the leader, and wait for it to be Ready before the next; under a RollingUpdate held at a " +
	"partition, set rollingUpdate.maxUnavailable to 1 if it is higher, then lower the partition to 0."

// judgeLagging reports quorum members whose pods are not on the StatefulSet's
// update revision while no rollout will move them: under OnDelete the
// controller replaces a member only once it is deleted, and never moves the
// current revision, so the pods tell; a RollingUpdate held at its partition
// with every member Ready keeps the members below it where they are. A
// RollingUpdate in progress, or held with a member down, is the Tier-2 row's.
//
// Members that lack the placement terms the template renders do not have the
// mode's placement in effect: under enforced that fails, and the finding names
// which members lack which terms. Members that only lag warn.
func (g *haGuarantee) judgeLagging(f *haFound, want int32) {
	sts, update := f.sts, f.sts.Status.UpdateRevision
	onDelete := sts.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType
	// Under OnDelete a rollback can leave both status revisions equal while a
	// member replaced in between stays on the other one, so its pods tell.
	// A partitioned rollback, too, can leave both equal while a member above
	// the partition stays on the revision rolled back from.
	partitioned := !onDelete && rollingUpdatePartition(sts) > 0
	if !f.podsRead {
		return
	}
	// Status not yet written for the current spec, such as for pods a
	// recreated StatefulSet adopted, has an empty or older update revision.
	if sts.Status.ObservedGeneration < sts.Generation {
		// Its revisions, equal or not, are of an older spec than the
		// template judged.
		g.notObserved("the update revision of "+f.ref, errors.New("its status has not caught up with its spec"))
		return
	}
	if update == "" || (sts.Status.CurrentRevision == update && !onDelete && !partitioned) {
		return
	}
	var lagging []*corev1.Pod
	for _, p := range f.pods {
		if !desiredMember(sts, p) {
			// A surplus pod a scale-down will remove is not held anywhere.
			continue
		}
		rev := p.Labels[appsv1.ControllerRevisionHashLabelKey]
		if rev == "" {
			// Which revision it runs, and so which placement terms, is not
			// known: the controller sets the label, so something removed it.
			g.notObserved("the revision of "+f.ref+" member "+p.Name,
				errors.New("its pod carries no "+appsv1.ControllerRevisionHashLabelKey+" label"))
			continue
		}
		if rev != update {
			lagging = append(lagging, p)
		}
	}
	if len(lagging) == 0 {
		return
	}
	how := "under updateStrategy OnDelete a member moves to it only once deleted: with every member Ready, delete " +
		"such members one at a time, standbys first, and wait for each to be Ready before the next"
	if !onDelete {
		partition := rollingUpdatePartition(sts)
		held := partition > 0 && len(f.ready) >= int(want) && len(f.ready) == wantedPods(f) &&
			!slices.ContainsFunc(lagging, func(p *corev1.Pod) bool {
				index := replicaIndex(sts, p)
				return index < 0 || index >= partition
			})
		if !held {
			return
		}
		how = fmt.Sprintf("rollingUpdate partition %d holds such members there: with rollingUpdate.maxUnavailable "+
			"at 1, lower the partition to 0 so the rollout replaces them one at a time", partition)
		if ru := sts.Spec.UpdateStrategy.RollingUpdate; ru != nil && ru.MaxUnavailable != nil {
			if n, err := intstr.GetScaledValueFromIntOrPercent(ru.MaxUnavailable, int(want), false); err == nil &&
				n > 1 {
				// With maxUnavailable above 1 the rollout replaces that many at
				// once, which can take a quorum below its majority.
				how = fmt.Sprintf("rollingUpdate partition %d holds such members there: set rollingUpdate."+
					"maxUnavailable to 1, then lower the partition to 0 so the rollout replaces them one at a time "+
					"(maxUnavailable %s replaces up to %d at once)", partition, ru.MaxUnavailable.String(), n)
			}
		}
	}
	names := make([]string, len(lagging))
	// lacking groups the members that lack placement terms by the terms they
	// lack, in the order first seen.
	var lacks []string
	lacking := map[string][]string{}
	for i, p := range lagging {
		names[i] = p.Name
		if missing := lackedPlacement(f, p); len(missing) > 0 {
			terms := joinAnd(missing)
			if _, seen := lacking[terms]; !seen {
				lacks = append(lacks, terms)
			}
			lacking[terms] = append(lacking[terms], p.Name)
		}
	}
	who := fmt.Sprintf("members %s are not on update revision %s", joinAnd(names), update)
	if len(lagging) == 1 {
		who = fmt.Sprintf("member %s is not on update revision %s", names[0], update)
	}
	if len(lacks) == 0 {
		g.find(haWarns, "", "%s: %s; %s", f.ref, who, how)
		return
	}
	// Every member behind lacking the same terms reads as one clause.
	clauses := []string{"and " + memberVerb(names, "lack") + " " + lacks[0]}
	if len(lacks) > 1 || len(lacking[lacks[0]]) < len(names) {
		clauses = clauses[:0]
		for _, terms := range lacks {
			clauses = append(clauses, joinAnd(lacking[terms])+" "+memberVerb(lacking[terms], "lack")+" "+terms)
		}
		who += ";"
	}
	g.find(haFailsEnforced, haRevisionAdvice, "%s: %s %s its template renders, %s; %s", f.ref, who,
		strings.Join(clauses, ", and "), g.mode.asks(haFailsEnforced, "that placement in effect on every member"), how)
}

// memberVerb is verb in the form names takes: "lacks" for one, "lack" for more.
func memberVerb(names []string, verb string) string {
	if len(names) == 1 {
		return verb + "s"
	}
	return verb
}

// lackedPlacement names the placement terms f's template renders that p has
// only in a weaker form or not at all.
func lackedPlacement(f *haFound, p *corev1.Pod) []string {
	wantHost, wantZone := hostnameSeparation(f.tpl, f.namespace, f.kind()), zoneSpread(f.tpl, f.kind())
	own := &corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: p.Labels}, Spec: p.Spec}
	hostShort, zoneShort := hostnameSeparation(own, f.namespace, f.kind()) < wantHost, zoneSpread(own, f.kind()) < wantZone
	var missing []string
	if hostShort {
		missing = append(missing, map[separation]string{
			separationHard: "the required hostname pod anti-affinity",
			separationSoft: "the preferred hostname pod anti-affinity or hostname spread",
		}[wantHost])
	}
	if zoneShort {
		missing = append(missing, map[separation]string{
			separationHard: "the DoNotSchedule zone spread of maxSkew 1",
			separationSoft: "the ScheduleAnyway zone spread",
		}[wantZone])
	}
	return missing
}
