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
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// The advice for the node-local volume findings.
const (
	haPinnedAdvice = "A quorum member on a node-local volume stays on that node: move one only by its service's " +
		"own member-replacement procedure, which gives it a new volume where its placement allows, and only " +
		"where the service holds its data on the other members too. A StorageClass whose volumes can attach on " +
		"other nodes avoids this."
	haLocalStorageAdvice = "Give the quorum services a StorageClass whose volumes can attach on another node " +
		"(global.storageClass), such as network or replicated block storage: a node-local volume cannot follow " +
		"its member when its node fails."
)

// memberPin is a quorum member whose bound volumes require one node. A
// hostname no node carries leaves node "" and names it in host; volumes
// that require different nodes leave conflict set to those nodes.
type memberPin struct {
	member, node, zone, host string
	conflict                 []string
	// candidates are the nodes that carry host as their hostname label,
	// which need not be one: judgePins settles node among them.
	candidates []string
	// pending are the StorageClasses of its claims not yet provisioned,
	// which must provision on the node it is pinned to.
	pending []*storagev1.StorageClass
	// affinity are the required node affinities of its bound volumes, which
	// a candidate must meet as a whole, not by its hostname alone.
	affinity []*corev1.NodeSelector
	// unmet says nodes carry host but none meets affinity.
	unmet bool
	// zoneOnly says the member is held to zone, though not to one node:
	// every node it can run on there is in that zone.
	zoneOnly bool
}

// persistentVolumes lists the PersistentVolumes once, for the members they pin
// and the StorageClass. ok is false when they could not be read.
func (s *haTopologyScan) persistentVolumes(ctx context.Context, client kubernetes.Interface) (
	pvs []corev1.PersistentVolume, ok bool) {
	if !s.volumesRead {
		s.volumesRead = true
		list, err := observe(ctx, func(c context.Context) (*corev1.PersistentVolumeList, error) {
			return client.CoreV1().PersistentVolumes().List(c, metav1.ListOptions{})
		})
		if s.volumesErr = err; err != nil {
			s.unreadable("PersistentVolumes", err)
		} else {
			s.volumes = list.Items
			slices.SortFunc(s.volumes, func(a, b corev1.PersistentVolume) int {
				return strings.Compare(a.Name, b.Name)
			})
		}
	}
	return s.volumes, s.volumesErr == nil
}

// memberPins returns, by service name, the members of each installed quorum
// service whose bound volume requires one node by kubernetes.io/hostname, as
// a node-local volume does. The claims of each namespace holding a service
// that claims volumes are listed once.
func (s *haTopologyScan) memberPins(ctx context.Context, client kubernetes.Interface,
	services []haWorkloadPlacement) map[string][]memberPin {
	claims := map[string]map[string]*corev1.PersistentVolumeClaim{}
	out := map[string][]memberPin{}
	for _, svc := range services {
		sts := svc.sts
		if sts == nil || len(sts.Spec.VolumeClaimTemplates) == 0 {
			continue
		}
		ns := sts.Namespace
		byName, read := claims[ns]
		if !read {
			list, err := observe(ctx, func(c context.Context) (*corev1.PersistentVolumeClaimList, error) {
				return client.CoreV1().PersistentVolumeClaims(ns).List(c, metav1.ListOptions{})
			})
			if err != nil {
				s.unreadable("PersistentVolumeClaims in "+ns, err)
			} else {
				byName = map[string]*corev1.PersistentVolumeClaim{}
				for i := range list.Items {
					byName[list.Items[i].Name] = &list.Items[i]
				}
			}
			claims[ns] = byName
		}
		start := 0
		if sts.Spec.Ordinals != nil {
			start = int(sts.Spec.Ordinals.Start)
		}
		for ordinal := start; ordinal < start+int(svc.replicas); ordinal++ {
			member := fmt.Sprintf("%s-%d", sts.Name, ordinal)
			if pin, found := s.pinOf(ctx, client, byName, sts.Spec.VolumeClaimTemplates, member); found {
				out[svc.name] = append(out[svc.name], pin)
			}
		}
	}
	return out
}

// pinOf is the pin of member's bound volumes, named after templates, that
// require one node each: every such volume must be on the node the member
// runs on, so volumes that require different nodes leave it none. A bound
// volume missing from the PersistentVolumes read is read again, since it may
// be newer; one still missing leaves the member unknown, not unpinned.
func (s *haTopologyScan) pinOf(ctx context.Context, client kubernetes.Interface,
	claims map[string]*corev1.PersistentVolumeClaim, templates []corev1.PersistentVolumeClaim, member string) (
	memberPin, bool) {
	var hosts []string
	var pending []*storagev1.StorageClass
	var affinity []*corev1.NodeSelector
	for _, tpl := range templates {
		pvc := claims[tpl.Name+"-"+member]
		if pvc == nil || pvc.Spec.VolumeName == "" {
			// Still to be provisioned, from its claim's class or, before the
			// claim exists, its template's.
			name := tpl.Spec.StorageClassName
			if pvc != nil {
				name = pvc.Spec.StorageClassName
			}
			if sc, _, known := s.claimClass(ctx, client, name, nil); known && sc != nil {
				pending = append(pending, sc)
			}
			continue
		}
		pv, ok := s.boundVolume(ctx, client, pvc)
		if !ok || pv == nil || !boundTo(pv, pvc) {
			continue
		}
		// Every bound volume's node affinity holds on the node the member
		// runs on, whether or not it names a hostname.
		if na := pv.Spec.NodeAffinity; na != nil && na.Required != nil {
			affinity = append(affinity, na.Required)
		}
		if host := pinnedHostname(pv); host != "" && !slices.Contains(hosts, host) {
			hosts = append(hosts, host)
		}
	}
	if len(hosts) == 0 {
		return memberPin{}, false
	}
	pin := memberPin{member: member, host: hosts[0], pending: pending, affinity: affinity}
	if len(hosts) > 1 {
		// Every bound volume must be on the node the member runs on, and a
		// node carries one hostname label.
		for _, host := range hosts {
			node := host
			if c := s.nodesNamed(host); len(c) > 0 {
				node = c[0]
			}
			pin.conflict = append(pin.conflict, node)
		}
		return pin, true
	}
	named := s.nodesNamed(hosts[0])
	// A candidate meets the whole of every bound volume's node affinity.
	for _, name := range named {
		if node := s.nodeObject(name); node != nil && meetsAll(affinity, node) {
			pin.candidates = append(pin.candidates, name)
		}
	}
	pin.unmet = len(named) > 0 && len(pin.candidates) == 0
	if len(pin.candidates) > 0 {
		pin.node = pin.candidates[0]
	}
	return pin, true
}

// meetsAll reports whether n meets every one of selectors: one of each one's
// terms.
func meetsAll(selectors []*corev1.NodeSelector, n *corev1.Node) bool {
	for _, sel := range selectors {
		if sel != nil && !slices.ContainsFunc(sel.NodeSelectorTerms, func(t corev1.NodeSelectorTerm) bool {
			return nodeSelectorTermMatches(&t, n)
		}) {
			return false
		}
	}
	return true
}

// admitsPending reports whether every class of p's claims still to be
// provisioned can provision on n.
func admitsPending(p memberPin, n *corev1.Node) bool {
	return !slices.ContainsFunc(p.pending, func(sc *storagev1.StorageClass) bool {
		return len(sc.AllowedTopologies) > 0 && !topologyAdmits(sc.AllowedTopologies, n)
	})
}

// boundVolume is the PersistentVolume pvc is bound to, read again once when
// the first read has not seen it. ok is false when the volumes cannot be read
// or it is still missing, which is recorded as unread.
func (s *haTopologyScan) boundVolume(ctx context.Context, client kubernetes.Interface,
	pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolume, bool) {
	find := func(pvs []corev1.PersistentVolume) *corev1.PersistentVolume {
		i := slices.IndexFunc(pvs, func(pv corev1.PersistentVolume) bool { return pv.Name == pvc.Spec.VolumeName })
		if i < 0 {
			return nil
		}
		return &pvs[i]
	}
	pvs, ok := s.persistentVolumes(ctx, client)
	if !ok {
		return nil, false
	}
	if pv := find(pvs); pv != nil {
		return pv, true
	}
	if !s.volumesReread {
		s.volumesReread, s.volumesRead = true, false
		if pvs, ok = s.persistentVolumes(ctx, client); !ok {
			return nil, false
		}
		if pv := find(pvs); pv != nil {
			return pv, true
		}
	}
	s.unreadable("PersistentVolume "+pvc.Spec.VolumeName+" of claim "+pvc.Namespace+"/"+pvc.Name,
		errors.New("bound but not found"))
	return nil, false
}

// boundTo reports whether pv is bound to pvc, and not to an earlier claim of
// the same name.
func boundTo(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) bool {
	ref := pv.Spec.ClaimRef
	return ref != nil && ref.Namespace == pvc.Namespace && ref.Name == pvc.Name && (ref.UID == "" || ref.UID == pvc.UID)
}

// pinnedHostname is the one kubernetes.io/hostname pv's required node affinity
// allows, as a node-local volume (local-path, local) sets it: every term names
// that one hostname. "" when it allows more nodes or names none.
func pinnedHostname(pv *corev1.PersistentVolume) string {
	na := pv.Spec.NodeAffinity
	if na == nil || na.Required == nil || len(na.Required.NodeSelectorTerms) == 0 {
		return ""
	}
	host := ""
	for _, t := range na.Required.NodeSelectorTerms {
		i := slices.IndexFunc(t.MatchExpressions, func(r corev1.NodeSelectorRequirement) bool {
			return r.Key == corev1.LabelHostname && r.Operator == corev1.NodeSelectorOpIn && len(r.Values) == 1
		})
		if i < 0 || (host != "" && t.MatchExpressions[i].Values[0] != host) {
			return ""
		}
		host = t.MatchExpressions[i].Values[0]
	}
	return host
}

// nodesNamed are the nodes whose kubernetes.io/hostname label is host, none
// when no node carries it: a node named host with another hostname label does
// not satisfy a volume that requires host, and the label need not be unique.
func (s *haTopologyScan) nodesNamed(host string) []string {
	var out []string
	for i := range s.nodes {
		if s.nodes[i].Labels[corev1.LabelHostname] == host {
			out = append(out, s.nodes[i].Name)
		}
	}
	return out
}

// settlePin settles which node p is pinned to among the nodes that carry its
// hostname: the one of them the service can run on, or the first when none
// is. ok is false when more than one is eligible, so the member is not held
// to a single node.
func (s *haTopologyScan) settlePin(p memberPin, eligible []*corev1.Node) (memberPin, bool) {
	if len(p.candidates) > 1 {
		var usable []string
		for _, c := range p.candidates {
			if slices.ContainsFunc(eligible, func(n *corev1.Node) bool { return n.Name == c }) {
				usable = append(usable, c)
			}
		}
		// Of those, the member can run only where its claims still to be
		// provisioned can be.
		provisionable := slices.DeleteFunc(slices.Clone(usable), func(c string) bool {
			n := s.nodeObject(c)
			return n == nil || !admitsPending(p, n)
		})
		switch {
		case len(usable) == 0:
		case len(provisionable) == 0:
			p.node = usable[0]
		case len(provisionable) == 1:
			p.node = provisionable[0]
		default:
			// Not held to one node, but held to their zone when they share
			// one, which the zone spread counts.
			zone := s.zoneOfNode(provisionable[0])
			if zone == "" || slices.ContainsFunc(provisionable, func(c string) bool { return s.zoneOfNode(c) != zone }) {
				return p, false
			}
			p.node, p.zone, p.zoneOnly = "", zone, true
			return p, true
		}
	}
	if p.node != "" {
		p.zone = s.zoneOfNode(p.node)
	}
	return p, true
}

// nodeObject is the node named name, nil when it is not in the cluster.
func (s *haTopologyScan) nodeObject(name string) *corev1.Node {
	for i := range s.nodes {
		if s.nodes[i].Name == name {
			return &s.nodes[i]
		}
	}
	return nil
}

// zoneOfNode is the zone label of the node named name, "" when it has none or
// is not in the cluster.
func (s *haTopologyScan) zoneOfNode(name string) string {
	for i := range s.nodes {
		if s.nodes[i].Name == name {
			return s.nodes[i].Labels[corev1.LabelTopologyZone]
		}
	}
	return ""
}

// judgePins judges a quorum service whose members' volumes pin them to nodes,
// each such member eligible only on its node: one pinned to a node the
// service cannot run on, cordoned, NotReady, gone or outside its placement,
// cannot run anywhere; two pinned to one node cannot keep one member per
// node; and pinned members that crowd a zone keep its zone spread from
// holding. Each is short of the mode, and the members so pinned also cannot be
// recreated elsewhere when their node fails.
func (s *haTopologyScan) judgePins(svc haWorkloadPlacement, pins []memberPin, eligible []*corev1.Node) {
	if len(pins) == 0 {
		return
	}
	short := false
	byNode, unresolved := map[string][]string{}, map[string][]string{}
	var placeable []memberPin
	var settled []memberPin
	for _, p := range pins {
		if p, held := s.settlePin(p, eligible); held {
			settled = append(settled, p)
		}
	}
	pins = settled
	for _, p := range pins {
		if node := s.nodeObject(p.node); node != nil && len(p.conflict) == 0 {
			for _, sc := range p.pending {
				if len(sc.AllowedTopologies) > 0 && !topologyAdmits(sc.AllowedTopologies, node) {
					s.finding(haFailsEnforced, haPinnedAdvice, "%s: a node-local volume pins member %s to node %s, "+
						"but its claim still to be provisioned uses StorageClass %s, whose allowedTopologies do not "+
						"admit that node, so it cannot run on any node; %s", svc.name, p.member, p.node, sc.Name,
						s.mode.asks(haFailsEnforced, "every member on a node it can run on"))
					short = true
				}
			}
		}
	}
	for _, p := range pins {
		if p.zoneOnly {
			placeable = append(placeable, p)
			continue
		}
		switch {
		case len(p.conflict) > 0:
			s.finding(haFailsEnforced, haPinnedAdvice, "%s: node-local volumes pin member %s to nodes %s at once, "+
				"so it cannot run on any node; %s", svc.name, p.member, joinAnd(p.conflict),
				s.mode.asks(haFailsEnforced, "every member on a node it can run on"))
			short = true
			continue
		case p.unmet:
			s.finding(haFailsEnforced, haPinnedAdvice, "%s: a node-local volume pins member %s to hostname %s, "+
				"but no node that carries it meets the rest of its volumes' node affinity, so it cannot run on any "+
				"node; %s", svc.name, p.member, p.host,
				s.mode.asks(haFailsEnforced, "every member on a node it can run on"))
			short = true
			continue
		case p.node == "":
			// No node carries the hostname: even a node named after it is
			// not the one the volume requires. Kept apart from node names,
			// which a hostname can equal.
			unresolved[p.host] = append(unresolved[p.host], p.member)
			continue
		}
		byNode[p.node] = append(byNode[p.node], p.member)
		if slices.ContainsFunc(eligible, func(n *corev1.Node) bool { return n.Name == p.node }) {
			placeable = append(placeable, p)
		}
	}
	for _, node := range slices.Sorted(maps.Keys(byNode)) {
		members := byNode[node]
		if why := s.pinUnusable(node, eligible, svc.placement); why != "" {
			pins, they := "a node-local volume pins", "it"
			if len(members) > 1 {
				pins, they = "node-local volumes pin", "they"
			}
			s.finding(haFailsEnforced, haPinnedAdvice, "%s: %s %s to node %s, which %s, so %s cannot run on any "+
				"node; %s", svc.name, pins, joinAnd(members), node, why, they,
				s.mode.asks(haFailsEnforced, "every member on a node it can run on"))
			short = true
			continue
		}
		if len(members) > 1 {
			s.finding(haFailsEnforced, haPinnedAdvice, "%s: node-local volumes pin members %s to node %s; %s",
				svc.name, joinAnd(members), node, s.mode.asks(haFailsEnforced, "one member per node"))
			short = true
		}
	}
	for _, host := range slices.Sorted(maps.Keys(unresolved)) {
		members := unresolved[host]
		pins, they := "a node-local volume pins", "it"
		if len(members) > 1 {
			pins, they = "node-local volumes pin", "they"
		}
		s.finding(haFailsEnforced, haPinnedAdvice, "%s: %s %s to hostname %s, which no node carries as its %s "+
			"label, so %s cannot run on any node; %s", svc.name, pins, joinAnd(members), host, corev1.LabelHostname, they,
			s.mode.asks(haFailsEnforced, "every member on a node it can run on"))
		short = true
	}
	if problem, crowded := pinnedZoneSkew(int(svc.replicas), placeable, eligible); problem != "" {
		ask := s.mode.asks(haFailsEnforced, "that spread")
		if s.mode == HAModeEnforced {
			ask += ", under which a member recreated in " + crowded + " cannot be placed"
		}
		s.finding(haFailsEnforced, haPinnedAdvice, "%s: %s; %s", svc.name, problem, ask)
		short = true
	}
	if !short {
		return
	}
	members := make([]string, len(pins))
	for i, p := range pins {
		members[i] = p.member
	}
	s.finding(haWarns, haPinnedAdvice, "%s: %s cannot be recreated on another node if their node fails: their "+
		"volumes are node-local", svc.name, joinAnd(members))
}

// pinUnusable says why node, which a node-local volume pins a member of a
// service of placement to, cannot take that member, or "" when it is one of
// the service's eligible nodes.
func (s *haTopologyScan) pinUnusable(node string, eligible []*corev1.Node, placement nodePlacement) string {
	if slices.ContainsFunc(eligible, func(n *corev1.Node) bool { return n.Name == node }) {
		return ""
	}
	for i := range s.nodes {
		if n := &s.nodes[i]; n.Name == node {
			if why := cmp.Or(nodeUnsupported(n), nodeIneligible(n)); why != "" {
				return "is not usable (" + why + ")"
			}
			return "its placement does not admit (" + placement.String() + ")"
		}
	}
	return "is not in the cluster"
}

// pinnedZoneSkew says how pins keep a quorum of n members from a zone spread
// of maxSkew 1 over the zones of the nodes it can run on and of the pinned
// nodes, and names the zones too crowded, or returns "". n members fit that
// spread only as lo or lo+1 per zone, lo+1 in n mod zones of them, and a zone
// holding more pinned members than that cannot shed them. A pinned node
// without a zone label leaves it unjudged: the zone findings cover it.
func pinnedZoneSkew(n int, pins []memberPin, eligible []*corev1.Node) (problem, crowded string) {
	counts := map[string]int{}
	for _, node := range eligible {
		if z := node.Labels[corev1.LabelTopologyZone]; z != "" {
			counts[z] = 0
		}
	}
	// A pinned node without a zone label is left out: the members pinned
	// to labelled nodes are fewer than all, so a zone they already crowd is
	// crowded whatever zone the rest are in.
	var known []memberPin
	for _, p := range pins {
		if p.zone != "" {
			known = append(known, p)
			counts[p.zone]++
		}
	}
	pins = known
	if len(counts) < 2 {
		return "", ""
	}
	lo, extra := n/len(counts), n%len(counts)
	hi := lo
	if extra > 0 {
		hi++
	}
	zones := slices.Sorted(maps.Keys(counts))
	var listed, over, above []string
	for _, z := range zones {
		listed = append(listed, fmt.Sprintf("%s %d", z, counts[z]))
		if counts[z] > hi {
			over = append(over, z)
		}
		if counts[z] > lo {
			above = append(above, z)
		}
	}
	if len(over) == 0 && len(above) <= extra {
		return "", ""
	}
	if len(over) == 0 {
		over = above
	}
	var placed []string
	for _, p := range pins {
		if p.zoneOnly {
			placed = append(placed, p.member+" in "+p.zone)
		} else {
			placed = append(placed, p.member+" on "+p.node)
		}
	}
	allowed := fmt.Sprintf("%d per zone", lo)
	if extra > 0 {
		allowed = fmt.Sprintf("%d or %d per zone, %d in at most %d zone(s)", lo, hi, hi, extra)
	}
	crowded = joinAnd(over)
	verb := "holds"
	if len(over) > 1 {
		verb = "hold"
	}
	return fmt.Sprintf("node-local volumes pin members per zone %s (%s); %s %s more than a zone spread of maxSkew 1 "+
		"allows for %d members over %d zones (%s)", strings.Join(listed, ", "), strings.Join(placed, ", "), crowded,
		verb, n, len(zones), allowed), crowded
}

// judgeLocalVolumes warns, under either mode, when class provisions node-local
// volumes, as its bound PersistentVolumes that require one node by
// kubernetes.io/hostname show, whatever its provisioner is named: such a
// volume cannot be attached on another node, so a quorum member on one cannot
// be recreated elsewhere when its node fails. Without such a volume nothing
// tells, and nothing is reported.
func (s *haTopologyScan) judgeLocalVolumes(ctx context.Context, client kubernetes.Interface,
	class *storagev1.StorageClass) {
	pvs, ok := s.persistentVolumes(ctx, client)
	if !ok {
		return
	}
	var local []string
	for i := range pvs {
		pv := &pvs[i]
		if pv.Spec.StorageClassName == class.Name && pv.Status.Phase == corev1.VolumeBound && pinnedHostname(pv) != "" {
			local = append(local, pv.Name)
		}
	}
	if len(local) == 0 {
		return
	}
	s.finding(haWarns, haLocalStorageAdvice, "StorageClass %s provisions node-local volumes: %d bound "+
		"PersistentVolume(s) of it (%s) each require one node by %s, so a volume cannot be attached on another node "+
		"and a quorum member whose node fails cannot be recreated elsewhere until that node returns", class.Name,
		len(local), nameList(local), corev1.LabelHostname)
}
