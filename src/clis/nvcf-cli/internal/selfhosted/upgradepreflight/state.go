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

package upgradepreflight

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
)

// --- installed version ---

func (e *Env) readReceipt(ctx context.Context) (string, error) {
	// Selection and installed-version must use the same observation.
	if e.receiptVersion != "" {
		return e.receiptVersion, nil
	}
	loc := e.Loc.Receipt
	var cm kube.Object
	err := e.Control.Read(ctx, &cm, "configmaps", loc.Namespace, loc.ConfigMap, "")
	if err != nil {
		return "", fmt.Errorf("the upgrade receipt could not be read: %s", shortErr(err))
	}
	version := strings.TrimSpace(cm.Data[loc.Key])
	if version == "" {
		return "", fmt.Errorf("no upgrade receipt %s/%s; the installed Self-Managed version cannot be identified", loc.Namespace, loc.ConfigMap)
	}
	e.receiptVersion = version
	return version, nil
}

// SelectRules runs before the password prompt. If no path can be selected,
// installed-version is the only result and the caller can still save a report.
func (e *Env) SelectRules(ctx context.Context, rep *report.Report) bool {
	if e.ruleIndex == nil {
		return true
	}
	version, err := e.readReceipt(ctx)
	if choice, ok := e.ruleIndex[version]; ok && err == nil {
		e.useRules(choice, rep)
		return true
	}
	result := report.Result{ID: "installed-version", Group: GroupState}
	if err != nil {
		result.Status = report.Unknown
		result.Summary = err.Error()
		result.Remedy = receiptRemedy
	} else {
		result.Status = report.Failed
		result.Summary = fmt.Sprintf("no indexed upgrade from Self-Managed %s to NVCF %s", version, rep.Target)
		result.Remedy = "Stop. Check the supported starting releases in the upgrade guide."
		rep.Installed = map[string]string{"control-plane": "Self-Managed " + version}
		loc := e.Loc.Receipt
		rep.Sources = map[string]string{"control-plane": loc.Namespace + "/" + loc.ConfigMap + "." + loc.Key}
	}
	rep.Results = []report.Result{with(result, result.Summary)}
	for _, check := range All() {
		if check.ID != result.ID {
			rep.Skipped = append(rep.Skipped, report.Skipped{ID: check.ID, Reason: "no upgrade rules selected"})
		}
	}
	return false
}

func installedVersion(ctx context.Context, e *Env) report.Result {
	loc := e.Loc.Receipt
	version, err := e.readReceipt(ctx)
	if err != nil {
		return e.res("installed-version", GroupState, report.Unknown, "%v", err)
	}
	e.Installed["control-plane"] = "Self-Managed " + version
	for _, src := range e.Rules.Sources {
		if src.ControlPlane != version {
			continue
		}
		e.Installed["umbrella"] = "NVCF " + src.Umbrella
		// The settings comparison reads the old package, so it must be the one in use.
		if e.OldControlStack != "" {
			old, err := readVersion(e.OldControlStack)
			if err != nil || old == "" {
				return e.res("installed-version", GroupState, report.Unknown, "cannot verify the old control-plane package: VERSION is missing, unreadable or empty")
			}
			if old != version {
				res := e.res("installed-version", GroupState, report.Failed,
					"the cluster records Self-Managed %s but --old-control-plane-stack is the %s package", version, old)
				res.Remedy = "Point --old-control-plane-stack at the package this installation was deployed from; the settings comparison depends on it."
				return res
			}
		}
		e.oldStackVerified = e.OldControlStack != ""
		return with(e.res("installed-version", GroupState, report.Satisfied,
			"Self-Managed %s (NVCF %s) can upgrade to NVCF %s", version, src.Umbrella, e.Rules.Target),
			fmt.Sprintf("%s/%s.%s = %s", loc.Namespace, loc.ConfigMap, loc.Key, version))
	}
	res := e.res("installed-version", GroupState, report.Failed, "Self-Managed %s cannot start the upgrade described by these rules for NVCF %s", version, e.Rules.Target)
	res.Remedy = strings.TrimSpace(e.Rules.DefaultAdvice)
	for _, other := range e.Rules.Elsewhere {
		if other.ControlPlane == version {
			res.Remedy = other.Advice
		}
	}
	return res
}

// --- Helm releases and pods ---

type helmReleases struct {
	err    error
	status map[string]string // namespace/name -> status of the latest revision
	names  map[string]bool
	count  int
}

// helmReleaseRecords reads Helm's release records. Helm stores them as
// Secrets by default and as ConfigMaps with HELM_DRIVER=configmap.
func (e *Env) helmReleaseRecords(ctx context.Context) *helmReleases {
	if e.helm != nil {
		return e.helm
	}
	h := &helmReleases{status: map[string]string{}, names: map[string]bool{}}
	e.helm = h
	version := map[string]int{}
	for _, kind := range []string{"secrets", "configmaps"} {
		var l kube.List
		if err := e.Control.Read(ctx, &l, kind, "", "", "owner=helm"); err != nil {
			h.err = err
			return h
		}
		for _, s := range l.Items {
			name := s.Metadata.Labels["name"]
			key := s.Metadata.Namespace + "/" + name
			v, parseErr := strconv.Atoi(s.Metadata.Labels["version"])
			if parseErr != nil || name == "" || s.Metadata.Labels["status"] == "" {
				h.err = fmt.Errorf("incomplete Helm metadata")
				return h
			}
			if cur, ok := version[key]; !ok || v > cur {
				version[key], h.status[key] = v, s.Metadata.Labels["status"]
			}
			h.names[name] = true
		}
	}
	h.count = len(h.status)
	return h
}

func releasesDeployed(ctx context.Context, e *Env) report.Result {
	h := e.helmReleaseRecords(ctx)
	if h.err != nil {
		return e.res("releases-deployed", GroupState, report.Unknown, "Helm release records could not be listed: %v", shortErr(h.err))
	}
	if h.count == 0 {
		return e.res("releases-deployed", GroupState, report.Unknown, "no Helm release records found")
	}
	var bad []string
	for k, st := range h.status {
		if st != "deployed" {
			bad = append(bad, fmt.Sprintf("%s is %s", k, st))
		}
	}
	sort.Strings(bad)
	if len(bad) > 0 {
		return with(e.res("releases-deployed", GroupState, report.Failed, "%d of %d releases are not deployed", len(bad), h.count), bad...)
	}
	return e.res("releases-deployed", GroupState, report.Satisfied, "%d releases deployed", h.count)
}

type podStatus struct {
	Phase      string           `json:"phase"`
	Conditions []kube.Condition `json:"conditions"`
}

func readyCondition(conditions []kube.Condition) report.Status {
	for _, c := range conditions {
		if c.Type != "Ready" {
			continue
		}
		switch c.Status {
		case "True":
			return report.Satisfied
		case "False", "NotReady":
			return report.Failed
		}
	}
	return report.Unknown
}

func podsReady(ctx context.Context, e *Env) report.Result {
	namespaces := append([]string{}, e.Rules.Namespaces...)
	h := e.helmReleaseRecords(ctx)
	if h.err == nil {
		for _, o := range e.Rules.OptionalNamespaces {
			if h.names[o.Release] {
				namespaces = append(namespaces, o.Namespace)
			}
		}
	}
	st := report.Satisfied
	var problems []string
	nodes := e.nodes(ctx)
	switch {
	case nodes.err != nil:
		st = report.Unknown
		problems = append(problems, "control-plane nodes could not be listed: "+shortErr(nodes.err))
	case len(nodes.items) == 0:
		st = report.Unknown
		problems = append(problems, "no control-plane nodes found")
	default:
		for _, n := range nodes.items {
			switch n.ready {
			case report.Failed:
				st = report.Failed
				problems = append(problems, "control-plane node "+n.name+" is not Ready")
			case report.Unknown:
				st = worst(st, report.Unknown)
				problems = append(problems, "missing Ready status for control-plane node "+n.name)
			}
		}
	}
	if (h.err != nil || h.count == 0) && len(e.Rules.OptionalNamespaces) > 0 {
		st = worst(st, report.Unknown)
		problems = append(problems, "cannot determine optional namespaces from Helm metadata")
	}
	total := 0
	for _, ns := range namespaces {
		var l kube.List
		if err := e.Control.Read(ctx, &l, "pods", ns, "", ""); err != nil {
			problems = append(problems, fmt.Sprintf("%s: pods could not be listed: %v", ns, shortErr(err)))
			st = worst(st, report.Unknown)
			continue
		}
		if len(l.Items) == 0 {
			problems = append(problems, ns+": no pods")
			st = worst(st, report.Unknown)
			continue
		}
		total += len(l.Items)
		var bad []string
		for _, p := range l.Items {
			var ps podStatus
			if json.Unmarshal(p.Status, &ps) != nil || ps.Phase == "" {
				st = worst(st, report.Unknown)
				problems = append(problems, ns+": missing pod status")
				continue
			}
			ready := readyCondition(ps.Conditions)
			switch {
			case p.Metadata.DeletionTimestamp != nil, ps.Phase == "Pending", ps.Phase == "Failed":
				bad = append(bad, p.Metadata.Name)
			case ps.Phase == "Succeeded":
				continue
			case ready == report.Failed:
				bad = append(bad, p.Metadata.Name)
			case ps.Phase != "Running" || ready == report.Unknown:
				st = worst(st, report.Unknown)
				problems = append(problems, ns+": missing Ready status for pod "+p.Metadata.Name)
			}
		}
		if len(bad) > 0 {
			problems = append(problems, fmt.Sprintf("%s: not ready: %s", ns, strings.Join(bad, ", ")))
			st = worst(st, report.Failed)
		}
	}
	if st != report.Satisfied {
		return with(e.res("pods-ready", GroupState, st, "control-plane readiness could not be confirmed"), problems...)
	}
	return e.res("pods-ready", GroupState, st, "%d pods ready in %d namespaces, %d nodes Ready", total, len(namespaces), len(nodes.items))
}

func worst(a, b report.Status) report.Status {
	rank := map[report.Status]int{report.Satisfied: 0, report.Unknown: 1, report.Failed: 2}
	if rank[b] > rank[a] {
		return b
	}
	return a
}

// runningPods returns the Running pods that match the selector and have the
// container, sorted so StatefulSet members come in ordinal order.
func runningPods(ctx context.Context, c kube.Reader, ns, selector, container string) ([]string, error) {
	var l kube.List
	if err := c.Read(ctx, &l, "pods", ns, "", selector); err != nil {
		return nil, err
	}
	var out []string
	var gap error
	for _, p := range l.Items {
		var spec struct {
			Containers []struct {
				Name string `json:"name"`
			} `json:"containers"`
		}
		var ps podStatus
		if json.Unmarshal(p.Spec, &spec) != nil || json.Unmarshal(p.Status, &ps) != nil {
			gap = fmt.Errorf("cannot decode pod information")
			continue
		}
		has := container == ""
		for _, ct := range spec.Containers {
			has = has || ct.Name == container
		}
		if has && (ps.Phase != "Running" || p.Metadata.DeletionTimestamp != nil) {
			gap = fmt.Errorf("%s is not running", p.Metadata.Name)
			continue
		}
		if has {
			out = append(out, p.Metadata.Name)
		}
	}
	sort.Strings(out)
	return out, gap
}

// --- Cassandra ---

var nodetoolLine = regexp.MustCompile(`^([UD][NLJM])\s+\S+\s+.*\s([0-9a-f]{8}-[0-9a-f-]{27})\s`)

func (e *Env) cassandraPods(ctx context.Context) ([]string, error) {
	l := e.Loc.Cassandra
	pods, err := runningPods(ctx, e.Control, l.Namespace, l.Selector, l.Container)
	if err == nil && len(pods) == 0 {
		err = fmt.Errorf("no running Cassandra pod in %s", l.Namespace)
	}
	return pods, err
}

func cassandraMembersUp(ctx context.Context, e *Env) report.Result {
	pods, err := e.cassandraPods(ctx)
	if err != nil {
		return e.res("cassandra-members-up", GroupState, report.Unknown, "%v", shortErr(err))
	}
	l := e.Loc.Cassandra
	out, err := e.Control.Members(kube.Pod{Context: ctx, Namespace: l.Namespace, Name: pods[0], Container: l.Container})
	if err != nil {
		return e.res("cassandra-members-up", GroupState, report.Unknown, "nodetool status failed: %v", shortErr(err))
	}
	var down []string
	members := 0
	sc := bufio.NewScanner(strings.NewReader(string(out)))
	for sc.Scan() {
		if m := nodetoolLine.FindStringSubmatch(sc.Text() + " "); m != nil {
			members++
			if m[1] != "UN" {
				down = append(down, m[1]+" "+m[2])
			}
		}
	}
	if len(down) > 0 {
		count := len(down)
		if sc.Err() != nil || members < len(pods) {
			down = append(down, fmt.Sprintf("incomplete nodetool status for %d pods", len(pods)))
		}
		return with(e.res("cassandra-members-up", GroupState, report.Failed, "%d of %d Cassandra members are not UN", count, members), down...)
	}
	switch {
	case sc.Err() != nil || members > 0 && members < len(pods):
		return e.res("cassandra-members-up", GroupState, report.Unknown, "incomplete nodetool status for %d pods", len(pods))
	case members == 0:
		return e.res("cassandra-members-up", GroupState, report.Unknown, "nodetool status listed no members")
	}
	return e.res("cassandra-members-up", GroupState, report.Satisfied, "%d of %d Cassandra members UN", members, members)
}

func (e *Env) cql(ctx context.Context, pod, table string) ([]byte, error) {
	l := e.Loc.Cassandra
	return e.Control.Ledger(kube.Pod{Context: ctx, Namespace: l.Namespace, Name: pod, Container: l.Container}, table, l.AdminUser, e.CassandraPassword)
}

// loginRefused matches what cqlsh prints when Cassandra rejects the
// credentials.
var loginRefused = regexp.MustCompile(`(?i)bad credentials|AuthenticationFailed`)

var (
	identRow  = regexp.MustCompile("^[a-z][a-z0-9_]*$")
	ledgerRow = regexp.MustCompile("^([0-9]+) *[|] *(True|False)$")
	rowCount  = regexp.MustCompile("^[(]([0-9]+) rows?[)]$")
)

// cqlRows retains usable rows even if the result was truncated. A dirty
// row is evidence of a failure even when other rows cannot be verified.
func cqlRows(out []byte, pattern *regexp.Regexp) ([][]string, bool) {
	var rows [][]string
	count := -1
	valid := true
	started := false
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// cqlsh can print a local history directory warning on stdout
		// before the column header. Only ignore warnings in that preamble.
		if !started && strings.HasPrefix(line, "Warning:") {
			continue
		}
		started = true
		if count != -1 {
			valid = false
		}
		if m := rowCount.FindStringSubmatch(line); m != nil {
			count, _ = strconv.Atoi(m[1])
			continue
		}
		if line == "table_name" || strings.Join(strings.Fields(line), "") == "version|dirty" || strings.Trim(line, "-+") == "" {
			continue
		}
		if m := pattern.FindStringSubmatch(line); m != nil {
			rows = append(rows, m)
		} else {
			valid = false
		}
	}
	return rows, valid && count == len(rows)
}

func migrationLedgerClean(ctx context.Context, e *Env) report.Result {
	const id = "migration-ledger-clean"
	if len(e.CassandraPassword) == 0 {
		note := e.CassandraPasswordNote
		if note == "" {
			note = "no Cassandra administrator password was given"
		}
		return e.res(id, GroupState, report.Unknown, "%s; the ledger was not read", note)
	}
	pods, err := e.cassandraPods(ctx)
	if err != nil {
		return e.res(id, GroupState, report.Unknown, "%v", shortErr(err))
	}
	out, err := e.cql(ctx, pods[0], "")
	if err != nil {
		if loginRefused.MatchString(err.Error()) {
			return e.res(id, GroupState, report.Unknown, "Cassandra refused the administrator login, so the ledger was not read; check the password and run the preflight again")
		}
		return e.res(id, GroupState, report.Unknown, "the ledger tables could not be listed: %v", shortErr(err))
	}
	tables, complete := cqlRows(out, identRow)
	var issues findings
	if !complete || len(tables) == 0 {
		issues.missing("the schema_migrations table list is incomplete (%d readable names)", len(tables))
	}
	seen := map[string]bool{}
	for _, table := range tables {
		t := table[0]
		if seen[t] {
			issues.missing("duplicate ledger table %s", t)
			continue
		}
		seen[t] = true
		raw, err := e.cql(ctx, pods[0], t)
		if err != nil {
			issues.missing("ledger %s could not be read: %v", t, shortErr(err))
			continue
		}
		rows, ok := cqlRows(raw, ledgerRow)
		if !ok || len(rows) != 1 {
			issues.missing("ledger %s: expected one complete row, parsed %d", t, len(rows))
		}
		for _, row := range rows {
			// The guide compares these lines with the ledger after Cassandra expansion.
			issues.observed("%s: %s|%s", t, row[1], row[2])
			if row[2] == "True" {
				issues.failed("migration ledger %s is dirty", t)
			}
		}
	}
	return issues.result(e, id, GroupState, "%d migration ledgers have a version and are not dirty", len(tables))
}

// --- OpenBao ---

type baoStatus struct {
	Initialized   *bool  `json:"initialized"`
	Sealed        *bool  `json:"sealed"`
	ClusterID     string `json:"cluster_id"`
	Version       string `json:"version"`
	IsSelf        *bool  `json:"is_self"`
	LeaderAddress string `json:"leader_address"`
}

func openbaoHealthy(ctx context.Context, e *Env) report.Result {
	const id = "openbao-healthy"
	l := e.Loc.OpenBao
	pods, err := runningPods(ctx, e.Control, l.Namespace, l.Selector, l.Container)
	if err != nil {
		return e.res(id, GroupState, report.Unknown, "OpenBao pods could not be listed: %v", shortErr(err))
	}
	if len(pods) == 0 {
		return e.res(id, GroupState, report.Unknown, "no running OpenBao server pod in %s", l.Namespace)
	}
	ids := map[string]bool{}
	active := 0
	var issues findings
	for _, p := range pods {
		// bao status exits 2 when sealed but still prints its status.
		raw, err := e.Control.Bao(kube.Pod{Context: ctx, Namespace: l.Namespace, Name: p, Container: l.Container}, l.Address)
		var st baoStatus
		if jerr := json.Unmarshal(raw, &st); jerr != nil {
			if err == nil {
				err = jerr
			}
			issues.missing("%s: status could not be read: %v", p, shortErr(err))
			continue
		}
		if st.Initialized != nil && !*st.Initialized || st.Sealed != nil && *st.Sealed {
			issues.failed("%s is sealed or not initialized", p)
			continue
		}
		if st.Initialized == nil || st.Sealed == nil {
			issues.missing("%s: incomplete OpenBao status", p)
		}
		if st.ClusterID == "" {
			issues.missing("%s: no OpenBao cluster ID", p)
		} else {
			ids[st.ClusterID] = true
		}
		// Standby members can omit is_self but report the active address.
		if st.IsSelf == nil && st.LeaderAddress == "" {
			issues.missing("%s: missing OpenBao leadership status", p)
			continue
		}
		leader := st.IsSelf != nil && *st.IsSelf
		issues.observed("%s: version %s, active %v", p, st.Version, leader)
		if leader {
			active++
		}
	}
	if len(ids) > 1 {
		issues.failed("%d different cluster IDs", len(ids))
	}
	// Sequential reads can span a leadership change.
	if active > 1 {
		issues.missing("%d members reported active at different times; repeat the check after leadership stabilizes", active)
	} else if active == 0 && len(issues.gaps) == 0 {
		issues.failed("%d active members, expected 1", active)
	}
	if min := e.Rules.OpenBao.MinMembers; min > 0 && len(pods) < min {
		issues.failed("%d member; the guide does not cover fewer than %d", len(pods), min)
	}
	return issues.result(e, id, GroupState, "%d members unsealed, one active, one cluster ID", len(pods))
}

// --- HA capacity ---

type node struct {
	name        string
	ready       report.Status
	cordoned    bool
	missingSpec bool
	zone        string
}

type nodeList struct {
	items []node
	err   error
}

// Capacity and readiness must use the same control-plane snapshot.
func (e *Env) nodes(ctx context.Context) *nodeList {
	if e.controlNodes == nil {
		e.controlNodes = readNodes(ctx, e.Control)
	}
	return e.controlNodes
}

func readNodes(ctx context.Context, c kube.Reader) *nodeList {
	var l kube.List
	if err := c.Read(ctx, &l, "nodes", "", "", ""); err != nil {
		return &nodeList{err: err}
	}
	out := &nodeList{}
	for _, item := range l.Items {
		var spec struct{ Unschedulable bool }
		var st struct{ Conditions []kube.Condition }
		n := node{name: item.Metadata.Name, zone: item.Metadata.Labels["topology.kubernetes.io/zone"], ready: report.Unknown}
		n.missingSpec = json.Unmarshal(item.Spec, &spec) != nil
		n.cordoned = spec.Unschedulable
		if json.Unmarshal(item.Status, &st) == nil {
			n.ready = readyCondition(st.Conditions)
		}
		out.items = append(out.items, n)
	}
	return out
}

func haCapacity(ctx context.Context, e *Env) ([]report.Result, string) {
	const id = "ha-capacity"
	mode, err := e.haMode()
	if err != nil {
		return []report.Result{e.res(id, GroupConfig, report.Unknown, "%v", err)}, ""
	}
	if mode == "none" {
		return nil, "highAvailability.mode is none; no extra capacity is needed"
	}
	snapshot := e.nodes(ctx)
	nodes, total, err := snapshot.items, len(snapshot.items), snapshot.err
	if err != nil {
		return []report.Result{e.res(id, GroupConfig, report.Unknown, "nodes could not be listed: %v", shortErr(err))}, ""
	}
	if total == 0 {
		return []report.Result{e.res(id, GroupConfig, report.Unknown, "no nodes found")}, ""
	}
	ready, zones, unlabeled, unknown := 0, map[string]bool{}, 0, 0
	for _, n := range nodes {
		if n.cordoned || n.ready == report.Failed {
			continue
		}
		if n.ready == report.Unknown || n.missingSpec {
			unknown++
			continue
		}
		ready++
		if n.zone == "" {
			unlabeled++
		} else {
			zones[n.zone] = true
		}
	}
	var problems []string
	if ready+unknown < e.Rules.HA.MinNodes {
		problems = append(problems, fmt.Sprintf("%d of %d nodes are Ready and schedulable; %s needs at least %d", ready, total, mode, e.Rules.HA.MinNodes))
	}
	if mode == "enforced" {
		if len(zones)+unknown < e.Rules.HA.MinZones {
			problems = append(problems, fmt.Sprintf("schedulable nodes cover %d zones; enforced needs %d", len(zones), e.Rules.HA.MinZones))
		}
		if unlabeled > 0 {
			problems = append(problems, fmt.Sprintf("%d schedulable nodes have no topology.kubernetes.io/zone label", unlabeled))
		}
		bad, err := e.immediateBindingClasses(ctx)
		for _, sc := range bad {
			problems = append(problems, "StorageClass "+sc+" does not use WaitForFirstConsumer binding")
		}
		if err != nil {
			if len(problems) == 0 {
				return []report.Result{e.res(id, GroupConfig, report.Unknown, "StorageClasses could not be read: %v", shortErr(err))}, ""
			}
			problems = append(problems, "StorageClasses could not be read: "+shortErr(err))
		}
	}
	if len(problems) > 0 {
		return []report.Result{with(e.res(id, GroupConfig, report.Failed, "the cluster does not meet the needs of mode %s", mode), problems...)}, ""
	}
	if unknown > 0 {
		return []report.Result{e.res(id, GroupConfig, report.Unknown, "missing node readiness or scheduling evidence for %d nodes", unknown)}, ""
	}
	return []report.Result{e.res(id, GroupConfig, report.Satisfied, "%d schedulable nodes in %d zones meet mode %s", ready, len(zones), mode)}, ""
}

// immediateBindingClasses returns the StorageClasses used by the Cassandra,
// NATS and OpenBao volumes that do not bind on first consumer.
func (e *Env) immediateBindingClasses(ctx context.Context) ([]string, error) {
	used := map[string]bool{}
	for _, ns := range []string{e.Loc.Cassandra.Namespace, e.Loc.NATS.Namespace, e.Loc.OpenBao.Namespace} {
		var l kube.List
		if err := e.Control.Read(ctx, &l, "persistentvolumeclaims", ns, "", ""); err != nil {
			return nil, err
		}
		for _, pvc := range l.Items {
			var spec struct {
				StorageClassName string `json:"storageClassName"`
			}
			if json.Unmarshal(pvc.Spec, &spec) != nil {
				return nil, fmt.Errorf("invalid volume claim")
			}
			if spec.StorageClassName != "" {
				used[spec.StorageClassName] = true
			}
		}
	}
	var raw struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			VolumeBindingMode string `json:"volumeBindingMode"`
		} `json:"items"`
	}
	if err := e.Control.Read(ctx, &raw, "storageclasses", "", "", ""); err != nil {
		return nil, err
	}
	var bad []string
	for _, sc := range raw.Items {
		if !used[sc.Metadata.Name] {
			continue
		}
		delete(used, sc.Metadata.Name)
		if sc.VolumeBindingMode != "WaitForFirstConsumer" {
			bad = append(bad, sc.Metadata.Name)
		}
	}
	sort.Strings(bad)
	if len(used) > 0 {
		return bad, fmt.Errorf("a volume references an unknown StorageClass")
	}
	return bad, nil
}
