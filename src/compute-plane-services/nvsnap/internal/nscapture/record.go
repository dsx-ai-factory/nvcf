// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// SchemaVersion is the record schema namespace capture writes and reads.
// It reads no record without it (a v1 group record), and a v1 agent
// refuses a record that carries one it does not know.
const (
	SchemaVersion    = "2"
	SchemaVersionKey = "schemaVersion"
)

// Record states, the same strings the v1 group records use, so the
// agent's verification, retirement and history code reads them alike.
const (
	StateCapturing     = "capturing"
	StateVerifying     = "verifying"
	StateComplete      = "complete"
	StateFailed        = "failed"
	StateRestoreFailed = "restore-failed"
)

// RecordKeyPrefix starts every v2 record key: a v1 key (a hex hash) never
// does.
const RecordKeyPrefix = "ns2-"

// RecordKey is the record of a function version's namespace, under one
// driver major (0: none known). One function version deploys one pod set,
// so a namespace's scope names its capture; a namespace whose pods do not
// match its slots restores cold.
func RecordKey(scope string, driver int) string {
	sum := sha256.Sum256([]byte(scope + "\x00" + strconv.Itoa(driver)))
	return RecordKeyPrefix + hex.EncodeToString(sum[:8])
}

// Record is a namespace capture as its record ConfigMap holds it.
type Record struct {
	Key   string
	State string
	Scope string
	// Slots, Checkpoints, Nodes, Containers, GPU and Bundles are by
	// member, in slot order (Plan.Members).
	Slots       []Slot
	Checkpoints []string
	Nodes       []string
	Containers  []string
	GPU         []bool
	Bundles     []string
	// Controllers is each controller's member count, which its /scale
	// must match at restore.
	Controllers map[string]int
	// OrderedStart: captured, but no restore is offered.
	OrderedStart bool
	// Edge is "held" when the edge Services were found, else
	// "edge-unknown".
	Edge string
	// HoldMode is how the capture kept invocations away: HoldModeWorker
	// (every worker held) or HoldModeEdge (the edge hold fallback).
	HoldMode string
	// SourceNamespace is set while the record is being verified: only the
	// captured namespace restores from it then.
	SourceNamespace string
	// ServiceAddrs are the capture's single-backend Service addresses
	// (old cluster IP = old pod IP), kept so connections through them
	// restore to the member's new pod (criu_companion.go serviceAliases).
	ServiceAddrs string
	GPUShare     bool
	// BoundNamespace is set when a member's restored container names its
	// namespace (NamesNamespace): only that namespace restores from the
	// capture. BoundBy says where ("<pod>/<container>: <ENV>").
	BoundNamespace string
	BoundBy        string
	// Identity is, by member, the admission-identity annotations its pod
	// carried at capture (Config.IdentityAnnotations): what its
	// placeholder must carry (IdentityDrift).
	Identity []map[string]string
	// LeftOut are the members the capture left out (Config.LeaveOut):
	// not captured; a pod of their controllers starts fresh at restore.
	LeftOut []LeftOutMember
}

// LeftOutMember is a member a capture left out: its pod, its controller
// (Slot.ControllerKey) and why.
type LeftOutMember struct {
	Pod, Controller, Why string
}

// Encode writes the record's fields into d, a record ConfigMap's data.
func (r Record) Encode(d map[string]string) {
	d[SchemaVersionKey] = SchemaVersion
	d["state"] = r.State
	d["scope"] = r.Scope
	d["size"] = strconv.Itoa(len(r.Slots))
	for i, s := range r.Slots {
		d["slot."+strconv.Itoa(i)] = s.String()
		put(d, "checkpoint."+strconv.Itoa(i), at(r.Checkpoints, i))
		put(d, "node."+strconv.Itoa(i), at(r.Nodes, i))
		put(d, "container."+strconv.Itoa(i), at(r.Containers, i))
		put(d, "bundle."+strconv.Itoa(i), at(r.Bundles, i))
		if i < len(r.Identity) && len(r.Identity[i]) > 0 {
			b, _ := json.Marshal(r.Identity[i])
			d["identity."+strconv.Itoa(i)] = string(b)
		}
		if i < len(r.GPU) && !r.GPU[i] {
			d["companion."+strconv.Itoa(i)] = "true"
		}
	}
	ctrl := make([]string, 0, len(r.Controllers))
	for k, n := range r.Controllers {
		ctrl = append(ctrl, k+"="+strconv.Itoa(n))
	}
	sort.Strings(ctrl)
	put(d, "controllers", strings.Join(ctrl, ","))
	if r.OrderedStart {
		d["orderedStart"] = "true"
	}
	put(d, "edge", r.Edge)
	put(d, "holdMode", r.HoldMode)
	put(d, "sourceNamespace", r.SourceNamespace)
	put(d, "serviceAddrs", r.ServiceAddrs)
	put(d, "boundNamespace", r.BoundNamespace)
	put(d, "boundBy", r.BoundBy)
	if r.GPUShare {
		d["gpushare"] = "true"
	}
	for i, l := range r.LeftOut {
		n := strconv.Itoa(i)
		d["leftOut."+n+".pod"], d["leftOut."+n+".controller"], d["leftOut."+n+".why"] = l.Pod, l.Controller, l.Why
	}
}

// LeftOutController reports whether controller (Slot.ControllerKey) is
// one the capture left out (LeftOut), and why.
func (r Record) LeftOutController(controller string) (why string, ok bool) {
	for _, l := range r.LeftOut {
		if l.Controller == controller {
			return l.Why, true
		}
	}
	return "", false
}

func put(d map[string]string, k, v string) {
	if v != "" {
		d[k] = v
	}
}

func at(s []string, i int) string {
	if i < len(s) {
		return s[i]
	}
	return ""
}

// DecodeRecord reads a v2 record. ok is false for any other record (a v1
// group record, or one of a schema this agent does not know).
func DecodeRecord(key string, d map[string]string) (Record, bool, error) {
	if d[SchemaVersionKey] != SchemaVersion {
		return Record{}, false, nil
	}
	n, err := strconv.Atoi(d["size"])
	if err != nil || n < 1 {
		return Record{}, true, fmt.Errorf("record %s: size %q", key, d["size"])
	}
	r := Record{Key: key, State: d["state"], Scope: d["scope"], OrderedStart: d["orderedStart"] == "true",
		Edge: d["edge"], SourceNamespace: d["sourceNamespace"], ServiceAddrs: d["serviceAddrs"], GPUShare: d["gpushare"] == "true",
		BoundNamespace: d["boundNamespace"], BoundBy: d["boundBy"], HoldMode: d["holdMode"],
		Controllers: map[string]int{}}
	for i := 0; i < n; i++ {
		s, err := ParseSlot(d["slot."+strconv.Itoa(i)])
		if err != nil {
			return Record{}, true, fmt.Errorf("record %s: %w", key, err)
		}
		r.Slots = append(r.Slots, s)
		r.Checkpoints = append(r.Checkpoints, d["checkpoint."+strconv.Itoa(i)])
		r.Nodes = append(r.Nodes, d["node."+strconv.Itoa(i)])
		r.Containers = append(r.Containers, d["container."+strconv.Itoa(i)])
		r.Bundles = append(r.Bundles, d["bundle."+strconv.Itoa(i)])
		r.GPU = append(r.GPU, d["companion."+strconv.Itoa(i)] != "true")
		var id map[string]string
		if v := d["identity."+strconv.Itoa(i)]; v != "" {
			if err := json.Unmarshal([]byte(v), &id); err != nil {
				return Record{}, true, fmt.Errorf("record %s: identity.%d: %w", key, i, err)
			}
		}
		r.Identity = append(r.Identity, id)
	}
	for i := 0; ; i++ {
		n := strconv.Itoa(i)
		k := d["leftOut."+n+".controller"]
		if k == "" {
			break
		}
		r.LeftOut = append(r.LeftOut, LeftOutMember{Pod: d["leftOut."+n+".pod"], Controller: k, Why: d["leftOut."+n+".why"]})
	}
	for _, f := range SplitList(d["controllers"]) {
		k, v, ok := strings.Cut(f, "=")
		c, err := strconv.Atoi(v)
		if !ok || err != nil {
			return Record{}, true, fmt.Errorf("record %s: controllers %q", key, d["controllers"])
		}
		r.Controllers[k] = c
	}
	return r, true, nil
}

// Restorable reports whether a pod of namespace ns may restore from r:
// the capture is complete, or being verified by its own namespace, every
// member has a checkpoint, and its namespace did not start in order.
func (r Record) Restorable(ns string) (bool, string) {
	switch {
	case r.OrderedStart:
		return false, "ordered-start: the namespace's pods start in order; captured, not restored"
	case r.BoundNamespace != "" && r.BoundNamespace != ns:
		return false, "the capture's pods name their namespace " + r.BoundNamespace + " (" + r.BoundBy + "), a name a restore elsewhere could not resolve; it restores only there"
	case r.State == StateComplete:
	case r.State == StateVerifying && r.SourceNamespace == ns:
	case r.State == StateVerifying:
		return false, "the capture is being verified by its own namespace"
	default:
		return false, "the capture is " + r.State
	}
	for i, id := range r.Checkpoints {
		if id == "" {
			return false, fmt.Sprintf("member %d has no checkpoint", i)
		}
	}
	return true, ""
}

// IdentityDrift says why placeholders (by slot, Placeholders) do not carry
// their members' admission identity as the capture recorded it, "" when
// they do. A placeholder that lacks a recorded annotation is drift in any
// namespace: a container that starts cold in it would not read what the
// captured one read (a sidecar that sets its registration namespace from
// one, say), and the restored member would register apart from its
// instance. In the verify restore (ns is the record's source namespace),
// a different value of an annotation in byValue (Config.IdentityValues) is
// drift too: the same controller recreates the same pod there. Elsewhere a
// value may differ with the namespace.
func IdentityDrift(rec Record, ns string, byValue []string, placeholders []*corev1.Pod) string {
	verify := rec.State == StateVerifying && rec.SourceNamespace == ns
	compared := map[string]bool{}
	for _, k := range byValue {
		compared[k] = true
	}
	for i, p := range placeholders {
		if i >= len(rec.Identity) || p == nil {
			continue
		}
		keys := make([]string, 0, len(rec.Identity[i]))
		for k := range rec.Identity[i] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			want := rec.Identity[i][k]
			got, ok := p.Annotations[k]
			switch {
			case !ok:
				return fmt.Sprintf("placeholder %s of slot %d lacks %s, which its captured member carried (%q): it would not start as the captured member did", p.Name, i, k, want)
			case verify && compared[k] && got != want:
				return fmt.Sprintf("placeholder %s of slot %d has %s=%q, its captured member had %q", p.Name, i, k, got, want)
			}
		}
	}
	return ""
}
