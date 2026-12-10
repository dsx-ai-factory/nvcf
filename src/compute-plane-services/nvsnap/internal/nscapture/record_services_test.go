// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"strings"
	"testing"
)

// completeRecord is a complete capture of namespace sr-a that depends on
// no namespace by any rule NamespaceDependence knows: a worker that reads
// its namespace from the service-account namespace file (which every pod
// mounts) and keeps backend.sr-a.svc in memory looks like this.
func completeRecord(t *testing.T, extra map[string]string) Record {
	t.Helper()
	c := DefaultConfig()
	p, err := c.Plan("sr-a", fnLabels, shapes[2].pods("sr-a", "1"), nil)
	if err != nil {
		t.Fatal(err)
	}
	r := Record{Key: RecordKey(p.Scope, 580), State: StateComplete, Scope: p.Scope, Slots: p.Slots(),
		Checkpoints: []string{"c0", "c1", "c2", "c3"}, Nodes: []string{"n0", "n1", "n2", "n3"},
		GPU: []bool{false, false, false, true}, Controllers: p.Controllers, Namespace: "sr-a", Edge: "held"}
	d := map[string]string{}
	r.Encode(d)
	for k, v := range extra {
		d[k] = v
	}
	got, ok, err := DecodeRecord(r.Key, d)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	return got
}

// A capture that did not record its namespace's Services cannot point
// their names at another namespace's: restored there, a worker that built
// backend.sr-a.svc from its service-account namespace file would send
// requests into the captured instance. It restores only into its own
// namespace, refused elsewhere by name, and is captured again under the
// current rule.
func TestRecordWithoutServicesRestoresOnlyIntoItsNamespace(t *testing.T) {
	r := completeRecord(t, nil)
	if ok, why := r.Restorable("sr-b"); ok || !strings.Contains(why, "Services") {
		t.Fatalf("a record without its namespace's Services restores elsewhere: %v %q", ok, why)
	}
	if ok, why := r.Restorable("sr-a"); !ok {
		t.Fatalf("its own namespace: %q", why)
	}
	d := map[string]string{}
	r.Encode(d)
	if !RecordedUnderOlderRule(d) {
		t.Fatal("a record without its namespace's Services is not captured again")
	}

	r = completeRecord(t, map[string]string{"services": "backend=10.96.0.10"})
	if ok, why := r.Restorable("sr-b"); !ok {
		t.Fatalf("a record with its Services: %q", why)
	}
	if len(r.Services) != 1 || r.Services[0] != "backend=10.96.0.10" {
		t.Fatalf("services %v", r.Services)
	}
	d = map[string]string{}
	r.Encode(d)
	if d["services"] != "backend=10.96.0.10" || RecordedUnderOlderRule(d) {
		t.Fatalf("encoded %q, older rule %v", d["services"], RecordedUnderOlderRule(d))
	}
	// A namespace with no Service records that it had none.
	r = completeRecord(t, map[string]string{"services": "none"})
	if ok, _ := r.Restorable("sr-b"); !ok || len(r.Services) != 0 {
		t.Fatalf("no Services: %v %v", ok, r.Services)
	}
}
