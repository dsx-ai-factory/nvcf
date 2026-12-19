// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
)

// A name the restore's own block would give two addresses (a pod alias
// and a Service alias that became one name) is a collision: a resolver
// takes the first line. The same address twice is not, nor an IPv4
// and an IPv6 address.
func TestWithHostAliasesRefusesANameTheBlockGivesTwoAddresses(t *testing.T) {
	hosts := []byte("127.0.0.1\tlocalhost\n")
	_, err := withHostAliases(hosts, []hostAlias{{IP: "10.1.0.10", Names: []string{"LDR-0.grp."}}, {IP: "10.96.0.7", Names: []string{"ldr-0.grp"}}})
	var c *hostNameCollision
	if !errors.As(err, &c) || len(c.Names) != 1 || c.Names[0] != "ldr-0.grp" {
		t.Errorf("two addresses for one name in the block: err %v, want a collision on it", err)
	}
	if _, err := withHostAliases(hosts, []hostAlias{{IP: "10.1.0.10", Names: []string{"ldr-0.grp"}}, {IP: "10.1.0.10", Names: []string{"ldr-0.grp"}}}); err != nil {
		t.Errorf("the same address twice: %v", err)
	}
	if _, err := withHostAliases(hosts, []hostAlias{{IP: "10.1.0.10", Names: []string{"ldr-0.grp"}}, {IP: "fd00::a", Names: []string{"ldr-0.grp"}}}); err != nil {
		t.Errorf("a dual-stack name (one IPv4, one IPv6 address): %v", err)
	}
}

// A headless Service that selects several of the restore's pods (a
// StatefulSet's ranks, a Grove gang) has its names at every one of them,
// one line per endpoint, as cluster DNS answers its name with every
// endpoint. That is one Service's address set, not a collision: the
// cross-namespace restore of a two-rank StatefulSet failed on it, every
// member falling back cold. A pod's name that a Service line gives
// another address still collides.
func TestWithHostAliasesGivesAHeadlessServiceNameEveryEndpoint(t *testing.T) {
	hosts := []byte("# Kubernetes-managed hosts file.\n127.0.0.1\tlocalhost\n10.1.0.31\tm-1.m-ranks.ns-b.svc.cluster.local\tm-1\n")
	pods, err := groupHostAliases([][]string{
		{"m-0.m-ranks.ns-a.svc.cluster.local", "m-0"},
		{"m-1.m-ranks.ns-a.svc.cluster.local", "m-1"},
	}, []string{"10.1.0.30", "10.1.0.31"})
	if err != nil {
		t.Fatal(err)
	}
	aliases := append(pods, serviceHostAliases([]serviceName{{IPs: []string{"10.1.0.30", "10.1.0.31"}, Base: "m-ranks.ns-a"}}, restoreClusterDomain([][]string{{"m-0.m-ranks.ns-a.svc.cluster.local"}}))...)
	out, err := withHostAliases(hosts, aliases)
	if err != nil {
		t.Fatalf("a headless Service's names at both of its endpoints: %v", err)
	}
	for _, want := range []string{
		"10.1.0.30\tm-ranks.ns-a m-ranks.ns-a.svc m-ranks.ns-a.svc.cluster.local\n",
		"10.1.0.31\tm-ranks.ns-a m-ranks.ns-a.svc m-ranks.ns-a.svc.cluster.local\n",
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("no line %q in\n%s", want, out)
		}
	}
	// A pod's name and a Service line at another address still collide.
	clash := []hostAlias{{IP: "10.1.0.30", Names: []string{"m-ranks.ns-a"}}}
	clash = append(clash, serviceHostAliases([]serviceName{{IPs: []string{"10.1.0.31"}, Base: "m-ranks.ns-a"}}, "cluster.local")...)
	var c *hostNameCollision
	if _, err := withHostAliases(hosts, clash); !errors.As(err, &c) || !slices.Contains(c.Names, "m-ranks.ns-a") {
		t.Errorf("a pod's name a Service line gives another address: %v, want a collision", err)
	}
	// Two Services' lines never share a name; lines that claim one for
	// two different Services collide.
	two := []hostAlias{{IP: "10.1.0.30", Names: []string{"x.ns-a"}, Service: "x.ns-a"}, {IP: "10.1.0.31", Names: []string{"x.ns-a"}, Service: "y.ns-a"}}
	if _, err := withHostAliases(hosts, two); !errors.As(err, &c) {
		t.Errorf("one name in two Services' lines: %v, want a collision", err)
	}
}

// kubelet rewrites /etc/hosts by truncating it and writing from offset 0;
// an append of the block around that leaves the block's tail after
// kubelet's lines, outside any block, and the keeper appends the whole
// block again (ensureHostAliases). The tail gives a headless Service's
// name the endpoint its own line in the block gives it: no collision, or
// the cut head (a rank's name) would never be written back and would
// resolve to the captured pod.
func TestWithHostAliasesRepairsACutTailOfServiceLines(t *testing.T) {
	kubelet := "# Kubernetes-managed hosts file.\n127.0.0.1\tlocalhost\n10.1.0.31\tm-1.m-ranks.ns-b.svc.cluster.local\tm-1\n"
	pods, err := groupHostAliases([][]string{
		{"m-0.m-ranks.ns-a.svc.cluster.local", "m-0"},
		{"m-1.m-ranks.ns-a.svc.cluster.local", "m-1"},
	}, []string{"10.1.0.30", "10.1.0.31"})
	if err != nil {
		t.Fatal(err)
	}
	aliases := append(pods, serviceHostAliases([]serviceName{{IPs: []string{"10.1.0.30", "10.1.0.31"}, Base: "m-ranks.ns-a"}}, "cluster.local")...)
	full, err := withHostAliases([]byte(kubelet), aliases)
	if err != nil {
		t.Fatal(err)
	}
	block := strings.TrimPrefix(string(full), kubelet)
	// Every tail of the block cut at a line boundary, after kubelet's
	// lines. A cut mid-line that leaves a piece of an address naming a
	// restored name cannot be repaired by appending (the piece stays
	// above the block) and is refused, as for a pod's line
	// (TestEnsureHostAliases_RefusesACutThatMisnamesAPeer).
	lines := strings.SplitAfter(block, "\n")
	for cut := 1; cut < len(lines)-1; cut++ {
		tail := strings.Join(lines[cut:], "")
		out, err := withHostAliases([]byte(kubelet+tail), aliases)
		if err != nil {
			t.Fatalf("cut after line %d (tail %q): %v", cut, tail, err)
		}
		if !strings.HasSuffix(string(out), block) {
			t.Errorf("cut after line %d: the block is not whole again:\n%s", cut, out)
		}
	}
	// A tail of an earlier block with another address is another
	// writer's lines: it still collides.
	stale := strings.ReplaceAll(block[strings.Index(block, "10.1.0.31\tm-ranks"):], "10.1.0.31", "10.1.0.77")
	if _, err := withHostAliases([]byte(kubelet+stale), aliases); err == nil {
		t.Errorf("a tail of a block with another address (%q) is taken as this block's own", stale)
	}
	// A tail line giving a rank's name another address still collides.
	var c *hostNameCollision
	if _, err := withHostAliases([]byte(kubelet+"10.1.0.99\tm-ranks.ns-a\n"), aliases); !errors.As(err, &c) || !slices.Contains(c.Names, "m-ranks.ns-a") {
		t.Errorf("an outside line at an address the block does not give: %v, want a collision", err)
	}
}

// A pod's own line and a Service's lines giving one name different
// addresses collide in either order of the block's lines.
func TestWithHostAliasesPodAndServiceNameCollideInAnyOrder(t *testing.T) {
	hosts := []byte("127.0.0.1\tlocalhost\n")
	pod := hostAlias{IP: "10.1.0.30", Names: []string{"s.ns"}}
	svc := serviceHostAliases([]serviceName{{IPs: []string{"10.1.0.30", "10.1.0.31"}, Base: "s.ns"}}, "cluster.local")
	for name, aliases := range map[string][]hostAlias{
		"pod first":     append([]hostAlias{pod}, svc...),
		"service first": append(append([]hostAlias(nil), svc...), pod),
		"pod between":   {svc[0], pod, svc[1]},
	} {
		var c *hostNameCollision
		if _, err := withHostAliases(hosts, aliases); !errors.As(err, &c) || !slices.Contains(c.Names, "s.ns") {
			t.Errorf("%s: %v, want a collision on s.ns", name, err)
		}
	}
}
