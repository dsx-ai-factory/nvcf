// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// The cluster domain is what follows "<host>.<subdomain>.<namespace>.svc."
// in kubelet's line, whatever the labels before it are named: a governing
// Service, a namespace or a hostname named "svc" does not move it.
func TestRestoreClusterDomainWithLabelsNamedSvc(t *testing.T) {
	for _, n := range []string{
		"rank-0.svc.sr-a.svc.cluster.local",  // the governing Service
		"rank-0.ranks.svc.svc.cluster.local", // the namespace
		"svc.ranks.sr-a.svc.cluster.local",   // the hostname
		"svc.svc.svc.svc.cluster.local",
	} {
		if d := restoreClusterDomain([][]string{{n}}); d != "cluster.local" {
			t.Errorf("%s: domain %q, want cluster.local", n, d)
		}
	}
	for _, n := range []string{"rank-0.ranks.sr-a.svc", "ranks.sr-a.svc.cluster.local", "rank-0.ranks.sr-a.cluster.local"} {
		if d := restoreClusterDomain([][]string{{n}}); d != "" {
			t.Errorf("%s: domain %q read from a name not of kubelet's form", n, d)
		}
	}
}

// A cross-namespace restore of a two-rank StatefulSet gives the governing
// Service's captured names, in every form a resolver completes them, both
// new rank addresses: whether the Service is named "ranks" or "svc" (whose
// kubelet line, rank-0.svc.sr-a.svc.cluster.local, has ".svc." twice).
// The request crosses the wire (JSON) on the way, as between agents.
func TestCrossNamespaceHeadlessServiceGetsEveryFormAtEveryRank(t *testing.T) {
	for _, svc := range []string{"ranks", "svc"} {
		t.Run(svc, func(t *testing.T) {
			sel := map[string]string{"app": "ranks"}
			headless := corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: svc},
				Spec: corev1.ServiceSpec{ClusterIP: corev1.ClusterIPNone, Selector: sel, PublishNotReadyAddresses: true}}
			var pods []corev1.Pod
			var names [][]string
			var ips []string
			own := map[string]bool{}
			for i := 0; i < 2; i++ {
				name, ip, old := fmt.Sprintf("rank-%d", i), fmt.Sprintf("10.1.1.%d", 10+i), fmt.Sprintf("10.1.0.%d", 10+i)
				pods = append(pods, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "sr-b", Name: name, Labels: sel},
					Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip}})
				names = append(names, podHostNames([]byte(fmt.Sprintf("%s\t%s.%s.sr-a.svc.cluster.local\t%s\n", old, name, svc, name)), old))
				own[name] = true
				ips = append(ips, ip)
			}
			_, svcs, err := crossNamespaceServices("sr-a", "sr-b", []string{svc + "=None"}, []corev1.Service{headless}, nil, pods, own)
			if err != nil {
				t.Fatal(err)
			}
			aliases, err := groupHostAliases(names, ips)
			if err != nil {
				t.Fatal(err)
			}
			aliases = append(aliases, serviceHostAliases(svcs, restoreClusterDomain(names))...)
			wire, err := json.Marshal(RestoreRequest{HostAliases: aliases})
			if err != nil {
				t.Fatal(err)
			}
			var req RestoreRequest
			if err := json.Unmarshal(wire, &req); err != nil {
				t.Fatal(err)
			}
			out, err := withHostAliases([]byte(kubeletHosts), req.HostAliases)
			if err != nil {
				t.Fatal(err)
			}
			at := map[string]map[string]bool{} // name -> addresses
			for _, l := range strings.Split(string(out), "\n") {
				f := strings.Fields(l)
				if len(f) < 2 || strings.HasPrefix(f[0], "#") {
					continue
				}
				for _, n := range f[1:] {
					if at[n] == nil {
						at[n] = map[string]bool{}
					}
					at[n][f[0]] = true
				}
			}
			for _, form := range []string{svc + ".sr-a", svc + ".sr-a.svc", svc + ".sr-a.svc.cluster.local"} {
				for _, ip := range ips {
					if !at[form][ip] {
						t.Errorf("%s not at %s:\n%s", form, ip, out)
					}
				}
				if len(at[form]) != len(ips) {
					t.Errorf("%s at %v; want only the new ranks %v", form, at[form], ips)
				}
			}
		})
	}
}

// A restore request and a keeper's record keep every field of each alias
// across JSON: a Service's endpoint lines without hostAlias.Service would
// read as one name at two addresses, a collision, and the restore (or the
// keeper an agent restart takes up) would refuse them.
func TestHostAliasesKeepTheirServiceAcrossJSON(t *testing.T) {
	aliases := serviceHostAliases([]serviceName{{IPs: []string{"10.1.0.30", "10.1.0.31"}, Base: "m-ranks.ns-a"}}, "")
	aliases = append(aliases, hostAlias{IP: "10.1.0.30", Names: []string{"m-0"}})
	wire, err := json.Marshal(RestoreRequest{HostAliases: aliases})
	if err != nil {
		t.Fatal(err)
	}
	var req RestoreRequest
	if err := json.Unmarshal(wire, &req); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(req.HostAliases, aliases) {
		t.Errorf("request round trip:\n got %+v\nwant %+v", req.HostAliases, aliases)
	}

	base := t.TempDir()
	fakeHostsProc(t, base, 4242, kubeletHosts, 777)
	a := hostNamesTestAgent(t, base, 4242)
	stopKeeperAtCleanup(t, a, base, 4242, 777)
	if err := a.writeHostAliasRecord(hostAliasRecord{PID: 4242, Start: 777, Aliases: aliases}); err != nil {
		t.Fatal(err)
	}
	a.recoverHostAliasKeepers(base, quietFabricLog())
	a.hostAliases.mu.Lock()
	rec := a.hostAliases.running[hostAliasKey(4242, 777)]
	a.hostAliases.mu.Unlock()
	if rec == nil || !reflect.DeepEqual(rec.Aliases, aliases) {
		t.Errorf("record after an agent restart: %+v; want %+v", rec, aliases)
	}
}

// Every record the restore writes is one an agent restart reads back: a
// block of many headless Services, each at many endpoints (whose JSON is
// larger than the hosts lines it renders), is still kept after a restart.
// A record too large to read back is refused when written, never left
// for a restart to skip.
func TestHostAliasRecordOfALargeBlockIsReadBack(t *testing.T) {
	var ips []string
	for i := 1; i <= 64; i++ {
		ips = append(ips, fmt.Sprintf("10.1.1.%d", i))
	}
	var names []serviceName
	for i := 0; i < 160; i++ {
		names = append(names, serviceName{Base: fmt.Sprintf("rank-%03d.sr-a", i), IPs: ips})
	}
	aliases := serviceHostAliases(names, "cluster.local")
	if _, err := withHostAliases([]byte(kubeletHosts), aliases); err != nil {
		t.Fatalf("the block is refused: %v", err)
	}
	base := t.TempDir()
	fakeHostsProc(t, base, 4242, kubeletHosts, 777)
	a := hostNamesTestAgent(t, base, 4242)
	stopKeeperAtCleanup(t, a, base, 4242, 777)
	if err := a.writeHostAliasRecord(hostAliasRecord{PID: 4242, Start: 777, Aliases: aliases}); err != nil {
		t.Fatal(err)
	}
	f, err := os.Stat(filepath.Join(a.hostAliasRecordDir(), "4242-777.json"))
	if err != nil {
		t.Fatal(err)
	}
	if f.Size() <= maxHostsBytes {
		t.Fatalf("record of %d bytes: the case needs one larger than the hosts bound", f.Size())
	}
	a.recoverHostAliasKeepers(base, quietFabricLog())
	a.hostAliases.mu.Lock()
	rec := a.hostAliases.running[hostAliasKey(4242, 777)]
	a.hostAliases.mu.Unlock()
	if rec == nil {
		t.Fatalf("a %d-byte record was not read back after an agent restart", f.Size())
	}

	huge := []hostAlias{{IP: "10.1.0.1", Names: []string{strings.Repeat("a", maxHostAliasRecordBytes)}}}
	if err := a.writeHostAliasRecord(hostAliasRecord{PID: 4242, Start: 777, Aliases: huge}); err == nil {
		t.Errorf("a record over %d bytes was written", maxHostAliasRecordBytes)
	}
}

// stopKeeperAtCleanup ends, when the test ends, the keeper an agent
// restart takes up for the fake placeholder pid (start): the pid becomes
// another process, and the cleanup waits for the keeper to drop its
// record and leave, before the test's directories are removed. The keep
// interval is shortened so the keeper sees the change at once.
func stopKeeperAtCleanup(t *testing.T, a *Agent, base string, pid int, start uint64) {
	t.Helper()
	old := hostAliasKeepInterval
	hostAliasKeepInterval = 10 * time.Millisecond
	t.Cleanup(func() { hostAliasKeepInterval = old })
	rec := filepath.Join(a.hostAliasRecordDir(), fmt.Sprintf("%d-%d.json", pid, start))
	t.Cleanup(func() {
		setFakeStart(t, base, pid, start+1)
		waitHostsCond(t, func() bool {
			a.hostAliases.mu.Lock()
			_, running := a.hostAliases.running[hostAliasKey(pid, start)]
			a.hostAliases.mu.Unlock()
			_, err := os.Stat(rec)
			return !running && os.IsNotExist(err)
		}, "the keeper ended")
	})
}
