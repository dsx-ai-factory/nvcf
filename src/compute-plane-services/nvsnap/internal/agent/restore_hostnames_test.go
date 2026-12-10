// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// kubelet's /etc/hosts for a pod of a Grove gang (hostname + subdomain).
const kubeletHosts = `# Kubernetes-managed hosts file.
127.0.0.1	localhost
::1	localhost ip6-localhost ip6-loopback
fe00::0	ip6-localnet
10.245.21.34	dsv-0-decode-0-decode-ldr-0.dsv-0.kd-dsv.svc.cluster.local	dsv-0-decode-0-decode-ldr-0
`

func TestPodHostNames(t *testing.T) {
	got, _ := podHostNames([]byte(kubeletHosts), "10.245.21.34")
	want := []string{"dsv-0-decode-0-decode-ldr-0.dsv-0.kd-dsv.svc.cluster.local", "dsv-0-decode-0-decode-ldr-0"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("names = %v, want %v", got, want)
	}
	if got, _ := podHostNames([]byte(kubeletHosts), "10.245.99.9"); got != nil {
		t.Errorf("another address: %v, want none", got)
	}
	if got, _ := podHostNames([]byte(kubeletHosts), "not-an-ip"); got != nil {
		t.Errorf("bad address: %v, want none", got)
	}
	// A comment on the line is not a name.
	if got, _ := podHostNames([]byte("10.0.0.1 a # b c\n"), "10.0.0.1"); !reflect.DeepEqual(got, []string{"a"}) {
		t.Errorf("comment: %v", got)
	}
}

func TestCapturedHostNames_ReadsTheContainersHostsFile(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "42", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hosts"), []byte(kubeletHosts), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := capturedHostNames(base, 42, "10.245.21.34"); err != nil || len(got) != 2 {
		t.Errorf("names = %v (%v), want 2", got, err)
	}
	if got, err := capturedHostNames(base, 42, ""); err != nil || got != nil {
		t.Errorf("no pod address: %v (%v), want none", got, err)
	}
	// An unreadable file is not a pod without names.
	if got, err := capturedHostNames(base, 43, "10.245.21.34"); err == nil {
		t.Errorf("no hosts file: %v, want an error", got)
	}
	// kubelet writes a line for the pod's address into every pod-network
	// pod's file: none for the captured address is a capture that cannot
	// say what the pod's names are, not a pod without names.
	if got, err := capturedHostNames(base, 42, "10.245.99.9"); err == nil {
		t.Errorf("kubelet's file without the pod's line: %v, want an error", got)
	}
	// A host-network pod's file is the node's: no line of its own.
	hostNet := "# Kubernetes-managed hosts file (host network).\n127.0.0.1 localhost\n"
	if err := os.WriteFile(filepath.Join(dir, "hosts"), []byte(hostNet), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := capturedHostNames(base, 42, "10.245.21.34"); err != nil || got != nil {
		t.Errorf("host network: %v (%v), want none", got, err)
	}
}

func TestGroupHostAliases(t *testing.T) {
	names := [][]string{
		{"ldr-0.dsv-0.a.svc.cluster.local", "ldr-0"},
		{"wkr-0.dsv-0.a.svc.cluster.local", "wkr-0"},
		{"cmp-0"}, // a companion without a subdomain: its hostname alone
	}
	got, err := groupHostAliases(names, []string{"10.0.0.2", "10.0.0.1", "10.0.0.3"})
	if err != nil {
		t.Fatal(err)
	}
	want := []hostAlias{
		{IP: "10.0.0.1", Names: []string{"wkr-0.dsv-0.a.svc.cluster.local", "wkr-0"}},
		{IP: "10.0.0.2", Names: []string{"ldr-0.dsv-0.a.svc.cluster.local", "ldr-0"}},
		{IP: "10.0.0.3", Names: []string{"cmp-0"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("aliases = %v, want %v", got, want)
	}
	// One name, two captured pods, two new addresses: refused, not guessed.
	if _, err := groupHostAliases([][]string{{"x"}, {"x"}}, []string{"10.0.0.1", "10.0.0.2"}); err == nil {
		t.Error("a name two pods claim: no error")
	}
	if _, err := groupHostAliases([][]string{{"x"}}, []string{"10.0.0.1", "10.0.0.2"}); err == nil {
		t.Error("count mismatch: no error")
	}
	if _, err := groupHostAliases([][]string{{"x"}}, []string{""}); err == nil {
		t.Error("member with names but no new address: no error")
	}
	if got, err := groupHostAliases([][]string{nil, nil}, []string{"10.0.0.1", "10.0.0.2"}); err != nil || got != nil {
		t.Errorf("no names: %v, %v; want none", got, err)
	}
	// A member without names beside members with them (its line missing at
	// capture): its name would still resolve to the captured pod. Refused,
	// never restored without its alias.
	if got, err := groupHostAliases([][]string{nil, {"wkr-0"}}, []string{"10.0.0.1", "10.0.0.2"}); err == nil {
		t.Errorf("leader without names: aliases %v, want an error", got)
	}
}

func TestWithHostAliases_KeepsKubeletsLinesAndReplacesItsOwnBlock(t *testing.T) {
	a1 := []hostAlias{{IP: "10.0.0.9", Names: []string{"ldr-0.dsv-0.old.svc.cluster.local", "ldr-0"}}}
	out, err := withHostAliases([]byte(kubeletHosts), a1)
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	if !strings.HasPrefix(s, kubeletHosts) {
		t.Errorf("kubelet's lines changed:\n%s", s)
	}
	if !strings.Contains(s, "10.0.0.9\tldr-0.dsv-0.old.svc.cluster.local ldr-0\n") {
		t.Errorf("alias missing:\n%s", s)
	}
	// A second restore of the same pod replaces the block, not appends.
	a2 := []hostAlias{{IP: "10.0.0.7", Names: []string{"ldr-0.dsv-0.old.svc.cluster.local"}}}
	out2, err := withHostAliases(out, a2)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out2), "10.0.0.9") || strings.Count(string(out2), hostsBlockBegin) != 1 {
		t.Errorf("block not replaced:\n%s", out2)
	}
	// No aliases removes the block.
	out3, err := withHostAliases(out2, nil)
	if err != nil || string(out3) != kubeletHosts {
		t.Errorf("block not removed (%v):\n%s", err, out3)
	}
	if _, err := withHostAliases([]byte(kubeletHosts+hostsBlockBegin+"\n10.0.0.1 x\n"), a1); err == nil {
		t.Error("unterminated block: no error")
	}
	if _, err := withHostAliases([]byte(kubeletHosts), []hostAlias{{IP: "10.0.0.1", Names: []string{"a b"}}}); err == nil {
		t.Error("name with a space: no error")
	}
}

func TestWriteRestoredHostNames_RewritesInPlace(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "7", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "hosts")
	if err := os.WriteFile(p, []byte(kubeletHosts), 0o644); err != nil {
		t.Fatal(err)
	}
	before, _ := os.Stat(p)
	aliases := []hostAlias{{IP: "10.0.0.9", Names: []string{"ldr-0.dsv-0.old.svc.cluster.local"}}}
	if err := writeRestoredHostNames(base, 7, aliases); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(p)
	if !os.SameFile(before, after) {
		t.Error("hosts file replaced, not rewritten: a bind mount would keep the old inode")
	}
	b, _ := os.ReadFile(p)
	if !strings.Contains(string(b), "10.0.0.9\tldr-0.dsv-0.old.svc.cluster.local") {
		t.Errorf("not written:\n%s", b)
	}
	if err := writeRestoredHostNames(base, 8, aliases); err == nil {
		t.Error("missing placeholder hosts file: no error (the restore must fail, not run with stale names)")
	}
	if err := writeRestoredHostNames(base, 8, nil); err != nil {
		t.Errorf("nothing to write: %v", err)
	}
}

// A line longer than bufio.Scanner's default 64 KiB token (a 68 kB alias
// line) must not end the rewrite there: every entry after it is kept, or
// the rewrite fails loudly. It is never reported done with entries lost.
func TestWriteRestoredHostNames_LongLineKeepsLaterEntries(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "7", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	long := "10.1.1.1\t" + strings.Repeat("a", 68*1000) + "\n"
	after := "10.2.2.2\tafter-the-long-line\n10.3.3.3\tlast-entry\n"
	p := filepath.Join(dir, "hosts")
	if err := os.WriteFile(p, []byte(kubeletHosts+long+after), 0o644); err != nil {
		t.Fatal(err)
	}
	aliases := []hostAlias{{IP: "10.0.0.9", Names: []string{"ldr-0"}}}
	if err := writeRestoredHostNames(base, 7, aliases); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	b, _ := os.ReadFile(p)
	for _, want := range []string{long, after, "10.0.0.9\tldr-0\n"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("rewritten file lost %.40q (%d bytes left)", want, len(b))
		}
	}
	// The capture reads the same file: a name after the long line is found.
	if got, err := capturedHostNames(base, 7, "10.3.3.3"); err != nil || len(got) != 1 || got[0] != "last-entry" {
		t.Errorf("captured names after the long line = %v (%v), want [last-entry]", got, err)
	}
}

// A hosts file past the read bound is refused, not read or truncated.
func TestWriteRestoredHostNames_OversizedFileRefused(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "7", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "hosts")
	big := kubeletHosts + strings.Repeat("#"+strings.Repeat("x", 1023)+"\n", maxHostsBytes/1024+1)
	if err := os.WriteFile(p, []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeRestoredHostNames(base, 7, []hostAlias{{IP: "10.0.0.9", Names: []string{"x"}}}); err == nil {
		t.Error("an oversized hosts file was rewritten")
	}
	if b, _ := os.ReadFile(p); string(b) != big {
		t.Error("an oversized hosts file was changed")
	}
}

// A file at the read bound, with the restore's names added, would be one
// the next restore refuses. It is refused before it is truncated, so the
// file is left as it was and every later read still accepts it.
func TestWriteRestoredHostNames_NeverWritesPastTheReadBound(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "7", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "hosts")
	pad := maxHostsBytes - len(kubeletHosts)
	at := kubeletHosts + "#" + strings.Repeat("x", pad-2) + "\n"
	if len(at) != maxHostsBytes {
		t.Fatalf("fixture is %d bytes", len(at))
	}
	if err := os.WriteFile(p, []byte(at), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeRestoredHostNames(base, 7, []hostAlias{{IP: "10.0.0.9", Names: []string{"backend.sr-a.svc"}}}); err == nil {
		t.Error("the names were written past the bound a restore reads")
	}
	b, err := readHostsFile(p)
	if err != nil {
		t.Fatalf("the next restore refuses the file: %v", err)
	}
	if string(b) != at {
		t.Error("the file was changed")
	}
}

// A Service name under the cluster domain the capture could not tell is
// completed from the restored pod's resolver search list (kubelet's
// "<ns>.svc.<domain> svc.<domain> <domain>"). A pod whose resolver gives
// no domain fails the restore: the name would still reach the captured
// instance.
func TestWriteRestoredHostNames_CompletesTheClusterDomainFromTheResolver(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "7", "root", "etc")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hosts"), []byte(kubeletHosts), 0o644); err != nil {
		t.Fatal(err)
	}
	resolv := filepath.Join(dir, "resolv.conf")
	if err := os.WriteFile(resolv, []byte("search sr-b.svc.example.org svc.example.org example.org\nnameserver 10.96.0.10\noptions ndots:5\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	a := []hostAlias{{IP: "10.96.1.10", Names: []string{"backend.sr-a", "backend.sr-a.svc"}, InClusterDomain: []string{"backend.sr-a.svc"}}}
	if err := writeRestoredHostNames(base, 7, a); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "hosts"))
	if !strings.Contains(string(b), "10.96.1.10\tbackend.sr-a backend.sr-a.svc backend.sr-a.svc.example.org\n") {
		t.Errorf("hosts:\n%s", b)
	}
	if !reflect.DeepEqual(a[0].Names, []string{"backend.sr-a", "backend.sr-a.svc"}) {
		t.Errorf("the request's aliases were changed: %v", a[0].Names)
	}

	if err := os.WriteFile(resolv, []byte("nameserver 8.8.8.8\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hosts"), []byte(kubeletHosts), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeRestoredHostNames(base, 7, a); err == nil || !strings.Contains(err.Error(), "cluster domain") {
		t.Errorf("a resolver without the cluster domain: %v, want a failure", err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "hosts")); string(b) != kubeletHosts {
		t.Error("the hosts file was changed by a failed restore")
	}
}
