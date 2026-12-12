// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Names follow the new pod, as addresses do (instance_nat.go). The pods of a
// multi-pod engine reach each other by DNS name: a Grove gang's workers join
// their leader at <leader>.<headless service>.<namespace>.svc.<domain>
// (vLLM's --data-parallel-address, torch's init address), and keep that name
// in memory. Restored into another instance, the name still names the
// captured instance: a reconnect would reach nothing, or the captured
// instance while it runs. So the capture records each pod's own names, which
// kubelet writes into the pod's /etc/hosts beside its address, and the group
// restore writes them into every restored pod's /etc/hosts with the new
// pod's address, before the processes resume. glibc reads /etc/hosts before
// DNS, so a lookup of a captured name reaches the pod that now holds it.

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sort"
	"strings"
)

// maxHostsBytes bounds a read of the workload's /etc/hosts. kubelet's file
// for a pod is a few hundred bytes, a host's a few KiB; the workload can
// write the file (kubelet mounts it writable), so a file past this is
// refused, never read into the agent's memory or rewritten in part.
const maxHostsBytes = 1 << 20

// hostsScanner scans the lines of hosts, a file of at most maxHostsBytes:
// no line of it is longer than the scanner's buffer, so a scan ends only
// at the file's end. Its Err is still checked by every caller.
func hostsScanner(hosts []byte) *bufio.Scanner {
	sc := bufio.NewScanner(bytes.NewReader(hosts))
	sc.Buffer(make([]byte, 0, 4096), maxHostsBytes+1)
	return sc
}

// readHostsFile reads the hosts file p, refusing one past maxHostsBytes.
func readHostsFile(p string) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", p, err)
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxHostsBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", p, err)
	}
	if len(b) > maxHostsBytes {
		return nil, fmt.Errorf("%s is larger than %d bytes: refused, not read in part", p, maxHostsBytes)
	}
	return b, nil
}

const (
	hostsBlockBegin = "# nvsnap restore: names of the captured instance (begin)"
	hostsBlockEnd   = "# nvsnap restore: names of the captured instance (end)"
)

// podHostNames returns the names kubelet's /etc/hosts gives ip (the pod's
// own line: "<ip> <hostname>.<subdomain>.<namespace>.svc.<domain>
// <hostname>"), in file order, without duplicates. A pod with no line for
// its address has none. A file whose lines cannot all be read is an
// error: the names found may not be all of them.
func podHostNames(hosts []byte, ip string) ([]string, error) {
	want := net.ParseIP(ip)
	if want == nil {
		return nil, nil
	}
	var names []string
	seen := map[string]bool{}
	sc := hostsScanner(hosts)
	for sc.Scan() {
		line := sc.Text()
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		f := strings.Fields(line)
		if len(f) < 2 || !net.ParseIP(f[0]).Equal(want) {
			continue
		}
		for _, n := range f[1:] {
			if !seen[n] {
				seen[n] = true
				names = append(names, n)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read the lines of /etc/hosts: %w", err)
	}
	return names, nil
}

// kubeletPodHostsHeader opens the /etc/hosts kubelet writes for a
// pod-network pod, which always has a line for the pod's address. A
// host-network pod's file opens with "(host network)" instead: the node's
// file, with no line of the pod's own.
const kubeletPodHostsHeader = "# Kubernetes-managed hosts file.\n"

// capturedHostNames reads the container's /etc/hosts for the pod's names.
// An unreadable file, or kubelet's pod-network file without a line for
// podIP, is an error: the capture cannot say what the pod's names are, and
// a restore without them would leave them resolving to the captured pod.
func capturedHostNames(procBase string, pid int, podIP string) ([]string, error) {
	if podIP == "" {
		return nil, nil
	}
	p := fmt.Sprintf("%s/%d/root/etc/hosts", procBase, pid)
	b, err := readHostsFile(p)
	if err != nil {
		return nil, err
	}
	names, err := podHostNames(b, podIP)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if len(names) == 0 && strings.HasPrefix(string(b), kubeletPodHostsHeader) {
		return nil, fmt.Errorf("%s: kubelet's file has no line for the pod address %s", p, podIP)
	}
	return names, nil
}

// hostAlias is one /etc/hosts line a restore writes.
type hostAlias struct {
	IP    string   `json:"ip"`
	Names []string `json:"names"`
	// InClusterDomain are names the restoring agent completes with the
	// cluster domain (name + "." + domain) and adds to Names: the domain
	// read from the restored pod's resolver configuration, which the
	// capture could not tell (restoreClusterDomain). Unreadable there,
	// the restore fails rather than guess it.
	InClusterDomain []string `json:"inClusterDomain,omitempty"`
}

// groupHostAliases returns, for a group restore, each member's captured
// names with its new address. A name two members claim for different new
// addresses is ambiguous and fails the plan: the restore must not guess
// which pod a remembered name meant. A member without names beside members
// with them fails the plan too: its name (a gang's leader's, say) would
// still resolve to the captured pod. With no member's names (a capture
// from before names were recorded, or host-network pods), there are none.
func groupHostAliases(names [][]string, newIPs []string) ([]hostAlias, error) {
	if len(names) != len(newIPs) {
		return nil, fmt.Errorf("host names for %d members, addresses for %d", len(names), len(newIPs))
	}
	named := slices.IndexFunc(names, func(ns []string) bool { return len(ns) > 0 })
	if named < 0 {
		return nil, nil
	}
	if i := slices.IndexFunc(names, func(ns []string) bool { return len(ns) == 0 }); i >= 0 {
		return nil, fmt.Errorf("member %d was captured without its host names, member %d with them: its names would still resolve to the captured pod", i, named)
	}
	owner := map[string]string{}
	var out []hostAlias
	for i, ns := range names {
		if net.ParseIP(newIPs[i]) == nil {
			return nil, fmt.Errorf("member %d: new address %q", i, newIPs[i])
		}
		var keep []string
		for _, n := range ns {
			if o, ok := owner[n]; ok {
				if o != newIPs[i] {
					return nil, fmt.Errorf("name %s belongs to two captured pods (%s, %s)", n, o, newIPs[i])
				}
				continue
			}
			owner[n] = newIPs[i]
			keep = append(keep, n)
		}
		if len(keep) > 0 {
			out = append(out, hostAlias{IP: newIPs[i], Names: keep})
		}
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].IP < out[b].IP })
	return out, nil
}

// withHostAliases returns hosts with the restore's block replaced by
// aliases (removed when there are none). Lines outside the block, kubelet's
// own among them, are kept as they are.
func withHostAliases(hosts []byte, aliases []hostAlias) ([]byte, error) {
	var b strings.Builder
	in := false
	sc := hostsScanner(hosts)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == hostsBlockBegin:
			in = true
			continue
		case line == hostsBlockEnd:
			in = false
			continue
		case in:
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	if err := sc.Err(); err != nil {
		// Never a rewrite of part of the file: the lines past the error
		// would be dropped.
		return nil, fmt.Errorf("read the lines of /etc/hosts: %w", err)
	}
	if in {
		return nil, errors.New("/etc/hosts has an unterminated nvsnap block")
	}
	if len(aliases) == 0 {
		return []byte(b.String()), nil
	}
	b.WriteString(hostsBlockBegin + "\n")
	for _, a := range aliases {
		for _, n := range a.Names {
			if strings.ContainsAny(n, " \t\n#") {
				return nil, fmt.Errorf("host name %q", n)
			}
		}
		b.WriteString(a.IP + "\t" + strings.Join(a.Names, " ") + "\n")
	}
	b.WriteString(hostsBlockEnd + "\n")
	return []byte(b.String()), nil
}

// writeRestoredHostNames writes aliases into the placeholder container's
// /etc/hosts (kubelet's file, bind-mounted into the container), in place:
// the bind mount keeps the file's inode, so it is rewritten, not replaced.
func writeRestoredHostNames(procBase string, pid int, aliases []hostAlias) error {
	if len(aliases) == 0 {
		return nil
	}
	aliases, err := inClusterDomain(procBase, pid, aliases)
	if err != nil {
		return err
	}
	p := fmt.Sprintf("%s/%d/root/etc/hosts", procBase, pid)
	old, err := readHostsFile(p)
	if err != nil {
		return err
	}
	b, err := withHostAliases(old, aliases)
	if err != nil {
		return err
	}
	// Never a file a later read refuses (readHostsFile): checked before
	// the file is truncated, so a refusal leaves it as it was.
	if len(b) > maxHostsBytes {
		return fmt.Errorf("%s with the restore's names would be %d bytes, over the %d a restore reads", p, len(b), maxHostsBytes)
	}
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", p, err)
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return fmt.Errorf("write %s: %w", p, err)
	}
	return f.Close()
}

// maxResolvConfBytes bounds the read of a pod's /etc/resolv.conf.
const maxResolvConfBytes = 64 << 10

// inClusterDomain completes each alias's InClusterDomain names with the
// cluster domain of the pod whose root is procBase/pid: the domain of the
// "svc.<domain>" entry of its resolver's search list, which kubelet writes
// for every pod with cluster DNS. Without one, the restore fails: a name
// left out would still resolve to the captured instance.
func inClusterDomain(procBase string, pid int, aliases []hostAlias) ([]hostAlias, error) {
	need := false
	for _, a := range aliases {
		need = need || len(a.InClusterDomain) > 0
	}
	if !need {
		return aliases, nil
	}
	p := fmt.Sprintf("%s/%d/root/etc/resolv.conf", procBase, pid)
	f, err := os.Open(p)
	if err != nil {
		return nil, fmt.Errorf("the cluster domain of the restored names: %w", err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxResolvConfBytes+1))
	if err != nil {
		return nil, fmt.Errorf("the cluster domain of the restored names: read %s: %w", p, err)
	}
	if len(b) > maxResolvConfBytes {
		return nil, fmt.Errorf("the cluster domain of the restored names: %s is over %d bytes", p, maxResolvConfBytes)
	}
	domain := ""
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) == 0 || f[0] != "search" {
			continue
		}
		for _, e := range f[1:] {
			if d, ok := strings.CutPrefix(e, "svc."); ok && d != "" && domain == "" {
				domain = strings.TrimSuffix(d, ".")
			}
		}
	}
	if domain == "" {
		return nil, fmt.Errorf("the cluster domain of the restored names: %s has no svc.<domain> search entry, and the capture's names did not say it", p)
	}
	out := make([]hostAlias, len(aliases))
	for i, a := range aliases {
		a.Names = append([]string(nil), a.Names...)
		for _, n := range a.InClusterDomain {
			a.Names = append(a.Names, n+"."+domain)
		}
		a.InClusterDomain = nil
		out[i] = a
	}
	return out, nil
}
