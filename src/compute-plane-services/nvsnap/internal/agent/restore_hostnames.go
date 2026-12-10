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
//
// kubelet rewrites a pod's /etc/hosts from the pod spec each time one of
// its containers starts (ensureHostsFile), a sidecar's restart among them,
// and the restore's lines go with it while the restored engine runs on. So
// the agent keeps them (hostAliasKeeper): it puts them back whenever they
// are gone, for as long as the placeholder runs, and an agent that starts
// again takes up the keeping from its record.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
)

// hostNamesProcBase is the /proc the capture and the restore read the
// workload's /etc/hosts under (a variable for tests).
var hostNamesProcBase = hostProcBase

// maxHostsBytes bounds a read of the workload's /etc/hosts. kubelet's file
// for a pod is a few hundred bytes, a host's a few KiB; the workload can
// write the file (kubelet mounts it writable), so one past this is
// refused, not read into the agent's memory.
const maxHostsBytes = 1 << 20

const (
	hostsBlockBegin = "# nvsnap restore: names of the captured instance (begin)"
	hostsBlockEnd   = "# nvsnap restore: names of the captured instance (end)"
)

// podHostNames returns the names kubelet's /etc/hosts gives ip (the pod's
// own line: "<ip> <hostname>.<subdomain>.<namespace>.svc.<domain>
// <hostname>"), in file order, without duplicates. A pod with no line for
// its address has none.
func podHostNames(hosts []byte, ip string) []string {
	want := net.ParseIP(ip)
	if want == nil {
		return nil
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
	if sc.Err() != nil {
		// Not every line was read: the names found may not be all of them.
		return nil
	}
	return names
}

// hostsScanner scans the lines of hosts, a file of at most maxHostsBytes:
// no line of it is longer than the scanner's buffer.
func hostsScanner(hosts []byte) *bufio.Scanner {
	sc := bufio.NewScanner(bytes.NewReader(hosts))
	sc.Buffer(make([]byte, 0, 4096), maxHostsBytes+1)
	return sc
}

// readHostsFile reads the /etc/hosts of process pid (a regular file of at
// most maxHostsBytes), confined to the process's root.
func readHostsFile(procBase string, pid int) ([]byte, error) {
	d, err := openWorkloadDir(procBase, pid, "/etc")
	if err != nil {
		return nil, err
	}
	defer func() { _ = d.Close() }()
	return d.readFile("hosts", maxHostsBytes)
}

// rewriteHostsFile writes b over the /etc/hosts of process pid, in place:
// the file is kubelet's, bind-mounted into the container, so it keeps its
// inode. Confined to the process's root; a name that is not a regular file
// is refused without blocking on it.
func rewriteHostsFile(procBase string, pid int, b []byte) error {
	d, err := openWorkloadDir(procBase, pid, "/etc")
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	f, err := d.root.OpenFile("hosts", os.O_WRONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("%s/hosts: not a regular file", d.host)
	}
	if _, err := f.WriteAt(b, 0); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Truncate(int64(len(b))); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// kubeletPodHostsHeader opens the /etc/hosts kubelet writes for a
// pod-network pod, which always has a line for the pod's address. A
// host-network pod's file opens with "(host network)" instead: the node's
// file, with no line of the pod's own.
const kubeletPodHostsHeader = "# Kubernetes-managed hosts file.\n"

// kubeletHostNetworkHostsHeader opens the /etc/hosts kubelet writes for a
// host-network pod: a copy of the node's file. Its lines are the node's
// names, not the pod's own, even one for the pod's (the node's) address.
const kubeletHostNetworkHostsHeader = "# Kubernetes-managed hosts file (host network).\n"

// capturedHostNames reads the container's /etc/hosts for the pod's names.
// An unreadable or oversized file, or kubelet's pod-network file without a
// line for podIP, is an error: the capture cannot say what the pod's names
// are, and a restore without them would leave them resolving to the
// captured pod. A host-network pod has none of its own.
func capturedHostNames(procBase string, pid int, podIP string) ([]string, error) {
	if podIP == "" {
		return nil, nil
	}
	p := fmt.Sprintf("%s/%d/root/etc/hosts", procBase, pid)
	b, err := readHostsFile(procBase, pid)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", p, err)
	}
	if bytes.HasPrefix(b, []byte(kubeletHostNetworkHostsHeader)) {
		return nil, nil
	}
	names := podHostNames(b, podIP)
	if len(names) == 0 && strings.HasPrefix(string(b), kubeletPodHostsHeader) {
		return nil, fmt.Errorf("%s: kubelet's file has no line for the pod address %s", p, podIP)
	}
	return names, nil
}

// captureHostNames is the capture's step for the pod's names
// (capturedHostNames). A member of a group capture whose names cannot be
// read is not captured: the group restore points every member's names at
// the new pods, and its names would keep resolving to this pod. A lone
// capture goes on without them: its restore writes no names.
func captureHostNames(procBase string, pid int, podIP string, req CheckpointRequest, log *logrus.Entry) ([]string, error) {
	names, err := capturedHostNames(procBase, pid, podIP)
	if err == nil {
		return names, nil
	}
	if req.GPUShareFabricSession != "" || req.GroupSession != "" {
		return nil, fmt.Errorf("group capture of %s/%s: host names: %w", req.Namespace, req.PodName, err)
	}
	log.WithError(err).Warn("Could not read the pod's host names")
	return nil, nil
}

// hostAlias is one /etc/hosts line a restore writes.
type hostAlias struct {
	IP    string   `json:"ip"`
	Names []string `json:"names"`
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
		// Writing back what was read would truncate the file.
		return nil, fmt.Errorf("/etc/hosts: %w", err)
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

// kubeletHostsHeader opens every /etc/hosts kubelet writes (pod network
// or host network).
const kubeletHostsHeader = "# Kubernetes-managed hosts file"

// kubeletHostsReadTries bounds the reads kubeletHostsBase makes of a file
// kubelet is rewriting (os.WriteFile truncates, then writes: a read in
// between sees an empty file).
const kubeletHostsReadTries = 10

// kubeletHostsBase returns the placeholder's /etc/hosts as kubelet wrote it
// (the restore's block, if any, left out). kubelet writes the same file
// for a pod at every rewrite (pod spec and addresses), so this is the base
// every later write of the names goes on. A read that lands within a
// rewrite (no kubelet header) is tried again, a bounded number of times.
func kubeletHostsBase(procBase string, pid int) ([]byte, error) {
	p := fmt.Sprintf("%s/%d/root/etc/hosts", procBase, pid)
	var n int
	for i := 0; i < kubeletHostsReadTries; i++ {
		if i > 0 {
			time.Sleep(20 * time.Millisecond)
		}
		b, err := readHostsFile(procBase, pid)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", p, err)
		}
		base, err := withHostAliases(b, nil)
		if err != nil {
			return nil, err
		}
		if bytes.HasPrefix(base, []byte(kubeletHostsHeader)) {
			return base, nil
		}
		n = len(base)
	}
	return nil, fmt.Errorf("%s: not kubelet's file after %d reads (%d bytes, no %q header)", p, kubeletHostsReadTries, n, kubeletHostsHeader)
}

// ensureHostAliases makes the placeholder's /etc/hosts base followed by
// the aliases' block, writing it (in place: the bind mount keeps the
// file's inode) only when it is not already that. What the file holds is
// never the base of the write: a read within a kubelet rewrite (an empty
// or partial file) is replaced whole.
func ensureHostAliases(procBase string, pid int, base []byte, aliases []hostAlias) error {
	want, err := withHostAliases(base, aliases)
	if err != nil {
		return err
	}
	p := fmt.Sprintf("%s/%d/root/etc/hosts", procBase, pid)
	cur, err := readHostsFile(procBase, pid)
	if err != nil {
		return fmt.Errorf("read %s: %w", p, err)
	}
	if bytes.Equal(cur, want) {
		return nil
	}
	if err := rewriteHostsFile(procBase, pid, want); err != nil {
		return fmt.Errorf("write %s: %w", p, err)
	}
	return nil
}

// writeRestoredHostNames writes aliases into the placeholder container's
// /etc/hosts (kubelet's file, bind-mounted into the container), on
// kubelet's lines, and returns those lines (the base).
func writeRestoredHostNames(procBase string, pid int, aliases []hostAlias) ([]byte, error) {
	if len(aliases) == 0 {
		return nil, nil
	}
	base, err := kubeletHostsBase(procBase, pid)
	if err != nil {
		return nil, err
	}
	return base, ensureHostAliases(procBase, pid, base, aliases)
}

// hostAliasKeepInterval is how often a kept placeholder's /etc/hosts is
// checked: the longest a lookup after kubelet rewrites the file can miss
// the names. One small bounded read per restored pod per interval.
var hostAliasKeepInterval = time.Second

// hostAliasRecord is what the agent keeps on disk of one kept placeholder,
// for an agent that starts again to take up the keeping.
type hostAliasRecord struct {
	PID   int    `json:"pid"`
	Start uint64 `json:"start"`
	// Base is kubeletHostsBase's file the aliases go after.
	Base    string      `json:"base"`
	Aliases []hostAlias `json:"aliases"`
}

// hostAliasKeeper keeps restored names in placeholders' /etc/hosts, one
// goroutine per placeholder process, until the process ends.
type hostAliasKeeper struct {
	mu      sync.Mutex
	running map[string]*hostAliasRecord // by record key: what to keep
}

func (a *Agent) hostAliasRecordDir() string {
	return filepath.Join(a.config.CheckpointDir, ".host-aliases")
}

func hostAliasKey(pid int, start uint64) string {
	return strconv.Itoa(pid) + "-" + strconv.FormatUint(start, 10)
}

// pointRestoredHostNames writes aliases into the /etc/hosts of placeholder
// process pid and keeps them there for as long as it runs (kubelet rewrites
// the file when any container of the pod starts).
func (a *Agent) pointRestoredHostNames(procBase string, pid int, aliases []hostAlias, log *logrus.Entry) error {
	if len(aliases) == 0 {
		return nil
	}
	base, err := writeRestoredHostNames(procBase, pid, aliases)
	if err != nil {
		return err
	}
	start, err := procStartTime(procBase, pid)
	if err != nil {
		return fmt.Errorf("keep the names in the placeholder's /etc/hosts: pid %d: %w", pid, err)
	}
	rec := hostAliasRecord{PID: pid, Start: start, Base: string(base), Aliases: aliases}
	if err := a.writeHostAliasRecord(rec); err != nil {
		return fmt.Errorf("keep the names in the placeholder's /etc/hosts: %w", err)
	}
	a.keepHostAliases(procBase, rec, log)
	return nil
}

func (a *Agent) writeHostAliasRecord(rec hostAliasRecord) error {
	if err := os.MkdirAll(a.hostAliasRecordDir(), 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(a.hostAliasRecordDir(), hostAliasKey(rec.PID, rec.Start)+".json"), b, 0o644)
}

// keepHostAliases starts keeping rec's aliases, or hands the latest ones to
// the goroutine already keeping that placeholder's.
func (a *Agent) keepHostAliases(procBase string, rec hostAliasRecord, log *logrus.Entry) {
	key := hostAliasKey(rec.PID, rec.Start)
	k := &a.hostAliases
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.running == nil {
		k.running = map[string]*hostAliasRecord{}
	}
	if cur, ok := k.running[key]; ok {
		*cur = rec
		return
	}
	cur := rec
	k.running[key] = &cur
	go a.runHostAliasKeeper(procBase, rec.PID, rec.Start, key, hostAliasKeepInterval, log.WithField("placeholderPid", rec.PID))
}

// runHostAliasKeeper puts the kept aliases back into the placeholder's
// /etc/hosts whenever they are gone, until the placeholder process ends.
func (a *Agent) runHostAliasKeeper(procBase string, pid int, start uint64, key string, every time.Duration, log *logrus.Entry) {
	k := &a.hostAliases
	defer func() {
		k.mu.Lock()
		delete(k.running, key)
		k.mu.Unlock()
		_ = os.Remove(filepath.Join(a.hostAliasRecordDir(), key+".json"))
	}()
	t := time.NewTicker(every)
	defer t.Stop()
	failing := false
	for range t.C {
		if processEnded(procBase, pid, start) {
			return
		}
		k.mu.Lock()
		rec := *k.running[key]
		k.mu.Unlock()
		err := ensureHostAliases(procBase, pid, []byte(rec.Base), rec.Aliases)
		switch {
		case err != nil && !failing:
			// Logged once per failing spell; the next tick tries again.
			log.WithError(err).Warn("restore: cannot put the captured instance's names back into the placeholder's /etc/hosts")
		case err == nil && failing:
			log.Info("restore: captured instance's names are back in the placeholder's /etc/hosts")
		}
		failing = err != nil
	}
}

// recoverHostAliasKeepers takes up the keeping an earlier run of the agent
// did, for the placeholders still running; the others' records go.
func (a *Agent) recoverHostAliasKeepers(procBase string, log *logrus.Entry) {
	dir, err := openConfinedDir(a.hostAliasRecordDir())
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()
	entries, err := os.ReadDir(a.hostAliasRecordDir())
	if err != nil {
		return
	}
	for _, e := range entries {
		p := filepath.Join(a.hostAliasRecordDir(), e.Name())
		var rec hostAliasRecord
		b, err := dir.readFile(e.Name(), maxHostsBytes)
		if err != nil || json.Unmarshal(b, &rec) != nil || rec.PID <= 0 || rec.Start == 0 ||
			!strings.HasPrefix(rec.Base, kubeletHostsHeader) ||
			e.Name() != hostAliasKey(rec.PID, rec.Start)+".json" || processEnded(procBase, rec.PID, rec.Start) {
			_ = os.Remove(p)
			continue
		}
		log.WithField("placeholderPid", rec.PID).Info("restore: keeping the captured instance's names in a placeholder restored by an earlier run of the agent")
		a.keepHostAliases(procBase, rec, log)
	}
}
