// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Service names follow the new namespace, as pod names and addresses do
// (restore_hostnames.go, instance_nat.go). A restored process keeps the
// namespace it read at startup, from its env or from the service-account
// namespace file every pod mounts, and the names it built from it: a
// worker that caches backend.<namespace>.svc would, restored into another
// namespace, send its requests to the captured instance, which still runs.
// So the capture records its namespace's Services with a cluster address
// (nscapture.Record.Services), and a restore into another namespace points
// each one's names (<service>.<captured namespace>[.svc[.<domain>]]) at
// the same-named Service of the new namespace in every restored pod's
// /etc/hosts, and its captured cluster address at that Service's in the
// pods' network namespaces. A captured Service the new namespace does not
// have refuses the restore: its names would reach the captured instance.

import (
	"fmt"
	"net"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// serviceName is a Service of the captured namespace, as
// <service>.<captured namespace> (Base), and the cluster address of its
// counterpart in the namespace restored into (IP).
type serviceName struct {
	IP   string
	Base string
}

// crossNamespaceServices returns, for a restore of a capture of namespace
// from into namespace to, the captured Services' cluster addresses moved
// to their counterparts' ("OLD=NEW,...", for the inet address map) and
// their names. captured is the record's Services ("name=clusterIP");
// target the Services of to. Into from itself, nothing.
func crossNamespaceServices(from, to string, captured []string, target []corev1.Service) (string, []serviceName, error) {
	if from == "" || from == to {
		return "", nil, nil
	}
	now := map[string]string{}
	for _, s := range target {
		ip := s.Spec.ClusterIP
		if ip != "" && ip != corev1.ClusterIPNone && net.ParseIP(ip) != nil {
			now[s.Name] = ip
		}
	}
	var moves []string
	var names []serviceName
	for _, c := range captured {
		name, old, ok := strings.Cut(c, "=")
		if !ok || name == "" || net.ParseIP(old) == nil {
			return "", nil, fmt.Errorf("the capture's Service %q cannot be read", c)
		}
		nw := now[name]
		if nw == "" {
			return "", nil, fmt.Errorf("Service %s of the captured namespace %s has no counterpart with a cluster address in %s: "+
				"a name of it the restored processes hold (%s.%s.svc) would reach the captured instance", name, from, to, name, from)
		}
		if old != nw {
			moves = append(moves, old+"="+nw)
		}
		names = append(names, serviceName{IP: nw, Base: name + "." + from})
	}
	sort.Strings(moves)
	return strings.Join(moves, ","), names, nil
}

// serviceHostAliases are the /etc/hosts lines of names: each Service's
// names as a resolver completes them, under the cluster domain domain.
func serviceHostAliases(names []serviceName, domain string) []hostAlias {
	out := make([]hostAlias, 0, len(names))
	for _, n := range names {
		out = append(out, hostAlias{IP: n.IP, Names: []string{n.Base, n.Base + ".svc", n.Base + ".svc." + domain}})
	}
	return out
}

// restoreClusterDomain is the cluster domain kubelet's /etc/hosts lines
// give the captured pods' names (<host>.<subdomain>.<ns>.svc.<domain>),
// cluster.local when none of them says.
func restoreClusterDomain(names [][]string) string {
	for _, ns := range names {
		for _, n := range ns {
			if _, d, ok := strings.Cut(n, ".svc."); ok && d != "" {
				return d
			}
		}
	}
	return "cluster.local"
}

// moveAddrs adds to inet address map addrMap ("OLD=NEW,...") each move of
// moves whose old address it does not already move.
func moveAddrs(addrMap, moves string) string {
	moved := map[string]bool{}
	for _, pair := range strings.Split(addrMap, ",") {
		if o, _, ok := strings.Cut(pair, "="); ok {
			moved[strings.TrimSpace(o)] = true
		}
	}
	out := addrMap
	for _, pair := range strings.Split(moves, ",") {
		o, _, ok := strings.Cut(pair, "=")
		if !ok || moved[o] {
			continue
		}
		moved[o] = true
		if out != "" {
			out += ","
		}
		out += pair
	}
	return out
}
