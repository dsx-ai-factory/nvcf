// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Service names follow the new namespace, as pod names and addresses do
// (restore_hostnames.go, instance_nat.go). A restored process keeps the
// namespace it read at startup, from its env or from the service-account
// namespace file every pod mounts, and the names it built from it: a
// worker that caches backend.<namespace>.svc would, restored into another
// namespace, send its requests to the captured instance, which still runs.
// So the capture records every Service of its namespace
// (nscapture.Record.Services), and a restore into another namespace points
// each one's names (<service>.<captured namespace>[.svc[.<domain>]]) at
// the same-named Service of the new namespace in every restored pod's
// /etc/hosts: a Service with cluster addresses at its counterpart's, each
// captured address (a dual-stack Service's both) also moved to the
// counterpart's of its family in the pods' network namespaces; a headless
// Service at its counterpart's endpoints, as the name would resolve in
// the new namespace. A captured Service the new namespace does not have,
// or has without an address its names could point at, refuses the
// restore: its names would reach the captured instance.

import (
	"fmt"
	"net"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// serviceName is a Service of the captured namespace, as
// <service>.<captured namespace> (Base), and the addresses its names lead
// to in the namespace restored into (IPs): its counterpart's cluster
// addresses, or a headless counterpart's endpoints.
type serviceName struct {
	IPs  []string
	Base string
}

// crossNamespaceServices returns, for a restore of a capture of namespace
// from into namespace to, the captured Services' cluster addresses moved
// to their counterparts' ("OLD=NEW,...", for the inet address map) and
// their names. captured is the record's Services
// (nscapture.RecordedServices); target the Services of to and slices its
// EndpointSlices. Into from itself, nothing.
func crossNamespaceServices(from, to string, captured []string, target []corev1.Service, slices []discoveryv1.EndpointSlice) (string, []serviceName, error) {
	if from == "" || from == to {
		return "", nil, nil
	}
	now := map[string]corev1.Service{}
	for _, s := range target {
		now[s.Name] = s
	}
	var moves []string
	var names []serviceName
	for _, c := range captured {
		name, olds, ok := strings.Cut(c, "=")
		if !ok || name == "" || olds == "" {
			return "", nil, fmt.Errorf("the capture's Service %q cannot be read", c)
		}
		lost := func(what string) error {
			return fmt.Errorf("Service %s of the captured namespace %s has no counterpart %s in %s: "+
				"a name of it the restored processes hold (%s.%s.svc) would reach the captured instance", name, from, what, to, name, from)
		}
		nw, ok := now[name]
		if !ok {
			return "", nil, lost("")
		}
		if olds == corev1.ClusterIPNone {
			if nw.Spec.ClusterIP != corev1.ClusterIPNone {
				return "", nil, lost("that is headless")
			}
			ips := serviceEndpoints(name, slices)
			if len(ips) == 0 {
				return "", nil, lost("with an endpoint")
			}
			names = append(names, serviceName{IPs: ips, Base: name + "." + from})
			continue
		}
		cur := nscapture.ServiceClusterIPs(nw)
		var ips []string
		for _, old := range strings.Split(olds, "/") {
			o := net.ParseIP(old)
			if o == nil {
				return "", nil, fmt.Errorf("the capture's Service %q cannot be read", c)
			}
			nwIP := ""
			for _, ip := range cur {
				if (net.ParseIP(ip).To4() == nil) == (o.To4() == nil) {
					nwIP = ip
					break
				}
			}
			if nwIP == "" {
				fam := "IPv4"
				if o.To4() == nil {
					fam = "IPv6"
				}
				return "", nil, lost("with an " + fam + " cluster address (the captured one is " + old + ")")
			}
			if old != nwIP {
				moves = append(moves, old+"="+nwIP)
			}
			ips = append(ips, nwIP)
		}
		names = append(names, serviceName{IPs: ips, Base: name + "." + from})
	}
	sort.Strings(moves)
	return strings.Join(moves, ","), names, nil
}

// serviceEndpoints are the addresses of headless Service name's endpoints
// in slices, ready or not (the restore's own placeholders are not ready
// yet), a terminating one left out, sorted.
func serviceEndpoints(name string, slices []discoveryv1.EndpointSlice) []string {
	seen := map[string]bool{}
	var out []string
	for _, sl := range slices {
		if sl.Labels[discoveryv1.LabelServiceName] != name {
			continue
		}
		for _, ep := range sl.Endpoints {
			if ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
				continue
			}
			for _, ip := range ep.Addresses {
				if net.ParseIP(ip) != nil && !seen[ip] {
					seen[ip] = true
					out = append(out, ip)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

// serviceHostAliases are the /etc/hosts lines of names: each Service's
// names as a resolver completes them, one line per address, under the
// cluster domain domain. With the domain unknown (""), the name under it
// is left for the restoring agent to complete from the restored pod's
// resolver configuration (hostAlias.InClusterDomain), never guessed.
func serviceHostAliases(names []serviceName, domain string) []hostAlias {
	var out []hostAlias
	for _, n := range names {
		for _, ip := range n.IPs {
			a := hostAlias{IP: ip, Names: []string{n.Base, n.Base + ".svc"}}
			if domain != "" {
				a.Names = append(a.Names, n.Base+".svc."+domain)
			} else {
				a.InClusterDomain = []string{n.Base + ".svc"}
			}
			out = append(out, a)
		}
	}
	return out
}

// restoreClusterDomain is the cluster domain kubelet's /etc/hosts lines
// give the captured pods' names (<host>.<subdomain>.<ns>.svc.<domain>),
// "" when none of them says (pods without a subdomain).
func restoreClusterDomain(names [][]string) string {
	for _, ns := range names {
		for _, n := range ns {
			if _, d, ok := strings.Cut(n, ".svc."); ok && d != "" {
				return d
			}
		}
	}
	return ""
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
