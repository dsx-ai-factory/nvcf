// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Dynamo components that register through Kubernetes.
//
// With DYN_DISCOVERY_BACKEND=kubernetes a Dynamo worker has no etcd to
// capture with it. It writes its registration once, at startup, into a
// DynamoWorkerMetadata object in its namespace: named after its pod (and
// container), owned by its pod, listing its endpoints with the addresses
// it serves them at. A frontend routes to a worker when the worker's
// container is ready and an object of that name, owned by that pod,
// exists.
//
// A restored worker never registers again, and its replacement pod has
// another name, UID and IP. So a capture keeps each rank's registration
// objects and the rank's address (registrationsOf); the restore writes
// them again for the placeholder pod it restores into, named after it,
// owned by it, with the captured address replaced by the placeholder's
// wherever the objects name it (writeRegistrations): the endpoints'
// transports, and the URLs of the model card's files on the worker's
// system port, from which a frontend that has not loaded the model yet
// fetches its tokenizer. The worker's instance
// IDs in the objects stay those it was captured with: the restored
// process answers to them.
//
// When they are written depends on what holds the rank's readiness. In
// pod mode (DYN_KUBE_DISCOVERY_MODE=pod, the default) a frontend takes the
// pod's readiness, which nvsnap's readiness gate holds until the restore:
// the objects are written before it. In container mode it takes the
// container's own readiness, which the gate does not reach; a container
// with a readiness probe is held by it, one without is ready while it is
// still a placeholder (readyOnlyOnceRestored, of the placeholder's own
// spec). Such a rank's objects are written only once the restore
// succeeded, so nothing routes to the placeholder. A frontend joins an object that appears after its
// container is ready, so a late write only delays the route. The
// restored process does not need its object meanwhile: Dynamo writes
// it when it registers, which a restored process has done already.
// Agents that know only the first key find no registration for such a
// rank and start it cold, as they would have refused its capture.
//
// Both ends fail closed. A rank whose registration cannot be read, or
// whose transports or URLs name an address other than its pod's, is not
// captured. A restore whose registrations cannot be written does not run:
// its pods start cold, rather than run ready with no route to them.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"github.com/sirupsen/logrus"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// dynamoWorkerMetadata is the resource a Dynamo component registers
// itself as under Kubernetes discovery.
var dynamoWorkerMetadata = schema.GroupVersionResource{Group: "nvidia.com", Version: "v1alpha1", Resource: "dynamoworkermetadatas"}

// kubeRegistrationKey in a group record holds rank i's registrations
// (rankRegistrations, JSON), written before its restore.
const kubeRegistrationKey = "kubeRegistrations.%d"

// kubeRegistrationAfterRestoreKey holds instead the registrations of a
// rank the capture found a frontend could route to while a placeholder
// (readyOnlyOnceRestored), so an agent that knows only kubeRegistrationKey
// does not write them early. Whether a restore defers them is decided
// from the placeholder, not from the key (writeRegistrations).
const kubeRegistrationAfterRestoreKey = "kubeRegistrationsAfterRestore.%d"

// isKubeRegistrationKey reports whether k is a rank's registrations in a
// group record, under either key.
func isKubeRegistrationKey(k string) bool {
	return strings.HasPrefix(k, "kubeRegistrations.") || strings.HasPrefix(k, "kubeRegistrationsAfterRestore.")
}

// registrationRetry bounds the write of a restored rank's registrations:
// the restore ran, and giving up deletes its pods. A few API round trips;
// unmeasured, chosen to ride out an API server's brief unavailability.
var registrationRetry = struct{ first, most, total time.Duration }{time.Second, 4 * time.Second, 30 * time.Second}

// registrationAttemptTimeout bounds one attempt of that write, a create
// and, for an object written already, a get and an update: three API
// round trips of a few KiB, each normally milliseconds. Its callers'
// contexts carry no deadline (the restore ran; the write must not end with
// it) and the clients set no request timeout, so without it one call to an
// API server that does not answer holds the restore, and the pod's mark or
// disposal, forever. 10s abandons such a call with room for a second
// attempt inside registrationRetry.total. Unmeasured.
var registrationAttemptTimeout = 10 * time.Second

// registrationCleanupTimeout bounds deleteRegistrations: one list of the
// namespace's DynamoWorkerMetadata and a delete for each object a pod owns
// (a rank owns a few). Its callers run it on the way to disposing of a
// pod, with contexts that carry no deadline; a removal that does not
// finish in time is left to the garbage collector, which removes the
// objects with their pod. 30s, as registrationRetry.total. Unmeasured.
var registrationCleanupTimeout = 30 * time.Second

// kubeRegistrationBudget bounds the registrations one capture keeps in
// its group record, which shares a ConfigMap's 1 MiB with the rest of
// the record. A Dynamo worker's object is a few KiB (its model card).
const kubeRegistrationBudget = 256 << 10

// kubeDiscoveryRank reports a Dynamo component that registers as
// Kubernetes objects in its namespace.
func kubeDiscoveryRank(pod *corev1.Pod) bool {
	return webhook.DynamoComponent(pod) && webhook.DynamoDiscovery(pod) == "kubernetes"
}

// workerRegistration is one DynamoWorkerMetadata object of a rank.
type workerRegistration struct {
	// Suffix is the object's name after its pod's name: "" for the pod's
	// main container, "-<container>" for another.
	Suffix string `json:"suffix"`
	// Controller is whether the pod is the object's controlling owner.
	Controller bool            `json:"controller"`
	Spec       json.RawMessage `json:"spec"`
}

// rankRegistrations is what a capture keeps of a rank's registration.
type rankRegistrations struct {
	PodIP string `json:"podIP"`
	// PodIPs are every address of the pod, one per family (dual stack),
	// that the registration may advertise.
	PodIPs  []string             `json:"podIPs,omitempty"`
	Objects []workerRegistration `json:"objects"`
}

// registrationsOf reads the DynamoWorkerMetadata objects pod owns, to
// keep with its capture.
func (a *Agent) registrationsOf(ctx context.Context, pod *corev1.Pod) (rankRegistrations, error) {
	var out rankRegistrations
	if a.dynClient == nil {
		return out, fmt.Errorf("no client for custom resources")
	}
	ip := pod.Status.PodIP
	if net.ParseIP(ip).To4() == nil {
		return out, fmt.Errorf("pod %s has no IPv4 address (%q)", pod.Name, ip)
	}
	list, err := a.dynClient.Resource(dynamoWorkerMetadata).Namespace(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return out, fmt.Errorf("list DynamoWorkerMetadata in %s: %w", pod.Namespace, err)
	}
	out.PodIP, out.PodIPs = ip, podIPsOf(pod)
	for i := range list.Items {
		o := &list.Items[i]
		owner, controller := false, false
		for _, r := range o.GetOwnerReferences() {
			if r.UID == pod.UID {
				owner, controller = true, r.Controller != nil && *r.Controller
			}
		}
		if !owner {
			continue
		}
		if !strings.HasPrefix(o.GetName(), pod.Name) {
			return out, fmt.Errorf("DynamoWorkerMetadata %s is owned by pod %s but not named after it", o.GetName(), pod.Name)
		}
		spec, found, err := unstructured.NestedFieldNoCopy(o.Object, "spec")
		if err != nil || !found {
			return out, fmt.Errorf("DynamoWorkerMetadata %s has no spec", o.GetName())
		}
		raw, err := json.Marshal(spec)
		if err != nil {
			return out, fmt.Errorf("DynamoWorkerMetadata %s: %w", o.GetName(), err)
		}
		if other := foreignAddress(raw, out.PodIPs); other != "" {
			// An address the restore would not know to replace.
			return out, fmt.Errorf("DynamoWorkerMetadata %s serves at %s, not at its pod's addresses %v", o.GetName(), other, out.PodIPs)
		}
		out.Objects = append(out.Objects, workerRegistration{Suffix: strings.TrimPrefix(o.GetName(), pod.Name), Controller: controller, Spec: raw})
	}
	if len(out.Objects) == 0 {
		return out, fmt.Errorf("pod %s owns no DynamoWorkerMetadata: it has not registered", pod.Name)
	}
	return out, nil
}

// readyOnlyOnceRestored fails for a rank a frontend could route to before
// its restore runs, were its registration written then. In container mode
// a frontend takes a container's own readiness, which nvsnap's readiness
// gate does not reach: a container without a readiness probe is ready
// while it is still a placeholder. Such a rank's registration is written
// after its restore (kubeRegistrationAfterRestoreKey).
func readyOnlyOnceRestored(pod *corev1.Pod) error {
	container := false
	for _, c := range pod.Spec.Containers {
		// A value that cannot be known here counts as container mode.
		if v, known := containerEnv(c, "DYN_KUBE_DISCOVERY_MODE"); !known || v == "container" {
			container = true
		}
	}
	if !container {
		return nil // pod mode: the pod's readiness, which the gate holds
	}
	name := gpuContainer(pod)
	for _, c := range pod.Spec.Containers {
		if c.Name == name && c.ReadinessProbe == nil {
			return fmt.Errorf("container %s of pod %s has no readiness probe: in container discovery mode it would be routed to before its restore", name, pod.Name)
		}
	}
	return nil
}

// containerEnv returns the value of the environment variable name in
// container c as Kubernetes resolves it: envFrom first, then env in order,
// the last definition winning, each value with $(VAR) expanded from the
// variables defined before it and $$ an escaped $ (expandEnv). known is
// false when the value depends on what cannot be read from the spec: a
// valueFrom, an envFrom, or a reference to a variable not defined before
// it (Kubernetes also defines service variables).
func containerEnv(c corev1.Container, name string) (value string, known bool) {
	type val struct {
		s     string
		known bool
	}
	vars := map[string]val{}
	lookup := func(n string) (val, bool) {
		if v, ok := vars[n]; ok {
			return v, true
		}
		return val{}, false
	}
	for _, e := range c.Env {
		if e.ValueFrom != nil {
			vars[e.Name] = val{known: false}
			continue
		}
		ok := true
		s := expandEnv(e.Value, func(ref string) string {
			v, defined := lookup(ref)
			if !defined || !v.known {
				ok = false
				return "$(" + ref + ")"
			}
			return v.s
		})
		vars[e.Name] = val{s: s, known: ok}
	}
	if v, ok := vars[name]; ok {
		return v.s, v.known
	}
	return "", len(c.EnvFrom) == 0
}

// expandEnv expands input as Kubernetes expands an environment value
// (k8s.io/kubernetes third_party/forked/golang/expansion): $(NAME) is
// mapping(NAME), $$ is $, and any other $ is left as it is.
func expandEnv(input string, mapping func(string) string) string {
	var b strings.Builder
	checkpoint := 0
	for cursor := 0; cursor < len(input); cursor++ {
		if input[cursor] != '$' || cursor+1 >= len(input) {
			continue
		}
		b.WriteString(input[checkpoint:cursor])
		rest := input[cursor+1:]
		advance := 1
		switch rest[0] {
		case '$':
			b.WriteByte('$')
		case '(':
			if end := strings.IndexByte(rest, ')'); end > 0 {
				b.WriteString(mapping(rest[1:end]))
				advance = end + 1
			} else {
				b.WriteString("$(")
			}
		default:
			b.WriteByte('$')
			b.WriteByte(rest[0])
		}
		cursor += advance
		checkpoint = cursor + 1
	}
	return b.String() + input[checkpoint:]
}

// recordRegistrations reads every Kubernetes-discovery rank's
// registrations into data, a group record's capture outcome.
func (a *Agent) recordRegistrations(ctx context.Context, ranks []*corev1.Pod) (map[string]string, error) {
	data := map[string]string{}
	total := 0
	for i, r := range ranks {
		if !kubeDiscoveryRank(r) {
			continue
		}
		regs, err := a.registrationsOf(ctx, r)
		if err != nil {
			return nil, err
		}
		b, err := json.Marshal(regs)
		if err != nil {
			return nil, err
		}
		if total += len(b); total > kubeRegistrationBudget {
			return nil, fmt.Errorf("the ranks' registrations take more than %d bytes", kubeRegistrationBudget)
		}
		key := kubeRegistrationKey
		if readyOnlyOnceRestored(r) != nil {
			key = kubeRegistrationAfterRestoreKey
		}
		data[fmt.Sprintf(key, i)] = string(b)
	}
	return data, nil
}

// pendingRegistration is one registration object a restore writes after
// its restore succeeded.
type pendingRegistration struct {
	pod        *corev1.Pod
	name       string
	controller bool
	spec       map[string]any
}

// writeRegistrations writes, for every rank of a group restore, the
// registrations its capture kept (record, the group record's data), as
// the placeholder pod's. Those of a rank a frontend could route to while
// it is a placeholder are not written: they are returned, checked and
// their instance IDs claimed, for writeRestoredRegistrations once the
// restore succeeded.
func (a *Agent) writeRegistrations(ctx context.Context, record map[string]string, ranks []*corev1.Pod) ([]pendingRegistration, error) {
	var later []pendingRegistration
	for i, p := range ranks {
		v := record[fmt.Sprintf(kubeRegistrationKey, i)]
		if w := record[fmt.Sprintf(kubeRegistrationAfterRestoreKey, i)]; w != "" {
			if v != "" {
				return nil, fmt.Errorf("rank %d: the capture kept its registration twice", i)
			}
			v = w
		}
		// Whether a frontend could route to the placeholder before its
		// restore is the placeholder's own spec, not the captured pod's:
		// a rollout may drop a readiness probe or change the discovery
		// mode without changing what is restored.
		after := readyOnlyOnceRestored(p) != nil
		if v == "" {
			if kubeDiscoveryRank(p) {
				return nil, fmt.Errorf("rank %d (%s) registers through Kubernetes, and its capture kept no registration", i, p.Name)
			}
			continue
		}
		if a.dynClient == nil {
			return nil, fmt.Errorf("no client for custom resources")
		}
		var regs rankRegistrations
		if err := json.Unmarshal([]byte(v), &regs); err != nil {
			return nil, fmt.Errorf("rank %d: registrations: %w", i, err)
		}
		if err := a.instanceIDsFree(ctx, p, regs); err != nil {
			return nil, fmt.Errorf("rank %d: %w", i, err)
		}
		ip := p.Status.PodIP
		if net.ParseIP(ip).To4() == nil {
			return nil, fmt.Errorf("placeholder %s has no IPv4 address (%q)", p.Name, ip)
		}
		for _, o := range regs.Objects {
			spec, err := movePodAddresses(o.Spec, append([]string{regs.PodIP}, regs.PodIPs...), podIPsOf(p))
			if err != nil {
				return nil, fmt.Errorf("rank %d: %w", i, err)
			}
			if after {
				later = append(later, pendingRegistration{pod: p, name: p.Name + o.Suffix, controller: o.Controller, spec: spec})
				continue
			}
			if err := a.applyRegistration(ctx, p, p.Name+o.Suffix, o.Controller, spec); err != nil {
				return nil, err
			}
		}
	}
	return later, nil
}

// writeRestoredRegistrations writes the registrations writeRegistrations
// left for after the restore, which has succeeded. A write that keeps
// failing is an error: the restored ranks run with no route to them, and
// the caller ends them. What it wrote is removed first, so no frontend
// routes to some of them meanwhile. The writes share one budget,
// registrationRetry.total, every attempt included; the removal has its own
// (deleteRegistrationsOf).
func (a *Agent) writeRestoredRegistrations(ctx context.Context, regs []pendingRegistration) error {
	if len(regs) == 0 {
		return nil
	}
	octx, ocancel := context.WithTimeout(ctx, registrationRetry.total)
	defer ocancel()
	var last error
	for _, r := range regs {
		err := retryUntil(octx, registrationRetry.first, registrationRetry.most, registrationRetry.total, func() (bool, error) {
			actx, cancel := context.WithTimeout(octx, registrationAttemptTimeout)
			defer cancel()
			err := a.applyRegistration(actx, r.pod, r.name, r.controller, r.spec)
			return err == nil, err
		})
		if err != nil {
			last = err
			break
		}
	}
	if last == nil {
		return nil
	}
	pods := make([]*corev1.Pod, 0, len(regs))
	for _, r := range regs {
		pods = append(pods, r.pod)
	}
	if derr := a.deleteRegistrationsOf(ctx, pods); derr != nil {
		a.log.WithError(derr).Warn("CRIU restore: cannot remove the restored ranks' registrations; they go with their pods")
	}
	return fmt.Errorf("write the restored ranks' registrations: %w", last)
}

// applyRegistration creates DynamoWorkerMetadata name in pod's namespace,
// owned by pod, with spec; an object of that name pod already owns is
// overwritten (a restore driven again), any other is an error.
func (a *Agent) applyRegistration(ctx context.Context, pod *corev1.Pod, name string, controller bool, spec map[string]any) error {
	no := false
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": dynamoWorkerMetadata.GroupVersion().String(),
		"kind":       "DynamoWorkerMetadata",
		"metadata":   map[string]any{"name": name, "namespace": pod.Namespace},
		"spec":       spec,
	}}
	obj.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID,
		Controller: &controller, BlockOwnerDeletion: &no,
	}})
	api := a.dynClient.Resource(dynamoWorkerMetadata).Namespace(pod.Namespace)
	_, err := api.Create(ctx, obj, metav1.CreateOptions{})
	if !apierrors.IsAlreadyExists(err) {
		if err != nil {
			return fmt.Errorf("create DynamoWorkerMetadata %s/%s: %w", pod.Namespace, name, err)
		}
		return nil
	}
	cur, err := api.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get DynamoWorkerMetadata %s/%s: %w", pod.Namespace, name, err)
	}
	mine := false
	for _, r := range cur.GetOwnerReferences() {
		mine = mine || r.UID == pod.UID
	}
	if !mine {
		return fmt.Errorf("DynamoWorkerMetadata %s/%s exists and is not the placeholder's", pod.Namespace, name)
	}
	obj.SetResourceVersion(cur.GetResourceVersion())
	if _, err := api.Update(ctx, obj, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update DynamoWorkerMetadata %s/%s: %w", pod.Namespace, name, err)
	}
	return nil
}

// podIPsOf returns the pod's addresses: status.podIPs, and status.podIP
// when it is not among them.
func podIPsOf(pod *corev1.Pod) []string {
	var out []string
	for _, a := range pod.Status.PodIPs {
		if a.IP != "" && !slices.Contains(out, a.IP) {
			out = append(out, a.IP)
		}
	}
	if ip := pod.Status.PodIP; ip != "" && !slices.Contains(out, ip) {
		out = append([]string{ip}, out...)
	}
	return out
}

// movePodAddresses returns spec (JSON) with each address of the captured
// pod (old) replaced by the placeholder's address of the same family
// (new). Addresses are compared as parsed addresses (addressTokens), so
// every form matches: IPv4, IPv6 in any notation, an IPv4-mapped IPv6
// address (which keeps its form, ::ffff: and the placeholder's IPv4
// address), bracketed or not. It fails when the result would still
// advertise an address that is not the placeholder's where a peer
// connects (foreignAddress): one of a family the placeholder has no
// address of, or one the capture did not know to move. Such a
// registration is not written: it would route to the captured pod's
// address.
func movePodAddresses(spec json.RawMessage, old, new []string) (map[string]any, error) {
	// Numbers decoded exactly: instance IDs are integers of up to 53 bits.
	d := json.NewDecoder(bytes.NewReader(spec))
	d.UseNumber()
	var v map[string]any
	if err := d.Decode(&v); err != nil {
		return nil, fmt.Errorf("registration spec: %w", err)
	}
	var v4, v6 netip.Addr
	for _, a := range parseAddrs(new) {
		switch {
		case a.Is4() && !v4.IsValid():
			v4 = a
		case a.Is6() && !v6.IsValid():
			v6 = a
		}
	}
	from := parseAddrs(old)
	walkStrings(v, false, func(s string, _ bool) string {
		var b strings.Builder
		last := 0
		for _, t := range addressTokens(s) {
			if t.unparsed || !slices.Contains(from, t.addr) {
				continue
			}
			to := v6
			if t.addr.Is4() {
				to = v4
			}
			if !to.IsValid() {
				continue // left as it is: foreignAddress refuses it
			}
			b.WriteString(s[last:t.start])
			if t.mapped {
				b.WriteString(netip.AddrFrom16(to.As16()).String())
			} else {
				b.WriteString(to.String())
			}
			last = t.end
		}
		b.WriteString(s[last:])
		return b.String()
	})
	moved, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("registration spec: %w", err)
	}
	if other := foreignAddress(moved, new); other != "" {
		return nil, fmt.Errorf("the registration would serve at %s, not at the placeholder's addresses %v", other, new)
	}
	return v, nil
}

// parseAddrs returns the addresses of ips that parse, unmapped (an
// IPv4-mapped IPv6 address as its IPv4 address).
func parseAddrs(ips []string) []netip.Addr {
	var out []netip.Addr
	for _, s := range ips {
		if a, err := netip.ParseAddr(s); err == nil {
			out = append(out, a.Unmap())
		}
	}
	return out
}

// foreignAddress returns an address other than ips that spec names where
// a peer would connect to it: an address (addressTokens, compared as
// parsed addresses), or a host name, in a string under a "transport" key,
// or in a URL. A run that looks like an IPv6 address but does not parse
// as one (an address with its port and no brackets) is foreign too: the
// restore cannot tell what to replace. "" when there is none.
func foreignAddress(spec json.RawMessage, ips []string) string {
	var v any
	if err := json.Unmarshal(spec, &v); err != nil {
		return "unparseable spec"
	}
	own := parseAddrs(ips)
	other := ""
	walkStrings(v, false, func(s string, transport bool) string {
		if other != "" || (!transport && !strings.Contains(s, "://")) {
			return s
		}
		toks := addressTokens(s)
		if strings.Contains(s, "://") {
			// A URL's host, with or without a port: a name the restore
			// cannot move.
			if u, err := url.Parse(s); err == nil {
				if h := u.Hostname(); h != "" {
					if _, perr := netip.ParseAddr(h); perr != nil {
						other = s
						return s
					}
				}
			}
		}
		if len(toks) == 0 && hostPort.MatchString(s) {
			// A host named, not addressed: the restore cannot move it.
			other = s
			return s
		}
		for _, t := range toks {
			if t.unparsed || !slices.Contains(own, t.addr) {
				other = s[t.start:t.end]
				return s
			}
		}
		return s
	})
	return other
}

// addrToken is an address addressTokens found in a string, at
// [start, end).
type addrToken struct {
	start, end int
	// addr is the address, unmapped: an IPv4-mapped IPv6 address is its
	// IPv4 address, and mapped is set.
	addr   netip.Addr
	mapped bool
	// unparsed is a run that looks like an IPv6 address (it holds "::")
	// but does not parse as one, such as an address with its port and no
	// brackets.
	unparsed bool
}

// addressTokens returns the addresses written in s, in order and not
// overlapping. Each longest run of hex digits, colons and dots is one
// candidate. One with a colon, not part of a longer run of letters and
// digits, is an IPv6 address when it parses as one (in any notation,
// IPv4-mapped included), or unparsed when it holds "::"; otherwise, and
// for a run with no colon, the dotted-quad IPv4 addresses in it that are
// not part of a longer run of digits and dots are (10.0.0.1 in
// 10.0.0.1:80 and in a10.0.0.1, not in 10.0.0.12 nor 10.0.0.1.5).
func addressTokens(s string) []addrToken {
	var out []addrToken
	for i := 0; i < len(s); {
		if !isAddrChar(s[i]) {
			i++
			continue
		}
		j := i
		for j < len(s) && isAddrChar(s[j]) {
			j++
		}
		run := s[i:j]
		bounded := (i == 0 || !isWordChar(s[i-1])) && (j == len(s) || !isWordChar(s[j]))
		if strings.Contains(run, ":") && bounded {
			if a, err := netip.ParseAddr(run); err == nil {
				out = append(out, addrToken{start: i, end: j, addr: a.Unmap(), mapped: a.Is4In6()})
				i = j
				continue
			}
			if strings.Contains(run, "::") {
				out = append(out, addrToken{start: i, end: j, unparsed: true})
			}
		}
		out = append(out, ipv4In(s, i, j)...)
		i = j
	}
	return out
}

// ipv4In returns the dotted-quad IPv4 addresses in s[i:j] that are not
// part of a longer run of digits and dots.
func ipv4In(s string, i, j int) []addrToken {
	var out []addrToken
	for k := i; k < j; {
		if !isDigitOrDot(s[k]) {
			k++
			continue
		}
		l := k
		for l < j && isDigitOrDot(s[l]) {
			l++
		}
		if a, err := netip.ParseAddr(s[k:l]); err == nil && a.Is4() {
			out = append(out, addrToken{start: k, end: l, addr: a})
		}
		k = l
	}
	return out
}

func isAddrChar(c byte) bool {
	return c == ':' || c == '.' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isWordChar(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isDigitOrDot(c byte) bool { return c == '.' || (c >= '0' && c <= '9') }

// hostPort matches a host name with a port, as a transport or URL names a
// peer by name.
var hostPort = regexp.MustCompile(`(^|//)[A-Za-z][-A-Za-z0-9.]*:[0-9]+`)

// walkStrings replaces, in place, every string of v with f's result; f
// learns whether the string is under a "transport" key.
func walkStrings(v any, in bool, f func(s string, transport bool) string) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			t[k] = walkStrings(e, in || k == "transport", f)
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = walkStrings(e, in, f)
		}
		return t
	case string:
		return f(t, in)
	case json.Number:
		// As an unstructured object holds numbers.
		if i, err := t.Int64(); err == nil {
			return i
		}
		f, _ := t.Float64()
		return f
	default:
		return v
	}
}

// writeGroupRegistrations is writeRegistrations for group record key.
func (c *criuAutoRestorer) writeGroupRegistrations(ctx context.Context, key string, ranks []*corev1.Pod) ([]pendingRegistration, error) {
	needed := false
	for _, p := range ranks {
		needed = needed || kubeDiscoveryRank(p)
	}
	cm, err := c.a.kubeClient.CoreV1().ConfigMaps(c.a.criuFailedNamespace()).Get(ctx, criuGroupConfigMapName(key), metav1.GetOptions{})
	if err != nil {
		if !needed && apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("group record: %w", err)
	}
	return c.a.writeRegistrations(ctx, cm.Data, ranks)
}

// instanceIDsFree fails when another live pod of p's namespace answers
// to an instance ID that regs does. The restored process answers to the
// IDs it was captured with: two replicas restored from one capture would
// both claim them, and a frontend routes an ID to one of them. The first
// restore keeps them; a later one starts cold.
//
// Two restores at once must not both pass: each ID is claimed first with
// an object only one pod can create (claimInstanceID). Then the
// registrations of the namespace are checked, for a pod that registered
// the ID itself (the captured pod, before its capture stopped it). A pod
// gone or terminating holds nothing: the captured pod is deleted as its
// replacement is admitted, and its objects outlive it until the garbage
// collector removes them.
func (a *Agent) instanceIDsFree(ctx context.Context, p *corev1.Pod, regs rankRegistrations) error {
	mine := map[string]bool{}
	var ids []string
	for _, o := range regs.Objects {
		for _, id := range instanceIDs(o.Spec) {
			if !mine[id] {
				mine[id] = true
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		return fmt.Errorf("the captured registration names no instance ID")
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := a.claimInstanceID(ctx, p, id); err != nil {
			return err
		}
	}
	list, err := a.dynClient.Resource(dynamoWorkerMetadata).Namespace(p.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list DynamoWorkerMetadata in %s: %w", p.Namespace, err)
	}
	for i := range list.Items {
		o := &list.Items[i]
		raw, err := json.Marshal(o.Object["spec"])
		if err != nil {
			continue
		}
		shared := ""
		for _, id := range instanceIDs(raw) {
			if mine[id] {
				shared = id
				break
			}
		}
		if shared == "" {
			continue
		}
		live, err := a.ownerLive(ctx, p, o.GetNamespace(), o.GetOwnerReferences())
		if err != nil {
			return err
		}
		if live {
			return fmt.Errorf("instance %s of the capture is registered by DynamoWorkerMetadata %s of a running pod (another replica restored from the same capture)", shared, o.GetName())
		}
	}
	return nil
}

// instanceClaimPrefix names the ConfigMap that claims a Dynamo instance ID
// in a namespace for the pod that owns it.
const instanceClaimPrefix = "nvsnap-dynamo-instance-"

// claimInstanceID makes p the holder of instance ID id in its namespace:
// a ConfigMap of that name, owned by p, so it goes when p goes. Creating
// it is atomic; one a pod gone or terminating holds is taken over with a
// compare-and-swap update. Held by another live pod, it fails.
func (a *Agent) claimInstanceID(ctx context.Context, p *corev1.Pod, id string) error {
	if a.kubeClient == nil {
		return fmt.Errorf("no Kubernetes client")
	}
	no := false
	name := instanceClaimPrefix + id
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: p.Namespace,
		Labels:          map[string]string{"app.kubernetes.io/managed-by": "nvsnap"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: p.Name, UID: p.UID, BlockOwnerDeletion: &no}},
	}, Data: map[string]string{"pod": p.Name}}
	api := a.kubeClient.CoreV1().ConfigMaps(p.Namespace)
	_, err := api.Create(ctx, cm, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("claim instance %s: %w", id, err)
	}
	cur, err := api.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("claim instance %s: %w", id, err)
	}
	for _, r := range cur.OwnerReferences {
		if r.UID == p.UID {
			return nil // this pod's, from an earlier attempt
		}
	}
	live, err := a.ownerLive(ctx, p, p.Namespace, cur.OwnerReferences)
	if err != nil {
		return err
	}
	if live {
		return fmt.Errorf("instance %s of the capture is held by pod %s (another replica restored from the same capture)", id, cur.Data["pod"])
	}
	cm.ResourceVersion = cur.ResourceVersion
	if _, err := api.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("claim instance %s from a pod that is gone: %w", id, err)
	}
	return nil
}

// ownerLive reports whether a pod among refs, other than p, exists in ns
// with that UID and is not terminating.
func (a *Agent) ownerLive(ctx context.Context, p *corev1.Pod, ns string, refs []metav1.OwnerReference) (bool, error) {
	for _, r := range refs {
		if r.Kind != "Pod" || r.UID == p.UID {
			continue
		}
		if a.kubeClient == nil {
			return true, nil // cannot tell: held
		}
		o, err := a.kubeClient.CoreV1().Pods(ns).Get(ctx, r.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("get pod %s/%s: %w", ns, r.Name, err)
		}
		if o.UID == r.UID && o.DeletionTimestamp == nil {
			return true, nil
		}
	}
	return false, nil
}

// deleteRegistrations removes the DynamoWorkerMetadata objects pod uid
// owns in ns: a placeholder that starts cold in place registers anew, and
// the restored registration (the capture's instance IDs at its address)
// must not route to it meanwhile.
func (a *Agent) deleteRegistrations(ctx context.Context, ns string, uid types.UID) error {
	return a.deleteRegistrationsOf(ctx, []*corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Namespace: ns, UID: uid}}})
}

// deleteRegistrationsOf removes the DynamoWorkerMetadata objects pods own,
// with one list of each of their namespaces, those of earlier pods first.
//
// Bounded by registrationCleanupTimeout for all of them, apart from ctx's
// cancellation: a removal on the way to disposing of pods runs though the
// work that called it was cancelled, and does not hold the disposal for
// longer however many pods it is for.
func (a *Agent) deleteRegistrationsOf(ctx context.Context, pods []*corev1.Pod) error {
	if a.dynClient == nil || len(pods) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), registrationCleanupTimeout)
	defer cancel()
	var namespaces []string
	order := map[string]map[types.UID]int{} // namespace: owner UID: its place in pods
	for i, p := range pods {
		if order[p.Namespace] == nil {
			order[p.Namespace] = map[types.UID]int{}
			namespaces = append(namespaces, p.Namespace)
		}
		if _, ok := order[p.Namespace][p.UID]; !ok {
			order[p.Namespace][p.UID] = i
		}
	}
	var first error
	for _, ns := range namespaces {
		api := a.dynClient.Resource(dynamoWorkerMetadata).Namespace(ns)
		list, err := api.List(ctx, metav1.ListOptions{})
		if err != nil {
			first = cmp.Or(first, err)
			continue
		}
		type owned struct {
			obj   *unstructured.Unstructured
			place int
		}
		var del []owned
		for i := range list.Items {
			for _, r := range list.Items[i].GetOwnerReferences() {
				if place, ok := order[ns][r.UID]; ok {
					del = append(del, owned{&list.Items[i], place})
					break
				}
			}
		}
		slices.SortStableFunc(del, func(x, y owned) int { return x.place - y.place })
		for _, o := range del {
			// Bound to the object listed: one of the same name a later
			// restore wrote is not removed (Conflict).
			oid := o.obj.GetUID()
			if err := api.Delete(ctx, o.obj.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &oid}}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				first = cmp.Or(first, err)
				if ctx.Err() != nil {
					return first
				}
			}
		}
	}
	return first
}

// unregisterRestored removes, best effort, the registration of a restored
// pod whose engine died, ahead of the pod's deletion: a frontend takes a
// container without a readiness probe as ready with no engine in it
// (readyOnlyOnceRestored), and the objects outlive their pod until the
// garbage collector removes them.
func (a *Agent) unregisterRestored(ctx context.Context, pod *corev1.Pod) {
	a.unregisterRestoredPods(ctx, []*corev1.Pod{pod})
}

// unregisterRestoredPods is unregisterRestored for several pods, with one
// cleanup (deleteRegistrationsOf): the registrations of earlier pods go
// first.
func (a *Agent) unregisterRestoredPods(ctx context.Context, pods []*corev1.Pod) {
	var ranks []*corev1.Pod
	for _, p := range pods {
		if kubeDiscoveryRank(p) {
			ranks = append(ranks, p)
		}
	}
	if err := a.deleteRegistrationsOf(ctx, ranks); err != nil {
		names := make([]string, len(ranks))
		for i, p := range ranks {
			names[i] = p.Namespace + "/" + p.Name
		}
		a.log.WithError(err).WithField("pods", names).Warn("CRIU restore: cannot remove the registrations of restored pods whose engine died; they go with the pods")
	}
}

// instanceIDs returns the values of every "instance_id" key in spec.
func instanceIDs(spec json.RawMessage) []string {
	d := json.NewDecoder(bytes.NewReader(spec))
	d.UseNumber()
	var v any
	if d.Decode(&v) != nil {
		return nil
	}
	var out []string
	var walk func(any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			for k, e := range t {
				if k == "instance_id" {
					out = append(out, fmt.Sprint(e))
					continue
				}
				walk(e)
			}
		case []any:
			for _, e := range t {
				walk(e)
			}
		}
	}
	walk(v)
	return out
}

// coldInPlaceAllowed reports whether a placeholder refused for its node may
// start cold in place. One that registers through Kubernetes registers anew
// as it starts, and the restored registration must not route to it
// meanwhile: it is removed first, and when it cannot be, the pod is deleted
// instead (the registration is the pod's, so it goes with it).
func (a *Agent) coldInPlaceAllowed(ctx context.Context, ns string, uid types.UID, kube bool, log *logrus.Entry) bool {
	if !kube {
		return true
	}
	if err := a.deleteRegistrations(ctx, ns, uid); err != nil {
		log.WithError(err).Warn("CRIU auto-restore: cannot remove the restored registration; deleting the pod instead of starting it cold in place")
		return false
	}
	return true
}
