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
// owned by it, with the captured address and names replaced by the
// placeholder's where they are a host (writeRegistrations, movePod,
// hostPosition): the endpoints' transports, the hosts of the URLs of the
// model card's files on the worker's system port, from which a frontend
// that has not loaded the model yet fetches its tokenizer, and a field
// whose whole value is a host, such as an SGLang prefill worker's
// bootstrap host. Paths, JSON keys and other text are the restored
// process's own and keep the captured text. The worker's instance IDs in the objects stay those it
// was captured with: the restored process answers to them.
//
// They are written only once the restore succeeded, whatever holds the
// rank's readiness: a placeholder can look ready before its engine is
// restored (a sidecar may answer its GPU container's probe on the shared
// pod network), and nothing may route to it meanwhile. A frontend joins
// an object that appears after its container is ready, so a late write
// only delays the route. The restored process does not need its object
// meanwhile: Dynamo writes it when it registers, which a restored process
// has done already.
//
// Both ends fail closed. A rank whose registration cannot be read, names
// an address other than its pod's (or a host other than its pod's where a
// peer connects), or holds its address or qualified name in text that is
// no host, is not captured; a restore that would leave a captured address
// or name in place does not write it. A restore whose registrations cannot be written does not run:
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
	"unicode"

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
// (rankRegistrations, JSON).
const kubeRegistrationKey = "kubeRegistrations.%d"

// kubeRegistrationAfterRestoreKey is read as kubeRegistrationKey: earlier
// captures kept some ranks' registrations under it. No capture writes it.
const kubeRegistrationAfterRestoreKey = "kubeRegistrationsAfterRestore.%d"

// kubeServicesKey in a group record holds the names of the Services of
// a namespace of its ranks at capture (JSON list), once per namespace:
// <hostname>.<service> resolves through that namespace (namespaceLocal).
// No key, or one that does not parse, means they are not known.
const kubeServicesKey = "kubeServices.%s"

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
// round trips of a few KiB, each normally milliseconds. It bounds, too, a
// rank's checks before the restore (registrationsFree). Its callers'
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
	PodIPs []string `json:"podIPs,omitempty"`
	// The pod's names (podIdentity): a registration that names the pod
	// by one of them names the restored pod by its own. Empty in a
	// record from before they were kept: names are then neither moved
	// nor judged by them.
	Hostname  string               `json:"hostname,omitempty"`
	Subdomain string               `json:"subdomain,omitempty"`
	Namespace string               `json:"namespace,omitempty"`
	Node      string               `json:"node,omitempty"`
	Objects   []workerRegistration `json:"objects"`
}

// identity is the captured pod's podIdentity.
func (r rankRegistrations) identity() podIdentity {
	return podIdentity{IPs: append([]string{r.PodIP}, r.PodIPs...), Hostname: r.Hostname, Subdomain: r.Subdomain, Namespace: r.Namespace, Node: r.Node}
}

// namespaceServices lists the names of ns's Services whose pods have
// names in it (namespaceLocal): every Service but an ExternalName one.
// CoreDNS answers <hostname>.<service> for a headless Service and for a
// ClusterIP one alike, for a pod whose subdomain is the Service.
// headless are the headless ones among them, the only ones Kubernetes
// guarantees a pod's <hostname>.<subdomain> name through. ok is false
// when they could not be listed.
func (a *Agent) namespaceServices(ctx context.Context, ns string) (names, headless []string, ok bool) {
	if a.kubeClient == nil {
		return nil, nil, false
	}
	list, err := a.kubeClient.CoreV1().Services(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		if a.log != nil {
			a.log.WithError(err).WithField("namespace", ns).Warn("Kubernetes discovery: the namespace's Services could not be listed; a restore into another namespace refuses every host of two to four labels")
		}
		return nil, nil, false
	}
	names, headless = []string{}, []string{}
	for _, s := range list.Items {
		if s.Spec.Type != corev1.ServiceTypeExternalName {
			names = append(names, s.Name)
			if s.Spec.ClusterIP == corev1.ClusterIPNone {
				headless = append(headless, s.Name)
			}
		}
	}
	sort.Strings(names)
	sort.Strings(headless)
	return names, headless, true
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
	return registrationsIn(pod, list.Items)
}

// registrationsIn is registrationsOf over the DynamoWorkerMetadata objects
// items of pod's namespace, as listed.
func registrationsIn(pod *corev1.Pod, items []unstructured.Unstructured) (rankRegistrations, error) {
	var out rankRegistrations
	ip := pod.Status.PodIP
	if net.ParseIP(ip).To4() == nil {
		return out, fmt.Errorf("pod %s has no IPv4 address (%q)", pod.Name, ip)
	}
	out.PodIP, out.PodIPs = ip, podIPsOf(pod)
	id := podIdentityOf(pod)
	out.Hostname, out.Subdomain, out.Namespace, out.Node = id.Hostname, id.Subdomain, id.Namespace, id.Node
	for i := range items {
		o := &items[i]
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
		if other := foreignHost(raw, id); other != "" {
			// A host the restore would not know to replace.
			return out, fmt.Errorf("DynamoWorkerMetadata %s serves at %s, not at its pod's addresses %v or names", o.GetName(), other, out.PodIPs)
		}
		out.Objects = append(out.Objects, workerRegistration{Suffix: strings.TrimPrefix(o.GetName(), pod.Name), Controller: controller, Spec: raw})
	}
	if len(out.Objects) == 0 {
		return out, fmt.Errorf("pod %s owns no DynamoWorkerMetadata: it has not registered", pod.Name)
	}
	return out, nil
}

// recordRegistrations reads every Kubernetes-discovery rank's
// registrations into data, a group record's capture outcome, and the
// Services of their namespaces, once per namespace (kubeServicesKey).
// The registrations must fit kubeRegistrationBudget; a namespace's
// Services that do not fit what is left are not kept, and its restore
// into another namespace then refuses every host of two to four labels.
func (a *Agent) recordRegistrations(ctx context.Context, ranks []*corev1.Pod) (map[string]string, error) {
	data := map[string]string{}
	total := 0
	var namespaces []string
	for i, r := range ranks {
		if !kubeDiscoveryRank(r) {
			continue
		}
		regs, err := a.registrationsOf(ctx, r)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(namespaces, r.Namespace) {
			namespaces = append(namespaces, r.Namespace)
		}
		b, err := json.Marshal(regs)
		if err != nil {
			return nil, err
		}
		if total += len(b); total > kubeRegistrationBudget {
			return nil, fmt.Errorf("the ranks' registrations take more than %d bytes", kubeRegistrationBudget)
		}
		data[fmt.Sprintf(kubeRegistrationKey, i)] = string(b)
	}
	for _, ns := range namespaces {
		names, _, ok := a.namespaceServices(ctx, ns)
		if !ok {
			continue
		}
		b, err := json.Marshal(names)
		if err != nil {
			return nil, err
		}
		if total+len(b) > kubeRegistrationBudget {
			if a.log != nil {
				a.log.WithField("namespace", ns).WithField("services", len(names)).Warn("Kubernetes discovery: the namespace's Services do not fit the record; a restore into another namespace refuses every host of two to four labels")
			}
			continue
		}
		total += len(b)
		data[fmt.Sprintf(kubeServicesKey, ns)] = string(b)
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

// writeRegistrations prepares, for every rank of a group restore, the
// registrations its capture kept (record, the group record's data), as
// the placeholder pod's: it checks them, moves them to the placeholder's
// addresses and claims their instance IDs, and returns them for
// writeRestoredRegistrations once the restore succeeded. None is written
// before: a placeholder can look ready while its engine is not restored.
func (a *Agent) writeRegistrations(ctx context.Context, record map[string]string, ranks []*corev1.Pod) ([]pendingRegistration, error) {
	var later []pendingRegistration
	type services struct {
		names, headless []string
		ok              bool
	}
	targets := map[string]services{} // one list per placeholder namespace
	for i, p := range ranks {
		v := record[fmt.Sprintf(kubeRegistrationKey, i)]
		if w := record[fmt.Sprintf(kubeRegistrationAfterRestoreKey, i)]; w != "" {
			if v != "" {
				return nil, fmt.Errorf("rank %d: the capture kept its registration twice", i)
			}
			v = w
		}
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
		ip := p.Status.PodIP
		if net.ParseIP(ip).To4() == nil {
			return nil, fmt.Errorf("placeholder %s has no IPv4 address (%q)", p.Name, ip)
		}
		old := regs.identity()
		if v, ok := record[fmt.Sprintf(kubeServicesKey, regs.Namespace)]; ok && json.Unmarshal([]byte(v), &old.Services) == nil {
			old.ServicesListed = true
		}
		if to := p.Namespace; !strings.EqualFold(to, old.Namespace) {
			// A name whose last label is a Service of the placeholder's
			// namespace resolves there through that Service
			// (namespaceLocal): judged as the capture namespace's, and
			// refused when they are not known. The placeholder's own
			// <hostname>.<subdomain> needs its subdomain's headless
			// Service there (TargetHeadless).
			t, seen := targets[to]
			if !seen {
				t.names, t.headless, t.ok = a.namespaceServices(ctx, to)
				targets[to] = t
			}
			old.Services = append(slices.Clip(old.Services), t.names...)
			old.ServicesListed = old.ServicesListed && t.ok
			old.TargetHeadless = t.headless
		}
		var rank []pendingRegistration
		for _, o := range regs.Objects {
			spec, err := movePod(o.Spec, old, podIdentityOf(p))
			if err != nil {
				return nil, fmt.Errorf("rank %d: %w", i, err)
			}
			rank = append(rank, pendingRegistration{pod: p, name: p.Name + o.Suffix, controller: o.Controller, spec: spec})
		}
		if err := a.registrationsFree(ctx, p, regs, rank); err != nil {
			return nil, fmt.Errorf("rank %d: %w", i, err)
		}
		later = append(later, rank...)
	}
	return later, nil
}

// registrationsFree claims a rank's instance IDs and checks the names its
// registrations take, within registrationAttemptTimeout: the caller's
// context has no deadline, and a call to an API server that does not
// answer must fail the restore before it runs, not hold it.
func (a *Agent) registrationsFree(ctx context.Context, p *corev1.Pod, regs rankRegistrations, rank []pendingRegistration) error {
	ctx, cancel := context.WithTimeout(ctx, registrationAttemptTimeout)
	defer cancel()
	if err := a.instanceIDsFree(ctx, p, regs); err != nil {
		return err
	}
	for _, r := range rank {
		if err := a.registrationNameFree(ctx, p, r.name); err != nil {
			return err
		}
	}
	return nil
}

// writeRestoredRegistrations writes the registrations writeRegistrations
// left for after the restore, which has succeeded. A write that keeps
// failing is an error: the restored ranks run with no route to them, and
// the caller ends them. What it wrote is removed first, so no frontend
// routes to some of them meanwhile. The writes share one budget,
// registrationRetry.total, every attempt included; the removal has its own
// (deleteRegistrationsOf).
func (a *Agent) writeRestoredRegistrations(ctx context.Context, regs []pendingRegistration) error {
	return a.writeRestoredRegistrationsWhile(ctx, regs, nil)
}

// writeRestoredRegistrationsWhile is writeRestoredRegistrations with
// still, when set, checked right before each attempt of each
// registration's write, retries included: once it fails, nothing more is
// written or retried; its error is returned, and nothing is removed (as
// below). With still
// set, a failure never removes registrations: they may be another
// driver's, of a completed, serving restore (a namespace restore's
// Complete). Undoing them is the namespace restore's rollback: its
// session ends cold first, then its pods, which own them, are deleted.
func (a *Agent) writeRestoredRegistrationsWhile(ctx context.Context, regs []pendingRegistration, still func() error) error {
	if len(regs) == 0 {
		return nil
	}
	octx, ocancel := context.WithTimeout(ctx, registrationRetry.total)
	defer ocancel()
	var last error
	for _, r := range regs {
		var lost error
		err := retryUntil(octx, registrationRetry.first, registrationRetry.most, registrationRetry.total, func() (bool, error) {
			if still != nil {
				if lost = still(); lost != nil {
					return true, nil // no attempt, and no retry
				}
			}
			actx, cancel := context.WithTimeout(octx, registrationAttemptTimeout)
			defer cancel()
			err := a.applyRegistration(actx, r.pod, r.name, r.controller, r.spec)
			return err == nil, err
		})
		if lost != nil {
			return lost
		}
		if err != nil {
			last = err
			break
		}
	}
	if last == nil {
		return nil
	}
	if still != nil {
		return fmt.Errorf("write the restored ranks' registrations: %w", last)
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

// registrationNameFree fails when another pod's DynamoWorkerMetadata has
// the name a restored rank's registration takes, so the restore does not
// run only to find, once it succeeded, that it cannot be routed to.
func (a *Agent) registrationNameFree(ctx context.Context, pod *corev1.Pod, name string) error {
	cur, err := a.dynClient.Resource(dynamoWorkerMetadata).Namespace(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get DynamoWorkerMetadata %s/%s: %w", pod.Namespace, name, err)
	}
	for _, r := range cur.GetOwnerReferences() {
		if r.UID == pod.UID {
			return nil
		}
	}
	return fmt.Errorf("DynamoWorkerMetadata %s/%s exists and is not the placeholder's", pod.Namespace, name)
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

// movePodAddresses returns spec (JSON) with the captured pod's addresses
// (old) replaced by the placeholder's address of the same family (new)
// where one is a host its field lets move (movePod, regField.role): in a
// peer field (a transport, a bootstrap host) in any form, elsewhere a
// URL's host. Nothing else in a string
// moves: a URL's path, query or fragment, a transport's path, and any
// other text keep the captured text, which the restored process still
// serves and answers to. Addresses are compared parsed and unmapped, so
// every form matches; an IPv4-mapped IPv6 address keeps its form. It
// fails when the result would still name an address that is not the
// placeholder's, or a captured host it could not move (judgeHosts): a
// captured address of a family the placeholder has no address of, or one
// outside a host. Such a registration is not written: it would route to
// the captured pod.
func movePodAddresses(spec json.RawMessage, old, new []string) (map[string]any, error) {
	return movePod(spec, podIdentity{IPs: old}, podIdentity{IPs: new})
}

// movePod is movePodAddresses for the pod's names too, by the field
// each string stands in (regField.role): in a peer field the pod's host
// moves in every form, its bare hostname too; in a name field (a Dynamo
// namespace, a model's name) nothing moves; in any other field only a
// URL's host moves. A URL path segment never moves. It fails when the
// result would still name a host that is not the placeholder's, or the
// pod in a form it does not move (judgeHosts).
func movePod(spec json.RawMessage, oldID, newID podIdentity) (map[string]any, error) {
	// Numbers decoded exactly: instance IDs are integers of up to 53 bits.
	d := json.NewDecoder(bytes.NewReader(spec))
	d.UseNumber()
	var v map[string]any
	if err := d.Decode(&v); err != nil {
		return nil, fmt.Errorf("registration spec: %w", err)
	}
	walkStrings(v, regField{}, func(s string, at regField) string {
		role := at.role()
		if role == roleName {
			return s
		}
		hp := fieldHost(s, at, oldID)
		if !hp.ok || hp.ambiguous || role == roleOther && !hp.url {
			return s // no host to move; judgeHosts refuses what it must
		}
		to, ok := moveHost(s[hp.host.start:hp.host.end], hp.host, oldID, newID)
		if !ok {
			return s
		}
		return s[:hp.host.start] + to + s[hp.host.end:]
	})
	moved, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("registration spec: %w", err)
	}
	if other := judgeHosts(moved, newID, oldID); other != "" {
		return nil, fmt.Errorf("the registration would name %s, not the placeholder's addresses %v or names", other, newID.IPs)
	}
	return v, nil
}

// moveHost returns host, the text of h (a host hostPosition found), as
// the placeholder's (to) when it is the captured pod's (from): one of its
// addresses, as to's address of the same family in the same form; one of
// its names (ownName), as to's matching name; a name whose first label
// spells one of its addresses, with to's address. ok is false
// when host is not the captured pod's, or to has no match for it (no
// address of the family, no subdomain): judgeHosts then refuses what is
// left.
func moveHost(host string, h endpoint, from, to podIdentity) (string, bool) {
	switch h.kind {
	case hostAddr:
		if !slices.Contains(parseAddrs(from.IPs), h.addr) {
			return "", false
		}
		dst, ok := sameFamily(to, h.addr)
		if !ok {
			return "", false
		}
		if h.mapped {
			return netip.AddrFrom16(dst.As16()).String(), true
		}
		return dst.String(), true
	case hostName:
		if n, ok := moveName(host, from, to); ok {
			return n, true
		}
		// A name whose first label spells one of its addresses: a pod DNS
		// name (a record without names), or a headless service's name of
		// a pod without a hostname (10-0-0-5.<service>.<namespace>.svc...).
		l := strings.Split(host, ".")
		d := dashedTokens(l[0] + ".")
		if len(l) < 2 || len(d) != 1 || d[0].start != 0 || d[0].end != len(l[0]) || !slices.Contains(parseAddrs(from.IPs), d[0].addr) {
			return "", false
		}
		dst, ok := sameFamily(to, d[0].addr)
		if !ok {
			return "", false
		}
		l[0] = dashedAddr(dst)
		return strings.Join(l, "."), true
	}
	return "", false
}

// sameFamily is id's first address of a's family.
func sameFamily(id podIdentity, a netip.Addr) (netip.Addr, bool) {
	for _, x := range parseAddrs(id.IPs) {
		if x.Is4() == a.Is4() {
			return x, true
		}
	}
	return netip.Addr{}, false
}

// dashedAddr is a as a pod DNS name's first label spells it.
func dashedAddr(a netip.Addr) string {
	return strings.NewReplacer(".", "-", ":", "-").Replace(a.String())
}

// hostPos is where a string names a host (hostPosition).
type hostPos struct {
	// ok: the string has a host, host.
	ok   bool
	host endpoint
	// url: the host is a URL's.
	url bool
	// ambiguous: a URL whose host the two parsers (endpointHost,
	// net/url) do not agree on, or that net/url rejects. Nothing in it
	// moves; it is judged as free text, and refused where a peer
	// connects or where its host names the pod.
	ambiguous bool
	// free is the text around the host (a URL's userinfo, and everything
	// from the path on): judged, never moved. Without a host, the whole
	// string is free text.
	free [][2]int
}

// hostPosition finds the one place s names a host, by its structure: the
// host of a URL (scheme://[userinfo@]host[:port][/path][?query][#frag]),
// confirmed by net/url; in a transport, its head before any '/'
// (endpointHost); elsewhere, a whole string that is an address
// ([IPv6] too), a host:port, a host:port before a '/' path, or a DNS name
// of more than one label. A single label alone is not read as a host
// here; in a peer field fieldHost reads the pod's bare hostname too. Which
// hosts move depends on the field (regField.role). A path (a URL's, or after a
// host:port), its query and fragment are the server's: never moved, and
// judged as free text, since a second endpoint may hide there.
func hostPosition(s string, transport bool) hostPos {
	if i := strings.Index(s, "://"); i > 0 && uriSchemeRe.MatchString(s[:i]) {
		authEnd := len(s)
		if j := strings.IndexAny(s[i+3:], "/?#"); j >= 0 {
			authEnd = i + 3 + j
		}
		var free [][2]int
		if at := strings.LastIndexByte(s[i+3:authEnd], '@'); at >= 0 {
			free = append(free, [2]int{i + 3, i + 3 + at})
		}
		if authEnd < len(s) {
			free = append(free, [2]int{authEnd, len(s)})
		}
		h, ok := endpointHost(s, false)
		if !ok {
			return hostPos{free: free} // an empty host: a file
		}
		u, err := url.Parse(s)
		if err != nil || !strings.EqualFold(u.Hostname(), strings.TrimSuffix(strings.TrimPrefix(s[h.start:h.end], "["), "]")) {
			return hostPos{ok: true, url: true, host: h, ambiguous: true, free: [][2]int{{0, len(s)}}}
		}
		return hostPos{ok: true, url: true, host: h, free: free}
	}
	whole := hostPos{free: [][2]int{{0, len(s)}}}
	if transport {
		if h, ok := endpointHost(s, true); ok {
			return hostPos{ok: true, host: h, free: pathOf(s)}
		}
		return whole
	}
	lead, path := s, false
	if j := strings.IndexByte(s, '/'); j >= 0 {
		lead, path = s[:j], true
	}
	h, ok := hostIn(0, lead)
	switch {
	case !ok || h.kind == hostUnclear:
	case path && !hasPort(lead):
		// An address before a '/' with no port is no host (10.0.0.0/8).
	default:
		return hostPos{ok: true, host: h, free: pathOf(s)}
	}
	if !path && strings.Contains(s, ".") && dnsName(s) {
		if _, err := netip.ParseAddr(s); err != nil {
			return hostPos{ok: true, host: endpoint{start: 0, end: len(strings.TrimSuffix(s, ".")), kind: hostName}}
		}
	}
	return whole
}

// fieldHost is hostPosition for s standing at at. A peer field is read as
// a transport is (a leading host:port before any path); there, a host of
// ids (podHostIn) without a port (worker-0, worker-0/abc/generate,
// worker-0., 10-0-0-5.<ns>.pod...) is its host too.
func fieldHost(s string, at regField, ids ...podIdentity) hostPos {
	if at.role() != rolePeer {
		return hostPosition(s, at.transport)
	}
	hp := hostPosition(s, true)
	if hp.ok {
		return hp
	}
	lead, _, _ := strings.Cut(s, "/")
	for _, id := range ids {
		if _, ok := podHostIn(lead, id); ok {
			return hostPos{ok: true, host: endpoint{start: 0, end: len(lead), kind: hostName}, free: pathOf(s)}
		}
	}
	return hp
}

// podHostIn returns the host of s, a whole value with no scheme, when it
// is id's in any form: one of its addresses (bare, [IPv6], with a port or
// a path), one of its names or its bare hostname, with or without a port,
// a path or a trailing dot, or a name spelling one of its addresses.
func podHostIn(s string, id podIdentity) (string, bool) {
	lead, _, _ := strings.Cut(s, "/")
	host := lead
	if h, ok := hostIn(0, lead); ok && h.kind != hostUnclear {
		host = lead[h.start:h.end]
	}
	host = strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), ".")
	if host == "" {
		return "", false
	}
	ips := parseAddrs(id.IPs)
	if a, err := netip.ParseAddr(host); err == nil {
		return host, slices.Contains(ips, a.Unmap())
	}
	if id.ownName(host) {
		return host, true
	}
	first, _, _ := strings.Cut(host, ".")
	if d := dashedTokens(first + "."); len(d) == 1 && d[0].start == 0 && d[0].end == len(first) && slices.Contains(ips, d[0].addr) {
		return host, true
	}
	return "", false
}

// pathOf is the span of s from its first '/', a path after a host:port:
// free text, judged and never moved.
func pathOf(s string) [][2]int {
	if j := strings.IndexByte(s, '/'); j >= 0 {
		return [][2]int{{j, len(s)}}
	}
	return nil
}

// hasPort reports whether hp, a host and maybe its port, ends in a port.
func hasPort(hp string) bool {
	k := strings.LastIndexByte(hp, ':')
	return k >= 0 && isPort(hp[k+1:]) && (!strings.Contains(hp[:k], ":") || strings.HasSuffix(hp[:k], "]"))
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

// foreignAddress returns what spec names that the restore could not move
// to another pod with addresses ips (judgeHosts): where a string names a
// host (hostPosition), an address other than ips'; where a peer connects
// (a transport, a model card file URL), any host that is not one of ips,
// such as a name or an IPv6 address with its port and no brackets; and in
// any other text (a path included), any address at all, which a restore does
// not rewrite. A loopback address never reaches another pod: it passes.
// "" when there is none.
func foreignAddress(spec json.RawMessage, ips []string) string {
	return foreignHost(spec, podIdentity{IPs: ips})
}

// foreignHost is foreignAddress for a pod with names (podIdentity): one of
// its own names passes where it is a host, and its bare hostname in text;
// its qualified names in text, and any other name that carries its
// namespace or its node's name, are refused.
func foreignHost(spec json.RawMessage, id podIdentity) string {
	return judgeHosts(spec, id, id)
}

// judgeHosts returns what spec names that is not own's. Where a string
// names a host (hostPosition): an address that is not own's (loopback
// aside), a pod DNS name of such an address or of another namespace than
// own's, a name of place's (its namespace, its node, its own names) that
// is not own's, and, in a transport or a model card file URL, where a
// peer connects, any host that is neither own's address nor own's name.
// In the text around a host and in a string with none: any address
// (loopback aside), and any name of place's but its bare hostname, which
// no peer resolves; a restore moves neither, so a capture refuses them
// too; a path, which is never moved, is such text. A URL whose host is
// ambiguous is free text, refused where a peer connects or where its host
// names the pod. An address spelled in a host name passes only as its
// first label, which a restore moves. A capture judges its pod as both; a restore judges
// the placeholder's own against the captured pod's place.
func judgeHosts(spec json.RawMessage, own, place podIdentity) string {
	var v any
	if err := json.Unmarshal(spec, &v); err != nil {
		return "unparseable spec"
	}
	ownIPs := parseAddrs(own.IPs)
	crossNamespace := !strings.EqualFold(own.Namespace, place.Namespace)
	other := ""
	if crossNamespace {
		// A map key is never moved: one that names a host that resolves
		// through the captured namespace is refused like a value.
		walkKeys(v, func(k string) {
			if other == "" {
				other = namespaceLocalAnywhere(k, own, place)
			}
			if other == "" {
				other = namespaceQualifiedName(k, place.Namespace)
			}
			if other == "" {
				// name:port or a URL's host qualified by the captured
				// namespace in its short form (etcd.a:2379,
				// http://etcd.a:2379); a namespace-local one
				// (etcd-0.etcd:2379) is namespaceLocalAnywhere's.
				other = namespaceShortHost(k, place.Namespace)
			}
		})
	}
	walkStrings(v, regField{}, func(s string, at regField) string {
		if other != "" {
			return s
		}
		if crossNamespace {
			// Restored into another namespace: a namespace-local host
			// would resolve there to another service, or to none.
			if h := namespaceLocalHost(s, at, own, place); h != "" {
				other = h
				return s
			}
			if h := namespaceLocalInList(s, at, own, place); h != "" {
				other = h
				return s
			}
			if h := namespaceLocalAnywhere(s, own, place); h != "" {
				other = h
				return s
			}
		}
		if at.role() == roleName {
			other = judgeName(s, ownIPs, own, place)
			return s
		}
		hp := fieldHost(s, at, own, place)
		if hp.ambiguous {
			// A host neither parser agrees on: refused where a peer
			// connects, or where it names the pod, which is not moved.
			h := s[hp.host.start:hp.host.end]
			if at.strictPeer() || at.role() == rolePeer || place.ownName(h) || place.bareHostname(h) {
				other = s
				return s
			}
		}
		if at.role() == roleOther && !hp.url {
			// A whole value that is the pod's, in any form but a URL, under
			// a key that does not say it is a host: never moved, refused.
			if h, ok := podHostIn(s, place); ok {
				other = h
				return s
			}
		}
		for _, f := range hp.free {
			if o := judgeText(s[f[0]:f[1]], ownIPs, own, place); o != "" {
				other = o
				return s
			}
		}
		if hp.ok && !hp.ambiguous {
			other = judgeHost(s, hp, at.strictPeer(), ownIPs, own, place)
		}
		return s
	})
	return other
}

// namespaceLocalHost returns the host of s, standing at at, when it is a
// namespace-local name (namespaceLocal), or one of own's
// <hostname>.<subdomain> names where the target namespace has no headless
// Service named after the subdomain (or its Services are not known): in
// a peer field, its host in any form, a port or path after it or not; in
// any field, a URL's host (an ambiguous URL's too), or a whole value that
// is name:port. The fallbacks read only a value in which no host was
// found: a URL's scheme is no host. A bare word
// outside a peer field is a name, not a host, and is not returned.
func namespaceLocalHost(s string, at regField, own, place podIdentity) string {
	host := ""
	hp := fieldHost(s, at, own, place)
	peer := at.role() == rolePeer
	switch found := hp.ok; { // an ambiguous URL is ok too
	case found && (hp.url || peer):
		// A host found, an ambiguous URL's (which net/url reads
		// differently) too; an address is never namespace-local.
		host = s[hp.host.start:hp.host.end]
	case peer:
		// No host found where a peer connects: its head is one, a port
		// or a path after it or not. A URL's scheme never gets here.
		// where a peer connects, name:anything is a host, a gRPC
		// target's too (dns:///etcd:2379): every one partTargets reads.
		for _, t := range partTargets(strings.TrimSpace(s)) {
			if h := localName(t.host, own, place); h != "" {
				return h
			}
		}
	case at.role() == roleName:
		// A name's whole value is a name (llama3:70), never name:port.
	default:
		// Outside a peer field, beyond a URL, only a whole value that is
		// name:port is a host: a dotted name (qwen.v1) is a name.
		if h, p, err := net.SplitHostPort(strings.TrimSpace(s)); err == nil && strings.Trim(p, "0123456789") == "" {
			host = h
		}
	}
	return localName(host, own, place)
}

// localName is host when it resolves through place's namespace (own's
// names by the target namespace's headless Services, any other by
// namespaceLocal), else "".
func localName(host string, own, place podIdentity) string {
	if kind, ok := own.nameKind(host); ok {
		// The placeholder's own name: its bare hostname (dotted or not,
		// /etc/hosts) and its pod DNS name resolve anywhere;
		// <hostname>.<subdomain>[...] only through a headless Service of
		// the target namespace named after the subdomain, refused when
		// there is none or they are not known.
		if kind == 'h' && !own.bareHostname(host) &&
			!slices.ContainsFunc(place.TargetHeadless, func(svc string) bool { return strings.EqualFold(svc, own.Subdomain) }) {
			return host
		}
		return ""
	}
	if !namespaceLocal(host, place) {
		return ""
	}
	return host
}

// namespaceLocalAnywhere scans a whole value of any field for a name
// that resolves through place's namespace, wherever it sits: the value
// is split at ',', ';', '|' and white space, and each part's hosts read
// by partTargets (RFC 3986, gRPC targets). A clean host of two to four
// labels, or of one where a scheme puts it in a host's place, is judged
// by localName. A part whose host is not clean (other characters around its host)
// is refused when one of its dotted names holds a known Service, or the
// subdomain, as a label after its first, or when the Services are not
// known (fail closed). Other one-label names are left to
// namespaceLocalHost: outside a host's place a lone word is not a host.
func namespaceLocalAnywhere(s string, own, place podIdentity) string {
	for _, part := range strings.FieldsFunc(s, targetSeparator) {
		for _, b := range bracketedNonAddresses(part) {
			// [name]: Go's resolver dials the name inside; only an IPv6
			// literal is an address there. Each is judged as a clean name
			// is: refused when it resolves through place's namespace, or
			// when that cannot be told (localName fails closed).
			if h := localName(b, own, place); h != "" {
				return h
			}
		}
		clean := true
		for _, t := range partTargets(part) {
			if !t.clean {
				clean = false
				continue
			}
			// A dotted name anywhere; a lone word only where a scheme
			// puts it in a host's place (dns:///etcd:2379).
			if !t.addr && (strings.Contains(t.host, ".") || t.uri) {
				if h := localName(t.host, own, place); h != "" {
					return h
				}
			}
		}
		if clean {
			continue
		}
		for _, chunk := range strings.FieldsFunc(part, func(r rune) bool { return r != '.' && r != '_' && !isDNSLabelRune(r) }) {
			labels := strings.Split(strings.Trim(chunk, "."), ".")
			for _, l := range labels[1:] {
				if !place.ServicesListed || strings.EqualFold(l, place.Subdomain) ||
					slices.ContainsFunc(place.Services, func(svc string) bool { return strings.EqualFold(l, svc) }) {
					return chunk
				}
			}
		}
	}
	return ""
}

// namespaceQualifiedName is the first name in s qualified by namespace
// ns (<name>.<ns>.svc..., <name>.<ns>.pod...), "" when there is none: in
// a map key, which a restore never moves, it resolves through the
// captured namespace wherever the pod runs. Other keys (model names,
// paths, dotted identifiers) pass.
func namespaceQualifiedName(s, ns string) string {
	if ns == "" {
		return ""
	}
	// '_' stays in a chunk: metrics.a.svc_count has no label "svc".
	for _, chunk := range strings.FieldsFunc(s, func(r rune) bool { return !strings.ContainsRune(dnsLabelChars+"._", r) }) {
		labels := strings.Split(strings.Trim(chunk, "."), ".")
		for i := 1; i+1 < len(labels); i++ {
			if strings.EqualFold(labels[i], ns) && (strings.EqualFold(labels[i+1], "svc") || strings.EqualFold(labels[i+1], "pod")) {
				return chunk
			}
		}
	}
	return ""
}

// namespaceShortHost is the first host in s (targetsOf: a list split at
// ',', ';', '|' and white space, each part read RFC 3986 first, gRPC
// targets included) that stands in a host's place (a scheme, or a port
// after it by number, name or anything else) and is qualified by
// namespace ns in its short form (<service>.<ns>, <pod>.<service>.<ns>):
// it resolves through ns from any namespace. A part whose host is not
// clean is refused when a dotted name in it ends in ns (fail closed).
// "" when there is none: a dotted key not in a host's place (foo.a,
// x.a.podman) is a name, and an address is never one.
func namespaceShortHost(s, ns string) string {
	if ns == "" {
		return ""
	}
	short := func(host string) bool {
		labels := strings.Split(strings.TrimSuffix(host, "."), ".")
		return len(labels) >= 2 && len(labels) <= 1+maxServiceNameLabels && strings.EqualFold(labels[len(labels)-1], ns)
	}
	for _, part := range strings.FieldsFunc(s, targetSeparator) {
		for _, t := range partTargets(part) {
			switch {
			case !t.clean:
				for _, chunk := range strings.FieldsFunc(part, func(r rune) bool { return r != '.' && r != '_' && !isDNSLabelRune(r) }) {
					if short(strings.Trim(chunk, ".")) && (t.uri || t.port || strings.ContainsAny(part, ":/")) {
						return chunk
					}
				}
			case t.addr || !(t.uri || t.port):
				// An address resolves nowhere (127.0.0.1 with namespace
				// "1"); no scheme and no port: not in a host's place.
			case short(t.host):
				return t.host
			}
		}
	}
	return ""
}

// bracketedNonAddresses is every text inside a pair of brackets of part
// that is not an IPv6 literal (a zone allowed) but could be a host name
// (DNS label characters, at least one letter) and reads as one: it has a
// dot, or a port follows the brackets ([etcd-0.etcd]:2379 is dialed by
// Go's resolver as that name). A lone word in brackets ([default],
// [INFO], [INST]) is text, as a lone word is for the 2-4-label rule.
func bracketedNonAddresses(part string) []string {
	var out []string
	for rest := part; ; {
		i := strings.IndexByte(rest, '[')
		if i < 0 {
			return out
		}
		j := strings.IndexByte(rest[i:], ']')
		if j < 0 {
			return out
		}
		in := rest[i+1 : i+j]
		rest = rest[i+j+1:]
		port := len(rest) > 1 && rest[0] == ':' && rest[1] >= '0' && rest[1] <= '9'
		// An address (IPv6, zone or not, or IPv4) has a ':' or no letter.
		if in != "" && strings.Trim(in, dnsLabelChars+"._") == "" && strings.ContainsFunc(in, unicode.IsLetter) &&
			(strings.Contains(in, ".") || port) {
			out = append(out, in)
		}
	}
}

// hostTarget is one host a part of a value names, as partTargets reads
// it: host as written (no userinfo, brackets or port); clean when it is
// DNS label characters and dots only, an IPv6 literal (bracketed or not)
// included; uri when the part has an explicit scheme, so that it stands
// in a host's place; port when a port (by number or name, or anything
// after a ':') follows it.
type hostTarget struct {
	host             string
	clean, uri, port bool
	addr             bool // an IP literal: resolves nowhere
}

// targetSeparators split a value into parts that each name at most one
// target: lists are written with ',', ';' or '|', or white space.
func targetSeparator(r rune) bool { return r == ',' || r == ';' || r == '|' || unicode.IsSpace(r) }

// grpcSchemes are the gRPC name-resolver schemes whose target is the host
// in the path when the authority is empty (dns:///host:port), or the
// whole opaque part (dns:host:port). unix: names a file, not a host.
var grpcSchemes = map[string]bool{"dns": true, "xds": true, "passthrough": true, "ipv4": true, "ipv6": true}

// uriScheme is the scheme part starts with (RFC 3986: a letter, then
// letters, digits, '+', '-', '.'), lower-cased, and the rest after its
// ':'; "" when part has none.
func uriScheme(part string) (string, string) {
	i := strings.IndexByte(part, ':')
	if i <= 0 {
		return "", part
	}
	for k, r := range part[:i] {
		if !(r < 0x80 && (unicode.IsLetter(r) || k > 0 && (unicode.IsDigit(r) || r == '+' || r == '-' || r == '.'))) {
			return "", part
		}
	}
	return strings.ToLower(part[:i]), part[i+1:]
}

// targetsOf is every host target of s, split at targetSeparator: the one
// host-extraction rule of every cross-namespace check (namespaceLocalHost,
// namespaceLocalAnywhere, namespaceShortHost).
func targetsOf(s string) []hostTarget {
	var out []hostTarget
	for _, part := range strings.FieldsFunc(s, targetSeparator) {
		out = append(out, partTargets(part)...)
	}
	return out
}

// partTargets reads the hosts of one part, RFC 3986 first:
//   - scheme://authority/path: the authority's host (userinfo, brackets
//     and port taken off); with an empty authority (dns:///etcd:2379,
//     xds:///svc) or a gRPC scheme, the first path segment too, which
//     gRPC dials (dns://8.8.8.8/etcd:2379).
//   - a gRPC scheme without "//" (dns:etcd:2379): the opaque part.
//   - unix: and unix-abstract: (with "//" or not): a socket path, no
//     host.
//   - anything else (etcd.a:2379, etcd.a:2379/v3, etcd.a:2379:rw,
//     user@etcd.a:client): the head up to '/', '?' or '#'. A scheme
//     followed by a port (etcd.a:2379 reads as scheme "etcd.a") is not
//     a URI here.
func partTargets(part string) []hostTarget {
	if sc, _ := uriScheme(part); sc == "unix" || sc == "unix-abstract" {
		return nil // a socket path (unix:/p, unix:///p), not a host
	}
	if scheme, rest, ok := strings.Cut(part, "://"); ok {
		if sc, _ := uriScheme(scheme + ":"); sc != "" {
			auth, path := rest, ""
			if i := strings.IndexAny(rest, "/?#"); i >= 0 {
				auth, path = rest[:i], rest[i:]
			}
			var out []hostTarget
			if auth != "" {
				out = append(out, authorityTarget(auth, true))
			}
			if (auth == "" || grpcSchemes[sc]) && strings.HasPrefix(path, "/") {
				if seg := cutAny(path[1:], "/?#"); seg != "" && grpcSchemes[sc] {
					out = append(out, authorityTarget(seg, true))
				}
			}
			return out
		}
	}
	if sc, rest := uriScheme(part); grpcSchemes[sc] && strings.Trim(cutAny(rest, "/?#"), "0123456789") != "" {
		return []hostTarget{authorityTarget(cutAny(rest, "/?#"), true)}
	}
	if head := cutAny(part, "/?#"); head != "" {
		return []hostTarget{authorityTarget(head, false)}
	}
	return nil
}

// cutAny is s up to the first of chars.
func cutAny(s, chars string) string {
	if i := strings.IndexAny(s, chars); i >= 0 {
		return s[:i]
	}
	return s
}

// authorityTarget reads [userinfo@]host[:port...] (host bracketed or
// not): the userinfo up to the last '@' goes; an IP literal, bracketed
// or whole, is an address; else the host ends at the first ':', and
// whatever follows is a port (2379, client, 2379:rw). Percent-escapes are
// decoded first, as a resolver does. A ':' with nothing after it reads as
// no authority: the target is not clean, and its caller scans the part
// instead (fail closed).
func authorityTarget(a string, uri bool) hostTarget {
	if i := strings.LastIndexByte(a, '@'); i >= 0 {
		a = a[i+1:]
	}
	// A resolver decodes percent-escapes (dns:///et%63d:2379 dials
	// etcd): judged as decoded, every level.
	for i := 0; i < 4 && strings.Contains(a, "%"); i++ {
		d := percentDecode(a)
		if d == a {
			break
		}
		a = d
	}
	t := hostTarget{uri: uri}
	switch {
	case strings.HasPrefix(a, "["):
		in, after, closed := strings.Cut(a[1:], "]")
		t.host, t.port = in, closed && strings.HasPrefix(after, ":")
	case net.ParseIP(a) != nil:
		t.host = a
	default:
		var p string
		t.host, p, t.port = strings.Cut(a, ":")
		if t.port && p == "" {
			return t // host: with no port is no authority: not clean
		}
	}
	t.addr = net.ParseIP(strings.SplitN(t.host, "%", 2)[0]) != nil
	t.clean = t.host != "" && (t.addr || strings.Trim(t.host, dnsLabelChars+"._") == "")
	return t
}

func isDNSLabelRune(r rune) bool {
	return r < 0x80 && strings.ContainsRune(dnsLabelChars, r)
}

// namespaceLocalInList is namespaceLocalHost for each part of a peer
// field that holds a list of hosts (split at commas and white space,
// etcd-0.etcd:2379,etcd-1.etcd:2379): the first namespace-local part, or
// a part whose host cannot be told, which is refused too (fail closed).
// "" for a value of one part, which namespaceLocalHost judged whole.
func namespaceLocalInList(s string, at regField, own, place podIdentity) string {
	if at.role() != rolePeer {
		return ""
	}
	parts := strings.FieldsFunc(s, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	if len(parts) < 2 {
		return ""
	}
	for _, part := range parts {
		if h := namespaceLocalHost(part, at, own, place); h != "" {
			return h
		}
		if hp := fieldHost(part, at, own, place); !hp.ok || hp.host.kind == hostUnclear {
			return part
		}
	}
	return ""
}

// namespaceLocal reports whether host is a DNS name that place's pod
// resolved through its own namespace, so that another namespace resolves
// it differently. Its resolver searches <namespace>.svc.<domain> first,
// so that is:
//   - one label: a Service of the namespace. localhost and the other
//     names kubelet writes into every pod's /etc/hosts are exempt.
//   - two to four labels whose last is one of the Services of place's
//     namespace at capture or of the restore's namespace (ExternalName
//     aside; writeRegistrations merges both), headless or ClusterIP:
//     CoreDNS reads the labels before it as a pod's hostname
//     (<hostname>.<service>), a port and a protocol (http.tcp.web,
//     _http._tcp.web), or all three (x.pin._zone.web). Two labels whose
//     second is place's subdomain too. When those Services are not
//     known, every name of two to four labels (fail closed).
//
// Any other name of two to four labels (<service>.<another namespace>, a
// public name such as api.example.com), a name of five labels or more,
// and one with a trailing dot resolve the same in every namespace.
// <service>.<place's namespace> is refused at capture already
// (placeName).
func namespaceLocal(host string, place podIdentity) bool {
	labels := strings.Split(host, ".")
	if len(labels) > maxServiceNameLabels || etcHostsNames[strings.ToLower(host)] {
		return false
	}
	if strings.Trim(host, "0123456789.") == "" {
		return false // all digits: an address form (10.5), not a name
	}
	for i, l := range labels {
		// A label may be all digits: spec.hostname "0" is 0.<service>.
		// A port or protocol label may start with _ (_http._tcp.web).
		chars := dnsLabelChars
		if i < len(labels)-1 {
			chars += "_"
		}
		if l == "" || strings.Trim(l, chars) != "" {
			return false // empty (a trailing dot) or no DNS label
		}
	}
	if len(labels) == 1 {
		return true
	}
	// Unknown Services: any such name may be a Service's, and is taken
	// as namespace-local (fail closed).
	last := labels[len(labels)-1]
	return !place.ServicesListed || (len(labels) == 2 && strings.EqualFold(last, place.Subdomain)) ||
		slices.ContainsFunc(place.Services, func(svc string) bool { return strings.EqualFold(last, svc) })
}

// maxServiceNameLabels is the most labels a name resolved through a
// namespace's Services has: CoreDNS reads up to three labels before the
// Service (<endpoint>.<port>.<protocol>.<service>, its parseRequest)
// once the resolver appends <namespace>.svc.<zone> (ndots:5 searches it
// first).
const maxServiceNameLabels = 4

// etcHostsNames are the names kubelet writes into every pod's /etc/hosts
// besides the pod's own: they resolve alike in every namespace.
var etcHostsNames = map[string]bool{
	"localhost": true, "ip6-localhost": true, "ip6-loopback": true, "ip6-localnet": true,
	"ip6-mcastprefix": true, "ip6-allnodes": true, "ip6-allrouters": true,
}

// dnsLabelChars are the characters of a DNS label.
const dnsLabelChars = "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// judgeHost is judgeHosts for hp's host in s; peer: a peer connects to
// it.
func judgeHost(s string, hp hostPos, peer bool, ownIPs []netip.Addr, own, place podIdentity) string {
	h := hp.host
	host := s[h.start:h.end]
	if h.kind == hostName {
		if own.otherNamespaceServiceName(host) {
			return host
		}
		// An address a name spells is judged as the address, and passes
		// only as the first label (10-0-0-5.<service>.<namespace>.svc...),
		// which a restore moves; anywhere else (10.0.0.5.nip.io,
		// app.10-0-0-5.example) it would not move.
		first, _, _ := strings.Cut(host, ".")
		spelled := false // the first label spells one of own's addresses
		for _, a := range podAddresses(host + ".") {
			if a.addr.IsLoopback() {
				continue
			}
			if !slices.Contains(ownIPs, a.addr) || !a.dashed || a.start != 0 || a.end != len(first) {
				return host
			}
			spelled = true
		}
		if a, pod := podDNSAddr(host); pod {
			if own.otherNamespacePodName(host) {
				return host
			}
			h.kind, h.addr = hostAddr, a // the pod's DNS name: judged as its address
		} else if l := strings.Split(strings.TrimSuffix(host, "."), "."); spelled && len(l) >= 4 && strings.EqualFold(l[3], "svc") && strings.EqualFold(l[2], own.Namespace) {
			return "" // a headless service's name of own's address, in own's namespace
		}
	}
	switch h.kind {
	case hostAddr:
		if !h.addr.IsLoopback() && !slices.Contains(ownIPs, h.addr) {
			return host
		}
	case hostName:
		switch {
		case own.ownName(host):
		case place.placeName(host), peer:
			return host
		}
	default:
		if peer {
			return s
		}
		// A host it cannot tell: the whole value is judged as text, so an
		// address around it (ip:fd00::5) is not missed.
		return judgeText(s, ownIPs, own, place)
	}
	return ""
}

// judgeName is judgeHosts for a name's value (roleName), which never
// moves: it is judged as text is (judgeText), and a whole value that is
// the captured pod's hostname with a port (worker-0:8080, or an empty
// one) is refused too.
// The bare hostname alone passes: a model may share the pod's name.
func judgeName(s string, ownIPs []netip.Addr, own, place podIdentity) string {
	if o := judgeText(s, ownIPs, own, place); o != "" {
		return o
	}
	// Every level judgeText decoded (it refused one encoded deeper):
	// worker-0%3A8080 is worker-0:8080.
	for d, i := s, 0; i <= maxPercentDecodes; i++ {
		if h, p, err := net.SplitHostPort(strings.TrimSpace(d)); err == nil && strings.Trim(p, "0123456789") == "" && place.bareHostname(h) {
			return h
		}
		u := percentDecode(d)
		if u == d {
			break
		}
		d = u
	}
	return ""
}

// judgeText is judgeHosts for text that is no host: any address (loopback
// aside) and any name of place's but its bare hostname is refused.
func judgeText(s string, ownIPs []netip.Addr, own, place podIdentity) string {
	// Percent-encoded text (a URL's path or query) is judged decoded too:
	// a%2F10.0.0.5%2Fb names the address. Decoding stops after
	// maxPercentDecodes levels, so the cost does not grow with the depth;
	// text still encoded past them cannot be judged and is refused. A
	// malformed escape (%zz) stays as it is and does not stop the decoding
	// of the valid ones around it (percentDecode).
	texts := []string{s}
	for d := s; strings.Contains(d, "%"); {
		u := percentDecode(d)
		if u == d {
			break
		}
		if len(texts) > maxPercentDecodes {
			return s
		}
		texts = append(texts, u)
		d = u
	}
	for _, t := range texts {
		if o := judgePlainText(t, own, place); o != "" {
			return o
		}
	}
	return ""
}

// percentDecode decodes every valid %XX escape of s, as url.PathUnescape
// does, and keeps a malformed one (%zz, a trailing %) as it is, where
// url.PathUnescape fails on the whole text.
func percentDecode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) && isHex(s[i+1]) && isHex(s[i+2]) {
			b.WriteByte(unhex(s[i+1])<<4 | unhex(s[i+2]))
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isHex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case c >= 'a':
		return c - 'a' + 10
	case c >= 'A':
		return c - 'A' + 10
	}
	return c - '0'
}

// maxPercentDecodes is how many levels of percent encoding judgeText
// decodes. A URL carries one, an encoded URL inside one two.
const maxPercentDecodes = 3

// judgePlainText is judgeText for text as it stands, undecoded.
func judgePlainText(s string, own, place podIdentity) string {
	for _, h := range podAddresses(s) {
		if !h.addr.IsLoopback() {
			return s[h.start:h.end]
		}
	}
	for _, t := range nameTokens(s) {
		n := s[t[0]:t[1]]
		if (place.placeName(n) && !place.bareHostname(n)) || own.otherNamespacePodName(n) {
			return n
		}
	}
	return ""
}

// podIdentity is what names a pod in a registration: its addresses, and
// the names Kubernetes gives it (as kubelet writes them into its
// /etc/hosts: <hostname>, and <hostname>.<subdomain>.<namespace>.svc.<domain>
// under a headless service; and its pod DNS name,
// <address with dashes>.<namespace>.pod.<domain>), with the node it runs
// on. The names follow the pod across a restore, as its addresses do.
type podIdentity struct {
	IPs                                  []string
	Hostname, Subdomain, Namespace, Node string
	// Services are the Services of its namespace at capture
	// (kubeServicesKey); ServicesListed is false when they are not known
	// (namespaceLocal).
	Services       []string
	ServicesListed bool
	// TargetHeadless are the headless Services of the namespace a restore
	// writes into, when it is another (writeRegistrations); nil when they
	// are not known. The placeholder's own <hostname>.<subdomain> is sure
	// to resolve there only through a headless Service named after its
	// subdomain (namespaceLocalHost).
	TargetHeadless []string
}

// podIdentityOf is pod's podIdentity.
func podIdentityOf(pod *corev1.Pod) podIdentity {
	h := pod.Spec.Hostname
	if h == "" {
		h = pod.Name
	}
	return podIdentity{IPs: podIPsOf(pod), Hostname: h, Subdomain: pod.Spec.Subdomain, Namespace: pod.Namespace, Node: pod.Spec.NodeName}
}

// ownName reports whether name is one of the pod's own names: its
// hostname; <hostname>.<subdomain>, with its namespace and anything after
// .svc; or its pod DNS name in its namespace. DNS names compare without
// case. None without a hostname (a record from before names were kept).
func (id podIdentity) ownName(name string) bool {
	_, ok := id.nameKind(name)
	return ok
}

// nameKind is ownName, with the kind of name it is: 'h' a hostname name,
// 'p' a pod DNS name.
func (id podIdentity) nameKind(name string) (byte, bool) {
	if id.Hostname == "" {
		return 0, false
	}
	l := strings.Split(strings.TrimSuffix(name, "."), ".")
	// The hostname whole: a pod name used as its hostname may hold dots.
	hl := strings.Split(id.Hostname, ".")
	if len(l) >= len(hl) && slices.EqualFunc(l[:len(hl)], hl, strings.EqualFold) {
		r := l[len(hl):]
		switch {
		case len(r) == 0:
			return 'h', true
		case id.Subdomain == "" || !strings.EqualFold(r[0], id.Subdomain):
			return 0, false
		case len(r) == 1:
			return 'h', true
		case !strings.EqualFold(r[1], id.Namespace):
			return 0, false
		case len(r) == 2 || strings.EqualFold(r[2], "svc"):
			return 'h', true
		}
		return 0, false
	}
	if a, pod := podDNSAddr(name); pod && strings.EqualFold(l[1], id.Namespace) && slices.Contains(parseAddrs(id.IPs), a) {
		return 'p', true
	}
	return 0, false
}

// placeName reports whether name, a DNS name, belongs to the pod's place
// rather than to the pod: one of its own names, a Kubernetes name in its
// namespace (<service>.<namespace>, <name>.<namespace>.svc...,
// <address>.<namespace>.pod...), or its node's name (any label of a
// name, or the node's full name and its first label). A restore that
// published one would reach the captured pod's place, not the
// placeholder's.
func (id podIdentity) placeName(name string) bool {
	if id.ownName(name) {
		return true
	}
	name = strings.TrimSuffix(name, ".")
	l := strings.Split(name, ".")
	for i, x := range l {
		// A Kubernetes name in the namespace: <service>.<namespace>,
		// <name>.<namespace>.svc..., <address>.<namespace>.pod...; not a
		// name that merely starts with it (a Dynamo endpoint path
		// <namespace>.<component>.<endpoint>).
		if i > 0 && id.Namespace != "" && strings.EqualFold(x, id.Namespace) &&
			(i == len(l)-1 || strings.EqualFold(l[i+1], "svc") || strings.EqualFold(l[i+1], "pod")) {
			return true
		}
	}
	if n := strings.TrimSuffix(id.Node, "."); n != "" {
		short, _, _ := strings.Cut(n, ".")
		if strings.EqualFold(name, n) || strings.EqualFold(l[0], short) && (len(l) == 1 || strings.HasPrefix(strings.ToLower(name), strings.ToLower(n)+".")) ||
			!strings.Contains(n, ".") && slices.ContainsFunc(l, func(x string) bool { return strings.EqualFold(x, n) }) {
			return true
		}
	}
	return false
}

// otherNamespacePodName reports whether name is a pod DNS name of the
// pod's address in another namespace than the pod's: a restore into
// another namespace that kept the source's (from a record without the
// pod's names) would publish a name only a resolver that ignores the
// namespace answers.
func (id podIdentity) otherNamespacePodName(name string) bool {
	a, pod := podDNSAddr(name)
	if !pod || id.Namespace == "" || !slices.Contains(parseAddrs(id.IPs), a) {
		return false
	}
	return !strings.EqualFold(strings.Split(name, ".")[1], id.Namespace)
}

// bareHostname reports whether name is the pod's hostname alone: a word
// no other pod resolves to it, and text such as a Dynamo namespace or a
// model name may equal.
func (id podIdentity) bareHostname(name string) bool {
	return id.Hostname != "" && strings.EqualFold(strings.TrimSuffix(name, "."), id.Hostname)
}

// otherNamespaceServiceName reports whether name is a headless service's
// name of one of the pod's addresses (<address with dashes>.<service>.
// <namespace>.svc...) in another namespace than the pod's: a record
// without the pod's names moves its address label and keeps its
// namespace, which resolves in the source namespace.
func (id podIdentity) otherNamespaceServiceName(name string) bool {
	l := strings.Split(strings.TrimSuffix(name, "."), ".")
	if id.Namespace == "" || len(l) < 4 || !strings.EqualFold(l[3], "svc") {
		return false
	}
	d := dashedTokens(l[0] + ".")
	if len(d) != 1 || d[0].start != 0 || d[0].end != len(l[0]) || !slices.Contains(parseAddrs(id.IPs), d[0].addr) {
		return false
	}
	return !strings.EqualFold(l[2], id.Namespace)
}

// moveName returns n, one of from's own names (ownName), as to's matching
// name: the hostname, its subdomain and namespace, or the pod DNS name's
// address and namespace. ok is false when n is none of from's names, or
// to has no match for it (no subdomain, no address of the family);
// judgeHosts then refuses it.
func moveName(n string, from, to podIdentity) (string, bool) {
	if from.Hostname == "" || to.Hostname == "" {
		return "", false
	}
	kind, ok := from.nameKind(n)
	if !ok {
		return "", false
	}
	l := strings.Split(n, ".")
	switch kind {
	case 'h':
		r := l[len(strings.Split(from.Hostname, ".")):]
		if len(r) > 0 && r[0] != "" {
			if to.Subdomain == "" {
				return "", false
			}
			r[0] = to.Subdomain
		}
		if len(r) > 1 && r[1] != "" {
			r[1] = to.Namespace
		}
		l = append([]string{to.Hostname}, r...)
	case 'p':
		a, _ := podDNSAddr(n)
		dst, ok := sameFamily(to, a)
		if !ok {
			return "", false
		}
		l[0], l[1] = dashedAddr(dst), to.Namespace
	}
	return strings.Join(l, "."), true
}

// nameTokens returns where DNS names stand whole in s ([start, end)): runs
// of letters, digits, dashes, dots and underscores (an underscore makes
// the run no name a pod has, but keeps a longer word whole), not ending
// in a dot, that hold a letter and are no address, nor part of one (face
// in fd00::face: addressTokens).
func nameTokens(s string) [][2]int {
	var out [][2]int
	addrs, k := addressTokens(s), 0
	for i := 0; i < len(s); {
		if !nameChar(s[i]) {
			i++
			continue
		}
		j := i
		for j < len(s) && nameChar(s[j]) {
			j++
		}
		start, end := i, j
		i = j
		for end > start && s[end-1] == '.' {
			end--
		}
		t := s[start:end]
		if t == "" || strings.Contains(t, "_") || !strings.ContainsFunc(t, func(r rune) bool { return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' }) {
			continue
		}
		if _, err := netip.ParseAddr(t); err == nil {
			continue
		}
		for k < len(addrs) && addrs[k].end <= start {
			k++
		}
		if k < len(addrs) && addrs[k].start < end {
			continue // inside an address, which the address pass moves whole
		}
		out = append(out, [2]int{start, end})
	}
	return out
}

// nameChar reports whether c can be part of a run nameTokens reads.
func nameChar(c byte) bool {
	return c == '-' || c == '.' || c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// addressTokens returns the addresses that stand whole in s. A run of hex
// digits, dots and colons not part of a word (10.0.0.1 is not part of
// 10.0.0.12, 1.10.0.0.1 or worker10.0.0.1; a sentence's final dot is not
// the address's) holds them: the run itself when it is an address, else
// its colon-separated pieces that are, longest first (10.0.0.1:80,
// host:10.0.0.1, 10.0.0.1:10.0.0.2, an unbracketed fd00::5:44325 whose
// last group cannot be an address's). A run that follows a word keeps
// only the pieces after a colon (host:10.0.0.1). A piece starting with a
// colon is an address only when IPv4-mapped (::ffff:10.0.0.1), or when it
// is the whole run from a word boundary and starts with "::" (::abcd:1234
// in a path); the unspecified address is none.
func addressTokens(s string) []endpoint {
	out, _ := scanAddresses(s)
	return out
}

// scanCost is the work addressTokens did on a text: the bytes its pieces
// walked and the pieces it parsed (TestAddressTokensLinear).
type scanCost struct{ steps, parses int }

// scanAddresses is addressTokens, with its cost.
func scanAddresses(s string) ([]endpoint, scanCost) {
	var out []endpoint
	var cost scanCost
	for i := 0; i < len(s); {
		if !addrChar(s[i]) {
			i++
			continue
		}
		j := i
		for j < len(s) && addrChar(s[j]) {
			j++
		}
		start, end := i, j
		i = j
		for end > start && s[end-1] == '.' {
			end--
		}
		// Hex letters after the last dot start a word (a file extension
		// such as .bin or .csv), not an address: the run ends at the dot.
		if k := strings.LastIndexByte(s[start:end], '.'); k >= 0 && hexLetters(s[start+k+1:end]) {
			end = start + k
		}
		if end < len(s) && wordChar(s[end]) {
			continue // part of a word; a dot and a word after it (a file name) is not
		}
		// A piece starts at the run's start or after a colon, and ends
		// at a colon or the run's end.
		afterWord := start > 0 && wordChar(s[start-1])
		next := start // pieces before it are taken
		for l := start; l < end; l++ {
			if (l > start && s[l-1] != ':') || l < next || (l == start && afterWord) {
				continue
			}
			if best, ok := longestAddr(s, l, end, l == start && !afterWord, &cost); ok {
				out = append(out, best)
				next = best.end
			}
		}
	}
	return out, cost
}

// longestAddr is the longest piece s[l:r] that is an address
// (tokenAddr), r a colon of s[l:end] or end. It walks s from l once,
// at most maxAddrText bytes, and stops where no longer piece can be an
// address (addrShape): a run of colons costs a few steps per colon, and
// only a piece shaped as an address is parsed.
func longestAddr(s string, l, end int, boundary bool, cost *scanCost) (endpoint, bool) {
	best, ok := endpoint{}, false
	var sh addrShape
	for k := l; ; k++ {
		cost.steps++
		if (k == end || s[k] == ':') && sh.whole() {
			cost.parses++
			if h, good := tokenAddr(l, s[l:k], boundary); good {
				best, ok = h, true
			}
		}
		if k == end || k-l >= maxAddrText || !sh.add(s[k]) {
			return best, ok
		}
	}
}

// addrShape is the shape of a text read byte by byte: what every IPv4
// or IPv6 address (netip.ParseAddr, no zone) has. add reports false once
// no longer text can be an address for its groups, its "::" or a colon
// after an IPv4 address; whole
// whether the text may be one. longestAddr's maxAddrText bounds the rest.
type addrShape struct {
	colons, dots, doubles, group int
	hex, dot                     bool
	prev                         byte
}

func (a *addrShape) add(c byte) bool {
	switch c {
	case ':':
		if a.dot {
			return false // an IPv4 address ends an IPv6 one
		}
		if a.prev == ':' {
			if a.doubles++; a.doubles > 1 {
				return false // one "::" at most, no ":::"
			}
		}
		a.colons++
		a.group = 0
	case '.':
		a.dots++
		a.dot, a.group = true, 0
	default:
		if a.group++; a.group > 4 {
			return false // a group is 1-4 hex digits, an octet 1-3
		}
		a.hex = true
	}
	a.prev = c
	return true
}

func (a *addrShape) whole() bool {
	switch {
	case !a.hex || (a.dots != 0 && a.dots != 3):
		return false
	case a.colons == 0:
		return a.dots == 3 // IPv4
	case a.doubles == 1:
		return true
	default: // eight groups, the last two an IPv4 address or not
		return (a.dots == 0 && a.colons == 7) || (a.dots == 3 && a.colons == 6)
	}
}

// hexLetters reports whether s is one or more of the letters a-f.
func hexLetters(s string) bool {
	return s != "" && strings.Trim(strings.ToLower(s), "abcdef") == ""
}

// podAddresses returns the addresses s names, in order and not
// overlapping: whole addresses (addressTokens) and pods' DNS names
// (dashedTokens); where the two overlap, the whole address is taken.
// Both lists are in order and each is free of overlaps, so one pass
// merges them.
func podAddresses(s string) []endpoint {
	addrs, dashed := addressTokens(s), dashedTokens(s)
	if len(dashed) == 0 {
		return addrs
	}
	out := make([]endpoint, 0, len(addrs)+len(dashed))
	i := 0
	for _, d := range dashed {
		for i < len(addrs) && addrs[i].end <= d.start {
			out = append(out, addrs[i])
			i++
		}
		if i < len(addrs) && addrs[i].start < d.end {
			continue // overlaps a whole address, which is taken
		}
		out = append(out, d)
	}
	return append(out, addrs[i:]...)
}

// podDNSAddr is the address a pod's DNS name spells
// (<address with dashes>.<namespace>.pod[.<domain>]), which resolves to
// that pod. pod is false for any other name.
func podDNSAddr(host string) (a netip.Addr, pod bool) {
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	if len(labels) < 3 || !strings.EqualFold(labels[2], "pod") {
		return netip.Addr{}, false
	}
	d := dashedTokens(labels[0] + ".")
	if len(d) != 1 || d[0].start != 0 || d[0].end != len(labels[0]) {
		return netip.Addr{}, false
	}
	return d[0].addr, true
}

// dashedTokens returns the addresses s spells as a pod's DNS name does:
// the first label of a name (10-0-0-5.ns.pod.cluster.local, or
// fd00--5.ns.pod.cluster.local for fd00::5), which resolves to the pod
// of that address. The label stands whole (not part of a longer label)
// and is followed by a dot; it is an IPv4 address with its dots as
// dashes, or an IPv6 address with its colons as dashes.
func dashedTokens(s string) []endpoint {
	var out []endpoint
	for i := 0; i < len(s); {
		if !dashChar(s[i]) {
			i++
			continue
		}
		j := i
		for j < len(s) && dashChar(s[j]) {
			j++
		}
		start, end := i, j
		i = j
		if (start > 0 && (labelChar(s[start-1]))) || end >= len(s) || s[end] != '.' || !strings.Contains(s[start:end], "-") {
			continue
		}
		label := s[start:end]
		text := strings.ReplaceAll(label, "-", ":")
		if strings.Count(label, "-") == 3 && !strings.ContainsAny(label, "abcdefABCDEF") {
			text = strings.ReplaceAll(label, "-", ".")
		}
		a, err := netip.ParseAddr(text)
		if err != nil || a.IsUnspecified() || a.Is4In6() {
			continue
		}
		out = append(out, endpoint{start: start, end: end, kind: hostAddr, addr: a, dashed: true})
	}
	return out
}

// dashChar reports whether c can be part of a dashed address: a hex
// digit or a dash.
func dashChar(c byte) bool {
	return c == '-' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// labelChar reports whether c, before a dashed address, makes it part of
// a longer DNS label.
func labelChar(c byte) bool {
	return c == '_' || (c >= 'g' && c <= 'z') || (c >= 'G' && c <= 'Z')
}

// maxAddrText is the longest text of an address addressTokens takes: an
// IPv6 address with an embedded IPv4 address, written in full.
const maxAddrText = len("ffff:ffff:ffff:ffff:ffff:ffff:255.255.255.255")

// tokenAddr is the address t, at offset start, when addressTokens counts
// it as one.
func tokenAddr(start int, t string, boundary bool) (endpoint, bool) {
	h, ok := addrAt(start, t)
	if !ok || h.addr.IsUnspecified() {
		return endpoint{}, false
	}
	// An address starting with "::" counts where the run starts at a word
	// boundary (/::abcd:1234/): the whole address, not a piece of it.
	lead := t[0] == ':' && !(boundary && strings.HasPrefix(t, "::"))
	if strings.Contains(t, ":") && !h.mapped && (lead || (t[len(t)-1] == ':' && !strings.HasSuffix(t, "::"))) {
		return endpoint{}, false
	}
	return h, true
}

// addrChar reports whether c can be part of an address: a hex digit, a
// dot or a colon.
func addrChar(c byte) bool {
	return c == '.' || c == ':' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// wordChar reports whether c, next to a run of address characters, makes
// it part of a word: a letter past f, or an underscore.
func wordChar(c byte) bool {
	return c == '_' || (c >= 'g' && c <= 'z') || (c >= 'G' && c <= 'Z')
}

// hostKind is what endpointHost found where a peer connects.
type hostKind int

const (
	hostAddr    hostKind = iota // an address
	hostName                    // a host name, which a restore cannot move
	hostUnclear                 // a host it cannot tell
)

// endpoint is the host endpointHost found in a string, at [start, end).
type endpoint struct {
	start, end int
	kind       hostKind
	// addr is the address, unmapped: an IPv4-mapped IPv6 address is its
	// IPv4 address, and mapped is set.
	addr   netip.Addr
	mapped bool
	// dashed: the address as a pod's DNS name spells it, its dots and
	// colons as dashes (dashedTokens).
	dashed bool
}

// endpointHost returns the host s names where a peer connects: the host of
// a URL (scheme://[userinfo@]host[:port]), or, for a string under a
// "transport" key, its leading host:port before any '/' ([IPv6]:port, an
// address with or without a port, or a host with its port). ok is false
// when s names none: text with no port and no address, or a URL with an
// empty host (a file). It is the one parser that decides whether a host is
// the captured pod's address (hostAddr), a name (hostName) or a host it
// cannot tell (hostUnclear); a host it finds is never skipped for its
// spelling, so a caller refuses every host that is not an address of the
// pod's (foreignAddress).
func endpointHost(s string, transport bool) (endpoint, bool) {
	if i := strings.Index(s, "://"); i > 0 && uriSchemeRe.MatchString(s[:i]) {
		// The authority is read here, not by url.Parse: a URL it rejects
		// (a bad escape in its path, say) still names its host.
		start := i + 3
		end := len(s)
		if j := strings.IndexAny(s[start:], "/?#"); j >= 0 {
			end = start + j
		}
		auth := s[start:end]
		if at := strings.LastIndexByte(auth, '@'); at >= 0 {
			start, auth = start+at+1, auth[at+1:]
		}
		if auth == "" {
			return endpoint{}, false
		}
		if h, ok := hostIn(start, auth); ok {
			return h, true
		}
		return hostNamed(start, auth), true
	}
	if !transport {
		return endpoint{}, false
	}
	lead := s
	if j := strings.IndexByte(s, '/'); j >= 0 {
		lead = s[:j]
	}
	return hostIn(0, lead)
}

// hostIn classifies hp, a host with or without a port at offset start: an
// address with or without its port, or any other host with its port. ok
// is false only for text with no address and no port.
func hostIn(start int, hp string) (endpoint, bool) {
	if strings.HasPrefix(hp, "[") {
		if j := strings.IndexByte(hp, ']'); j > 0 {
			if h, ok := addrAt(start+1, hp[1:j]); ok {
				return h, true
			}
		}
		return endpoint{start: start, end: start + len(hp), kind: hostUnclear}, true
	}
	if h, ok := addrAt(start, hp); ok {
		return h, true
	}
	if k := strings.LastIndexByte(hp, ':'); k >= 0 && isPort(hp[k+1:]) {
		host := hp[:k]
		if strings.Contains(host, ":") && ipv6Like(host) {
			// An IPv6 address with its port and no brackets.
			return endpoint{start: start, end: start + len(hp), kind: hostUnclear}, true
		}
		if h, ok := addrAt(start, host); ok {
			return h, true
		}
		// Whatever else stands before a port is a host: a name, or one it
		// cannot tell (empty, or not a DNS name). Neither is the pod's
		// address.
		return hostNamed(start, host), true
	}
	if strings.Contains(hp, "::") && ipv6Like(hp) {
		return endpoint{start: start, end: start + len(hp), kind: hostUnclear}, true
	}
	return endpoint{}, false
}

// hostNamed is host, at offset start, that is not an address: a name when
// it is a DNS name (dnsName), else a host it cannot tell.
func hostNamed(start int, host string) endpoint {
	kind := hostUnclear
	if dnsName(host) {
		kind = hostName
	}
	return endpoint{start: start, end: start + len(host), kind: kind}
}

// dnsName reports whether s is a DNS name as a resolver takes it: labels
// of 1 to 63 letters, digits and hyphens, of either case, neither starting
// nor ending with a hyphen, a label may start with a digit (RFC 1123), and
// a single trailing dot. It does not tell a name from an address:
// callers try the address first.
func dnsName(s string) bool {
	s = strings.TrimSuffix(s, ".")
	if s == "" || len(s) > 253 {
		return false
	}
	for _, l := range strings.Split(s, ".") {
		if len(l) == 0 || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
			return false
		}
		for i := 0; i < len(l); i++ {
			c := l[i]
			if c != '-' && !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') {
				return false
			}
		}
	}
	return true
}

// ipv6Like reports whether s is made of what an IPv6 address is: hex
// digits, colons and dots.
func ipv6Like(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != ':' && c != '.' && !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') && !(c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

// addrAt is the address h at offset start, when h is one.
func addrAt(start int, h string) (endpoint, bool) {
	a, err := netip.ParseAddr(h)
	if err != nil {
		return endpoint{}, false
	}
	return endpoint{start: start, end: start + len(h), kind: hostAddr, addr: a.Unmap(), mapped: a.Is4In6()}, true
}

func isPort(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// uriSchemeRe matches a URI scheme (RFC 3986).
var uriSchemeRe = regexp.MustCompile(`^[A-Za-z][-+.A-Za-z0-9]*$`)

// regField is where a string stands in a registration: under a "transport"
// object or not, below a KV hint's source control endpoints or not, its key
// (an array's elements stand where the array does).
type regField struct {
	transport, peer bool
	key             string
}

// hintEndpointsKey holds a KV hint's source control endpoints
// (runtime_data.router_hint_source_control_endpoints): every field below
// it is a peer field.
const hintEndpointsKey = "router_hint_source_control_endpoints"

// fieldRole is what a registration's field holds, by its key.
type fieldRole int

const (
	// roleOther: any other field. A URL's host moves there; a whole value
	// that is the pod's address or name in any other form is refused, as
	// which it is would be a guess.
	roleOther fieldRole = iota
	// rolePeer: where a peer connects, Dynamo's transports
	// (transport.tcp, transport.config.endpoint), an SGLang prefill
	// worker's bootstrap_host, a KV hint's source control endpoints
	// (runtime_data.router_hint_source_control_endpoints, at any depth).
	// The pod's host moves there in every form, its bare hostname too. A
	// peer field wins over a name key.
	rolePeer
	// roleName: a name the restored process answers to or a model's name
	// (Dynamo's namespace, component, endpoint and topic, a model card's
	// display and served names, slug and source path, a routing ID, a
	// transport's kind). Nothing in it moves; it is judged as text is
	// (judgeName), so the pod's address or qualified name in it, in any
	// spelling, is refused rather than left stale.
	roleName
)

// nameKeys are the keys of roleName fields, outside a transport (inside
// one, only its kind is a name).
var nameKeys = map[string]bool{
	"display_name": true, "name": true, "model": true, "model_name": true, "served_model_name": true,
	"slug": true, "source_path": true, "namespace": true, "component": true, "endpoint": true,
	"topic": true, "stable_routing_id": true,
}

// role is the role of the field.
func (f regField) role() fieldRole {
	switch {
	case f.transport && f.key == "kind":
		return roleName // Dynamo's transport discriminator (Zmq), never a host
	case f.transport || f.peer || f.key == "bootstrap_host" || f.key == hintEndpointsKey:
		return rolePeer
	case nameKeys[f.key]:
		return roleName
	}
	return roleOther
}

// strictPeer: a peer connects to the field's host, and any host that is
// not the pod's is refused there: a transport, a model card file URL.
func (f regField) strictPeer() bool { return f.transport || f.key == "path" }

// walkStrings replaces, in place, every string of v with f's result; f
// learns where the string stands (regField).
func walkStrings(v any, at regField, f func(s string, at regField) string) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			t[k] = walkStrings(e, regField{transport: at.transport || k == "transport", peer: at.peer || at.key == hintEndpointsKey, key: k}, f)
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = walkStrings(e, at, f)
		}
		return t
	case string:
		return f(t, at)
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

// walkKeys calls f on every map key of v, at any depth.
func walkKeys(v any, f func(k string)) {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			f(k)
			walkKeys(e, f)
		}
	case []any:
		for _, e := range t {
			walkKeys(e, f)
		}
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
// pod whose engine died, ahead of the pod's deletion: a frontend may take
// its container as ready with no engine in it, and the objects outlive
// their pod until the garbage collector removes them.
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
