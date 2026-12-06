// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

// Dynamo profile. A Dynamo component names its Dynamo namespace in its
// environment, and the operator derives it from the Kubernetes namespace,
// which is new for every instance. A restored component would then keep
// the name of the instance it was captured in, and the new instance's
// frontend would not find it. The webhook gives every component of an
// instance one fixed Dynamo namespace instead, so a restored component and
// a fresh one agree. The Dynamo namespace is only a name: discovery and
// request routing stay inside the instance as long as its etcd and NATS
// are the instance's own, so the profile applies only then.

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	dynNamespaceEnv       = "DYN_NAMESPACE"
	dynNamespacePrefixEnv = "DYN_NAMESPACE_PREFIX"
	// dynLeaseTTLEnv is the TTL, in seconds, of the etcd lease a Dynamo
	// component registers under (Dynamo's default is 10).
	dynLeaseTTLEnv  = "ETCD_LEASE_TTL"
	dynDiscoveryEnv = "DYN_DISCOVERY_BACKEND"
	// DynDiscoveryAnnotation is the operator's per-pod discovery backend.
	DynDiscoveryAnnotation = "nvidia.com/dynamo-discovery-backend"
)

// dynamoEndpointEnv are the endpoints a component reaches its instance's
// discovery and request plane through.
var dynamoEndpointEnv = []string{"ETCD_ENDPOINTS", "NATS_SERVER"}

const (
	dynEndpointEnv = "DYN_ENDPOINT"
	// implicitDynamoNamespace is what NamesOwnInstance reports for a
	// Dynamo container that names no Dynamo namespace and so runs under
	// its pod's namespace.
	implicitDynamoNamespace = "DYN_NAMESPACE (unset: the pod's namespace)"
)

// DynamoNamespace returns the Dynamo namespace container c of pod
// registers under: an endpoint (--endpoint or DYN_ENDPOINT,
// dyn://<namespace>.<component>.<endpoint>), else --namespace, else a
// literal DYN_NAMESPACE, else, for a container that runs a Dynamo module
// (python -m dynamo.<x>, the frontend included), the pod's own Kubernetes
// namespace: a Dynamo deployment that sets no DYN_NAMESPACE runs under the
// namespace its chart is installed in. ok is false for a container that is
// not Dynamo, or whose namespace comes from a reference or is empty:
// nvsnap cannot know it.
func DynamoNamespace(pod *corev1.Pod, c *corev1.Container) (ns string, ok bool) {
	ns, _, ok = dynamoNamespace(pod, c)
	return ns, ok
}

// Where a container's Dynamo namespace comes from (dynamoNamespaceFrom).
// Only a literal DYN_NAMESPACE is one the fixed-namespace profile rewrites
// (dynamoNamespacePatches).
const (
	fromEndpointFlag  = "--endpoint"
	fromEndpointEnv   = dynEndpointEnv
	fromNamespaceFlag = "--namespace"
	fromNamespaceEnv  = dynNamespaceEnv
	// fromNamespaceRef: DYN_NAMESPACE from the pod's namespace field.
	fromNamespaceRef = dynNamespaceEnv + " (from metadata.namespace)"
	fromModule       = "the Dynamo module"
)

// dynamoNamespace is DynamoNamespace; implicit reports a namespace that
// holds the pod's own, taken because nothing names one or through a
// reference to the pod's namespace.
func dynamoNamespace(pod *corev1.Pod, c *corev1.Container) (ns string, implicit, ok bool) {
	ns, implicit, ok, _ = dynamoNamespaceFrom(pod, c)
	return ns, implicit, ok
}

// dynamoNamespaceFrom is dynamoNamespace with the source of the namespace
// (from*), "" when not ok.
func dynamoNamespaceFrom(pod *corev1.Pod, c *corev1.Container) (ns string, implicit, ok bool, from string) {
	var words []string
	for _, a := range containerArgv(c) {
		words = append(words, strings.Fields(a)...)
	}
	flag := func(name string) (string, bool) {
		for i, w := range words {
			if v, found := strings.CutPrefix(w, name+"="); found {
				return v, true
			}
			if w == name && i+1 < len(words) {
				return words[i+1], true
			}
		}
		return "", false
	}
	env := func(name string) (v string, present, literal bool) {
		for _, e := range c.Env {
			if e.Name == name {
				return e.Value, true, e.ValueFrom == nil
			}
		}
		return "", false, false
	}
	// named is a Dynamo namespace the container names, after kubelet's
	// expansion of its $(VAR) references: implicit when it holds the pod's
	// namespace through one, unknown (not ok) when a reference cannot be
	// read.
	named := func(v, from string) (string, bool, bool, string) {
		x, dynamic, known := expandKubeRefs(pod, c, v)
		if !known || x == "" {
			return "", false, false, ""
		}
		return x, dynamic && strings.Contains(x, pod.Namespace), true, from
	}
	ep, set := flag("--endpoint")
	epFrom := fromEndpointFlag
	if !set {
		v, present, literal := env(dynEndpointEnv)
		if present && !literal {
			return "", false, false, ""
		}
		ep, set, epFrom = v, present && v != "", fromEndpointEnv
	}
	if set {
		x, dynamic, known := expandKubeRefs(pod, c, ep)
		rest, found := strings.CutPrefix(x, "dyn://")
		parts := strings.Split(rest, ".")
		if !known || !found || len(parts) != 3 || parts[0] == "" {
			return "", false, false, ""
		}
		return parts[0], dynamic && strings.Contains(parts[0], pod.Namespace), true, epFrom
	}
	if v, set := flag("--namespace"); set {
		return named(v, fromNamespaceFlag)
	}
	if v, present, literal := env(dynNamespaceEnv); present {
		if !literal {
			// From the pod's namespace field: the pod's namespace, as a
			// $(VAR) reference to it is. Any other reference is unknown.
			if podNamespaceRef(c, dynNamespaceEnv) && pod.Namespace != "" {
				return pod.Namespace, true, true, fromNamespaceRef
			}
			return "", false, false, ""
		}
		return named(v, fromNamespaceEnv)
	}
	for i := 0; i+1 < len(words); i++ {
		if words[i] == "-m" && dynamoWorkerModule.MatchString(words[i+1]) {
			if pod.Namespace == "" {
				return "", false, false, ""
			}
			return pod.Namespace, true, true, fromModule
		}
	}
	return "", false, false, ""
}

// podNamespaceRef reports whether c's env variable name (its last
// definition, as kubelet takes it) is the pod's namespace field.
func podNamespaceRef(c *corev1.Container, name string) bool {
	var e *corev1.EnvVar
	for i := range c.Env {
		if c.Env[i].Name == name {
			e = &c.Env[i]
		}
	}
	return e != nil && e.ValueFrom != nil && e.ValueFrom.FieldRef != nil && e.ValueFrom.FieldRef.FieldPath == "metadata.namespace"
}

// DynamoNamespaceNamesPod returns where a GPU container of pod names a
// Dynamo namespace that holds its pod's namespace as a word, other than a
// literal DYN_NAMESPACE (NamesOwnInstance's) or none at all
// (ImplicitDynamoNamespace): --namespace, --endpoint, DYN_ENDPOINT, or a
// DYN_NAMESPACE from the pod's namespace field. "" for none. The restored
// process keeps that name, and no admission rewrite reaches it.
func DynamoNamespaceNamesPod(pod *corev1.Pod) string {
	if pod.Namespace == "" {
		return ""
	}
	token := namespaceToken(pod.Namespace)
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if _, gpu := c.Resources.Limits["nvidia.com/gpu"]; !gpu {
			continue
		}
		ns, _, ok, from := dynamoNamespaceFrom(pod, c)
		if ok && from != fromNamespaceEnv && from != fromModule && token.MatchString(ns) {
			return from
		}
	}
	return ""
}

// dynamoNamespaceRewritten reports whether every container of pod that
// registers under a Dynamo namespace takes it from a literal DYN_NAMESPACE,
// the one source the fixed-namespace profile rewrites: --endpoint,
// DYN_ENDPOINT and --namespace win over it and are not rewritten, nor is a
// DYN_NAMESPACE by reference or a namespace taken from the pod's.
func dynamoNamespaceRewritten(pod *corev1.Pod) bool {
	for i := range pod.Spec.Containers {
		if _, _, ok, from := dynamoNamespaceFrom(pod, &pod.Spec.Containers[i]); ok && from != fromNamespaceEnv {
			return false
		}
	}
	return true
}

// expandKubeRefs expands the $(VAR) references of v from container c's
// env, as kubelet does for args and env values ("$$" is a literal "$", an
// unclosed "$(" is kept as written). A reference to a variable from the
// pod's namespace (the metadata.namespace field) makes v dynamic: it
// differs from pod to pod, and a restored process keeps its source's. A
// reference to a literal value is that value. Any other reference (another
// field or object, a variable that is unset or itself refers) leaves v
// unknown: nvsnap cannot know what the process was started with.
func expandKubeRefs(pod *corev1.Pod, c *corev1.Container, v string) (out string, dynamic, known bool) {
	var b strings.Builder
	for i := 0; i < len(v); i++ {
		if v[i] != '$' || i+1 == len(v) {
			b.WriteByte(v[i])
			continue
		}
		switch v[i+1] {
		case '$':
			b.WriteByte('$')
			i++
			continue
		case '(':
			end := strings.IndexByte(v[i+2:], ')')
			if end < 0 {
				b.WriteString(v[i:])
				return b.String(), dynamic, true
			}
			val, dyn, ok := kubeEnvRef(pod, c, v[i+2:i+2+end])
			if !ok {
				return "", false, false
			}
			b.WriteString(val)
			dynamic = dynamic || dyn
			i += 2 + end
			continue
		}
		b.WriteByte(v[i])
	}
	return b.String(), dynamic, true
}

// kubeEnvRef is the value a $(name) reference in c expands to: the last
// definition of name in c's env, as kubelet takes it.
func kubeEnvRef(pod *corev1.Pod, c *corev1.Container, name string) (value string, dynamic, ok bool) {
	var e *corev1.EnvVar
	for i := range c.Env {
		if c.Env[i].Name == name {
			e = &c.Env[i]
		}
	}
	switch {
	case e == nil:
		return "", false, false
	case e.ValueFrom != nil:
		if f := e.ValueFrom.FieldRef; f != nil && f.FieldPath == "metadata.namespace" && pod.Namespace != "" {
			return pod.Namespace, true, true
		}
		return "", false, false
	case strings.Contains(e.Value, "$("):
		return "", false, false
	}
	return e.Value, false, true
}

// ImplicitDynamoNamespace reports a pod whose GPU container runs Dynamo
// without naming a Dynamo namespace (no --endpoint, --namespace or
// DYN_NAMESPACE), so it runs under its pod's namespace and keeps that name
// in memory across a restore.
func ImplicitDynamoNamespace(pod *corev1.Pod) bool {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if _, gpu := c.Resources.Limits["nvidia.com/gpu"]; !gpu {
			continue
		}
		if _, implicit, ok := dynamoNamespace(pod, c); ok && implicit {
			return true
		}
	}
	return false
}

// dynamoComponent reports a pod with a container that registers under a
// Dynamo namespace nvsnap can read (DynamoNamespace).
func dynamoComponent(pod *corev1.Pod) bool {
	for i := range pod.Spec.Containers {
		if _, ok := DynamoNamespace(pod, &pod.Spec.Containers[i]); ok {
			return true
		}
	}
	return false
}

// instanceLocalEndpoints reports whether every Dynamo endpoint the pod
// names is a service of its own namespace: a host without a dot resolves
// in the pod's namespace. An endpoint that is unset, set by reference or
// qualified with another namespace may be shared with other instances.
func instanceLocalEndpoints(pod *corev1.Pod) bool {
	for _, c := range pod.Spec.Containers {
		if _, ok := DynamoNamespace(pod, &c); !ok {
			continue
		}
		for _, name := range dynamoEndpointEnv {
			v, set := envValue(&c, name)
			if !set || v == "" {
				return false
			}
			for _, ep := range strings.Split(v, ",") {
				if !localHost(strings.TrimSpace(ep)) {
					return false
				}
			}
		}
	}
	return true
}

// localHost reports whether an endpoint names a service of the pod's own
// namespace: a host name without a dot. An IP address names no namespace,
// whatever its form ("[2001:db8::1]:2379" has no dot either).
func localHost(endpoint string) bool {
	host := endpoint
	if strings.Contains(endpoint, "://") {
		u, err := url.Parse(endpoint)
		if err != nil {
			return false
		}
		host = u.Host
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if host == "" || net.ParseIP(host) != nil {
		return false
	}
	return !strings.Contains(host, ".")
}

// dynamoNamespacePatches sets the fixed Dynamo namespace on every
// container that names one, and the namespace prefix the frontend filters
// models by to match. Only for a pod a CRIU capture may take (the same
// candidates whose liveness probes are widened): the name exists for a
// restored component, and two graphs in one namespace that each had their
// own Dynamo namespace would otherwise register under one name and route
// to each other's workers. A cluster that does not capture with CRIU
// (CaptureCandidate nil) never sees the rewrite.
//
// A component that registers through Kubernetes is left to the shared
// Dynamo namespace (dynamo_shared_namespace.go), the one decision for its
// instance: where that keeps the original name (a running pod still has
// it, or the namespace cannot be read), the fixed name here would split
// the instance. It keeps no etcd lease either.
func (m *Mutator) dynamoNamespacePatches(ctx context.Context, pod *corev1.Pod) []PatchOp {
	if m.DynamoNamespace == "" || m.CaptureCandidate == nil || !dynamoComponent(pod) || !instanceLocalEndpoints(pod) || kubeDiscoveryComponent(pod) {
		return nil
	}
	if gpuRequest(pod) == 0 && !m.CaptureCandidate(ctx, pod) {
		return nil
	}
	// With the identity restore on, a worker is restored as itself, under
	// its own Dynamo namespace, which it shares with its frontend and
	// peers: every component of that etcd keeps it, by one rule that does
	// not depend on the pod's GPUs, host network or capture, so a worker
	// and its frontend never resolve to different namespaces.
	keepNamespace := m.KeepsDynamoNamespace != nil && m.KeepsDynamoNamespace(pod)
	// Its lease TTL is its own only when the identity restore captures it
	// alone with its identity: a longer one only lengthens the wait for
	// its dead source's lease before its restore. A component that keeps
	// its namespace but is captured without its identity (a host-network
	// worker, say) takes the ordinary group capture, which freezes it, and
	// keeps the longer TTL below.
	keepTTL := keepNamespace && m.KeepsDynamoIdentity != nil && m.KeepsDynamoIdentity(pod)
	if keepTTL {
		return nil
	}
	var patches []PatchOp
	renamed := false
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		var vars []corev1.EnvVar
		if !keepNamespace {
			for _, name := range []string{dynNamespaceEnv, dynNamespacePrefixEnv} {
				if v, set := envValue(c, name); set && v != m.DynamoNamespace {
					vars = append(vars, corev1.EnvVar{Name: name, Value: m.DynamoNamespace})
					renamed = true
				}
			}
		}
		// A lease that outlasts a capture: capturing a running instance
		// freezes its GPU workers for seconds (longer for a large model),
		// and an etcd that sees a 10 s lease go unrenewed deregisters the
		// worker of the instance that keeps serving. A longer TTL costs
		// nothing but a slower drop of a crashed component from routing.
		// A value the workload sets itself is kept. Every Dynamo container
		// gets it, one that names no Dynamo namespace too
		// (DynamoNamespace).
		if _, dynamo := DynamoNamespace(pod, c); dynamo && m.DynamoLeaseTTL > 0 {
			if _, set := envValue(c, dynLeaseTTLEnv); !set {
				vars = append(vars, corev1.EnvVar{Name: dynLeaseTTLEnv, Value: strconv.Itoa(m.DynamoLeaseTTL)})
			}
		}
		patches = append(patches, setContainerEnv(i, c, vars)...)
	}
	if renamed {
		m.logger().WithField("pod", pod.Namespace+"/"+pod.Name).WithField("dynamoNamespace", m.DynamoNamespace).
			Info("dynamo: fixed Dynamo namespace set, so a restored component and a fresh one agree")
	}
	return patches
}

// dynamoRestorable reports a Dynamo component whose identity a group
// restore keeps consistent: it registers in its instance's own etcd under
// the fixed Dynamo namespace, and that etcd is captured and restored with
// it as a companion. A component that registers as Kubernetes objects in
// its namespace cannot follow a restore into another namespace.
//
// Only when the profile rewrites the component's Dynamo namespace: a
// component that keeps its own (KeepsDynamoNamespace) is not rewritten.
func (m *Mutator) dynamoRestorable(pod *corev1.Pod) bool {
	if m.KeepsDynamoNamespace != nil && m.KeepsDynamoNamespace(pod) {
		return false
	}
	return DynamoRestorable(pod, m.DynamoNamespace)
}

// DynamoRestorable is dynamoRestorable for the fixed Dynamo namespace
// fixed. Its every Dynamo namespace must be one the profile rewrites to
// fixed (a literal DYN_NAMESPACE): one from --namespace, an endpoint, a
// reference or the pod's own namespace stays what it was captured with.
func DynamoRestorable(pod *corev1.Pod, fixed string) bool {
	return fixed != "" && dynamoComponent(pod) && dynamoNamespaceRewritten(pod) && DynamoDiscovery(pod) == "etcd" && instanceLocalEndpoints(pod)
}

// DynamoComponent reports a pod with a container that registers under a
// Dynamo namespace nvsnap can read (DynamoNamespace).
func DynamoComponent(pod *corev1.Pod) bool { return dynamoComponent(pod) }

// DynamoNamespaceIs reports whether every container of the pod that names
// a Dynamo namespace names fixed: the running pod got the profile.
func DynamoNamespaceIs(pod *corev1.Pod, fixed string) bool {
	for _, c := range pod.Spec.Containers {
		if v, set := envValue(&c, dynNamespaceEnv); set && v != fixed {
			return false
		}
	}
	return true
}

// DynamoDiscovery returns the discovery backend a Dynamo component
// registers with: its env, else the operator's annotation.
func DynamoDiscovery(pod *corev1.Pod) string {
	for _, c := range pod.Spec.Containers {
		if v := literalEnv(&c, dynDiscoveryEnv); v != "" {
			return v
		}
	}
	return pod.Annotations[DynDiscoveryAnnotation]
}

// literalEnv returns a container's literal value of name, or "".
func literalEnv(c *corev1.Container, name string) string {
	v, _ := envValue(c, name)
	return v
}

// envValue returns a container's literal value of name; set is false when
// the variable is absent or comes from a reference.
func envValue(c *corev1.Container, name string) (value string, set bool) {
	for _, e := range c.Env {
		if e.Name == name {
			if e.ValueFrom != nil {
				return "", false
			}
			return e.Value, true
		}
	}
	return "", false
}
