// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// RestoreNeutral reports env of container c that carries its pod's
// namespace but that a restored process does not act on in a way the
// namespace changes: DYN_PARENT_DGD_K8S_NAMESPACE (read by neither
// Dynamo's runtime nor its engine workers), and GROVE_HEADLESS_SERVICE in
// a pod that is not one of several pods of a Grove scaling group (it names
// the leader a multi-pod engine joins, which only a restore that points
// the captured names at the new pods can follow). The v1 webhook judges
// the same env with this function (webhook kubeDiscoveryExempt).
func RestoreNeutral(c *corev1.Container, name string) bool {
	switch name {
	case "DYN_PARENT_DGD_K8S_NAMESPACE":
		return true
	case "GROVE_HEADLESS_SERVICE":
		for _, e := range c.Env {
			if e.Name == GroveScalingGroupSizeEnv {
				return e.ValueFrom == nil && (e.Value == "" || e.Value == "1")
			}
		}
		return true
	}
	return false
}

// GroveScalingGroupSizeEnv is the env Grove sets to the number of pods of
// a pod's scaling group.
const GroveScalingGroupSizeEnv = "GROVE_PCSG_TEMPLATE_NUM_PODS"

// NamesNamespace returns where container of pod depends on namespace ns
// (NamespaceDependence), "" when it does not.
func NamesNamespace(pod *corev1.Pod, ns, container string) string {
	return NamespaceDependence(pod, ns, container).Why
}

// Dependence is how a restored container depends on its pod's namespace.
type Dependence struct {
	// Why names the first place it does ("<container>: <ENV>", "...:
	// args", "...: volume <name>"), "" when it does not. Names come
	// before reads.
	Why string
	// ByName: a string of it names the namespace (a literal, or a
	// $(VAR) expansion), a name a restore elsewhere would look up again
	// and that would resolve to the old namespace or not at all. False
	// when every dependence is a read of the namespace itself from the
	// downward API (an env fieldRef or a downward-API volume file), as a
	// Dynamo component reads the namespace it registers in.
	ByName bool
}

// NamespaceDependence returns how container of pod depends on namespace
// ns once restored.
//
// A restored process keeps the environment, arguments and namespace it
// was started with: CRIU restores its environment, so an env the downward
// API filled carries the old namespace, and so does what the process read
// from a downward-API volume at startup. The restored container's own
// spec counts: its env (literal values, $(VAR) references expanded as
// the kubelet expands them, metadata.namespace fieldRefs), its command
// and args (expanded), and the downward-API volumes mounted into it that
// carry metadata.namespace. Every other container of the pod (init
// containers, native sidecars, other containers) starts again in the
// placeholder from the new namespace's spec. RestoreNeutral env never
// counts. A container that is not known ("", or not in the pod) depends
// on it: what it reads cannot be told.
func NamespaceDependence(pod *corev1.Pod, ns, container string) Dependence {
	if ns == "" {
		return Dependence{}
	}
	c := podContainer(pod, container)
	if c == nil {
		return Dependence{Why: "the dumped container " + strconv.Quote(container) + " is not one of the pod's: what it reads cannot be told", ByName: true}
	}
	// As a whole name or a part of one (<ns>-<name>, <name>.<ns>.svc). A
	// short namespace may match an unrelated word; the member is then
	// taken as depending on it.
	token := regexp.MustCompile(`(^|[^a-z0-9])` + regexp.QuoteMeta(ns) + `([^a-z0-9]|$)`)
	names := func(s string) bool { return strings.Contains(s, ns) && token.MatchString(s) }
	var read string
	// The env as the kubelet makes it: a value may reference the env
	// defined before it; a reference that cannot be resolved here (a
	// ConfigMap's or Secret's key) stays as written.
	env := map[string]string{}
	for _, e := range c.Env {
		switch {
		case e.ValueFrom == nil:
			env[e.Name] = expandEnv(e.Value, env)
			if !RestoreNeutral(c, e.Name) && names(env[e.Name]) {
				return Dependence{Why: c.Name + ": " + e.Name, ByName: true}
			}
		case e.ValueFrom.FieldRef != nil && e.ValueFrom.FieldRef.FieldPath == "metadata.namespace":
			env[e.Name] = ns
			if read == "" && !RestoreNeutral(c, e.Name) {
				read = c.Name + ": " + e.Name + " (downward API metadata.namespace)"
			}
		}
	}
	for _, a := range append(append([]string(nil), c.Command...), c.Args...) {
		if names(expandEnv(a, env)) {
			return Dependence{Why: c.Name + ": args", ByName: true}
		}
	}
	if read != "" {
		return Dependence{Why: read}
	}
	if v := namespaceVolume(pod, c); v != "" {
		return Dependence{Why: c.Name + ": volume " + v + " (downward API metadata.namespace)"}
	}
	return Dependence{}
}

// podContainer is pod's container (or init container) name, nil when it
// has none of that name.
func podContainer(pod *corev1.Pod, name string) *corev1.Container {
	if name == "" {
		return nil
	}
	for _, cs := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for i := range cs {
			if cs[i].Name == name {
				return &cs[i]
			}
		}
	}
	return nil
}

// expandEnv expands s's $(VAR) references to env as the kubelet does:
// $$ is a literal $, and a reference to a variable env does not have
// stays as written.
func expandEnv(s string, env map[string]string) string {
	if !strings.Contains(s, "$") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '$' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		switch s[i+1] {
		case '$':
			b.WriteByte('$')
			i++
			continue
		case '(':
			if end := strings.IndexByte(s[i+2:], ')'); end >= 0 {
				name := s[i+2 : i+2+end]
				if v, ok := env[name]; ok {
					b.WriteString(v)
				} else {
					b.WriteString(s[i : i+3+end])
				}
				i += 2 + end
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// namespaceVolume names a downward-API volume (or projected downward-API
// source) mounted into c that carries metadata.namespace, "" for none.
func namespaceVolume(pod *corev1.Pod, c *corev1.Container) string {
	mounted := map[string]bool{}
	for _, m := range c.VolumeMounts {
		mounted[m.Name] = true
	}
	carries := func(items []corev1.DownwardAPIVolumeFile) bool {
		for _, it := range items {
			if it.FieldRef != nil && it.FieldRef.FieldPath == "metadata.namespace" {
				return true
			}
		}
		return false
	}
	for _, v := range pod.Spec.Volumes {
		if !mounted[v.Name] {
			continue
		}
		if v.DownwardAPI != nil && carries(v.DownwardAPI.Items) {
			return v.Name
		}
		if v.Projected != nil {
			for _, s := range v.Projected.Sources {
				if s.DownwardAPI != nil && carries(s.DownwardAPI.Items) {
					return v.Name
				}
			}
		}
	}
	return ""
}
