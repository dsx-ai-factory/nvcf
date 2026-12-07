// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"regexp"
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

// NamesNamespace returns where container of pod names namespace ns in a
// literal value ("container: ENV" or "container: args"), "" when it does
// not.
//
// A restored process keeps the environment and arguments it was started
// with. A name that carries the namespace (a leader's
// "<pod>.<service>.<ns>.svc", a controller's leader-address env) is looked
// up again after a restore; in another namespace it does not resolve, or
// resolves to the old namespace's pods. Address rewriting cannot help: it
// works on addresses, not names. A capture whose restored container names
// its namespace restores only into that namespace (Record.BoundNamespace).
// Names without the namespace resolve through the new pod's search path.
//
// Only the restored container counts: every other container of the pod
// (init containers, sidecars) starts again in the placeholder from the new
// namespace's spec. RestoreNeutralEnv never counts.
func NamesNamespace(pod *corev1.Pod, ns, container string) string {
	if ns == "" || container == "" {
		return ""
	}
	// As a whole name or a part of one (<ns>-<name>, <name>.<ns>.svc). A
	// short namespace may match an unrelated word; the capture then only
	// restores into its own namespace.
	token := regexp.MustCompile(`(^|[^a-z0-9])` + regexp.QuoteMeta(ns) + `([^a-z0-9]|$)`)
	names := func(s string) bool { return strings.Contains(s, ns) && token.MatchString(s) }
	for _, cs := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, c := range cs {
			if c.Name != container {
				continue
			}
			for _, e := range c.Env {
				if e.ValueFrom == nil && !RestoreNeutral(&c, e.Name) && names(e.Value) {
					return c.Name + ": " + e.Name
				}
			}
			for _, a := range append(append([]string(nil), c.Command...), c.Args...) {
				if names(a) {
					return c.Name + ": args"
				}
			}
		}
	}
	return ""
}
