// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// NamesNamespace returns where pod's spec names namespace ns in a literal
// value ("container: ENV" or "container: args"), "" when it does not.
//
// A restored process keeps the environment and arguments it was started
// with. A name that carries the namespace (a leader's
// "<pod>.<service>.<ns>.svc", a controller's leader-address env) is looked
// up again after a restore; in another namespace it does not resolve, or
// resolves to the old namespace's pods. Address rewriting cannot help: it
// works on addresses, not names. A capture whose members name their
// namespace restores only into that namespace (Record.BoundNamespace).
// Names without the namespace resolve through the new pod's search path.
func NamesNamespace(pod *corev1.Pod, ns string) string {
	if ns == "" {
		return ""
	}
	// As a whole name or a part of one (<ns>-<name>, <name>.<ns>.svc). A
	// short namespace may match an unrelated word; the capture then only
	// restores into its own namespace.
	token := regexp.MustCompile(`(^|[^a-z0-9])` + regexp.QuoteMeta(ns) + `([^a-z0-9]|$)`)
	names := func(s string) bool { return strings.Contains(s, ns) && token.MatchString(s) }
	check := func(cs []corev1.Container) string {
		for _, c := range cs {
			for _, e := range c.Env {
				if e.ValueFrom == nil && names(e.Value) {
					return c.Name + ": " + e.Name
				}
			}
			for _, a := range append(append([]string(nil), c.Command...), c.Args...) {
				if names(a) {
					return c.Name + ": args"
				}
			}
		}
		return ""
	}
	if w := check(pod.Spec.InitContainers); w != "" {
		return w
	}
	return check(pod.Spec.Containers)
}
