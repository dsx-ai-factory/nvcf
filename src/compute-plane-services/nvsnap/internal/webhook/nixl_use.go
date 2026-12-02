// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// nixlKVSideChannelEnv are the variables vLLM's NIXL KV connector reads its
// side channel from; the Dynamo operator sets them on every vLLM worker of
// a disaggregated graph.
var nixlKVSideChannelEnv = []string{"VLLM_NIXL_SIDE_CHANNEL_HOST", "VLLM_NIXL_SIDE_CHANNEL_PORT"}

// UsesNIXL reports a pod with a container that sets a NIXL side-channel
// variable or names NixlConnector on its command line: an engine that
// exchanges KV with other pods over NIXL. The agent groups such pods of an
// NVCF instance into one capture (internal/agent/criu_namespace_group.go).
func UsesNIXL(pod *corev1.Pod) bool {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		for _, name := range nixlKVSideChannelEnv {
			if hasEnv(c, name) {
				return true
			}
		}
		for _, a := range c.Command {
			if strings.Contains(a, "NixlConnector") {
				return true
			}
		}
		for _, a := range c.Args {
			if strings.Contains(a, "NixlConnector") {
				return true
			}
		}
	}
	return false
}
