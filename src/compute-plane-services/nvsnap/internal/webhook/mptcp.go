// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// godebugEnv is the Go runtime's setting list (GODEBUG=name=value,...).
const godebugEnv = "GODEBUG"

// noMPTCP turns off Go's default MPTCP: since Go 1.24 a Go program's TCP
// listeners and dials use MPTCP where the kernel offers it, and a
// checkpoint cannot save an MPTCP socket (capture_preflight.go refuses the
// instance). With it, Go uses plain TCP, as before 1.24; a program in any
// other language ignores the variable.
const noMPTCP = "multipathtcp=0"

// mptcpPatches sets GODEBUG=multipathtcp=0 in every container of a pod a
// capture may freeze: a GPU pod, or a pod without GPUs that
// CaptureCandidate admits as a companion of an instance opted into
// capture (the pods livenessBudgetPatches widens). The companions of an
// NVCF function include pods nvsnap does not deploy (a grafana-alloy
// telemetry collector the function runs, a NATS server), and one Go 1.24
// program among them
// kept the whole instance from being captured.
//
// The workload keeps its own choice: a container that sets multipathtcp in
// its GODEBUG keeps it, one that sets other GODEBUG settings gets
// multipathtcp=0 appended, and a GODEBUG from a reference is left alone.
func (m *Mutator) mptcpPatches(ctx context.Context, pod *corev1.Pod) []PatchOp {
	if m.CaptureCandidate == nil {
		return nil
	}
	if gpuRequest(pod) == 0 && !m.CaptureCandidate(ctx, pod) {
		return nil
	}
	var patches []PatchOp
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		v, ok := godebugWithoutMPTCP(c)
		if !ok {
			continue
		}
		patches = append(patches, setContainerEnv(i, c, []corev1.EnvVar{{Name: godebugEnv, Value: v}})...)
	}
	if len(patches) > 0 {
		m.logger().WithField("pod", pod.Namespace+"/"+pod.Name).
			Info("GODEBUG multipathtcp=0 set: a checkpoint cannot save Go's default MPTCP sockets")
	}
	return patches
}

// godebugWithoutMPTCP returns the GODEBUG value container c should run
// with, and false when c keeps its own.
func godebugWithoutMPTCP(c *corev1.Container) (string, bool) {
	for _, e := range c.Env {
		if e.Name != godebugEnv {
			continue
		}
		if e.ValueFrom != nil {
			return "", false
		}
		for _, s := range strings.Split(e.Value, ",") {
			if k, _, _ := strings.Cut(strings.TrimSpace(s), "="); k == "multipathtcp" {
				return "", false
			}
		}
		if strings.TrimSpace(e.Value) == "" {
			return noMPTCP, true
		}
		return e.Value + "," + noMPTCP, true
	}
	return noMPTCP, true
}
