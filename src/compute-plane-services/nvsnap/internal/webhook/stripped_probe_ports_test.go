// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// The placeholder drops the liveness and startup probes; their ports are
// kept in an annotation so the agent's verify still finds the API there.
func TestStrippedProbePorts(t *testing.T) {
	c := &corev1.Container{
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}},
		LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Port: intstr.FromString("http")}}},
		StartupProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{
			Port: intstr.FromInt32(9000)}}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Port: intstr.FromInt32(7000)}}}, // kept on the pod: not listed
	}
	if got := StrippedProbePorts(c); got != "http:8000,tcp:9000" {
		t.Errorf("StrippedProbePorts = %q, want http:8000,tcp:9000", got)
	}
	c.LivenessProbe.HTTPGet.Scheme = corev1.URISchemeHTTPS
	c.StartupProbe.TCPSocket.Host = "10.0.0.1"
	if got := StrippedProbePorts(c); got != "" {
		t.Errorf("StrippedProbePorts = %q, want none (HTTPS, another host)", got)
	}
}
