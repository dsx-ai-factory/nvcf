// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestUsesNIXL(t *testing.T) {
	withEnv := func(name string) *corev1.Pod {
		return &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "sidecar"},
			{Name: "main", Env: []corev1.EnvVar{{Name: name, Value: "x"}}},
		}}}
	}
	withArgs := func(cmd, args []string) *corev1.Pod {
		return &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Command: cmd, Args: args}}}}
	}
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"side-channel host", withEnv("VLLM_NIXL_SIDE_CHANNEL_HOST"), true},
		{"side-channel port", withEnv("VLLM_NIXL_SIDE_CHANNEL_PORT"), true},
		{"connector in args", withArgs(nil, []string{"--kv-transfer-config", `{"kv_connector":"NixlConnector","kv_role":"kv_both"}`}), true},
		{"connector in a shell command", withArgs([]string{"bash", "-c", `vllm serve m --kv-transfer-config '{"kv_connector":"NixlConnector"}'`}, nil), true},
		{"other env", withEnv("VLLM_HOST_IP"), false},
		{"other connector", withArgs(nil, []string{"--kv-transfer-config", `{"kv_connector":"LMCacheConnectorV1"}`}), false},
		{"no containers", &corev1.Pod{}, false},
	} {
		if got := UsesNIXL(tc.pod); got != tc.want {
			t.Errorf("%s: UsesNIXL = %v, want %v", tc.name, got, tc.want)
		}
	}
}
