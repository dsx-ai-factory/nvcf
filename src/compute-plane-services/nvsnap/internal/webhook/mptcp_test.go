// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// godebugOf returns the GODEBUG container i runs with after patches, and
// whether it is set.
func godebugOf(t *testing.T, pod *corev1.Pod, patches []PatchOp, i int) (string, bool) {
	t.Helper()
	p := applyPatches(t, pod, patches)
	for _, e := range p.Spec.Containers[i].Env {
		if e.Name == godebugEnv {
			return e.Value, true
		}
	}
	return "", false
}

func TestMPTCPPatches_OnlyPodsACaptureMayFreeze(t *testing.T) {
	cpu := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "alloy"}}}}
	gpu := cpu.DeepCopy()
	gpu.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	ctx := context.Background()
	for _, c := range []struct {
		name      string
		candidate func(context.Context, *corev1.Pod) bool
		pod       *corev1.Pod
		set       bool
	}{
		{"not CRIU: no capture freezes anything", nil, gpu, false},
		{"service that no capture covers", candidate(false), cpu, false},
		{"companion of an opted-in instance (NVCF's grafana-alloy)", candidate(true), cpu, true},
		{"GPU pod", candidate(false), gpu, true},
	} {
		m := &Mutator{CaptureCandidate: c.candidate}
		patches := m.mptcpPatches(ctx, c.pod)
		v, ok := godebugOf(t, c.pod, patches, 0)
		if ok != c.set || (ok && v != "multipathtcp=0") {
			t.Errorf("%s: GODEBUG %q set=%v, want set=%v", c.name, v, ok, c.set)
		}
	}
}

func TestMPTCPPatches_TheWorkloadKeepsItsOwnChoice(t *testing.T) {
	ctx := context.Background()
	m := &Mutator{CaptureCandidate: candidate(true)}
	for _, c := range []struct {
		name string
		env  []corev1.EnvVar
		want string // "" = no patch
	}{
		{"no GODEBUG", nil, "multipathtcp=0"},
		{"other settings kept, ours appended", []corev1.EnvVar{{Name: "GODEBUG", Value: "http2client=0"}}, "http2client=0,multipathtcp=0"},
		{"empty GODEBUG", []corev1.EnvVar{{Name: "GODEBUG", Value: ""}}, "multipathtcp=0"},
		{"workload turns MPTCP on itself", []corev1.EnvVar{{Name: "GODEBUG", Value: "x=1, multipathtcp=1"}}, ""},
		{"workload already turns it off", []corev1.EnvVar{{Name: "GODEBUG", Value: "multipathtcp=0"}}, ""},
		{"GODEBUG from a reference", []corev1.EnvVar{{Name: "GODEBUG", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "g"}}}}, ""},
	} {
		pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Env: c.env}}}}
		patches := m.mptcpPatches(ctx, pod)
		if c.want == "" {
			if len(patches) != 0 {
				t.Errorf("%s: patched %v, want the workload's own GODEBUG kept", c.name, patches)
			}
			continue
		}
		if v, _ := godebugOf(t, pod, patches, 0); v != c.want {
			t.Errorf("%s: GODEBUG %q, want %q", c.name, v, c.want)
		}
	}
}

// Every container of a frozen pod is covered, a sidecar too: CRIU dumps
// every process in the pod's group.
func TestMPTCPPatches_EveryContainer(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: "alloy"},
		{Name: "sidecar", Env: []corev1.EnvVar{{Name: "A", Value: "1"}}},
	}}}
	patches := (&Mutator{CaptureCandidate: candidate(true)}).mptcpPatches(context.Background(), pod)
	for i := range pod.Spec.Containers {
		if v, _ := godebugOf(t, pod, patches, i); v != "multipathtcp=0" {
			t.Errorf("container %d: GODEBUG %q", i, v)
		}
	}
}

// Through admission: a companion of an opted-in instance (a Go telemetry
// collector, say) is admitted with GODEBUG=multipathtcp=0.
func TestMutate_CompanionAdmittedWithoutMPTCP(t *testing.T) {
	m := &Mutator{Backend: newBackend(t), CaptureCandidate: candidate(true)}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "alloy", Image: "grafana/alloy"}}}}
	pod.Name, pod.Namespace = "grafana-alloy-0", "sr-x"
	ops, err := m.Mutate(context.Background(), pod)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := godebugOf(t, pod, ops, 0); v != "multipathtcp=0" {
		t.Errorf("GODEBUG %q after admission, want multipathtcp=0 (ops %v)", v, ops)
	}
}
