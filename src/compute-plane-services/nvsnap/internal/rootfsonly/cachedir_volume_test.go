// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package rootfsonly

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// The capture reads the volume main mounts whole at the cachedir, however
// many subPath mounts of it follow (the webhook adds cache/, model/ ...).
func TestCachedirVolume(t *testing.T) {
	empty := corev1.Volume{Name: "c", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	mem := corev1.Volume{Name: "c", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}}
	pvc := corev1.Volume{Name: "c", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "x"}}}
	spec := func(v corev1.Volume, mounts ...corev1.VolumeMount) *corev1.PodSpec {
		return &corev1.PodSpec{Volumes: []corev1.Volume{v}, Containers: []corev1.Container{{Name: "m", VolumeMounts: mounts}, {Name: "s"}}}
	}
	root := corev1.VolumeMount{Name: "c", MountPath: "/opt/nvsnap"}
	sub := corev1.VolumeMount{Name: "c", MountPath: "/opt/nvsnap/cache", SubPath: "cache"}
	for _, tc := range []struct {
		name string
		spec *corev1.PodSpec
		main int
		ok   bool
	}{
		{"root then subPath mounts", spec(empty, root, sub), 0, true},
		{"subPath mounts first", spec(empty, sub, root), 0, true},
		{"only a subPath at the cachedir", spec(empty, corev1.VolumeMount{Name: "c", MountPath: "/opt/nvsnap", SubPath: "p"}), 0, false},
		{"in memory", spec(mem, root), 0, false},
		{"a claim", spec(pvc, root), 0, false},
		{"another container's", spec(empty, root), 1, false},
		{"none", spec(empty), 0, false},
	} {
		cls, ok := CachedirVolume(tc.spec, tc.main, "/opt/nvsnap")
		if ok != tc.ok || ok && (cls.Name != "c" || cls.MountPath != "/opt/nvsnap" || cls.Kind != VolumeUserData || cls.VolumeType != "emptyDir") {
			t.Errorf("%s: %+v %v; want ok=%v", tc.name, cls, ok, tc.ok)
		}
	}
}
