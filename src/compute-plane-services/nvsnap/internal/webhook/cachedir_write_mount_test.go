// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
)

// A step writes the cachedir only as the app mounts it.
func TestCachedirWriteMount(t *testing.T) {
	at := func(vms ...corev1.VolumeMount) *corev1.Container { return &corev1.Container{VolumeMounts: vms} }
	vm := func(name, p, sub, expr string, ro bool) corev1.VolumeMount {
		return corev1.VolumeMount{Name: name, MountPath: p, SubPath: sub, SubPathExpr: expr, ReadOnly: ro}
	}
	for _, tc := range []struct {
		name  string
		main  *corev1.Container
		added bool
		want  volumeAt
		ok    bool
	}{
		{"added by the admission", at(), true, volumeAt{Volume: cacheDirVolumeName, Path: "/opt/nvsnap"}, true},
		{"the app's root mount", at(vm(cacheDirVolumeName, "/opt/nvsnap/", "", "", false)), false, volumeAt{Volume: cacheDirVolumeName, Path: "/opt/nvsnap"}, true},
		{"the app's subPath", at(vm(cacheDirVolumeName, "/opt/nvsnap", "p/a", "", false), vm(cacheDirVolumeName, "/opt/nvsnap/cache", "p/a/cache", "", false)), false,
			volumeAt{Volume: cacheDirVolumeName, Path: "/opt/nvsnap", SubPath: "p/a"}, true},
		{"read-only", at(vm(cacheDirVolumeName, "/opt/nvsnap", "p/a", "", true)), false, volumeAt{}, false},
		{"subPathExpr", at(vm(cacheDirVolumeName, "/opt/nvsnap", "", "p/$(X)", false)), false, volumeAt{}, false},
		{"none", at(vm("other", "/opt/nvsnap", "", "", false)), false, volumeAt{}, false},
		{"two", at(vm(cacheDirVolumeName, "/opt/nvsnap", "a", "", false), vm(cacheDirVolumeName, "/opt/nvsnap", "b", "", false)), false, volumeAt{}, false},
	} {
		pod := &corev1.Pod{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: cacheDirVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}}}
		got, ok := cachedirWriteMount(pod, tc.main, "/opt/nvsnap", tc.added)
		if ok != tc.ok || got != tc.want {
			t.Errorf("%s: %+v %v; want %+v %v", tc.name, got, ok, tc.want, tc.ok)
		}
	}
	// Only a volume of the pod's own is written: an emptyDir or a generic
	// ephemeral volume. A claim, or any source other pods can mount, is
	// not, whatever the mount.
	main := at(vm(cacheDirVolumeName, "/opt/nvsnap", "p/a", "", false))
	for _, tc := range []struct {
		name string
		src  *corev1.VolumeSource
		ok   bool
	}{
		{"emptyDir", &corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}, true},
		{"generic ephemeral", &corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}, true},
		{"a claim", &corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "shared"}}, false},
		{"a hostPath", &corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/cache"}}, false},
		{"an NFS share", &corev1.VolumeSource{NFS: &corev1.NFSVolumeSource{Server: "s", Path: "/x"}}, false},
		{"no such volume", nil, false},
	} {
		pod := &corev1.Pod{}
		if tc.src != nil {
			pod.Spec.Volumes = []corev1.Volume{{Name: cacheDirVolumeName, VolumeSource: *tc.src}}
		}
		if _, ok := cachedirWriteMount(pod, main, "/opt/nvsnap", false); ok != tc.ok {
			t.Errorf("%s: seeded %v; want %v", tc.name, ok, tc.ok)
		}
	}
	seed := seedStep("s", &corev1.Container{}, volumeAt{Volume: "src", Path: "/src"}, "", volumeAt{Volume: cacheDirVolumeName, Path: "/opt/nvsnap", SubPath: "p/a"}, "", "x", rootPosture, false)
	if m := seed.VolumeMounts[1]; m.SubPath != "p/a" || m.ReadOnly {
		t.Errorf("the seed's destination mount: %+v", m)
	}
}

// The cache-set seed follows the same rule: a cachedir volume of the
// pod's own mounted writable at a subPath is seeded at that subPath; a
// claim (read-only or not: other replicas mount it) is never seeded.
func TestCacheVolumeSeedFollowsTheAppsCachedirMount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		claim  bool
		ro     bool
		seeded bool
	}{
		{"a read-only claim", true, true, false},
		{"a writable claim", true, false, false},
		{"the pod's emptyDir at a subPath", false, false, true},
	} {
		kc := fake.NewSimpleClientset()
		completeModelPV(t, kc, scoped("sr-fn", ngcFunctionKey))
		m := cacheMutator(t, kc)
		pod := ngcFunctionPod()
		pod.Name = "mini-service-kimi-k3-0"
		curi, ok := m.cacheURI(pod)
		if !ok {
			t.Fatal("cache uri")
		}
		cpv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-cache",
			Labels: map[string]string{modelvolume.CacheLabel: modelvolume.Key(curi), modelvolume.CompleteLabel: "true"}},
			Spec: corev1.PersistentVolumeSpec{Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				PersistentVolumeSource:        corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "d", VolumeHandle: "c:csi-c:v"}}}}
		if _, err := kc.CoreV1().PersistentVolumes().Create(context.Background(), cpv, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if tc.claim {
			withCachedirClaim(pod, tc.ro, "project/a", "")
		} else {
			withCachedirEmptyDir(pod, "project/a")
		}
		got := admit(t, m, pod)
		seed := initNamed(got, cacheSeedInitName)
		if !tc.seeded {
			if seed != nil {
				t.Errorf("%s is seeded: %+v", tc.name, seed.VolumeMounts)
			}
			continue
		}
		if seed == nil {
			t.Fatalf("%s is not seeded", tc.name)
		}
		for _, vm := range seed.VolumeMounts {
			if vm.Name == cacheDirVolumeName && (vm.SubPath != "project/a" || vm.ReadOnly) {
				t.Errorf("the seed mounts %+v; the app mounts project/a", vm)
			}
		}
		if sub := got.Annotations[CacheSubpathAnnotation]; sub != "project/a/cache" {
			t.Errorf("the agent reads the rank at %q; the seed writes project/a/cache", sub)
		}
	}
}

// A rank collected before any set exists is read where the app writes
// its compile caches: under its subPath. An app mount that cannot be
// matched is not collected.
func TestCacheVolumeCollectsTheAppsCachedirSubtree(t *testing.T) {
	for _, ro := range []bool{false, true} {
		kc := fake.NewSimpleClientset()
		completeModelPV(t, kc, scoped("sr-fn", ngcFunctionKey))
		m := cacheMutator(t, kc)
		pod := ngcFunctionPod()
		pod.Name = "mini-service-kimi-k3-0"
		withCachedirClaim(pod, ro, "project/a", "")
		got := admit(t, m, pod)
		sub, marked := got.Annotations[CacheSubpathAnnotation], got.Labels[CacheCaptureLabel] == "true"
		if ro {
			if marked || sub != "" {
				t.Errorf("a read-only cachedir mount is collected at %q", sub)
			}
			continue
		}
		if !marked || sub != "project/a/cache" {
			t.Errorf("collected %v at %q; want project/a/cache", marked, sub)
		}
	}
}
