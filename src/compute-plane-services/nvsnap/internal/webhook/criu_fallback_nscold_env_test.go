// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// envCount is how many entries of c's env are named name.
func envCount(c corev1.Container, name string) int {
	n := 0
	for _, e := range c.Env {
		if e.Name == name {
			n++
		}
	}
	return n
}

// A cold namespace pod's own env wins: the template never adds a name its
// GPU container already sets. An offline pod with its weights on a claim
// at /weights keeps HF_HOME=/weights (the kubelet uses the last entry of a
// name, so a second HF_HOME would point the engine at an empty directory),
// and a pod that sets HOME keeps it. Names the pod does not set still get
// the template.
func TestNSColdWorkloadEnvWins(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	p := nsShapes[0].pods("sr-b", "2")[0]
	if gpuRequest(p) == 0 {
		t.Fatal("the shape's first pod has no GPU")
	}
	p.Spec.Containers[0].Env = append(p.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "HF_HOME", Value: "/weights"},
		corev1.EnvVar{Name: "HF_HUB_OFFLINE", Value: "1"},
		corev1.EnvVar{Name: "HOME", Value: "/home/app"})
	got := b.admit(t, p)
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold {
		t.Fatalf("annotations %v", got.Annotations)
	}
	main := got.Spec.Containers[0]
	for name, want := range map[string]string{"HF_HOME": "/weights", "HOME": "/home/app", "HF_HUB_OFFLINE": "1"} {
		if n, v := envCount(main, name), fbEnv(main)[name]; n != 1 || v != want {
			t.Errorf("%s: %d entries, last %q; want one, %q", name, n, v, want)
		}
	}
	if v := fbEnv(main)["TORCHINDUCTOR_CACHE_DIR"]; v != "/opt/nvsnap/cache/torchinductor" {
		t.Errorf("TORCHINDUCTOR_CACHE_DIR %q: the template was not applied to names the pod does not set", v)
	}
}

// A cold namespace pod's seed keeps every entry's owner and mode as the
// engine left it (--keep-owners): a 0600 file is never opened to all.
func TestNSColdSeedKeepsModes(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	got := b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	seed := initNamed(got, fallbackSeedInit)
	if seed == nil {
		t.Fatal("no seed")
	}
	if cmd := strings.Join(seed.Command, " "); !strings.Contains(cmd, " --keep-owners") {
		t.Errorf("seed %q opens the copy to all", cmd)
	}
}

// CodeRabbit (#4140): a sidecar-first pod that already declares the
// cachedir volume, mounted only in the sidecar, does not get a second
// volume of that name (the API server would refuse the pod).
func TestNSColdNoDuplicateCachedirVolume(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	p := nsShapes[0].pods("sr-b", "2")[0]
	p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: cacheDirVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	p.Spec.Containers = append([]corev1.Container{{Name: "proxy", Image: "registry.example/proxy:1",
		VolumeMounts: []corev1.VolumeMount{{Name: cacheDirVolumeName, MountPath: "/scratch"}}}}, p.Spec.Containers...)
	got := b.admit(t, p)
	seen := map[string]int{}
	for _, v := range got.Spec.Volumes {
		seen[v.Name]++
		if seen[v.Name] > 1 {
			t.Errorf("volume %s declared twice", v.Name)
		}
	}
}

// Review: a GPU container that takes env from a ConfigMap or Secret may
// set HOME or the model's location there, and an added entry would
// override it: the template adds neither HOME nor a model path to it,
// only the compile-cache locations.
func TestNSColdEnvFromKeepsHomeAndModel(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	p := nsShapes[0].pods("sr-b", "2")[0]
	p.Spec.Containers[0].EnvFrom = append(p.Spec.Containers[0].EnvFrom, corev1.EnvFromSource{
		ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "engine-env"}}})
	got := b.admit(t, p)
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold {
		t.Fatalf("annotations %v", got.Annotations)
	}
	env := fbEnv(got.Spec.Containers[0])
	for _, name := range []string{"HOME", "HF_HOME", "NIM_CACHE_PATH"} {
		if v, ok := env[name]; ok {
			t.Errorf("%s=%q added over the container's envFrom", name, v)
		}
	}
	if env["TORCHINDUCTOR_CACHE_DIR"] != "/opt/nvsnap/cache/torchinductor" {
		t.Errorf("the compile caches were not pointed at the cachedir: %v", env)
	}
}
