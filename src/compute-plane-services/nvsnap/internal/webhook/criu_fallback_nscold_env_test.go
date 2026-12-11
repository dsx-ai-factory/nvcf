// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"os"
	"path/filepath"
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
		corev1.EnvVar{Name: "HOME", Value: "/home/app"},
		// A compile cache the template would set: the pod's value stays.
		corev1.EnvVar{Name: "TRITON_CACHE_DIR", Value: "/scratch/triton"})
	got := b.admit(t, p)
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold {
		t.Fatalf("annotations %v", got.Annotations)
	}
	main := got.Spec.Containers[0]
	for name, want := range map[string]string{"HF_HOME": "/weights", "HOME": "/home/app", "HF_HUB_OFFLINE": "1", "TRITON_CACHE_DIR": "/scratch/triton"} {
		if n, v := envCount(main, name), fbEnv(main)[name]; n != 1 || v != want {
			t.Errorf("%s: %d entries, last %q; want one, %q", name, n, v, want)
		}
	}
	if v := fbEnv(main)["TORCHINDUCTOR_CACHE_DIR"]; v != "/opt/nvsnap/cache/torchinductor" {
		t.Errorf("TORCHINDUCTOR_CACHE_DIR %q: the template was not applied to names the pod does not set", v)
	}
	t.Run("image ENV model kept", checkImageEnvModelKept)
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

// nsColdEnvAllowed is the rule for the env a cold namespace pod gets: only
// variables that name where an engine writes compiled artifacts it can
// rebuild (a miss recompiles to the same result), never HOME, HF_HOME or
// any model or data path, which change what the workload loads.
var nsColdEnvAllowedTest = map[string]bool{
	"TORCHINDUCTOR_CACHE_DIR": true, "TRITON_CACHE_DIR": true, "VLLM_CACHE_ROOT": true, "CUDA_CACHE_PATH": true,
}

// checkImageEnvModelKept (tenth pass, missing test): HF_HOME=/weights
// comes from the image's ENV, which admission cannot see, with an offline
// model on a claim there. Admission adds no HF_HOME or HOME, so the
// image's value stands and the model is read from the claim.
func checkImageEnvModelKept(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	p := nsShapes[0].pods("sr-b", "2")[0]
	p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "weights",
		VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "weights-pvc", ReadOnly: true}}})
	gpu := &p.Spec.Containers[0]
	gpu.VolumeMounts = append(gpu.VolumeMounts, corev1.VolumeMount{Name: "weights", MountPath: "/weights", ReadOnly: true})
	gpu.Env = append(gpu.Env, corev1.EnvVar{Name: "HF_HUB_OFFLINE", Value: "1"})
	got := b.admit(t, p)
	if got.Annotations[FallbackReasonAnnotation] != FallbackNSCold {
		t.Fatalf("annotations %v", got.Annotations)
	}
	main := got.Spec.Containers[0]
	for _, e := range main.Env {
		if e.Name == "HF_HOME" || e.Name == "HOME" || e.Name == "HF_HUB_CACHE" || e.Name == "NIM_CACHE_PATH" {
			t.Errorf("%s=%s set over the image's ENV", e.Name, e.Value)
		}
	}
	found := false
	for _, vm := range main.VolumeMounts {
		if filepath.Clean(vm.MountPath) == "/weights" {
			v := volumeNamed(got, vm.Name)
			found = v != nil && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "weights-pvc"
		}
	}
	if !found {
		t.Error("/weights is no longer the weights claim")
	}
	// The rule: only compile-cache locations are added.
	for _, e := range main.Env {
		if strings.HasPrefix(e.Value, "/opt/nvsnap") && !nsColdEnvAllowedTest[e.Name] {
			t.Errorf("%s=%s is not a compile-cache location", e.Name, e.Value)
		}
	}
}

// A cold namespace pod's seed waits for its capture's generation's
// marker, and the pod names that generation; a seed with no valid
// generation is not used.
func TestNSColdSeedWaitsForItsGeneration(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	got := b.admit(t, nsShapes[0].pods("sr-b", "2")[0])
	seed := initNamed(got, fallbackSeedInit)
	if seed == nil {
		t.Fatal("no seed")
	}
	if cmd := strings.Join(seed.Command, " "); !strings.Contains(cmd, "--marker "+fallbackReadyMount+"/"+FallbackReadyGenFile(testSeedGen)+" ") {
		t.Errorf("seed %q does not wait for generation %s", cmd, testSeedGen)
	}
	if got.Annotations[FallbackGenerationAnnotation] != testSeedGen {
		t.Errorf("annotations %v", got.Annotations)
	}
	b2 := nsColdBed(t)
	b2.m.CachedirSeed = func(context.Context, string, string, int) (CachedirSeed, bool) {
		return CachedirSeed{Capture: FallbackCaptureID("k", 0), Bytes: 1, Gen: "../x"}, true
	}
	if got := b2.admit(t, nsShapes[0].pods("sr-b", "2")[0]); initNamed(got, fallbackSeedInit) != nil || got.Annotations[FallbackCaptureAnnotation] != "" {
		t.Errorf("seeded from a capture with no valid generation: %v", got.Annotations)
	}
}

// CodeRabbit (#4140): a template that moves a compile cache elsewhere
// under {cache} (TORCHINDUCTOR_CACHE_DIR={cache}/custom) is not given to a
// cold namespace pod: its capture holds only the four allowlisted
// subtrees, so later pods could never reuse what it compiled there.
func TestNSColdEnvOnlyAtTheCapturedSubtrees(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	tmpl := filepath.Join(t.TempDir(), "env")
	if err := os.WriteFile(tmpl, []byte("TORCHINDUCTOR_CACHE_DIR={cache}/custom\nTRITON_CACHE_DIR={cache}/.triton/cache\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b.m.CacheEnvFile = tmpl
	env := fbEnv(b.admit(t, nsShapes[0].pods("sr-b", "2")[0]).Spec.Containers[0])
	if v, ok := env["TORCHINDUCTOR_CACHE_DIR"]; ok {
		t.Errorf("TORCHINDUCTOR_CACHE_DIR=%q, outside the captured subtrees", v)
	}
	if env["TRITON_CACHE_DIR"] != "/opt/nvsnap/cache/.triton/cache" {
		t.Errorf("TRITON_CACHE_DIR at its captured subtree not set: %v", env)
	}
}

// CodeRabbit (#4140): a cachedir given with a trailing slash still points
// the compile caches at their captured subtrees.
func TestNSColdEnvWithATrailingSlashCacheDir(t *testing.T) {
	b := nsColdBed(t)
	withSeed(b, 1<<20, true, true)
	b.m.CacheDir = "/opt/nvsnap/"
	env := fbEnv(b.admit(t, nsShapes[0].pods("sr-b", "2")[0]).Spec.Containers[0])
	if env["TORCHINDUCTOR_CACHE_DIR"] != "/opt/nvsnap/cache/torchinductor" {
		t.Errorf("compile caches not redirected: %v", env)
	}
}

// CodeRabbit (#4140): a cold namespace seed fails its init once
// (--fail-once) only where the init is retried; a pod that never restarts
// starts cold at once.
func TestNSColdSeedFailsOnceOnlyWhereRetried(t *testing.T) {
	for policy, want := range map[corev1.RestartPolicy]bool{"": true, corev1.RestartPolicyAlways: true, corev1.RestartPolicyNever: false} {
		b := nsColdBed(t)
		withSeed(b, 1<<20, true, true)
		p := nsShapes[0].pods("sr-b", "2")[0]
		p.Spec.RestartPolicy = policy
		seed := initNamed(b.admit(t, p), fallbackSeedInit)
		if seed == nil {
			t.Fatalf("%q: no seed", policy)
		}
		if got := strings.Contains(strings.Join(seed.Command, " "), " --fail-once"); got != want {
			t.Errorf("restartPolicy %q: --fail-once %v, want %v", policy, got, want)
		}
	}
}
