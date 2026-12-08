// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// The node model cache serves a pod by where it runs, not by what it
// requests. A Dynamo frontend requests no GPU, yet its download init
// fetches the same model its GPU workers do; left unwrapped, a namespace
// restore waited on it fetching the whole model from the registry while
// the workers on its node seeded from the node's copy.

// withNGCDownload gives p the NGC download init the node cache recognises,
// its volumes, and a main container that reads the model from it.
func withNGCDownload(p *corev1.Pod) *corev1.Pod {
	p = p.DeepCopy()
	ngc := ngcFunctionPod()
	p.Spec.InitContainers = append(p.Spec.InitContainers, ngc.Spec.InitContainers...)
	p.Spec.Volumes = append(p.Spec.Volumes, ngc.Spec.Volumes...)
	c := &p.Spec.Containers[0]
	c.Env = append(c.Env, ngc.Spec.Containers[0].Env...)
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "ngc-models", MountPath: "/config/models"})
	return p
}

func noGPU(p *corev1.Pod) *corev1.Pod {
	p = p.DeepCopy()
	for i := range p.Spec.Containers {
		p.Spec.Containers[i].Resources = corev1.ResourceRequirements{}
	}
	return p
}

// Namespace capture v2: every placeholder whose download runs seeds it
// from the node's copy, the frontend without GPUs as the workers.
func TestNSPlaceholderWithoutGPUsSeedsItsDownloadFromTheNodeCache(t *testing.T) {
	grove := nsShapes[1]
	b := newNSBed(t)
	b.labels["sr-b"] = nsFnLabels
	b.m.NodeModelCache = &NodeModelCache{Root: "/var/lib/kubelet/nvsnap-model-cache", Wait: 600}
	rec := recordOf(t, grove, "sr-src", b.scale, withNGCDownload)
	b.records[rec.Key] = rec
	cpu := 0
	for _, p := range grove.pods("sr-b", "2") {
		p = withNGCDownload(p)
		got := b.admit(t, p)
		if got.Annotations[nscapture.SessionAnnotation] != rec.Key {
			t.Fatalf("%s not a placeholder: %v", got.GenerateName, got.Annotations)
		}
		if gpuRequest(p) == 0 {
			cpu++
		}
		if c := initByName(got, "download-ngc-model"); !wrappedByCache(c) {
			t.Errorf("%s (GPUs %d): download not seeded from the node cache: %q", got.GenerateName, gpuRequest(p), c.Command)
		}
		if !hasVolume(got, ModelCacheVolume) || got.Labels[ModelCacheKeyLabel] == "" {
			t.Errorf("%s: no cache volume or key label", got.GenerateName)
		}
		for _, c := range got.Spec.Containers {
			for _, vm := range c.VolumeMounts {
				if vm.Name == ModelCacheVolume {
					t.Errorf("%s: the cache is mounted into container %s", got.GenerateName, c.Name)
				}
			}
		}
	}
	if cpu == 0 {
		t.Fatal("the shape has no member without GPUs")
	}
}

// v1 group restore: a companion placeholder (no GPUs) whose download runs
// seeds it from the node's copy too.
func TestGroupCompanionPlaceholderSeedsItsDownloadFromTheNodeCache(t *testing.T) {
	g := CRIUGroup{Checkpoints: []string{"w__1", "fe__1"}, Nodes: []string{"n0", "n1"}, GPUShare: true,
		Companion: []bool{false, true}, Slots: []int{1}}
	m, _ := groupMutator(t, g, "")
	m.NodeModelCache = &NodeModelCache{Root: "/var/lib/kubelet/nvsnap-model-cache", Wait: 600}
	pod := withNGCDownload(etcdPod())
	ops, err := m.Mutate(context.Background(), pod)
	if err != nil {
		t.Fatal(err)
	}
	got := applyPatches(t, pod, ops)
	if got.Annotations[CRIUGroupCompanionAnnotation] != "true" {
		t.Fatalf("not admitted as a companion placeholder: %v", got.Annotations)
	}
	if c := initByName(got, "download-ngc-model"); !wrappedByCache(c) {
		t.Fatalf("companion download not seeded from the node cache: %q", c.Command)
	}
}

// A cold pod without GPUs: wrapped when every node it may run on has an
// agent (so the bundle the helper runs from), left exactly as it was
// otherwise: on a node without the bundle, a wrapped init could never start.
func TestColdPodWithoutGPUsSeedsOnlyWhereEveryNodeHasTheBundle(t *testing.T) {
	pod := noGPU(ngcFunctionPod())
	for name, tc := range map[string]struct {
		hook func(context.Context, *corev1.Pod) (bool, error)
		wrap bool
	}{
		"every node has an agent": {func(context.Context, *corev1.Pod) (bool, error) { return true, nil }, true},
		"a node without an agent": {func(context.Context, *corev1.Pod) (bool, error) { return false, nil }, false},
		"the nodes cannot be read": {func(context.Context, *corev1.Pod) (bool, error) {
			return true, errors.New("list nodes: forbidden")
		}, false},
		"no placement check": {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			m := nodeCacheMutator(t)
			m.HostBundleRoot = "/bundle"
			m.RunsOnAgentNodes = tc.hook
			in := pod.DeepCopy()
			ops, err := m.Mutate(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			out := applyPatches(t, in, ops)
			c := initByName(out, "download-ngc-model")
			if wrappedByCache(c) != tc.wrap {
				t.Fatalf("wrapped = %v, want %v: %q", wrappedByCache(c), tc.wrap, c.Command)
			}
			if !tc.wrap {
				orig := initByName(pod, "download-ngc-model")
				if !equalStrings(c.Command, orig.Command) || !equalStrings(c.Args, orig.Args) ||
					len(c.VolumeMounts) != len(orig.VolumeMounts) || hasVolume(out, ModelCacheVolume) || hasVolume(out, helperVolumeName) {
					t.Fatalf("a pod the cache cannot serve was changed: command %q args %q mounts %+v", c.Command, c.Args, c.VolumeMounts)
				}
			}
		})
	}
}

// The placement check is asked only for a pod that is not already on the
// bundle and has a download the cache can serve.
func TestRunsOnAgentNodesIsAskedOnlyWhenItDecides(t *testing.T) {
	m := nodeCacheMutator(t)
	asked := 0
	m.RunsOnAgentNodes = func(context.Context, *corev1.Pod) (bool, error) { asked++; return true, nil }
	_ = m.nodeModelCachePatches(context.Background(), ngcFunctionPod(), true)
	_ = m.nodeModelCachePatches(context.Background(), noGPU(stockVLLMPod()), false)
	if asked != 0 {
		t.Fatalf("asked %d times", asked)
	}
	_ = m.nodeModelCachePatches(context.Background(), noGPU(ngcFunctionPod()), false)
	if asked != 1 {
		t.Fatalf("asked %d times, want 1", asked)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
