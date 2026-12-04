// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
)

// An explicit nvsnap.io/restore-from hash is the pod author's to write. A
// capture holds its tenant's caches and model, so the webhook restores an
// explicit hash only into a pod of the tenant scope the capture was taken
// in (NVCF-12187).

const tenantTestHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// putScoped stores an L1 capture with one emptyDir volume and the given
// source pod metadata.
func putScoped(t *testing.T, b *checkpointstore.Local, method string, meta map[string]string) {
	t.Helper()
	m := checkpointstore.Manifest{
		CaptureMethod: method,
		SourcePodMeta: meta,
		Volumes: []checkpointstore.VolumeMeta{
			{Name: "nim-cache", MountPath: "/opt/nim/.cache", Type: "emptyDir", SizeBytes: 1, FileCount: 1},
		},
	}
	if method == "cachedir" {
		m.CacheDir = "/opt/nvsnap"
	}
	if _, err := b.Put(context.Background(), tenantTestHash, []checkpointstore.CaptureSource{{SrcPath: srcForManifest(t, m)}}, m); err != nil {
		t.Fatal(err)
	}
}

// recordingL2 is an L2 backend whose claim is always bound; it records
// every hash it is asked to mount.
type recordingL2 struct {
	stubL2Backend
	mu     sync.Mutex
	mounts []string
}

func (r *recordingL2) Mount(_ context.Context, hash string, _ checkpointstore.VolumeMeta) (checkpointstore.PodMount, error) {
	r.mu.Lock()
	r.mounts = append(r.mounts, hash)
	r.mu.Unlock()
	return checkpointstore.PodMount{
		Volume: corev1.Volume{Name: "nvsnap-cachedir", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rox-" + hash[:16], ReadOnly: true},
		}},
		VolumeMount: corev1.VolumeMount{Name: "nvsnap-cachedir", MountPath: "/opt/nvsnap", ReadOnly: true},
	}, nil
}

// mentionsCapture reports whether any patch refers to the capture: its
// hash (host path or claim name) or the backend's tree.
func mentionsCapture(t *testing.T, patches []PatchOp, root string) bool {
	t.Helper()
	raw, err := json.Marshal(patches)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	return strings.Contains(s, tenantTestHash[:16]) || strings.Contains(s, root)
}

func scopeFunc(scopes map[string]string) func(context.Context, string) (string, error) {
	return func(_ context.Context, ns string) (string, error) {
		if s, ok := scopes[ns]; ok {
			return s, nil
		}
		return CRIUNamespaceScope(ns), nil
	}
}

func TestRestoreFrom_ExplicitHashTenantScope(t *testing.T) {
	cases := []struct {
		name     string
		method   string // capture method of the stored manifest
		meta     map[string]string
		podNS    string
		scopes   map[string]string // namespace -> tenant scope; others are their namespace
		scopeErr bool
		restore  bool
	}{
		{
			name:    "same tenant, rootfs",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "default", checkpointstore.TenantScopeMetaKey: "namespace/default"},
			podNS:   "default",
			restore: true,
		},
		{
			name:    "cross tenant, rootfs",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "tenant-a", checkpointstore.TenantScopeMetaKey: "namespace/tenant-a"},
			podNS:   "default",
			restore: false,
		},
		{
			name:    "cross tenant, namespace forged to match",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "default", checkpointstore.TenantScopeMetaKey: "function-version/fv-a"},
			podNS:   "default",
			restore: false,
		},
		{
			name:    "same function version in another namespace",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "ns-1", checkpointstore.TenantScopeMetaKey: "function-version/fv-a"},
			podNS:   "ns-2",
			scopes:  map[string]string{"ns-2": "function-version/fv-a"},
			restore: true,
		},
		{
			name:    "other function version",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "ns-1", checkpointstore.TenantScopeMetaKey: "function-version/fv-a"},
			podNS:   "ns-2",
			scopes:  map[string]string{"ns-2": "function-version/fv-b"},
			restore: false,
		},
		{
			name:     "pod scope unreadable",
			method:   "rootfs",
			meta:     map[string]string{"namespace": "default", checkpointstore.TenantScopeMetaKey: "namespace/default"},
			podNS:    "default",
			scopeErr: true,
			restore:  false,
		},
		{
			name:    "older capture without scope, same namespace",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "default"},
			podNS:   "default",
			restore: true,
		},
		{
			name:    "older capture without scope, other namespace",
			method:  "rootfs",
			meta:    map[string]string{"namespace": "tenant-a"},
			podNS:   "default",
			restore: false,
		},
		{
			name:    "older capture without any source metadata",
			method:  "rootfs",
			meta:    nil,
			podNS:   "default",
			restore: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newBackend(t)
			putScoped(t, b, tc.method, tc.meta)
			m := &Mutator{Backend: b, MainContainer: 0}
			switch {
			case tc.scopeErr:
				m.CRIUScope = func(context.Context, string) (string, error) { return "", errors.New("apiserver down") }
			case tc.scopes != nil:
				m.CRIUScope = scopeFunc(tc.scopes)
			}
			pod := podWithAnnotation(tenantTestHash)
			pod.Namespace = tc.podNS
			patches, err := m.Mutate(context.Background(), pod)
			if err != nil {
				t.Fatalf("Mutate: %v", err)
			}
			if got := mentionsCapture(t, patches, b.Root()); got != tc.restore {
				t.Fatalf("capture mounted = %v, want %v; patches=%+v", got, tc.restore, patches)
			}
		})
	}
}

// The production default: a cachedir capture promoted to an L2 claim. A
// refused hash must not reach the L2 mount either.
func TestRestoreFrom_CrossTenantCacheDirNotMounted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		podNS   string
		restore bool
	}{
		{"same tenant", "tenant-a", true},
		{"cross tenant", "tenant-b", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBackend(t)
			putScoped(t, b, "cachedir", map[string]string{
				"namespace": "tenant-a", checkpointstore.TenantScopeMetaKey: "namespace/tenant-a",
			})
			l2 := &recordingL2{}
			m := &Mutator{Backend: b, L2Backend: l2, CacheDir: "/opt/nvsnap", MainContainer: 0}
			pod := podWithAnnotation(tenantTestHash)
			pod.Namespace = tc.podNS
			patches, err := m.Mutate(context.Background(), pod)
			if err != nil {
				t.Fatalf("Mutate: %v", err)
			}
			if got := len(l2.mounts) > 0; got != tc.restore {
				t.Fatalf("L2 mount asked = %v (%v), want %v", got, l2.mounts, tc.restore)
			}
			if got := mentionsCapture(t, patches, b.Root()); got != tc.restore {
				t.Fatalf("capture in patches = %v, want %v; patches=%+v", got, tc.restore, patches)
			}
		})
	}
}

// "auto" composes the hash from the pod itself, so it is unchanged: a
// capture of the same content restores whatever namespace recorded it.
func TestRestoreFrom_AutoUnchanged(t *testing.T) {
	b := newBackend(t)
	composer := &rootfsonly.HashInputComposer{CUDADriverMajor: 580}
	pod := podWithAnnotation("auto")
	pod.Spec.Containers[0].Args = []string{"vllm serve --model m"}
	hash := checkpointstore.ComputeHash(composer.Compose(pod, 0))
	m := checkpointstore.Manifest{
		SourcePodMeta: map[string]string{"namespace": "elsewhere"},
		Volumes:       []checkpointstore.VolumeMeta{{Name: "v", MountPath: "/cache", Type: "emptyDir", FileCount: 1, SizeBytes: 1}},
	}
	if _, err := b.Put(context.Background(), hash, []checkpointstore.CaptureSource{{SrcPath: srcForManifest(t, m)}}, m); err != nil {
		t.Fatal(err)
	}
	patches, err := (&Mutator{Backend: b, Composer: composer, MainContainer: 0}).Mutate(context.Background(), pod)
	if err != nil {
		t.Fatal(err)
	}
	// A cold start also returns patches (the admitted configuration), so
	// look for the capture itself: its hash is in the hostPath.
	raw, err := json.Marshal(patches)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), hash) {
		t.Fatalf("auto: expected the capture to be restored; patches=%s", raw)
	}
}
