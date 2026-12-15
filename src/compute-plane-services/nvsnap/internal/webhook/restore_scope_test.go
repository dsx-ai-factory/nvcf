// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"errors"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

const scopeTestHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// putCaptureFrom stores a capture of one cache volume taken in namespace ns
// ("" records none).
func putCaptureFrom(t *testing.T, b *checkpointstore.Local, ns string) {
	t.Helper()
	m := checkpointstore.Manifest{
		Volumes: []checkpointstore.VolumeMeta{
			{Name: "nim-cache", MountPath: "/opt/nim/.cache", Type: "emptyDir", SizeBytes: 1, FileCount: 1},
		},
	}
	if ns != "" {
		m.SourcePodMeta = map[string]string{checkpointstore.SourceNamespaceMetaKey: ns}
	}
	if _, err := b.Put(context.Background(), scopeTestHash, []checkpointstore.CaptureSource{{SrcPath: srcForManifest(t, m)}}, m); err != nil {
		t.Fatal(err)
	}
}

func TestMutate_RestoreFromScope(t *testing.T) {
	errLookup := errors.New("namespace read failed")
	for _, tc := range []struct {
		name        string
		captureNS   string
		sameTenant  func(ctx context.Context, podNS, captureNS string) (bool, error)
		wantRestore bool
	}{
		{name: "same namespace", captureNS: "default", wantRestore: true},
		{name: "another namespace, no tenant resolver", captureNS: "other-tenant"},
		{name: "another namespace, another tenant", captureNS: "other-tenant",
			sameTenant: func(context.Context, string, string) (bool, error) { return false, nil }},
		{name: "another namespace, same tenant", captureNS: "sibling", wantRestore: true,
			sameTenant: func(_ context.Context, podNS, captureNS string) (bool, error) {
				return podNS == "default" && captureNS == "sibling", nil
			}},
		{name: "tenant lookup fails", captureNS: "sibling",
			sameTenant: func(context.Context, string, string) (bool, error) { return false, errLookup }},
		{name: "capture records no namespace", captureNS: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBackend(t)
			putCaptureFrom(t, b, tc.captureNS)
			mut := &Mutator{Backend: b, SameTenant: tc.sameTenant}
			patches, err := mut.Mutate(context.Background(), podWithAnnotation(scopeTestHash))
			if err != nil {
				t.Fatal(err)
			}
			if restored := len(patches) > 0; restored != tc.wantRestore {
				t.Fatalf("restored = %v, want %v (patches %+v)", restored, tc.wantRestore, patches)
			}
		})
	}
}

// The check runs before the L2 path too: a rootfs capture of another
// namespace is not mounted from its reader PVC either.
func TestMutate_RestoreFromScope_L2RootfsRefused(t *testing.T) {
	manifest := buildRootfsManifest(1)
	manifest.SourcePodMeta = map[string]string{checkpointstore.SourceNamespaceMetaKey: "other-tenant"}
	m, pod := newRootfsOverlayMutator(t, manifest)
	patches, err := m.Mutate(context.Background(), pod)
	if err != nil {
		t.Fatal(err)
	}
	if len(patches) != 0 {
		t.Fatalf("a capture of another namespace must not be mounted; got %+v", patches)
	}
}
