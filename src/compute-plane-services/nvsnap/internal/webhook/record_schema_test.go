// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/election"
)

// A restore-from of a capture recorded in a schema this build does not
// read starts cold; the same capture in a known schema restores.
func TestMutate_ForeignCaptureRecordStartsCold(t *testing.T) {
	for v, restores := range map[checkpointstore.SchemaVersion]bool{"": true, "1": true, "2": false, `"two"`: false} {
		b := newBackend(t)
		hash := "3333333333333333333333333333333333333333333333333333333333333333"
		if _, err := b.Put(context.Background(), hash, []checkpointstore.CaptureSource{{SrcPath: srcWith(t, "rootfs")}}, checkpointstore.Manifest{
			SourcePodMeta: map[string]string{checkpointstore.SourceNamespaceMetaKey: "default"},
			CaptureMethod: "rootfs",
			SchemaVersion: v,
			Volumes:       []checkpointstore.VolumeMeta{{Name: "rootfs", MountPath: "/", Type: "rootfs", FileCount: 1, SizeBytes: 1}},
		}); err != nil {
			t.Fatal(err)
		}
		patches, err := (&Mutator{Backend: b}).Mutate(context.Background(), podWithAnnotation(hash))
		if err != nil {
			t.Fatalf("version %q: %v", v, err)
		}
		mounted := false
		for _, p := range patches {
			if _, ok := p.Value.(corev1.SecurityContext); ok && p.Path == "/spec/containers/0/securityContext" {
				mounted = true
			}
		}
		if mounted != restores {
			t.Errorf("version %q: restored = %v, want %v", v, mounted, restores)
		}
	}
}

// Election neither restores from nor elects a capturer for a hash whose
// capture record is a newer agent's.
func TestElection_ForeignCaptureRecordIsLeftAlone(t *testing.T) {
	for v, restores := range map[checkpointstore.SchemaVersion]bool{"": true, "2": false} {
		el := &fakeElector{role: election.RoleLeader}
		pod := dynamoWorker()
		hash := electionHash(pod)
		l2 := &pendingStub{pendingOK: true}
		l2.mountResult = checkpointstore.PodMount{
			Volume: corev1.Volume{Name: "x", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "rox-" + checkpointstore.ShortHash(hash)}}},
			VolumeMount: corev1.VolumeMount{Name: "x", MountPath: "/opt/nvsnap"},
		}
		m := electionMutator(t, el, l2)
		manifest := checkpointstore.Manifest{CaptureMethod: "cachedir", SchemaVersion: v,
			Volumes: []checkpointstore.VolumeMeta{{Name: "v", MountPath: "/cache", Type: "emptyDir", FileCount: 1, SizeBytes: 1}}}
		if _, err := m.Backend.Put(context.Background(), hash, []checkpointstore.CaptureSource{{SrcPath: srcForManifest(t, manifest)}}, manifest); err != nil {
			t.Fatal(err)
		}
		patches, err := m.Mutate(context.Background(), pod)
		if err != nil {
			t.Fatal(err)
		}
		vp := viewPatches(patches)
		if el.called != 0 {
			t.Errorf("version %q: an election ran for a recorded hash", v)
		}
		if got := vp.annotations[election.RoleAnnotation] == "restore"; got != restores {
			t.Errorf("version %q: restored = %v, want %v", v, got, restores)
		}
	}
}
