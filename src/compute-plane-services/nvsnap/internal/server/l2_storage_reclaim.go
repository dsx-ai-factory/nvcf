// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// l2ProvisionedVolumes returns the PVs bound to the named claims in ns that
// a provisioner created, which a checkpoint delete must hand back. A static
// view nvsnap minted over another volume is left out: deleting its object
// frees nothing, and the shared-volume delete removes it with its primary.
// Lookup errors leave a volume out; the claim delete still runs.
func (s *Server) l2ProvisionedVolumes(ctx context.Context, ns string, claims ...string) []string {
	var out []string
	for _, name := range claims {
		c, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil || c.Spec.VolumeName == "" {
			continue
		}
		pv, err := s.kubeClient.CoreV1().PersistentVolumes().Get(ctx, c.Spec.VolumeName, metav1.GetOptions{})
		if err != nil || isNvsnapView(pv) {
			continue
		}
		out = append(out, pv.Name)
	}
	return out
}

// isNvsnapView reports whether pv is a static view nvsnap minted over
// another PV's volume (checkpointstore.SharedVolumePromoter).
func isNvsnapView(pv *corev1.PersistentVolume) bool {
	return pv.Labels["app.kubernetes.io/managed-by"] == "nvsnap" && strings.HasSuffix(pv.Labels["nvsnap.io/role"], "-shared")
}

// reclaimL2Volume sets the PV's reclaim policy to Delete, so its
// provisioner deletes the storage, and the PV, once no claim holds it.
// Deleting the PV object instead would leave the storage allocated for good.
func reclaimL2Volume(ctx context.Context, kube kubernetes.Interface, name string) error {
	patch := []byte(`{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}`)
	_, err := kube.CoreV1().PersistentVolumes().Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
