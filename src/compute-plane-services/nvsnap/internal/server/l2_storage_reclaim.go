// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"fmt"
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
// A claim or PV that is not there, or a claim not bound, is skipped; any
// other lookup error is returned, so the caller keeps the claims for a
// retry rather than lose the only pointer to their volumes.
func (s *Server) l2ProvisionedVolumes(ctx context.Context, ns string, claims ...string) ([]string, error) {
	var out []string
	for _, name := range claims {
		c, err := s.kubeClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("claim %s/%s: %w", ns, name, err)
		}
		if c.Spec.VolumeName == "" {
			continue // not bound: no volume to hand back
		}
		pv, err := s.kubeClient.CoreV1().PersistentVolumes().Get(ctx, c.Spec.VolumeName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("volume %s of claim %s/%s: %w", c.Spec.VolumeName, ns, name, err)
		}
		if isNvsnapView(pv) {
			continue
		}
		out = append(out, pv.Name)
	}
	return out, nil
}

// reclaimReleasedL2Volumes hands back the Released, provisioned PVs that
// still name one of the claims (ns/name) they were bound to and still keep
// their storage (Retain): a primary or writer volume an interrupted delete
// left behind. A static view is never set to Delete: its volume is the
// primary's.
func (s *Server) reclaimReleasedL2Volumes(ctx context.Context, ns string, claims ...string) error {
	pvs, err := s.kubeClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	want := map[string]bool{}
	for _, c := range claims {
		want[c] = true
	}
	var errs []string
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		ref := pv.Spec.ClaimRef
		if ref == nil || ref.Namespace != ns || !want[ref.Name] || pv.Status.Phase != corev1.VolumeReleased ||
			pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || isNvsnapView(pv) {
			continue
		}
		if err := reclaimL2Volume(ctx, s.kubeClient, pv.Name); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", pv.Name, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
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
