// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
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
		if err := provisionedFor(c, pv); err != nil {
			return nil, err
		}
		out = append(out, pv.Name)
	}
	return out, nil
}

// annProvisionedBy is set by the external provisioner on every PV it
// creates for a claim.
const annProvisionedBy = "pv.kubernetes.io/provisioned-by"

// provisionedFor reports why pv is not the volume a provisioner created
// for nvsnap's claim c, or nil when it is: c is nvsnap's, pv was
// dynamically provisioned, its storage class is c's, and it is bound to c
// (claimRef namespace, name and UID). A claim can name in spec.volumeName
// a PV it does not hold (a Pending claim naming another service's
// volume); handing that PV back would destroy the other claim's storage.
func provisionedFor(c *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) error {
	where := fmt.Sprintf("PV %s named by claim %s/%s", pv.Name, c.Namespace, c.Name)
	if c.Labels["app.kubernetes.io/managed-by"] != "nvsnap" {
		return fmt.Errorf("%s: claim is not nvsnap's; volume kept", where)
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != c.Namespace || ref.Name != c.Name || ref.UID == "" || ref.UID != c.UID {
		return fmt.Errorf("%s: PV is not bound to that claim; volume kept", where)
	}
	if pv.Annotations[annProvisionedBy] == "" {
		return fmt.Errorf("%s: PV was not dynamically provisioned; volume kept", where)
	}
	if c.Spec.StorageClassName != nil && pv.Spec.StorageClassName != *c.Spec.StorageClassName {
		return fmt.Errorf("%s: PV storage class %q is not the claim's %q; volume kept", where, pv.Spec.StorageClassName, *c.Spec.StorageClassName)
	}
	return nil
}

// reclaimL2ClonesElsewhere hands back the provisioned volumes of the hash's
// rox claims outside ns (the catalog namespace, handled by the caller)
// that SnapshotClonePromoter.EnsureClaim cloned for restores there, then
// deletes those claims. A rox bound to a static view is skipped; its volume is a shared primary's, which the
// shared-volume delete hands back once no view is left. Each clone's
// volume is handed back before its claim is deleted; any lookup or patch
// error is returned with that claim kept.
func (s *Server) reclaimL2ClonesElsewhere(ctx context.Context, ns, hash string) error {
	short := checkpointstore.ShortHash(hash)
	roxName := "rox-" + short
	// Only EnsureClaim's clones carry nvsnap.io/namespace (their own); a
	// promote's own rox does not, and is never handed back from here.
	sel := "nvsnap.io/hash-short=" + short + ",nvsnap.io/namespace"
	pvcs, err := s.kubeClient.CoreV1().PersistentVolumeClaims("").List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return fmt.Errorf("list rox claims: %w", err)
	}
	for i := range pvcs.Items {
		c := &pvcs.Items[i]
		if c.Name != roxName || c.Namespace == ns || c.Labels["nvsnap.io/namespace"] != c.Namespace {
			continue
		}
		vols, err := s.l2ProvisionedVolumes(ctx, c.Namespace, c.Name)
		if err != nil {
			return err
		}
		if c.Spec.VolumeName != "" && len(vols) == 0 {
			gone, err := s.claimVolumeGone(ctx, c)
			if err != nil {
				return err
			}
			if !gone {
				continue // bound to a static view: not a clone's own volume
			}
			// Its PV is gone, so it holds no storage; left, it would stay
			// Pending or Lost after the record is removed. Removed only
			// as read (UID, resourceVersion), so a claim re-created or
			// re-bound since is kept.
			uid, rv := c.UID, c.ResourceVersion
			err = s.kubeClient.CoreV1().PersistentVolumeClaims(c.Namespace).Delete(ctx, c.Name,
				metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
			if err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete clone claim %s/%s of a gone PV: %w", c.Namespace, c.Name, err)
			}
			continue
		}
		for _, pv := range vols {
			if err := reclaimL2Volume(ctx, s.kubeClient, pv, types.NamespacedName{Namespace: c.Namespace, Name: c.Name}, short, s.log); err != nil {
				return fmt.Errorf("PV %s of claim %s/%s reclaim: %w", pv, c.Namespace, c.Name, err)
			}
		}
		// The claim goes only after its volume was handed back, and only
		// here: the shared-volume delete never removes a clone, so one
		// cloned after this list keeps its claim (and its volume a
		// pointer) instead of being removed with its storage Retain.
		if err := s.kubeClient.CoreV1().PersistentVolumeClaims(c.Namespace).Delete(ctx, c.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete clone claim %s/%s: %w", c.Namespace, c.Name, err)
		}
	}
	return nil
}

// claimVolumeGone reports whether the PV c names no longer exists.
func (s *Server) claimVolumeGone(ctx context.Context, c *corev1.PersistentVolumeClaim) (bool, error) {
	_, err := s.kubeClient.CoreV1().PersistentVolumes().Get(ctx, c.Spec.VolumeName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("volume %s of claim %s/%s: %w", c.Spec.VolumeName, c.Namespace, c.Name, err)
	}
	return false, nil
}

// reclaimReleasedL2Volumes hands back the Released, provisioned PVs that
// still name one of the claims (ns/name) they were bound to and still keep
// their storage (Retain): a primary or writer volume an interrupted delete
// left behind. A static view is never set to Delete: its volume is the
// primary's.
func (s *Server) reclaimReleasedL2Volumes(ctx context.Context, ns, short string, claims ...string) error {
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
			pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || isNvsnapView(pv) ||
			pv.Annotations[annProvisionedBy] == "" {
			// Only a dynamically provisioned volume whose claim was this
			// checkpoint's (by namespace and name) is handed back.
			continue
		}
		if err := reclaimL2Volume(ctx, s.kubeClient, pv.Name, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, short, s.log); err != nil {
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

// reclaimL2Volume hands the PV's storage back to its provisioner (reclaim
// policy Delete) once no claim holds it, through
// checkpointstore.ReclaimVolume: only after a cluster-wide read proves
// nothing but owner uses its volume, else the PV is left untouched and
// the error returned. Deleting the PV object instead would leave the
// storage allocated for good.
// short is the checkpoint's short hash, the reclaim-pending mark.
func reclaimL2Volume(ctx context.Context, kube kubernetes.Interface, name string, owner types.NamespacedName, short string, log logrus.FieldLogger) error {
	return checkpointstore.ReclaimVolume(ctx, kube, name, owner, short, log)
}
