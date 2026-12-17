// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

// Who a promoted capture belongs to. A claim to it is minted only in
// namespaces of the same tenant: an explicit restore-from, or a pod
// labelled with the capture's hash, names the capture but proves nothing. The record
// lives in the backend's own namespace, which tenants cannot write; a label
// on the tenant's claim could be forged. The tenant is the one the capture's
// namespace had at capture.

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

func ownerRecordName(hash string) string { return "nvsnap-owner-" + ShortHash(hash) }

// recordOwner binds a new reader to the identity on the capture. A retry
// against an existing claim cannot adopt an older artifact by naming it.
func (b *PerCapturePVCBackend) recordOwner(ctx context.Context, hash string, m Manifest, existing bool) error {
	if m.CaptureMethod != "cachedir" && m.CaptureMethod != "rootfs" {
		// CRIU restores through its own capture records.
		return nil
	}
	ns := m.SourcePodMeta[SourceNamespaceMetaKey]
	if ns == "" {
		return fmt.Errorf("filesystem capture has no source namespace")
	}
	src, err := b.KubeClient.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read capture owner: %w", err)
	}
	scope := NewFilesystemScope(src, b.TenantLabel)
	if scope.Namespace != ns || !scope.Allows(m.SourcePodMeta) {
		return fmt.Errorf("filesystem capture no longer belongs to namespace %q", ns)
	}
	if !existing {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      ownerRecordName(hash),
				Namespace: b.Namespace,
				Labels:    map[string]string{"app.kubernetes.io/managed-by": "nvsnap", "nvsnap.io/kind": "owner"},
			},
			Data: map[string]string{"hash": hash, "tenant": scope.Tenant},
		}
		scope.Stamp(cm.Data)
		_, err = b.KubeClient.CoreV1().ConfigMaps(b.Namespace).Create(ctx, cm, metav1.CreateOptions{})
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("record capture owner: %w", err)
		}
	}
	if !b.mayClaim(ctx, hash, ns) {
		return fmt.Errorf("cannot verify ownership of existing capture %s", ShortHash(hash))
	}
	return nil
}

// mayClaim checks existing claims as well as new ones.
func (b *PerCapturePVCBackend) mayClaim(ctx context.Context, hash, ns string) bool {
	ok, err := FilesystemOwnerAllows(ctx, b.KubeClient, b.Namespace, hash, ns, b.TenantLabel)
	if err != nil {
		b.log().WithError(err).WithField("hash", ShortHash(hash)).Warn("cannot verify filesystem capture owner")
	}
	return ok
}

// FilesystemOwnerAllows checks both the original owner of a promoted
// capture and the current namespace of its consumer. A follower may have
// been admitted before the manifest existed. Its gate must stay closed
// if ownership cannot be verified, even for an existing claim.
func FilesystemOwnerAllows(ctx context.Context, kube kubernetes.Interface, systemNS, hash, destNS, tenantLabel string) (bool, error) {
	if kube == nil || systemNS == "" || hash == "" || destNS == "" {
		return false, nil
	}
	owner, err := kube.CoreV1().ConfigMaps(systemNS).Get(ctx, ownerRecordName(hash), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if owner.DeletionTimestamp != nil || owner.Data["hash"] != hash || owner.Data[SourceNamespaceUIDMetaKey] == "" {
		return false, nil
	}
	dest, err := kube.CoreV1().Namespaces().Get(ctx, destNS, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	scope := NewFilesystemScope(dest, tenantLabel)
	return scope.Namespace == destNS && scope.Allows(owner.Data), nil
}
