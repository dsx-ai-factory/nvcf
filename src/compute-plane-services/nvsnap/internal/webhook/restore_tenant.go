// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// errRestoreRefused reports that a pod may not restore the capture its
// explicit nvsnap.io/restore-from names: the capture belongs to another
// tenant scope. The pod starts cold and nothing of the capture is mounted.
var errRestoreRefused = errors.New("capture belongs to another tenant scope")

// explicitRestoreRefusal returns why pod may not restore the capture man
// named by an explicit nvsnap.io/restore-from hash, or "" when it may.
//
// The annotation is the pod author's to write, and a capture holds its
// tenant's caches and model, so the capture must record the pod's tenant
// scope: the scope stamped at capture (TenantScopeMetaKey, or
// CRIUScopeMetaKey for a CRIU capture), compared with the scope of the
// pod's namespace (Mutator.CRIUScope). A capture taken before the scope
// was recorded restores only into the namespace it was taken in.
func (m *Mutator) explicitRestoreRefusal(ctx context.Context, pod *corev1.Pod, man checkpointstore.Manifest) string {
	recorded := man.SourcePodMeta[checkpointstore.TenantScopeMetaKey]
	if recorded == "" {
		recorded = man.SourcePodMeta[checkpointstore.CRIUScopeMetaKey]
	}
	if recorded == "" {
		ns := man.SourcePodMeta["namespace"]
		if ns == "" {
			return "the capture records neither a tenant scope nor a namespace"
		}
		if ns != pod.Namespace {
			return "the capture records no tenant scope and was taken in another namespace"
		}
		return ""
	}
	scope := CRIUNamespaceScope(pod.Namespace)
	if m.CRIUScope != nil {
		var err error
		if scope, err = m.CRIUScope(ctx, pod.Namespace); err != nil {
			return fmt.Sprintf("cannot read the namespace's tenant scope: %v", err)
		}
	}
	if scope != recorded {
		return "the capture belongs to another tenant scope"
	}
	return ""
}

// refuseExplicitRestore applies explicitRestoreRefusal to the capture an
// explicit restore-from resolved to (hash), logging a refusal. It returns
// errRestoreRefused when the pod may not restore it.
func (m *Mutator) refuseExplicitRestore(ctx context.Context, pod *corev1.Pod, hash string, man checkpointstore.Manifest) error {
	why := m.explicitRestoreRefusal(ctx, pod, man)
	if why == "" {
		return nil
	}
	m.logger().WithField("pod", pod.Namespace+"/"+pod.Name).
		WithField("hash", checkpointstore.ShortHash(hash)).
		WithField("reason", why).
		Warn("restore-from refused: explicit hash names a capture of another tenant; cold start, nothing mounted")
	return errRestoreRefused
}
