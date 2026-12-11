// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// A rootfs or cachedir capture holds the files its workload wrote: model
// weights, caches and user data. The restore-from annotation names a capture
// but does not show that the pod may use it, so the capture must have been
// taken in the pod's namespace, or in a namespace of the same tenant.

// restoreScopeMismatch returns why pod may not restore from the capture
// man, or "" when it may. A capture that does not record the namespace it
// was taken in is refused: what is not known to be shared is not shared.
func (m *Mutator) restoreScopeMismatch(ctx context.Context, pod *corev1.Pod, man checkpointstore.Manifest) string {
	captureNS := man.SourcePodMeta[checkpointstore.SourceNamespaceMetaKey]
	switch {
	case captureNS == "":
		return "the capture records no source namespace"
	case pod.Namespace == "":
		return "the pod has no namespace"
	case captureNS == pod.Namespace:
		return ""
	case m.SameTenant == nil:
		return "the capture belongs to another namespace"
	}
	same, err := m.SameTenant(ctx, pod.Namespace, captureNS)
	if err != nil {
		return fmt.Sprintf("cannot resolve the tenant of namespace %s or %s: %v", pod.Namespace, captureNS, err)
	}
	if !same {
		return "the capture belongs to another tenant"
	}
	return ""
}
