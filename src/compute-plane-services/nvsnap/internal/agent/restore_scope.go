// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// sameRestoreTenant reports whether pods in namespace podNS may restore a
// capture taken in namespace captureNS: the same namespace, the same
// tenant (--tenant-label), or the same function version (the label the
// platform puts on each function namespace). Both labels are on the
// namespace, which the platform writes and its workloads cannot.
func (a *Agent) sameRestoreTenant(ctx context.Context, podNS, captureNS string) (bool, error) {
	if podNS == "" || captureNS == "" {
		return false, nil
	}
	if podNS == captureNS {
		return true, nil
	}
	if a.tenantScope(podNS) == a.tenantScope(captureNS) {
		return true, nil
	}
	podScope, err := a.criuGroupScope(ctx, podNS)
	if err != nil {
		return false, err
	}
	captureScope, err := a.criuGroupScope(ctx, captureNS)
	if err != nil {
		return false, err
	}
	return strings.HasPrefix(podScope, "function-version/") && podScope == captureScope, nil
}

// overlayScopeMismatch returns why an overlay of capture hash may not be
// prepared for the pod keyed podKey, or "". The overlay API takes both
// from its caller, and the overlay it prepares is what that pod's
// restore mounts, so the capture must belong to the pod's tenant, as at
// admission. podKey is a pod UID, or "<namespace>_<name>" for a pod
// admitted before it had one (the webhook's overlayKeyFor).
func (a *Agent) overlayScopeMismatch(ctx context.Context, podKey, hash string) string {
	podNS, err := a.overlayPodNamespace(ctx, podKey)
	if err != nil {
		return err.Error()
	}
	if a.captureBackend == nil {
		return "no capture store to read the capture's namespace from"
	}
	man, err := a.captureBackend.Stat(ctx, hash)
	if err != nil {
		return fmt.Sprintf("capture %s: %v", checkpointstore.ShortHash(hash), err)
	}
	captureNS := man.SourcePodMeta[checkpointstore.SourceNamespaceMetaKey]
	if captureNS == "" {
		return "the capture records no source namespace"
	}
	same, err := a.sameRestoreTenant(ctx, podNS, captureNS)
	if err != nil {
		return fmt.Sprintf("cannot resolve the tenant of namespace %s or %s: %v", podNS, captureNS, err)
	}
	if !same {
		return "the capture belongs to another tenant"
	}
	return ""
}

// overlayPodNamespace is the namespace of the pod keyed podKey: the
// prefix of a "<namespace>_<name>" key (a namespace has no "_"), else the
// namespace of the pod on this node with that UID.
func (a *Agent) overlayPodNamespace(ctx context.Context, podKey string) (string, error) {
	if ns, _, ok := strings.Cut(podKey, "_"); ok && ns != "" {
		return ns, nil
	}
	if a.kubeClient == nil {
		return "", errors.New("no Kubernetes client to find the pod")
	}
	pods, err := a.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", a.config.NodeName).String(),
	})
	if err != nil {
		return "", fmt.Errorf("list pods on this node: %w", err)
	}
	for i := range pods.Items {
		if string(pods.Items[i].UID) == podKey {
			return pods.Items[i].Namespace, nil
		}
	}
	return "", fmt.Errorf("no pod with UID %s on this node", podKey)
}
