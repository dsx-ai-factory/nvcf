/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package k8sutil

import (
	"context"
	"fmt"
	"slices"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

const (
	// NamespacedRoleName is the ClusterRole, shipped by the operator Helm
	// chart, that holds every namespaced permission the agent needs in a
	// namespace NVCA owns. It is only ever bound with a RoleBinding, one per
	// namespace, never cluster-wide.
	NamespacedRoleName = "nvca-namespaced"

	// NamespacedRoleBindingName is the RoleBinding that grants
	// NamespacedRoleName in a namespace NVCA owns.
	NamespacedRoleBindingName = "nvca-namespaced"

	// AgentServiceAccountName is the ServiceAccount the agent, its webhook
	// server, and its system Jobs run as, in the agent system namespace.
	AgentServiceAccountName = "nvca"

	// namespaceAccessProbeResource is checked after binding, because RBAC
	// authorizer caches lag RoleBinding writes by up to a few seconds.
	namespaceAccessProbeResource = "secrets"
)

// NamespaceAccessTimeout bounds how long EnsureNamespaceAccess waits for a
// new RoleBinding to take effect.
var NamespaceAccessTimeout = 15 * time.Second

// AgentSubject returns the RoleBinding subject for the agent ServiceAccount.
func AgentSubject(systemNamespace string) rbacv1.Subject {
	return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: systemNamespace, Name: AgentServiceAccountName}
}

// EnsureNamespaceAccess binds NamespacedRoleName to subjects in namespace and
// waits until the caller can read Secrets there. Existing subjects that are
// not in subjects are kept, so the operator and the agent can each add
// themselves to the same RoleBinding.
//
// The caller needs create on rolebindings and bind on the NamespacedRoleName
// ClusterRole.
func EnsureNamespaceAccess(ctx context.Context, kube kubernetes.Interface, namespace string, subjects []rbacv1.Subject) error {
	if err := BindNamespacedRole(ctx, kube, namespace, subjects); err != nil {
		return err
	}
	return waitForNamespaceAccess(ctx, kube, namespace)
}

// BindNamespacedRole binds NamespacedRoleName to subjects in namespace, like
// EnsureNamespaceAccess, without waiting for the caller's own access. Use it
// to bind subjects other than the caller.
func BindNamespacedRole(ctx context.Context, kube kubernetes.Interface, namespace string, subjects []rbacv1.Subject) error {
	if namespace == "" {
		return fmt.Errorf("bind %s: empty namespace", NamespacedRoleName)
	}
	rbs := kube.RbacV1().RoleBindings(namespace)
	// The operator and the agent may write this binding at the same time.
	// Losing a create race or an update conflict re-reads the binding and
	// merges again, so neither writer's subjects are lost.
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return k8serrors.IsConflict(err) || k8serrors.IsAlreadyExists(err)
	}, func() error {
		existing, err := rbs.Get(ctx, NamespacedRoleBindingName, metav1.GetOptions{})
		switch {
		case k8serrors.IsNotFound(err):
			rb := &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{
					Name:      NamespacedRoleBindingName,
					Namespace: namespace,
					Labels:    map[string]string{"app.kubernetes.io/managed-by": "nvca"},
				},
				RoleRef: rbacv1.RoleRef{
					APIGroup: rbacv1.GroupName,
					Kind:     "ClusterRole",
					Name:     NamespacedRoleName,
				},
				Subjects: subjects,
			}
			if _, err := rbs.Create(ctx, rb, metav1.CreateOptions{}); err != nil {
				if k8serrors.IsAlreadyExists(err) {
					return err
				}
				return fmt.Errorf("create RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
			}
			return nil
		case err != nil:
			return fmt.Errorf("get RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
		}
		if existing.RoleRef.Kind != "ClusterRole" || existing.RoleRef.Name != NamespacedRoleName {
			return fmt.Errorf("RoleBinding %s/%s refers to %s %q, expected ClusterRole %q",
				namespace, NamespacedRoleBindingName, existing.RoleRef.Kind, existing.RoleRef.Name, NamespacedRoleName)
		}
		missing := false
		for _, s := range subjects {
			if !slices.Contains(existing.Subjects, s) {
				existing.Subjects = append(existing.Subjects, s)
				missing = true
			}
		}
		if !missing {
			return nil
		}
		if _, err := rbs.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
			if k8serrors.IsConflict(err) {
				return err
			}
			return fmt.Errorf("update RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
		}
		return nil
	})
}

func waitForNamespaceAccess(ctx context.Context, kube kubernetes.Interface, namespace string) error {
	var lastReason string
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, NamespaceAccessTimeout, true,
		func(ctx context.Context) (bool, error) {
			ssar, err := kube.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx,
				&authorizationv1.SelfSubjectAccessReview{
					Spec: authorizationv1.SelfSubjectAccessReviewSpec{
						ResourceAttributes: &authorizationv1.ResourceAttributes{
							Namespace: namespace,
							Verb:      "get",
							Resource:  namespaceAccessProbeResource,
						},
					},
				}, metav1.CreateOptions{})
			if err != nil {
				// An access review that cannot run leaves access unproven,
				// so keep polling and fail at the deadline.
				lastReason = err.Error()
				return false, nil
			}
			lastReason = ssar.Status.Reason
			return ssar.Status.Allowed, nil
		})
	if err != nil {
		return fmt.Errorf("access to namespace %s not granted within %s (last reason: %q): %w",
			namespace, NamespaceAccessTimeout, lastReason, err)
	}
	return nil
}
