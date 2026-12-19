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
	rbacclientv1 "k8s.io/client-go/kubernetes/typed/rbac/v1"
)

const (
	// NamespacedRoleName is the ClusterRole, shipped by the operator Helm
	// chart, that holds every namespaced permission the agent needs. It is
	// only ever bound with a RoleBinding, one per namespace NVCA owns, so
	// the agent has no Secret, ConfigMap, or workload write access anywhere
	// else.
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
// ClusterRole. The namespace guard admission policy limits both to
// namespaces NVCA owns.
func EnsureNamespaceAccess(ctx context.Context, kube kubernetes.Interface, namespace string, subjects []rbacv1.Subject) error {
	return EnsureNamespaceAccessReplacing(ctx, kube, namespace, subjects, nil)
}

// EnsureNamespaceAccessReplacing is EnsureNamespaceAccess that also removes,
// from an existing binding, the subjects stale reports, such as the agent of a
// system namespace no longer in use. Subjects it does not report, and the ones
// requested, are kept.
func EnsureNamespaceAccessReplacing(ctx context.Context, kube kubernetes.Interface, namespace string,
	subjects []rbacv1.Subject, stale func(rbacv1.Subject) bool) error {
	if namespace == "" {
		return fmt.Errorf("ensure namespace access: empty namespace")
	}
	rbs := kube.RbacV1().RoleBindings(namespace)
	existing, err := rbs.Get(ctx, NamespacedRoleBindingName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		created, cerr := createNamespaceAccessBinding(ctx, rbs, namespace, subjects)
		if cerr != nil {
			return cerr
		}
		if created {
			return waitForNamespaceAccess(ctx, kube, namespace)
		}
		// Another writer created the binding first: reconcile its subjects
		// as for any existing binding.
		existing, err = rbs.Get(ctx, NamespacedRoleBindingName, metav1.GetOptions{})
	}
	switch {
	case k8serrors.IsNotFound(err):
		return k8serrors.NewConflict(rbacv1.Resource("rolebindings"), NamespacedRoleBindingName,
			fmt.Errorf("RoleBinding %s/%s was deleted during setup", namespace, NamespacedRoleBindingName))
	case err != nil:
		return fmt.Errorf("get RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
	default:
		if existing.RoleRef.Kind != "ClusterRole" || existing.RoleRef.Name != NamespacedRoleName {
			return fmt.Errorf("RoleBinding %s/%s refers to %s %q, expected ClusterRole %q",
				namespace, NamespacedRoleBindingName, existing.RoleRef.Kind, existing.RoleRef.Name, NamespacedRoleName)
		}
		missing := false
		if stale != nil {
			kept := slices.DeleteFunc(slices.Clone(existing.Subjects), func(s rbacv1.Subject) bool {
				return stale(s) && !slices.Contains(subjects, s)
			})
			if len(kept) != len(existing.Subjects) {
				existing.Subjects = kept
				missing = true
			}
		}
		for _, s := range subjects {
			if !slices.Contains(existing.Subjects, s) {
				existing.Subjects = append(existing.Subjects, s)
				missing = true
			}
		}
		if missing {
			if _, err := rbs.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
				return fmt.Errorf("update RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
			}
		}
	}
	return waitForNamespaceAccess(ctx, kube, namespace)
}

// createNamespaceAccessBinding creates the nvca-namespaced RoleBinding for
// subjects. It reports false when another writer created it first.
func createNamespaceAccessBinding(ctx context.Context, rbs rbacclientv1.RoleBindingInterface, namespace string,
	subjects []rbacv1.Subject) (bool, error) {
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
	_, err := rbs.Create(ctx, rb, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("create RoleBinding %s/%s: %w", namespace, NamespacedRoleBindingName, err)
	}
	return true, nil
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
