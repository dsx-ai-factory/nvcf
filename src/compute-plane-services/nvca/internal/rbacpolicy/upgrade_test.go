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
package rbacpolicy

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func pod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
}

// TestUpgradeWindow covers an agent whose cluster-wide role grants
// everything, as a role edited by hand or one from another release might.
// The guard keeps the agent's writes inside namespaces NVCA marked, because
// it reads ownership from the mark, not from RBAC.
func TestUpgradeWindow(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	_, err := b.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "everything"},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}},
	}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "everything"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "everything"},
		Subjects:   []rbacv1.Subject{agentSubject()},
	}, metav1.CreateOptions{})
	b.must(err)

	t.Run("agent writes in its requests namespace", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.CoreV1().Secrets(requestsNS).Create(ctx, secret("s"), dryRun())
			return err
		})
	})
	t.Run("agent may not write a Secret in another namespace", func(t *testing.T) {
		_, err := agent.CoreV1().Secrets("kube-system").Create(ctx, secret("s"), dryRun())
		deniedByGuard(t, err)
	})
	t.Run("agent may not start a pod in another namespace", func(t *testing.T) {
		_, err := agent.CoreV1().Pods("kube-system").Create(ctx, pod("p"), dryRun())
		deniedByGuard(t, err)
	})
	t.Run("agent may not write cluster RBAC", func(t *testing.T) {
		_, err := agent.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "escalate"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
			Subjects:   []rbacv1.Subject{agentSubject()},
		}, dryRun())
		deniedByGuard(t, err)
	})
}

// TestCustomSystemNamespace covers an agent whose NVCFBackend sets another
// system namespace. Every ServiceAccount named "nvca" is guarded as the
// agent of its own namespace.
func TestCustomSystemNamespace(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	const custom = "custom-system"
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: custom}}, metav1.CreateOptions{})
	b.must(err)
	operator := b.as(operatorUser())
	customAgent := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: custom, Name: "nvca"}

	t.Run("operator marks and binds the custom system namespace", func(t *testing.T) {
		allowed(t, patchLabelsLive(b, operator, custom, systemLabels()))
		// Admission reads the namespace from a cache that can lag the patch.
		waitFor(t, func() error {
			_, err := operator.RbacV1().RoleBindings(custom).Create(ctx,
				namespacedBinding(custom, customAgent, operatorSubject()), metav1.CreateOptions{})
			return err
		})
		var err error
		// The operator binds the custom agent to its cluster-wide role.
		_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "nvca-custom"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: legacyRole},
			Subjects:   []rbacv1.Subject{customAgent},
		}, metav1.CreateOptions{})
		allowed(t, err)
	})
	agent := b.as(saUser(custom, "nvca"))
	t.Run("agent writes in its custom system namespace", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.CoreV1().Secrets(custom).Create(ctx, secret("s"), dryRun())
			return err
		})
	})
	t.Run("agent creates and binds itself in a function namespace", func(t *testing.T) {
		_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: "sr-custom", Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
		allowed(t, err)
		waitFor(t, func() error {
			_, err := agent.RbacV1().RoleBindings("sr-custom").Create(ctx,
				namespacedBinding("sr-custom", customAgent), dryRun())
			return err
		})
	})
	t.Run("agent may not bind another agent", func(t *testing.T) {
		_, err := agent.RbacV1().RoleBindings("sr-custom").Create(ctx,
			namespacedBinding("sr-custom", agentSubject()), dryRun())
		deniedByGuard(t, err)
	})
}

// TestUnrelatedNvcaAccount covers a ServiceAccount named "nvca" that NVCA
// does not run as. The guard treats it as an agent of its own namespace, so
// it keeps full use of that namespace.
func TestUnrelatedNvcaAccount(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	const team = "team-app"
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: team}},
		metav1.CreateOptions{})
	b.must(err)
	// envtest runs no aggregation controller, so the built-in admin role is
	// empty; give the account a Role of its own instead.
	_, err = b.admin.RbacV1().Roles(team).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "team-admin", Namespace: team},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"", rbacv1.GroupName}, Resources: []string{"*"}, Verbs: []string{"*"}}},
	}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().RoleBindings(team).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "team-admin", Namespace: team},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "team-admin"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: team, Name: "nvca"}},
	}, metav1.CreateOptions{})
	b.must(err)
	app := b.as(saUser(team, "nvca"))

	t.Run("writes in its own namespace", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := app.CoreV1().Secrets(team).Create(ctx, secret("s"), dryRun())
			return err
		})
	})
	t.Run("binds a Role to another account in its own namespace", func(t *testing.T) {
		_, err := app.RbacV1().RoleBindings(team).Create(ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "viewer", Namespace: team},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "team-admin"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: team, Name: "default"}},
		}, dryRun())
		allowed(t, err)
	})
}

// TestModelCacheNamespaceByName covers a model cache namespace an earlier
// agent created without the workload-type label. The guard treats it as
// NVCA's by name, so the agent can mark it, bind itself, and run its writer
// jobs there.
func TestModelCacheNamespaceByName(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: modelCacheNS, Labels: map[string]string{"app.kubernetes.io/managed-by": "nvca"}}}, metav1.CreateOptions{})
	b.must(err)

	t.Run("agent binds itself before marking it", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.RbacV1().RoleBindings(modelCacheNS).Create(ctx, namespacedBinding(modelCacheNS, agentSubject()), dryRun())
			return err
		})
	})
	t.Run("agent starts a writer pod before marking it", func(t *testing.T) {
		_, err := agent.CoreV1().Pods(modelCacheNS).Create(ctx, pod("writer"), dryRun())
		allowed(t, err)
	})
	t.Run("agent marks it", func(t *testing.T) {
		allowed(t, patchLabels(b, agent, modelCacheNS, map[string]string{witKey: "miniservice"}))
	})
	t.Run("agent may not mark it as the requests namespace", func(t *testing.T) {
		deniedByGuard(t, patchLabels(b, agent, modelCacheNS, map[string]string{witKey: "pod_spec"}))
	})
}

// TestInstanceAccountMayNotWriteNamespaces covers an instance account that
// holds namespace permissions, as one could through a Role binding someone
// else made. The guard still refuses it.
func TestInstanceAccountMayNotWriteNamespaces(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	const fn = "sr-instance"
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "namespace-writer"},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"namespaces"},
			Verbs: []string{"create", "update", "patch", "delete"}}},
	}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "namespace-writer"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "namespace-writer"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: fn, Name: instanceSA}},
	}, metav1.CreateOptions{})
	b.must(err)
	inst := b.as(saUser(fn, instanceSA))

	var err2 error
	waitFor(t, func() error {
		// RBAC allows it once the binding is live; the guard then refuses it.
		_, err2 = inst.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: "sr-escape", Labels: map[string]string{witKey: "miniservice"}}}, dryRun())
		if guardDenied(err2) {
			return nil
		}
		return err2
	})
	deniedByGuard(t, err2)
	deniedByGuard(t, inst.CoreV1().Namespaces().Delete(ctx, fn, deleteDryRun))
}

// TestInstanceAccountRoleBindingsStayInItsNamespace covers an instance
// account that holds RoleBinding permissions everywhere. The guard lets it
// bind only in its own namespace.
func TestInstanceAccountRoleBindingsStayInItsNamespace(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	const fn = "sr-instance-rb"
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "rolebinding-writer"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"rolebindings"}, Verbs: []string{"create"}},
			{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"}, Verbs: []string{"bind"}},
		},
	}, metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "rolebinding-writer"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "rolebinding-writer"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: fn, Name: instanceSA}},
	}, metav1.CreateOptions{})
	b.must(err)
	inst := b.as(saUser(fn, instanceSA))
	rb := func(ns string) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "instance-grant", Namespace: ns},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: fn, Name: instanceSA}},
		}
	}

	t.Run("binds in its own namespace", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := inst.RbacV1().RoleBindings(fn).Create(ctx, rb(fn), dryRun())
			return err
		})
	})
	t.Run("may not bind in another namespace", func(t *testing.T) {
		_, err := inst.RbacV1().RoleBindings("kube-system").Create(ctx, rb("kube-system"), dryRun())
		deniedByGuard(t, err)
	})
}
