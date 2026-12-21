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
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
)

func pod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
}

// TestWorkloadsStayInNVCANamespaces covers the agent's workload writes. Its
// ClusterRoles grant only reads of namespaced workloads; it writes them
// through nvca-namespaced, which it holds only in namespaces NVCA owns. So
// a leaked agent token cannot start a pod in another namespace to read that
// namespace's Secrets, even with the namespace guard removed once the operator
// has withdrawn its provisioning role.
func TestWorkloadsStayInNVCANamespaces(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	const fn = "sr-workloads"
	_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	b.must(err)
	// Admission reads the new namespace from a cache that can lag its create.
	waitFor(t, func() error {
		_, err := agent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, agentSubject()), metav1.CreateOptions{})
		return err
	})

	t.Run("agent starts a pod in its function namespace", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.CoreV1().Pods(fn).Create(ctx, pod("p"), dryRun())
			return err
		})
	})
	t.Run("agent may not start a pod in another namespace", func(t *testing.T) {
		_, err := agent.CoreV1().Pods("kube-system").Create(ctx, pod("p"), dryRun())
		denied(t, err)
	})
	t.Run("agent may not read Secrets in another namespace", func(t *testing.T) {
		_, err := agent.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{})
		denied(t, err)
	})
	t.Run("agent may not impersonate another account", func(t *testing.T) {
		review, err := b.admin.AuthorizationV1().SubjectAccessReviews().Create(ctx, impersonateReview("kube-system", "default"), metav1.CreateOptions{})
		allowed(t, err)
		if review.Status.Allowed {
			t.Fatal("the agent may impersonate kube-system/default")
		}
		review, err = b.admin.AuthorizationV1().SubjectAccessReviews().Create(ctx, impersonateReview(fn, instanceSA), metav1.CreateOptions{})
		allowed(t, err)
		if !review.Status.Allowed {
			t.Fatalf("the agent may not impersonate its instance account in %s: %s", fn, review.Status.Reason)
		}
	})
	t.Run("removing the guard does not let the agent reach another namespace", func(t *testing.T) {
		b.must(b.admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(ctx, guardName, metav1.DeleteOptions{}))
		b.waitForGuardGone()
		// The operator answers a missing guard by clearing the agent from
		// the provisioning binding, which held its namespace and RoleBinding
		// writes. Model that, then check what the agent can still do.
		crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+"-provisioning", metav1.GetOptions{})
		b.must(err)
		crb.Subjects = nil
		_, err = b.admin.RbacV1().ClusterRoleBindings().Update(ctx, crb, metav1.UpdateOptions{})
		b.must(err)
		selfBinding := func() error {
			_, err := agent.RbacV1().RoleBindings("kube-system").Create(ctx, namespacedBinding("kube-system", agentSubject()), dryRun())
			return err
		}
		// RBAC changes reach the authorizer through a watch, so wait for it.
		if err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 15*time.Second, true,
			func(context.Context) (bool, error) { return apierrors.IsForbidden(selfBinding()), nil }); err != nil {
			t.Fatalf("the agent can still bind itself in kube-system without provisioning: %v", selfBinding())
		}
		_, err = agent.CoreV1().Pods("kube-system").Create(ctx, pod("p"), dryRun())
		denied(t, err)
		_, err = agent.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{})
		denied(t, err)
	})
}

// TestMirrorSourceIsReadOnly covers a Secret mirror source namespace other
// than the operator namespace. The agent reads its Secrets there and nothing
// more: no writes, no workloads, and no nvca-namespaced binding.
func TestMirrorSourceIsReadOnly(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent := b.as(agentUser())
	const source = "team-secrets"
	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: source}},
		metav1.CreateOptions{})
	b.must(err)
	_, err = b.admin.RbacV1().RoleBindings(source).Create(ctx,
		clusterRoleBinding(source, agentRole+"-mirror-read", "ClusterRole", agentSubject()), metav1.CreateOptions{})
	b.must(err)

	t.Run("agent reads Secrets there", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.CoreV1().Secrets(source).List(ctx, metav1.ListOptions{})
			return err
		})
	})
	t.Run("agent may not write Secrets there", func(t *testing.T) {
		_, err := agent.CoreV1().Secrets(source).Create(ctx, secret("s"), dryRun())
		denied(t, err)
	})
	t.Run("agent may not start a workload there", func(t *testing.T) {
		_, err := agent.CoreV1().Pods(source).Create(ctx, pod("p"), dryRun())
		denied(t, err)
	})
	t.Run("agent may not bind itself there", func(t *testing.T) {
		_, err := agent.RbacV1().RoleBindings(source).Create(ctx, namespacedBinding(source, agentSubject()), dryRun())
		deniedByGuard(t, err)
	})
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
		_, err := operator.RbacV1().RoleBindings(custom).Create(ctx,
			namespacedBinding(custom, customAgent, operatorSubject()), metav1.CreateOptions{})
		allowed(t, err)
		// The operator binds the custom agent to its chart ClusterRoles.
		for _, suffix := range []string{"", "-k8s", "-provisioning"} {
			crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+suffix, metav1.GetOptions{})
			allowed(t, err)
			crb.Subjects = []rbacv1.Subject{customAgent}
			_, err = operator.RbacV1().ClusterRoleBindings().Update(ctx, crb, metav1.UpdateOptions{})
			allowed(t, err)
		}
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
		_, err = agent.RbacV1().RoleBindings("sr-custom").Create(ctx,
			namespacedBinding("sr-custom", customAgent), dryRun())
		allowed(t, err)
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
			_, err := agent.RbacV1().RoleBindings(modelCacheNS).Create(ctx, namespacedBinding(modelCacheNS, agentSubject()),
				metav1.CreateOptions{})
			return err
		})
	})
	t.Run("agent starts a writer pod before marking it", func(t *testing.T) {
		waitFor(t, func() error {
			_, err := agent.CoreV1().Pods(modelCacheNS).Create(ctx, pod("writer"), dryRun())
			return err
		})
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
