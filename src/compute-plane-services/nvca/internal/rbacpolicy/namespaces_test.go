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
	"os"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"
)

var deleteDryRun = metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}}
var updateDryRun = metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}}

// TestNamespaceBoundary covers namespaces, RoleBindings, the ownership
// predicate, and cluster RBAC for the agent, the operator, and an instance
// account. Subtests
// share one API server and run in order: later cases use the function
// namespace earlier ones create.
func TestNamespaceBoundary(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator := b.as(agentUser()), b.as(operatorUser())
	const fn = "sr-policy"

	// The operator binds nvca-namespaced for the agent and itself in the
	// system and requests namespaces, as ensureNamespaceAccess does.
	for _, ns := range []string{systemNS, requestsNS} {
		_, err := operator.RbacV1().RoleBindings(ns).Create(ctx,
			namespacedBinding(ns, agentSubject(), operatorSubject()), metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("operator binding nvca-namespaced in %s: %v", ns, err)
		}
	}
	// It grants the agent its access in the operator namespace, as
	// ensureAgentReadAccess does.
	for _, rb := range []*rbacv1.RoleBinding{
		clusterRoleBinding(operatorNS, agentRole+"-read", "ClusterRole", agentSubject()),
		clusterRoleBinding(operatorNS, agentRole+"-validator-reset", "Role", agentSubject()),
	} {
		if _, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx, rb, metav1.CreateOptions{}); err != nil {
			t.Fatalf("operator granting the agent %s: %v", rb.Name, err)
		}
	}

	t.Run("agent", func(t *testing.T) {
		t.Run("marks its own pod with its RBAC model", func(t *testing.T) {
			_, err := b.admin.CoreV1().Pods(systemNS).Create(ctx, pod("nvca-self"), metav1.CreateOptions{})
			allowed(t, err)
			patch := []byte(`{"metadata":{"annotations":{"nvca.nvcf.nvidia.io/agent-rbac-model":"namespaced"}}}`)
			waitFor(t, func() error {
				_, err := agent.CoreV1().Pods(systemNS).Patch(ctx, "nvca-self", types.MergePatchType, patch,
					metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
				return err
			})
		})
		t.Run("creates a function namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("creates the model cache namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: modelCacheNS, Labels: map[string]string{
					"app.kubernetes.io/managed-by": "nvca", witKey: "miniservice"}}}, metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("binds itself in its namespaces", func(t *testing.T) {
			for _, ns := range []string{fn, modelCacheNS} {
				waitFor(t, func() error {
					_, err := agent.RbacV1().RoleBindings(ns).Create(ctx, namespacedBinding(ns, agentSubject()),
						metav1.CreateOptions{})
					return err
				})
			}
		})
		t.Run("writes in a namespace it owns", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := agent.CoreV1().Secrets(fn).Create(ctx, secret("registry"), dryRun())
				return err
			})
			_, err := agent.CoreV1().Pods(fn).Create(ctx, pod("p"), dryRun())
			allowed(t, err)
		})
		t.Run("may not create an unlabelled namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Namespaces().Create(ctx,
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "plain"}}, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not create a namespace marked as a system namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "fake-system", Labels: systemLabels()}}, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not claim another namespace", func(t *testing.T) {
			deniedByGuard(t, patchLabels(b, agent, "kube-system", map[string]string{witKey: "miniservice"}))
			deniedByGuard(t, patchLabels(b, agent, "kube-system", systemLabels()))
		})
		t.Run("writes in its system namespace", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := agent.CoreV1().Secrets(systemNS).Create(ctx, secret("agent"), dryRun())
				return err
			})
		})
		t.Run("labels its function namespace", func(t *testing.T) {
			allowed(t, patchLabels(b, agent, fn, map[string]string{"nvca.nvcf.nvidia.io/request": "r1"}))
		})
		t.Run("may not unmark its function namespace", func(t *testing.T) {
			deniedByGuard(t, patchLabels(b, agent, fn, map[string]string{witKey: "pod_spec"}))
		})
		t.Run("sets the shader cache label on the requests namespace", func(t *testing.T) {
			allowed(t, patchLabels(b, agent, requestsNS,
				map[string]string{"nvca.nvcf.nvidia.io/gxcache-client-inject": "true"}))
		})
		t.Run("may not relabel the requests namespace", func(t *testing.T) {
			deniedByGuard(t, patchLabels(b, agent, requestsNS, map[string]string{witKey: "miniservice"}))
		})
		t.Run("may not delete the model cache namespace", func(t *testing.T) {
			deniedByGuard(t, agent.CoreV1().Namespaces().Delete(ctx, modelCacheNS, deleteDryRun))
		})
		t.Run("deletes its function namespace", func(t *testing.T) {
			allowed(t, agent.CoreV1().Namespaces().Delete(ctx, fn, deleteDryRun))
		})
		t.Run("binds itself in an earlier requests namespace", func(t *testing.T) {
			// A namespace an earlier requests-namespace setting left behind:
			// its container functions may still run and need the agent.
			_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "old-requests", Labels: map[string]string{witKey: "pod_spec"}}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = agent.RbacV1().RoleBindings("old-requests").Create(ctx,
				namespacedBinding("old-requests", agentSubject()), dryRun())
			allowed(t, err)
		})
		t.Run("may not bind itself in the operator namespace", func(t *testing.T) {
			_, err := agent.RbacV1().RoleBindings(operatorNS).Create(ctx,
				namespacedBinding(operatorNS, agentSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind itself in an unowned namespace", func(t *testing.T) {
			_, err := agent.RbacV1().RoleBindings("kube-system").Create(ctx,
				namespacedBinding("kube-system", agentSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind nvca-namespaced to anyone else", func(t *testing.T) {
			rb := namespacedBinding(fn, agentSubject(),
				rbacv1.Subject{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:authenticated"})
			rb.Name = "widened"
			_, err := agent.RbacV1().RoleBindings(fn).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("binds the instance Role to the instance account", func(t *testing.T) {
			_, err := agent.RbacV1().Roles(fn).Create(ctx, &rbacv1.Role{
				ObjectMeta: metav1.ObjectMeta{Name: instanceSA},
				Rules: []rbacv1.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "create"}},
					{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"rolebindings"}, Verbs: []string{"create"}},
				},
			}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = agent.CoreV1().ServiceAccounts(fn).Create(ctx,
				&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: instanceSA}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = agent.RbacV1().RoleBindings(fn).Create(ctx, instanceBinding(fn, instanceSA), metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("may not bind the instance Role to the default account", func(t *testing.T) {
			rb := instanceBinding(fn, "default")
			rb.Name = "to-default"
			_, err := agent.RbacV1().RoleBindings(fn).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("deletes the validator reset request", func(t *testing.T) {
			_, err := b.admin.CoreV1().ConfigMaps(operatorNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster-validator-metrics-reset"}}, metav1.CreateOptions{})
			allowed(t, err)
			waitFor(t, func() error {
				return agent.CoreV1().ConfigMaps(operatorNS).Delete(ctx, "cluster-validator-metrics-reset", deleteDryRun)
			})
		})
		t.Run("reads Secrets in the operator namespace", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := agent.CoreV1().Secrets(operatorNS).List(ctx, metav1.ListOptions{})
				return err
			})
		})
		t.Run("may not write anything else in the operator namespace", func(t *testing.T) {
			_, err := agent.CoreV1().ConfigMaps(operatorNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "x"}}, dryRun())
			denied(t, err)
		})
		t.Run("may not write in an unowned namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Secrets("kube-system").Create(ctx, secret("x"), dryRun())
			denied(t, err)
			_, err = agent.CoreV1().Pods("kube-system").Create(ctx, pod("p"), dryRun())
			denied(t, err)
		})
		t.Run("may not read Secrets in an unowned namespace", func(t *testing.T) {
			_, err := agent.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{})
			denied(t, err)
		})
	})

	t.Run("instance account", func(t *testing.T) {
		inst := b.as(saUser(fn, instanceSA))
		t.Run("binds its Role within its namespace", func(t *testing.T) {
			rb := instanceBinding(fn, "default")
			rb.Name = "instance-to-default"
			waitFor(t, func() error {
				_, err := inst.RbacV1().RoleBindings(fn).Create(ctx, rb, dryRun())
				return err
			})
		})
	})

	t.Run("operator", func(t *testing.T) {
		t.Run("may not bind nvca-namespaced in its own namespace", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx,
				namespacedBinding(operatorNS, agentSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind nvca-namespaced in an unowned namespace", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings("kube-system").Create(ctx,
				namespacedBinding("kube-system", agentSubject(), operatorSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind nvca-namespaced to another subject", func(t *testing.T) {
			rb := namespacedBinding(systemNS, agentSubject(),
				rbacv1.Subject{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:serviceaccounts"})
			rb.Name = "widened"
			_, err := operator.RbacV1().RoleBindings(systemNS).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("marks a system namespace that exists", func(t *testing.T) {
			_, err := b.admin.CoreV1().Namespaces().Create(ctx,
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "precreated"}}, metav1.CreateOptions{})
			allowed(t, err)
			allowed(t, patchLabels(b, operator, "precreated", systemLabels()))
		})
		t.Run("may not mark a namespace Kubernetes reserves", func(t *testing.T) {
			deniedByGuard(t, patchLabels(b, operator, "kube-system", systemLabels()))
		})
		t.Run("updates the agent's read access in its namespace", func(t *testing.T) {
			rb, err := b.admin.RbacV1().RoleBindings(operatorNS).Get(ctx, agentRole+"-read", metav1.GetOptions{})
			allowed(t, err)
			_, err = operator.RbacV1().RoleBindings(operatorNS).Update(ctx, rb, updateDryRun)
			allowed(t, err)
		})
		t.Run("may not grant itself read access", func(t *testing.T) {
			rb := clusterRoleBinding(operatorNS, agentRole+"-read", "ClusterRole", operatorSubject())
			rb.Name = "self-read"
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not grant read access outside its namespace", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(systemNS).Create(ctx,
				clusterRoleBinding(systemNS, agentRole+"-read", "ClusterRole", agentSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("grants mirror read access only in the configured mirror source", func(t *testing.T) {
			// The chart's default mirror source is the operator namespace.
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx,
				clusterRoleBinding(operatorNS, agentRole+"-mirror-read", "ClusterRole", agentSubject()), dryRun())
			allowed(t, err)
			_, err = operator.RbacV1().RoleBindings("kube-system").Create(ctx,
				clusterRoleBinding("kube-system", agentRole+"-mirror-read", "ClusterRole", agentSubject()), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("writes the agent's objects in the system namespace", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := operator.CoreV1().ConfigMaps(systemNS).Create(ctx, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "agent-config"}}, dryRun())
				return err
			})
			_, err := operator.CoreV1().Secrets(systemNS).Create(ctx, secret("mirrored"), dryRun())
			allowed(t, err)
		})
		t.Run("validates a custom NetworkPolicy in its own namespace", func(t *testing.T) {
			_, err := operator.NetworkingV1().NetworkPolicies(operatorNS).Create(ctx, &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "custom"}}, dryRun())
			allowed(t, err)
		})
		t.Run("may not write in an unowned namespace", func(t *testing.T) {
			_, err := operator.CoreV1().Secrets("kube-system").Create(ctx, secret("x"), dryRun())
			denied(t, err)
			_, err = operator.NetworkingV1().NetworkPolicies("default").Create(ctx, &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "custom"}}, dryRun())
			denied(t, err)
		})
		t.Run("may not read Secrets outside its namespaces", func(t *testing.T) {
			_, err := operator.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{})
			denied(t, err)
		})
		t.Run("deletes the agent role and binding of an earlier release", func(t *testing.T) {
			_, err := b.admin.RbacV1().ClusterRoles().Create(ctx,
				&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "nvca"}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "nvca"},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "nvca"},
			}, metav1.CreateOptions{})
			allowed(t, err)
			allowed(t, operator.RbacV1().ClusterRoleBindings().Delete(ctx, "nvca", deleteDryRun))
			allowed(t, operator.RbacV1().ClusterRoles().Delete(ctx, "nvca", deleteDryRun))
			denied(t, operator.RbacV1().ClusterRoles().Delete(ctx, agentRole, deleteDryRun))
		})
		t.Run("sets the agent as the subject of its ClusterRoleBindings", func(t *testing.T) {
			for _, suffix := range []string{"", "-nvlink"} {
				crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+suffix, metav1.GetOptions{})
				allowed(t, err)
				crb.Subjects = []rbacv1.Subject{agentSubject()}
				_, err = operator.RbacV1().ClusterRoleBindings().Update(ctx, crb, updateDryRun)
				allowed(t, err)
				crb.Subjects = nil
				_, err = operator.RbacV1().ClusterRoleBindings().Update(ctx, crb, updateDryRun)
				allowed(t, err)
			}
		})
		t.Run("may not bind the agent roles to anyone else", func(t *testing.T) {
			crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+"-provisioning", metav1.GetOptions{})
			allowed(t, err)
			crb.Subjects = []rbacv1.Subject{operatorSubject()}
			_, err = operator.RbacV1().ClusterRoleBindings().Update(ctx, crb, updateDryRun)
			deniedByGuard(t, err)
			crb.Subjects = []rbacv1.Subject{agentSubject(),
				{Kind: rbacv1.ServiceAccountKind, Namespace: "kube-system", Name: "nvca"}}
			_, err = operator.RbacV1().ClusterRoleBindings().Update(ctx, crb, updateDryRun)
			deniedByGuard(t, err)
		})
		t.Run("may not change the rules of its own ClusterRole", func(t *testing.T) {
			cr, err := b.admin.RbacV1().ClusterRoles().Get(ctx, "nvca-operator-helm-nvca-operator", metav1.GetOptions{})
			allowed(t, err)
			_, err = operator.RbacV1().ClusterRoles().Update(ctx, cr, updateDryRun)
			allowed(t, err)
			cr.Rules = append(cr.Rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get"}})
			_, err = operator.RbacV1().ClusterRoles().Update(ctx, cr, updateDryRun)
			deniedByGuard(t, err)
		})
		t.Run("may not change an agent ClusterRole", func(t *testing.T) {
			cr, err := b.admin.RbacV1().ClusterRoles().Get(ctx, agentRole, metav1.GetOptions{})
			allowed(t, err)
			cr.Rules = append(cr.Rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}})
			_, err = operator.RbacV1().ClusterRoles().Update(ctx, cr, updateDryRun)
			denied(t, err)
		})
		t.Run("may not create a ClusterRole or ClusterRoleBinding", func(t *testing.T) {
			_, err := operator.RbacV1().ClusterRoles().Create(ctx,
				&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "nvca"}}, dryRun())
			denied(t, err)
			_, err = operator.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "escalate"},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: agentRole},
				Subjects:   []rbacv1.Subject{operatorSubject()},
			}, dryRun())
			denied(t, err)
		})
		t.Run("may not write another webhook configuration", func(t *testing.T) {
			denied(t, operator.AdmissionregistrationV1().ValidatingWebhookConfigurations().Delete(ctx, "other", deleteDryRun))
		})
		t.Run("deletes NVCA namespaces on uninstall", func(t *testing.T) {
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, systemNS, deleteDryRun))
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, requestsNS, deleteDryRun))
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, "old-requests", deleteDryRun))
			// The model cache namespace, even before the agent marked it.
			_, err := b.admin.CoreV1().Namespaces().Patch(ctx, modelCacheNS, types.JSONPatchType,
				[]byte(`[{"op":"remove","path":"/metadata/labels"}]`), metav1.PatchOptions{})
			allowed(t, err)
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, modelCacheNS, deleteDryRun))
		})
		t.Run("may not delete another namespace", func(t *testing.T) {
			deniedByGuard(t, operator.CoreV1().Namespaces().Delete(ctx, "precreated", deleteDryRun))
		})
		t.Run("may not write cluster RBAC as the agent", func(t *testing.T) {
			crb, err := b.admin.RbacV1().ClusterRoleBindings().Get(ctx, agentRole+"-nvlink", metav1.GetOptions{})
			allowed(t, err)
			crb.Subjects = []rbacv1.Subject{agentSubject()}
			_, err = agent.RbacV1().ClusterRoleBindings().Update(ctx, crb, updateDryRun)
			denied(t, err)
		})
		t.Run("may not write admission policies", func(t *testing.T) {
			denied(t, operator.AdmissionregistrationV1().ValidatingAdmissionPolicies().Delete(ctx, guardName, deleteDryRun))
		})
	})
}

func clusterRoleBinding(ns, role, kind string, subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role, Namespace: ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: kind, Name: role},
		Subjects:   subjects,
	}
}

func namespacedBinding(ns string, subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: namespaced, Namespace: ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: namespaced},
		Subjects:   subjects,
	}
}

func instanceBinding(ns, account string) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: instanceSA, Namespace: ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: instanceSA},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: account, Namespace: ns}},
	}
}

func secret(name string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name}, Type: corev1.SecretTypeOpaque}
}

func patchLabels(b *boundary, c kubernetes.Interface, ns string, labels map[string]string) error {
	patch, err := yaml.Marshal(map[string]any{"metadata": map[string]any{"labels": labels}})
	if err != nil {
		return err
	}
	body, err := yaml.YAMLToJSON(patch)
	if err != nil {
		return err
	}
	_, err = c.CoreV1().Namespaces().Patch(b.ctx, ns, types.MergePatchType, body,
		metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
	return err
}

// waitFor retries an allowed request while the RBAC cache catches up with a
// binding just created, then requires it to succeed.
func waitFor(t *testing.T, try func() error) {
	t.Helper()
	var last error
	_ = wait.PollUntilContextTimeout(t.Context(), 200*time.Millisecond, 15*time.Second, true,
		func(context.Context) (bool, error) {
			last = try()
			return last == nil, nil
		})
	allowed(t, last)
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// patchLabelsLive is patchLabels without dry run.
func patchLabelsLive(b *boundary, c kubernetes.Interface, ns string, labels map[string]string) error {
	patch, err := yaml.Marshal(map[string]any{"metadata": map[string]any{"labels": labels}})
	if err != nil {
		return err
	}
	body, err := yaml.YAMLToJSON(patch)
	if err != nil {
		return err
	}
	_, err = c.CoreV1().Namespaces().Patch(b.ctx, ns, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// impersonateReview asks whether the agent may impersonate a ServiceAccount.
func impersonateReview(ns, name string) *authorizationv1.SubjectAccessReview {
	return &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		User:   agentUser(),
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + systemNS, "system:authenticated"},
		ResourceAttributes: &authorizationv1.ResourceAttributes{
			Namespace: ns, Verb: "impersonate", Resource: "serviceaccounts", Name: name,
		},
	}}
}
