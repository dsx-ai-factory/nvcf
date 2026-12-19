/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package rbacpolicy

import (
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// TestCustomNamespaces covers an NVCFBackend that names its own system and
// requests namespaces, which earlier releases supported. The operator may
// create those namespaces with their markers, keep managing ones an earlier
// release marked, or adopt ones created beforehand, except the Kubernetes
// namespaces and its own. The agent of a custom system namespace is guarded
// like the default one and may not make another namespace NVCA's.
func TestCustomNamespaces(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	operator := b.as(operatorUser())
	const (
		customSystem   = "team-system"
		customRequests = "team-requests"
		upgradedSystem = "old-system"
		unmarked       = "team-other"
		fn             = "sr-custom"
	)
	customAgent := b.as(saUser(customSystem, "nvca"))
	customAgentSubject := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: customSystem, Name: "nvca"}

	_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: unmarked}},
		metav1.CreateOptions{})
	allowed(t, err)
	// A system namespace an earlier release created and labelled.
	_, err = b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: upgradedSystem, Labels: systemNSLabels()}}, metav1.CreateOptions{})
	allowed(t, err)

	t.Run("operator", func(t *testing.T) {
		t.Run("creates a custom system namespace with its marker", func(t *testing.T) {
			_, err := operator.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: customSystem, Labels: systemNSLabels()}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = b.admin.CoreV1().ServiceAccounts(customSystem).Create(ctx,
				&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "nvca"}}, metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("creates a custom requests namespace with its marker", func(t *testing.T) {
			_, err := operator.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: customRequests, Labels: map[string]string{witKey: "pod_spec", "app.kubernetes.io/managed-by": "nvca"}}},
				metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("keeps managing a system namespace an earlier release marked", func(t *testing.T) {
			allowed(t, patchLabels(b, operator, upgradedSystem, map[string]string{"example.com/touched": "yes"}))
		})
		t.Run("may not create an unmarked namespace", func(t *testing.T) {
			_, err := operator.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "team-new"}}, dryRun())
			deniedByGuard(t, err)
		})
		// A namespace created beforehand, for example by GitOps, is adopted as
		// earlier releases did. Adoption is authority the operator keeps.
		t.Run("adopts a pre-created namespace as a system namespace", func(t *testing.T) {
			allowed(t, patchLabels(b, operator, unmarked, systemNSLabels()))
		})
		t.Run("adopts a pre-created namespace as a requests namespace", func(t *testing.T) {
			allowed(t, patchLabels(b, operator, unmarked, map[string]string{witKey: "pod_spec"}))
		})
		for _, ns := range []string{"kube-system", "kube-public", "default", operatorNS} {
			t.Run("may not adopt "+ns, func(t *testing.T) {
				deniedByGuard(t, patchLabels(b, operator, ns, systemNSLabels()))
				deniedByGuard(t, patchLabels(b, operator, ns, map[string]string{witKey: "pod_spec"}))
			})
		}
		t.Run("binds the agent in a namespace it adopted", func(t *testing.T) {
			_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "gitops-requests"}}, metav1.CreateOptions{})
			allowed(t, err)
			allowed(t, patchLabelsLive(b, operator, "gitops-requests", map[string]string{witKey: "pod_spec"}))
			_, err = operator.RbacV1().RoleBindings("gitops-requests").Create(ctx,
				namespacedBinding("gitops-requests", customAgentSubject, operatorSubject()), dryRun())
			allowed(t, err)
		})
		t.Run("binds the agent and itself in the custom namespaces", func(t *testing.T) {
			for _, ns := range []string{customSystem, customRequests} {
				_, err := operator.RbacV1().RoleBindings(ns).Create(ctx,
					namespacedBinding(ns, customAgentSubject, operatorSubject()), metav1.CreateOptions{})
				allowed(t, err)
			}
		})
		t.Run("may not treat a function namespace with the app labels as a system namespace", func(t *testing.T) {
			labels := systemNSLabels()
			labels[witKey] = "miniservice"
			_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "sr-applabels", Labels: labels}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = operator.RbacV1().RoleBindings("sr-applabels").Create(ctx,
				namespacedBinding("sr-applabels", customAgentSubject, operatorSubject()), dryRun())
			deniedByGuard(t, err)
			// Without that binding, RBAC refuses the operator here too.
			_, err = operator.CoreV1().ConfigMaps("sr-applabels").Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "x"}}, dryRun())
			denied(t, err)
		})
		t.Run("may not bind in an unmarked namespace", func(t *testing.T) {
			_, err := b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "team-untouched"}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = operator.RbacV1().RoleBindings("team-untouched").Create(ctx,
				namespacedBinding("team-untouched", customAgentSubject, operatorSubject()), dryRun())
			deniedByGuard(t, err)
		})
		// After the system namespace moves, the operator drops the earlier
		// agent from a binding that also names others: existing subjects may
		// stay, but nothing new beyond the agent and itself may be added.
		t.Run("removes an earlier agent from a binding that names others", func(t *testing.T) {
			helper := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: customRequests, Name: "nvca-helper"}
			old := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: upgradedSystem, Name: "nvca"}
			rb := namespacedBinding(customRequests, old, operatorSubject(), helper)
			rb.Name = "mixed"
			_, err := b.admin.RbacV1().RoleBindings(customRequests).Create(ctx, rb, metav1.CreateOptions{})
			allowed(t, err)
			live, err := b.admin.RbacV1().RoleBindings(customRequests).Get(ctx, "mixed", metav1.GetOptions{})
			allowed(t, err)
			live.Subjects = []rbacv1.Subject{customAgentSubject, operatorSubject(), helper}
			live.Annotations = map[string]string{"nvca.nvcf.nvidia.io/pending-requests-access": "created"}
			_, err = operator.RbacV1().RoleBindings(customRequests).Update(ctx, live, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			allowed(t, err)

			live, err = b.admin.RbacV1().RoleBindings(customRequests).Get(ctx, "mixed", metav1.GetOptions{})
			allowed(t, err)
			live.Subjects = append(live.Subjects, rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: customRequests,
				Name: "default"})
			_, err = operator.RbacV1().RoleBindings(customRequests).Update(ctx, live, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			deniedByGuard(t, err)
		})
		t.Run("may not bind nvca-namespaced to another account", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(customSystem).Create(ctx, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "other"},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: namespaced},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: customSystem, Name: "default"}},
			}, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("binds the agent role to the custom agent", func(t *testing.T) {
			crb := agentClusterRoleBinding(customAgentSubject)
			crb.Name = "nvca"
			_, err := operator.RbacV1().ClusterRoleBindings().Update(ctx, withResourceVersion(b, crb),
				metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			allowed(t, err)
		})
		t.Run("may not bind the agent role to an account outside a system namespace", func(t *testing.T) {
			crb := agentClusterRoleBinding(rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: unmarked, Name: "nvca"})
			crb.Name = "nvca"
			_, err := operator.RbacV1().ClusterRoleBindings().Update(ctx, withResourceVersion(b, crb),
				metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			deniedByGuard(t, err)
		})
		t.Run("registers the webhook of the custom agent", func(t *testing.T) {
			wh := agentWebhook()
			wh.Webhooks[0].ClientConfig.Service.Namespace = customSystem
			_, err := operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, wh, dryRun())
			allowed(t, err)
		})
		t.Run("may not send webhook calls to a Service in an unmarked namespace", func(t *testing.T) {
			wh := agentWebhook()
			wh.Webhooks[0].ClientConfig.Service.Namespace = unmarked
			_, err := operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, wh, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("gives the custom agent read access to the operator namespace", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx, agentSystemBinding(customAgentSubject), dryRun())
			allowed(t, err)
		})
		t.Run("may not give that read access to another account", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx, agentSystemBinding(
				rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: customSystem, Name: "default"}), dryRun())
			deniedByGuard(t, err)
		})
		// The agent mirrors Secrets from a namespace the NVCFBackend may name;
		// the operator binds the Secret-read ClusterRole for it there.
		mirror := func(ns string, subject rbacv1.Subject, role string) *rbacv1.RoleBinding {
			return &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: operatorSA + "-agent-mirror", Namespace: ns},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
				Subjects:   []rbacv1.Subject{subject},
			}
		}
		mirrorRole := operatorSA + "-agent-mirror-read"
		t.Run("gives the agent Secret reads in the mirror source namespace", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(unmarked).Create(ctx, mirror(unmarked, customAgentSubject, mirrorRole), dryRun())
			allowed(t, err)
		})
		t.Run("may not give mirror reads in kube-system", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings("kube-system").Create(ctx,
				mirror("kube-system", customAgentSubject, mirrorRole), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not give mirror reads to another account", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(unmarked).Create(ctx, mirror(unmarked,
				rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: unmarked, Name: "default"}, mirrorRole), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind another ClusterRole as the mirror binding", func(t *testing.T) {
			_, err := operator.RbacV1().RoleBindings(unmarked).Create(ctx,
				mirror(unmarked, customAgentSubject, namespaced), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind another Role in the operator namespace", func(t *testing.T) {
			rb := agentSystemBinding(customAgentSubject)
			rb.RoleRef.Name = operatorSA + "-operator"
			_, err := operator.RbacV1().RoleBindings(operatorNS).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
	})

	t.Run("custom agent", func(t *testing.T) {
		_, err := b.admin.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "nvca-custom"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "nvca"},
			Subjects:   []rbacv1.Subject{customAgentSubject},
		}, metav1.CreateOptions{})
		allowed(t, err)
		waitFor(t, func() error {
			_, err := customAgent.CoreV1().Secrets(customSystem).Create(ctx, secret("ready"), dryRun())
			return err
		})

		t.Run("creates a function namespace and binds itself there", func(t *testing.T) {
			_, err := customAgent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
			allowed(t, err)
			_, err = customAgent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, customAgentSubject),
				metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("binds itself in the custom requests namespace", func(t *testing.T) {
			rb := namespacedBinding(customRequests, customAgentSubject)
			rb.Name += "-agent"
			_, err := customAgent.RbacV1().RoleBindings(customRequests).Create(ctx, rb, dryRun())
			allowed(t, err)
		})
		t.Run("may not bind itself in an unmarked namespace", func(t *testing.T) {
			_, err := customAgent.RbacV1().RoleBindings(unmarked).Create(ctx,
				namespacedBinding(unmarked, customAgentSubject), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not bind the default agent", func(t *testing.T) {
			rb := namespacedBinding(fn, agentSubject())
			rb.Name += "-default"
			_, err := customAgent.RbacV1().RoleBindings(fn).Create(ctx, rb, dryRun())
			deniedByGuard(t, err)
		})
		// The agent puts the operator's app labels on every workload namespace
		// it creates (the agent config's namespace labels), with a workload
		// type, which keeps such a namespace from counting as a system one.
		t.Run("creates a function namespace with the labels it sets", func(t *testing.T) {
			labels := systemNSLabels()
			labels[witKey] = "miniservice"
			_, err := customAgent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "sr-labelled", Labels: labels}}, metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("may not create a system namespace", func(t *testing.T) {
			_, err := customAgent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: "sr-system", Labels: systemNSLabels()}}, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not write in the default agent's system namespace", func(t *testing.T) {
			_, err := customAgent.CoreV1().ConfigMaps(systemNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "x"}}, dryRun())
			denied(t, err)
		})
	})
}

func agentSystemBinding(subject rbacv1.Subject) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: operatorSA + "-agent-system", Namespace: operatorNS},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: operatorSA + "-agent"},
		Subjects:   []rbacv1.Subject{subject},
	}
}

// withResourceVersion copies the live object's resourceVersion onto crb, so
// an update reaches admission.
func withResourceVersion(b *boundary, crb *rbacv1.ClusterRoleBinding) *rbacv1.ClusterRoleBinding {
	live, err := b.admin.RbacV1().ClusterRoleBindings().Get(b.ctx, crb.Name, metav1.GetOptions{})
	b.must(err)
	crb.ResourceVersion = live.ResourceVersion
	return crb
}

// patchLabelsLive is patchLabels without dry run, for a sequence that needs
// the labels in place.
func patchLabelsLive(b *boundary, c kubernetes.Interface, ns string, labels map[string]string) error {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": labels}})
	if err != nil {
		return err
	}
	_, err = c.CoreV1().Namespaces().Patch(b.ctx, ns, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}
