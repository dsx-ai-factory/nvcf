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

package operator

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	nvcaenvtest "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/envtest"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
)

// The agent binds itself in the model cache namespace while it starts, before
// the Helm chart webhook it serves can answer. With failurePolicy Fail, that
// request must not reach the webhook, or the agent can never start. Every
// other RoleBinding must still reach it. The operator binding the agent in
// a namespace that exists, during an upgrade, is exempt in the same way.
func TestHelmChartWebhookExemptsOnlyAgentNamespaceAccess(t *testing.T) {
	env := nvcaenvtest.StartPolicyEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	admin := env.Client
	const ns = "nvca-modelcache-init"
	for _, n := range []*corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: DefaultNVCASystemNamespace}},
		{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{
			"nvca.nvcf.nvidia.io/workload-instance-type": "miniservice"}}},
	} {
		_, err := admin.CoreV1().Namespaces().Create(ctx, n, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	// A webhook nobody serves, as when the agent pod is not ready yet.
	_, err := admin.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx,
		&admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "nvca"},
			Webhooks: []admissionregistrationv1.ValidatingWebhook{{
				Name:                    "validate-helm-charts.nvca.nvcf.nvidia.io",
				AdmissionReviewVersions: []string{"v1"},
				FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
				SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"nvca.nvcf.nvidia.io/workload-instance-type": "miniservice"}},
				MatchConditions: []admissionregistrationv1.MatchCondition{
					agentNamespaceAccessExemption(DefaultNVCASystemNamespace, testOperatorUsername)},
				ClientConfig: admissionregistrationv1.WebhookClientConfig{
					URL: ptr.To("https://127.0.0.1:1/validate")},
				Rules: []admissionregistrationv1.RuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule: admissionregistrationv1.Rule{APIGroups: []string{"rbac.authorization.k8s.io"},
						APIVersions: []string{"v1"}, Resources: []string{"rolebindings"},
						Scope: ptr.To(admissionregistrationv1.NamespacedScope)},
				}},
			}},
		}, metav1.CreateOptions{})
	require.NoError(t, err)

	as := func(user string) kubernetes.Interface {
		cfg := rest.CopyConfig(env.Config)
		cfg.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:masters"}}
		c, err := kubernetes.NewForConfig(cfg)
		require.NoError(t, err)
		return c
	}
	binding := func(name string) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: DefaultNVCASystemNamespace,
				Name: "nvca"}},
		}
	}
	dry := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
	agent := as("system:serviceaccount:" + DefaultNVCASystemNamespace + ":nvca")
	reachedWebhook := func(err error) bool { return err != nil && strings.Contains(err.Error(), "failed calling webhook") }

	// The webhook configuration can take a moment to load; the agent's other
	// RoleBindings must reach it first.
	var err2 error
	require.Eventually(t, func() bool {
		_, err2 = agent.RbacV1().RoleBindings(ns).Create(ctx, binding("instance"), dry)
		return reachedWebhook(err2)
	}, 30*time.Second, 200*time.Millisecond, "other agent RoleBindings must still reach the webhook: %v", err2)

	_, err = agent.RbacV1().RoleBindings(ns).Create(ctx, binding(k8sutil.NamespacedRoleBindingName), dry)
	require.NoError(t, err, "the agent's own access binding must not wait for the webhook")

	_, err = as(testOperatorUsername).RbacV1().RoleBindings(ns).Create(ctx, binding(k8sutil.NamespacedRoleBindingName), dry)
	require.NoError(t, err, "the operator binding the agent during an upgrade must not wait for the webhook")

	other := as("system:serviceaccount:" + ns + ":miniservice-instance-permissions")
	_, err = other.RbacV1().RoleBindings(ns).Create(ctx, binding(k8sutil.NamespacedRoleBindingName), dry)
	require.True(t, reachedWebhook(err), "the same binding by anyone else must reach the webhook: %v", err)
}
