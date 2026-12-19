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

package operator

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

// A role keeping only part of the provisioning rules is incomplete: with the
// guard in place it is repaired, and without the guard any part of them is
// withdrawn. The agent's other rules stay.
func TestNamespaceProvisioningFamilies(t *testing.T) {
	full := namespaceProvisioningRules()
	base := []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces", "pods"}, Verbs: []string{"get", "list", "watch"}},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles", "rolebindings"}, Verbs: []string{"get", "list", "watch"}},
	}
	assert.True(t, hasNamespaceProvisioning(append(base, full...)))
	assert.False(t, hasNamespaceProvisioning(base))
	assert.False(t, hasAnyNamespaceProvisioning(base))
	for i := range full {
		partial := append([]rbacv1.PolicyRule{}, base...)
		for j, r := range full {
			if j != i {
				partial = append(partial, r)
			}
		}
		assert.False(t, hasNamespaceProvisioning(partial), "missing family %d still counts as complete", i)
		assert.True(t, hasAnyNamespaceProvisioning(partial))
		assert.Equal(t, base, withoutNamespaceProvisioning(partial))
	}
}

func provisionedAgentRole(rules ...rbacv1.PolicyRule) *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName},
		Rules: append([]rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"},
			Verbs: []string{"get", "list", "watch"}}}, rules...),
	}
}

// With the guard in place, a role missing one provisioning family, for
// example after an edit, gets the full set back.
func TestReconcileNamespaceGuardRepairsPartialProvisioning(t *testing.T) {
	ctx := newTestContext()
	partial := namespaceProvisioningRules()[1:]
	bc, clientset := newGuardCache(t, testNamespaceGuardPolicy(), testNamespaceGuardBinding(), provisionedAgentRole(partial...))
	require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
	assert.True(t, hasNamespaceProvisioning(agentClusterRole(t, clientset).Rules))
}

// A missing guard withdraws provisioning even when the bootstrap that follows
// fails, so a bootstrap error never leaves the grants in place.
func TestReconcileNamespaceGuardWithdrawsBeforeBootstrap(t *testing.T) {
	ctx := newTestContext()
	bc, clientset := newGuardCache(t, provisionedAgentRole(namespaceProvisioningRules()...))
	clientset.PrependReactor("get", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(corev1.Resource("namespaces"), "nvca-system", fmt.Errorf("denied"))
	})
	require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
	rules := agentClusterRole(t, clientset).Rules
	assert.False(t, hasAnyNamespaceProvisioning(rules), "provisioning kept after a failed bootstrap: %v", rules)
	assert.Len(t, rules, 1, "the agent's other rules must stay")
}

// A transient error reading the guard during a rollout keeps the agent's
// provisioning as it is, granted or not.
func TestSetupNVCARBACKeepsProvisioningOnTransientGuardError(t *testing.T) {
	for _, had := range []bool{true, false} {
		t.Run(fmt.Sprintf("had provisioning %v", had), func(t *testing.T) {
			ctx := newTestContext()
			var role *rbacv1.ClusterRole
			if had {
				role = provisionedAgentRole(namespaceProvisioningRules()...)
			} else {
				role = provisionedAgentRole()
			}
			bc, clientset := newGuardCache(t, role)
			clientset.PrependReactor("get", "validatingadmissionpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewServerTimeout(corev1.Resource("validatingadmissionpolicies"), "get", 1)
			})
			require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))
			assert.Equal(t, had, hasNamespaceProvisioning(agentClusterRole(t, clientset).Rules))
		})
	}
}

// Every backend type runs the agent in its system namespace, so a BCP backend
// gets the same bootstrap; only Kubernetes backends get provisioning.
func TestReconcileNamespaceGuardBootstrapsBCPBackends(t *testing.T) {
	ctx := newTestContext()
	bc, clientset := newGuardCache(t)
	nb := k8sBackend()
	nb.Spec.ClusterConfig.BackendType = BCPACEBackendType
	require.NoError(t, bc.reconcileNamespaceGuard(ctx, nb))
	_, err := clientset.CoreV1().Namespaces().Get(ctx, DefaultNVCASystemNamespace, metav1.GetOptions{})
	require.NoError(t, err)
	rb, err := clientset.RbacV1().RoleBindings(DefaultNVCASystemNamespace).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Contains(t, rb.Subjects, k8sutil.AgentSubject(DefaultNVCASystemNamespace))
}

// When the system namespace changes, the agent of the earlier one loses its
// access to the namespaces the operator binds; other subjects stay.
func TestEnsureNamespaceAccessReplacesEarlierAgent(t *testing.T) {
	ctx := context.Background()
	operator := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}
	other := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "team-requests", Name: "nvca-helper"}
	existing := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: k8sutil.NamespacedRoleBindingName, Namespace: "team-requests"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
		Subjects:   []rbacv1.Subject{k8sutil.AgentSubject("old-system"), operator, other},
	}
	bc, clientset := newGuardCache(t, existing)
	nb := k8sBackend()
	nb.Spec.ClusterConfig.SystemNamespace = "new-system"
	require.NoError(t, bc.ensureNamespaceAccess(ctx, nb, "team-requests"))
	rb, err := clientset.RbacV1().RoleBindings("team-requests").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, rb.Subjects, k8sutil.AgentSubject("old-system"))
	assert.Contains(t, rb.Subjects, k8sutil.AgentSubject("new-system"))
	assert.Contains(t, rb.Subjects, other)
	assert.Contains(t, rb.Subjects, rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator",
		Name: "nvca-operator"})
}

// A requests namespace the operator could not prepare keeps no binding the
// operator made for it; a transient failure keeps it for the retry, and a
// binding that was there before stays.
func TestSetupRequestsNamespaceRemovesItsGrantOnFailure(t *testing.T) {
	failSA := func(c *fake.Clientset, err error) {
		c.PrependReactor("*", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetNamespace() != "team-requests" || a.GetVerb() == "get" {
				return false, nil, nil
			}
			return true, nil, err
		})
		c.PrependReactor("get", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetNamespace() != "team-requests" {
				return false, nil, nil
			}
			return true, nil, k8serrors.NewNotFound(corev1.Resource("serviceaccounts"), "default")
		})
	}
	forbidden := k8serrors.NewForbidden(corev1.Resource("serviceaccounts"), "default", fmt.Errorf("denied"))
	transient := k8serrors.NewServerTimeout(corev1.Resource("serviceaccounts"), "create", 1)
	binding := func(ctx context.Context, c *fake.Clientset) error {
		_, err := c.RbacV1().RoleBindings("team-requests").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		return err
	}

	t.Run("a permanent failure removes the new binding", func(t *testing.T) {
		ctx := newTestContext()
		bc, c := newGuardCache(t)
		failSA(c, forbidden)
		require.Error(t, bc.setupRequestsNamespace(ctx, k8sBackend(), "team-requests"))
		assert.True(t, k8serrors.IsNotFound(binding(ctx, c)), "binding kept after a rejected setup")
	})
	t.Run("a transient failure keeps the binding for the retry", func(t *testing.T) {
		ctx := newTestContext()
		bc, c := newGuardCache(t)
		failSA(c, transient)
		require.Error(t, bc.setupRequestsNamespace(ctx, k8sBackend(), "team-requests"))
		require.NoError(t, binding(ctx, c))
	})
	t.Run("a binding that was there before stays", func(t *testing.T) {
		ctx := newTestContext()
		pre := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: k8sutil.NamespacedRoleBindingName, Namespace: "team-requests"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
			Subjects:   []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)},
		}
		bc, c := newGuardCache(t, pre)
		failSA(c, forbidden)
		require.Error(t, bc.setupRequestsNamespace(ctx, k8sBackend(), "team-requests"))
		require.NoError(t, binding(ctx, c))
	})
}

// The agent reads the Secrets it mirrors through a binding the operator keeps
// in the effective mirror source namespace, and moves when the source does.
func TestEnsureAgentMirrorAccess(t *testing.T) {
	const opNS, fullname = "nvca-operator", "nvca-operator-helm-nvca-operator"
	name := fullnameWithSuffix(fullname, "agent-mirror")
	var bc *BackendK8sCache
	// The operator learns the mirror source from its own deployment config
	// (chart values, or an NGC cluster configuration).
	backend := func(source string) *nvidiaiov1.NVCFBackend {
		bc.deploymentConfig.SecretMirrorSourceNamespace = source
		bc.deploymentConfig.SecretMirrorLabelSelector = ""
		if source != "" {
			bc.deploymentConfig.SecretMirrorLabelSelector = "nvcf.nvidia.com/mirror=true"
		}
		return k8sBackend()
	}
	newBC := func(t *testing.T) (*BackendK8sCache, *fake.Clientset) {
		var c *fake.Clientset
		bc, c = newGuardCache(t)
		bc.operatorNamespace, bc.chartFullname = opNS, fullname
		return bc, c
	}
	bindings := func(ctx context.Context, t *testing.T, c *fake.Clientset) map[string]*rbacv1.RoleBinding {
		list, err := c.RbacV1().RoleBindings("").List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		out := map[string]*rbacv1.RoleBinding{}
		for i := range list.Items {
			if list.Items[i].Name == name {
				out[list.Items[i].Namespace] = &list.Items[i]
			}
		}
		return out
	}

	t.Run("binds the source namespace and follows it", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("team-secrets")))
		got := bindings(ctx, t, c)
		require.Contains(t, got, "team-secrets")
		assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole",
			Name: fullnameWithSuffix(fullname, "agent-mirror-read")}, got["team-secrets"].RoleRef)
		assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)}, got["team-secrets"].Subjects)

		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("other-secrets")))
		got = bindings(ctx, t, c)
		assert.NotContains(t, got, "team-secrets")
		assert.Contains(t, got, "other-secrets")

		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("")))
		assert.Empty(t, bindings(ctx, t, c))
	})
	t.Run("the operator namespace needs no binding", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend(opNS)))
		assert.Empty(t, bindings(ctx, t, c))
	})
	t.Run("kube-system is refused", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.ErrorIs(t, bc.ensureAgentMirrorAccess(ctx, backend("kube-system")), errReservedMirrorNamespace)
		assert.Empty(t, bindings(ctx, t, c))
	})
	t.Run("names match the chart's", func(t *testing.T) {
		assert.Equal(t, "nvca-operator-helm-nvca-operator-agent-mirror", name)
		long := fullnameWithSuffix(fmt.Sprintf("%063d", 0), "agent-mirror-read")
		assert.LessOrEqual(t, len(long), 63)
		assert.Contains(t, long, "-agent-mirror-read")
	})
}
