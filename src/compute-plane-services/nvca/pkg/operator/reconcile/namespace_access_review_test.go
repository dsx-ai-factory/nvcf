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
	appsv1 "k8s.io/api/apps/v1"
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

	// bind counts only on the ClusterRole: the same rule on a namespaced Role,
	// or outside the RBAC group, leaves the role incomplete.
	for name, bind := range map[string]rbacv1.PolicyRule{
		"on a Role": {APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName}, Verbs: []string{"bind"}},
		"outside the RBAC group": {APIGroups: []string{""}, Resources: []string{"clusterroles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName}, Verbs: []string{"bind"}},
	} {
		t.Run("bind "+name, func(t *testing.T) {
			rules := append(append(append([]rbacv1.PolicyRule{}, base...), full[:2]...), bind)
			assert.False(t, hasNamespaceProvisioning(rules))
		})
	}

	// Withdrawing a rule that mixes provisioning with other access keeps the
	// other access.
	mixed := []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get", "patch"}},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName, "view"}, Verbs: []string{"bind", "get"}},
	}
	assert.Equal(t, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get"}},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName}, Verbs: []string{"get"}},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{"view"}, Verbs: []string{"bind", "get"}},
	}, withoutNamespaceProvisioning(mixed))
	assert.Equal(t, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"patch"}},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName}, Verbs: []string{"bind"}},
	}, provisioningRulesOf(mixed))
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
	bootstrapped, withdrawnFirst := false, false
	clientset.PrependReactor("get", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
		// The bootstrap starts here: provisioning must be gone already.
		bootstrapped = true
		obj, err := clientset.Tracker().Get(rbacv1.SchemeGroupVersion.WithResource("clusterroles"), "", nvcaoptypes.NVCAModuleName)
		withdrawnFirst = err == nil && !hasAnyNamespaceProvisioning(obj.(*rbacv1.ClusterRole).Rules)
		return true, nil, k8serrors.NewForbidden(corev1.Resource("namespaces"), "nvca-system", fmt.Errorf("denied"))
	})
	require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
	assert.True(t, bootstrapped, "the bootstrap must still run after the withdrawal")
	assert.True(t, withdrawnFirst, "provisioning must be withdrawn before the bootstrap")
	rules := agentClusterRole(t, clientset).Rules
	assert.False(t, hasAnyNamespaceProvisioning(rules), "provisioning kept after a failed bootstrap: %v", rules)
	assert.Len(t, rules, 1, "the agent's other rules must stay")
}

// A transient error reading the guard during a rollout keeps the agent's
// provisioning permissions exactly as they are: full, partial, or none.
func TestSetupNVCARBACKeepsProvisioningOnTransientGuardError(t *testing.T) {
	full := namespaceProvisioningRules()
	for name, live := range map[string][]rbacv1.PolicyRule{
		"full":                        full,
		"none":                        nil,
		"namespace writes only":       full[:1],
		"part of the namespace verbs": {{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"patch"}}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := newTestContext()
			bc, clientset := newGuardCache(t, provisionedAgentRole(live...))
			clientset.PrependReactor("get", "validatingadmissionpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewServerTimeout(corev1.Resource("validatingadmissionpolicies"), "get", 1)
			})
			require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))
			assert.ElementsMatch(t, provisioningRulesOf(live), provisioningRulesOf(agentClusterRole(t, clientset).Rules))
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

// A requests namespace the operator could not prepare keeps no access this
// setup added: a binding it created is removed, or the subjects it added to an
// existing binding, even when a transient failure came first. Access that
// existed before is kept, a transient failure keeps the grant for the retry,
// and a setup that succeeds clears the record.
func TestSetupRequestsNamespaceRollsBackItsGrant(t *testing.T) {
	const ns = "team-requests"
	forbidden := k8serrors.NewForbidden(corev1.Resource("serviceaccounts"), "default", fmt.Errorf("denied"))
	transient := k8serrors.NewServerTimeout(corev1.Resource("serviceaccounts"), "create", 1)
	operator := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}
	agent := k8sutil.AgentSubject(DefaultNVCASystemNamespace)
	other := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: ns, Name: "team-bot"}
	earlierAgent := k8sutil.AgentSubject("old-system")
	binding := func(subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: k8sutil.NamespacedRoleBindingName, Namespace: ns},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
			Subjects:   subjects,
		}
	}
	// run sets up the namespace once per answer: nil lets the ServiceAccount
	// write succeed, an error fails it.
	// race makes the setup's own create of the binding lose to one another
	// actor creates at that moment.
	var race *rbacv1.RoleBinding
	// failIdentity makes the operator's identity lookup fail from its nth call
	// within one setup, so the grant itself fails after the record is written.
	failIdentity := 0
	// prepare, when set, adds reactors to the clientset before any attempt;
	// backend, when set, gives the NVCFBackend of each attempt; outcome, when
	// set, checks each attempt's result instead of the default checks.
	var prepare func(c *fake.Clientset)
	var backend func(attempt int) *nvidiaiov1.NVCFBackend
	var outcome func(t *testing.T, attempt int, err error)
	reset := func(t *testing.T) {
		t.Cleanup(func() { race, failIdentity, prepare, backend, outcome = nil, 0, nil, nil, nil })
	}
	run := func(t *testing.T, pre *rbacv1.RoleBinding, answers ...error) (*rbacv1.RoleBinding, error) {
		t.Helper()
		ctx := newTestContext()
		var objs []runtime.Object
		if pre != nil {
			objs = append(objs, pre)
		}
		bc, c := newGuardCache(t, objs...)
		var answer error
		c.PrependReactor("*", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetNamespace() != ns || a.GetVerb() == "get" || answer == nil {
				return false, nil, nil
			}
			return true, nil, answer
		})
		c.PrependReactor("create", "rolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if race == nil || a.GetNamespace() != ns {
				return false, nil, nil
			}
			theirs := race
			race = nil
			if err := c.Tracker().Add(theirs); err != nil {
				return true, nil, err
			}
			return true, nil, k8serrors.NewAlreadyExists(rbacv1.Resource("rolebindings"), theirs.Name)
		})
		lookups := 0
		c.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
			lookups++
			if failIdentity > 0 && lookups >= failIdentity {
				return true, nil, forbidden
			}
			return false, nil, nil
		})
		if prepare != nil {
			prepare(c)
		}
		for i, a := range answers {
			answer, lookups = a, 0
			nb := k8sBackend()
			if backend != nil {
				nb = backend(i)
			}
			// Every attempt must end the way its injected failure says, so a
			// case cannot pass by failing early for another reason.
			err := bc.setupRequestsNamespace(ctx, nb, ns)
			switch {
			case outcome != nil:
				outcome(t, i, err)
			case failIdentity > 0:
				require.ErrorContains(t, err, "look up operator identity", "attempt %d", i)
				require.False(t, k8sutil.IsTransientK8sError(err))
			case a == nil:
				require.NoError(t, err, "attempt %d", i)
			default:
				require.ErrorContains(t, err, "ServiceAccount", "attempt %d", i)
				require.Equal(t, k8sutil.IsTransientK8sError(a), k8sutil.IsTransientK8sError(err), "attempt %d: %v", i, err)
			}
		}
		rb, err := c.RbacV1().RoleBindings(ns).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		return rb, err
	}
	gone := func(t *testing.T, err error) {
		t.Helper()
		assert.True(t, k8serrors.IsNotFound(err), "binding kept: %v", err)
	}

	t.Run("a permanent failure removes a binding it created", func(t *testing.T) {
		_, err := run(t, nil, forbidden)
		gone(t, err)
	})
	t.Run("a transient failure then a permanent one removes it", func(t *testing.T) {
		_, err := run(t, nil, transient, forbidden)
		gone(t, err)
	})
	t.Run("a transient failure keeps the grant for the retry", func(t *testing.T) {
		rb, err := run(t, nil, transient)
		require.NoError(t, err)
		assert.Contains(t, rb.Subjects, agent)
	})
	t.Run("a setup that succeeds keeps the grant and clears the record", func(t *testing.T) {
		rb, err := run(t, nil, transient, nil)
		require.NoError(t, err)
		assert.Contains(t, rb.Subjects, agent)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
		rb, err = run(t, rb.DeepCopy(), forbidden)
		require.NoError(t, err, "an accepted grant must survive a later failure")
		assert.Contains(t, rb.Subjects, agent)
	})
	t.Run("a permanent failure removes the subjects it added to an existing binding", func(t *testing.T) {
		rb, err := run(t, binding(other), forbidden)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a transient failure then a permanent one restores an existing binding", func(t *testing.T) {
		rb, err := run(t, binding(other), transient, forbidden)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
	})
	t.Run("a retry keeps the record of an earlier attempt", func(t *testing.T) {
		// An earlier attempt created the binding; a subject has gone missing
		// since. The retry must not replace that record with a narrower one.
		pre := binding(agent)
		pre.Annotations = map[string]string{pendingRequestsAccessAnnotation: pendingRequestsAccess{Created: true}.encode()}
		_, err := run(t, pre, forbidden)
		gone(t, err)
	})
	t.Run("a failed grant removes a binding it created", func(t *testing.T) {
		// The second identity lookup is the grant's own, after the binding
		// was created.
		reset(t)
		failIdentity = 2
		_, err := run(t, nil, nil)
		gone(t, err)
	})
	t.Run("a failed grant removes the subjects it added to an existing binding", func(t *testing.T) {
		reset(t)
		failIdentity = 2
		rb, err := run(t, binding(other), nil)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a failure restores an earlier agent the setup replaced", func(t *testing.T) {
		rb, err := run(t, binding(earlierAgent, operator, other), forbidden)
		require.NoError(t, err)
		assert.ElementsMatch(t, []rbacv1.Subject{earlierAgent, operator, other}, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a transient failure then a permanent one restores an earlier agent", func(t *testing.T) {
		rb, err := run(t, binding(earlierAgent, operator), transient, forbidden)
		require.NoError(t, err)
		assert.ElementsMatch(t, []rbacv1.Subject{earlierAgent, operator}, rb.Subjects)
	})
	t.Run("a setup that succeeds replaces an earlier agent", func(t *testing.T) {
		rb, err := run(t, binding(earlierAgent, operator), nil)
		require.NoError(t, err)
		assert.ElementsMatch(t, []rbacv1.Subject{agent, operator}, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a binding another actor creates during setup is restored on failure", func(t *testing.T) {
		reset(t)
		race = binding(other)
		rb, err := run(t, nil, forbidden)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a retry for a changed system namespace records the new agent", func(t *testing.T) {
		// The first attempt records its grant for the old agent and fails
		// transiently; the system namespace changes before the retry, which
		// fails for good. Neither agent may keep the grant.
		reset(t)
		backend = func(attempt int) *nvidiaiov1.NVCFBackend {
			nb := k8sBackend()
			if attempt == 0 {
				nb.Spec.ClusterConfig.SystemNamespace = "old-system"
			}
			return nb
		}
		rb, err := run(t, binding(other), transient, forbidden)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
	})
	t.Run("an existing binding left with no subjects stays", func(t *testing.T) {
		rb, err := run(t, binding(), forbidden)
		require.NoError(t, err, "a binding that existed before the setup must not be deleted")
		assert.Empty(t, rb.Subjects)
		assert.NotContains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a rollback keeps a binding that replaced the one it read", func(t *testing.T) {
		// Another actor replaces the binding while the rollback deletes it;
		// the precondition fails and the replacement, which carries no
		// record, is kept.
		reset(t)
		prepare = func(c *fake.Clientset) {
			c.PrependReactor("delete", "rolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
				del := a.(k8stesting.DeleteActionImpl)
				if del.DeleteOptions.Preconditions == nil || del.DeleteOptions.Preconditions.UID == nil {
					return false, nil, nil
				}
				theirs := binding(other)
				theirs.UID = "replacement"
				if err := c.Tracker().Update(rbacv1.SchemeGroupVersion.WithResource("rolebindings"), theirs, ns); err != nil {
					return true, nil, err
				}
				return true, nil, k8serrors.NewConflict(rbacv1.Resource("rolebindings"), theirs.Name, fmt.Errorf("precondition failed"))
			})
		}
		rb, err := run(t, nil, forbidden)
		require.NoError(t, err)
		assert.Equal(t, []rbacv1.Subject{other}, rb.Subjects)
	})
	t.Run("a namespace failure on a retry rolls back the earlier grant", func(t *testing.T) {
		// The first attempt grants and fails transiently; the retry fails for
		// good before it reaches the grant, while preparing the namespace.
		reset(t)
		attempts := 0
		prepare = func(c *fake.Clientset) {
			c.PrependReactor("*", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if attempts == 0 || a.GetNamespace() != "" || a.(interface{ GetName() string }).GetName() != ns {
					return false, nil, nil
				}
				return true, nil, k8serrors.NewForbidden(corev1.Resource("namespaces"), ns, fmt.Errorf("denied"))
			})
		}
		outcome = func(t *testing.T, attempt int, err error) {
			attempts++
			if attempt == 0 {
				require.True(t, k8sutil.IsTransientK8sError(err), "attempt 0: %v", err)
				return
			}
			require.ErrorContains(t, err, "failed to get namespace")
			require.False(t, k8sutil.IsTransientK8sError(err))
		}
		_, err := run(t, nil, transient, nil)
		gone(t, err)
	})
	t.Run("a failure to clear the record fails the setup and keeps the record", func(t *testing.T) {
		reset(t)
		prepare = func(c *fake.Clientset) {
			c.PrependReactor("update", "rolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
				rb := a.(k8stesting.UpdateAction).GetObject().(*rbacv1.RoleBinding)
				if _, pending := rb.Annotations[pendingRequestsAccessAnnotation]; pending {
					return false, nil, nil
				}
				return true, nil, k8serrors.NewServerTimeout(rbacv1.Resource("rolebindings"), "update", 1)
			})
		}
		outcome = func(t *testing.T, _ int, err error) {
			require.ErrorContains(t, err, "accept access to requests namespace")
			require.True(t, k8sutil.IsTransientK8sError(err), "a retry must finish the setup: %v", err)
		}
		rb, err := run(t, binding(other), nil)
		require.NoError(t, err)
		assert.Contains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("a failed rollback fails the setup so it is retried", func(t *testing.T) {
		reset(t)
		prepare = func(c *fake.Clientset) {
			c.PrependReactor("delete", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewServerTimeout(rbacv1.Resource("rolebindings"), "delete", 1)
			})
		}
		outcome = func(t *testing.T, _ int, err error) {
			require.ErrorContains(t, err, "roll back access to requests namespace")
			require.True(t, k8sutil.IsTransientK8sError(err), "the rollback must be retried: %v", err)
		}
		rb, err := run(t, nil, forbidden)
		require.NoError(t, err, "the grant stays, recorded, until the rollback succeeds")
		assert.Contains(t, rb.Annotations, pendingRequestsAccessAnnotation)
	})
	t.Run("access that existed before is kept", func(t *testing.T) {
		rb, err := run(t, binding(agent, operator, other), forbidden)
		require.NoError(t, err)
		assert.ElementsMatch(t, []rbacv1.Subject{agent, operator, other}, rb.Subjects)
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
	applied := func(nb *nvidiaiov1.NVCFBackend, source string) *nvidiaiov1.NVCFBackend {
		nb.Status.AgentConfig.DeploymentConfig.SecretMirrorSourceNamespace = source                      //nolint:staticcheck
		nb.Status.AgentConfig.DeploymentConfig.SecretMirrorLabelSelector = "nvcf.nvidia.com/mirror=true" //nolint:staticcheck
		return nb
	}
	t.Run("the running agent keeps its source until a rollout applies the new one", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("team-secrets")))
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, applied(backend("other-secrets"), "team-secrets")))
		got := bindings(ctx, t, c)
		assert.Contains(t, got, "team-secrets", "the agent still runs with the earlier source")
		assert.Contains(t, got, "other-secrets")
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, applied(backend("other-secrets"), "other-secrets")))
		got = bindings(ctx, t, c)
		assert.NotContains(t, got, "team-secrets")
		assert.Contains(t, got, "other-secrets")
	})
	t.Run("a stalled agent rollout keeps the earlier source", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("team-secrets")))
		// The Deployment was updated for the new source and the status
		// recorded it, but the old agent pod is still running.
		replicas := int32(1)
		agent := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName, Namespace: DefaultNVCASystemNamespace, Generation: 3},
			Spec:       appsv1.DeploymentSpec{Replicas: &replicas},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1,
				AvailableReplicas: 1},
		}
		_, err := c.AppsV1().Deployments(DefaultNVCASystemNamespace).Create(ctx, agent, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, applied(backend("other-secrets"), "other-secrets")))
		assert.Contains(t, bindings(ctx, t, c), "team-secrets", "an old agent pod still reads the earlier source")

		agent.Status = appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}
		_, err = c.AppsV1().Deployments(DefaultNVCASystemNamespace).UpdateStatus(ctx, agent, metav1.UpdateOptions{})
		require.NoError(t, err)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, applied(backend("other-secrets"), "other-secrets")))
		assert.NotContains(t, bindings(ctx, t, c), "team-secrets")
	})
	t.Run("an unreadable agent rollout keeps the earlier source", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("team-secrets")))
		c.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewServerTimeout(appsv1.Resource("deployments"), "get", 1)
		})
		require.Error(t, bc.ensureAgentMirrorAccess(ctx, applied(backend("other-secrets"), "other-secrets")))
		assert.Contains(t, bindings(ctx, t, c), "team-secrets")
	})
	t.Run("a failed grant to the new source keeps the current one", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("team-secrets")))
		c.PrependReactor("create", "rolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewNotFound(corev1.Resource("namespaces"), a.GetNamespace())
		})
		require.Error(t, bc.ensureAgentMirrorAccess(ctx, backend("other-secrets")))
		assert.Contains(t, bindings(ctx, t, c), "team-secrets")
	})
	t.Run("bindings it did not create are left alone", func(t *testing.T) {
		ctx := newTestContext()
		_, c := newBC(t)
		theirs := func(ns string) *rbacv1.RoleBinding {
			return &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
				RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole",
					Name: fullnameWithSuffix(fullname, "agent-mirror-read")},
			}
		}
		for _, ns := range []string{"team-a", "team-secrets"} {
			_, err := c.RbacV1().RoleBindings(ns).Create(ctx, theirs(ns), metav1.CreateOptions{})
			require.NoError(t, err)
		}
		require.NoError(t, bc.ensureAgentMirrorAccess(ctx, backend("")))
		assert.Contains(t, bindings(ctx, t, c), "team-a", "an unmanaged binding with the same name must not be deleted")
		err := bc.ensureAgentMirrorAccess(ctx, backend("team-secrets"))
		require.ErrorContains(t, err, "is not managed by")
		assert.Empty(t, bindings(ctx, t, c)["team-secrets"].Subjects, "an unmanaged binding must not be changed")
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

// A setup whose rollback could not finish leaves its record; when the
// requests namespace then moves elsewhere, the next sync rolls that grant back
// even though no setup runs for the earlier namespace again.
func TestReconcileNamespaceGuardRollsBackAnEarlierRequestsNamespace(t *testing.T) {
	ctx := newTestContext()
	bc, c := newGuardCache(t)
	nb := k8sBackend()
	nb.Spec.ClusterConfig.BackendType = BCPACEBackendType
	nb.Spec.ClusterConfig.RequestsNamespace = "team-b"
	forbidden := k8serrors.NewForbidden(corev1.Resource("serviceaccounts"), "default", fmt.Errorf("denied"))
	c.PrependReactor("*", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != "team-b" || a.GetVerb() == "get" {
			return false, nil, nil
		}
		return true, nil, forbidden
	})
	failDelete := true
	c.PrependReactor("delete", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failDelete {
			return true, nil, k8serrors.NewServerTimeout(rbacv1.Resource("rolebindings"), "delete", 1)
		}
		return false, nil, nil
	})
	err := bc.setupRequestsNamespace(ctx, nb, "team-b")
	require.ErrorContains(t, err, "roll back access to requests namespace team-b")
	rb, err := c.RbacV1().RoleBindings("team-b").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, rb.Annotations, pendingRequestsAccessAnnotation)

	// Untouched by the sweep: the current requests namespace's record, which
	// its own setup settles, and a binding with no record.
	current := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: k8sutil.NamespacedRoleBindingName, Namespace: "team-a",
			Annotations: map[string]string{pendingRequestsAccessAnnotation: pendingRequestsAccess{Created: true}.encode()}},
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
	}
	plain := current.DeepCopy()
	plain.Namespace, plain.Annotations = "sr-1", nil
	for _, b := range []*rbacv1.RoleBinding{current, plain} {
		_, err := c.RbacV1().RoleBindings(b.Namespace).Create(ctx, b, metav1.CreateOptions{})
		require.NoError(t, err)
	}

	failDelete = false
	nb.Spec.ClusterConfig.RequestsNamespace = "team-a"
	require.NoError(t, bc.reconcileNamespaceGuard(ctx, nb))
	_, err = c.RbacV1().RoleBindings("team-b").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	assert.True(t, k8serrors.IsNotFound(err), "the earlier requests namespace keeps its grant: %v", err)
	for _, ns := range []string{"team-a", "sr-1"} {
		_, err := c.RbacV1().RoleBindings(ns).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		assert.NoError(t, err, ns)
	}
}
