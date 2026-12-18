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
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/internal/kubeclients"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

const (
	testNamespaceGuardName = "nvca-operator-namespace-guard"
	testOperatorUsername   = "system:serviceaccount:nvca-operator:nvca-operator"
)

// TestMain points every BackendK8sCache the tests build at the guard policy
// the fake clientsets hold, and at the namespaces it guards, as the chart does
// for the real operator.
func TestMain(m *testing.M) {
	for name, value := range map[string]string{
		NamespaceGuardEnvVar:           testNamespaceGuardName,
		GuardedSystemNamespaceEnvVar:   DefaultNVCASystemNamespace,
		GuardedRequestsNamespaceEnvVar: DefaultNVCARequestsNamespace,
	} {
		if os.Getenv(name) == "" {
			_ = os.Setenv(name, value)
		}
	}
	os.Exit(m.Run())
}

func testNamespaceGuardPolicy() *admissionregistrationv1.ValidatingAdmissionPolicy {
	fail := admissionregistrationv1.Fail
	return &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: testNamespaceGuardName},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicySpec{FailurePolicy: &fail},
	}
}

func testNamespaceGuardBinding() *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	return &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: testNamespaceGuardName},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        testNamespaceGuardName,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
}

// allowAccessReviews answers the identity and access reviews the fake
// clientset otherwise returns empty: the caller is the operator
// ServiceAccount, and every access check is allowed.
func allowAccessReviews(c *fake.Clientset) {
	c.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authenticationv1.SelfSubjectReview{
			Status: authenticationv1.SelfSubjectReviewStatus{
				UserInfo: authenticationv1.UserInfo{Username: testOperatorUsername},
			},
		}, nil
	})
	c.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authorizationv1.SelfSubjectAccessReview{
			Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true},
		}, nil
	})
	rejectGuardProbe(c, guardRejection(testNamespaceGuardName))
}

// rejectGuardProbe answers the operator's dry-run guard probe with err, as an
// API server running the guard would.
func rejectGuardProbe(c *fake.Clientset, err error) {
	c.PrependReactor("create", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
		create, ok := a.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		ns, ok := create.GetObject().(*corev1.Namespace)
		if !ok || ns.Name != guardProbeNamespace {
			return false, nil, nil
		}
		if err == nil {
			return true, ns, nil
		}
		return true, nil, err
	})
}

func guardRejection(policy string) error {
	return k8serrors.NewForbidden(corev1.Resource("namespaces"), guardProbeNamespace,
		fmt.Errorf("ValidatingAdmissionPolicy '%s' with binding '%s' denied request: The NVCA operator may only "+
			"write the system, requests, and operator namespaces", policy, policy))
}

// The guard counts as enforced only when it rejects the probe itself.
func TestProbeNamespaceGuard(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		answer  error
		wantErr bool
	}{
		{name: "rejected by the guard", answer: guardRejection(testNamespaceGuardName)},
		{name: "allowed", answer: nil, wantErr: true},
		{name: "rejected by another policy", answer: guardRejection("someone-else"), wantErr: true},
		{name: "rejected by RBAC", answer: k8serrors.NewForbidden(corev1.Resource("namespaces"), guardProbeNamespace,
			fmt.Errorf("cannot create resource")), wantErr: true},
		{name: "guard expression failed", answer: k8serrors.NewForbidden(corev1.Resource("namespaces"),
			guardProbeNamespace, fmt.Errorf("ValidatingAdmissionPolicy '%s' denied request: expression 'x' "+
				"resulted in error: no such key", testNamespaceGuardName)), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			rejectGuardProbe(client, tc.answer)
			bc := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: client}}
			err := bc.probeNamespaceGuard(ctx, testNamespaceGuardName)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func k8sBackend() *nvidiaiov1.NVCFBackend {
	return &nvidiaiov1.NVCFBackend{
		Spec: nvidiaiov1.NVCFBackendSpec{
			NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
				AccountConfig: nvidiaiov1.AccountConfig{NCAID: "1234-5678"},
				ClusterConfig: nvidiaiov1.ClusterConfig{ClusterName: "my-cluster"},
			},
		},
	}
}

func newGuardCache(t *testing.T, objects ...runtime.Object) (*BackendK8sCache, *fake.Clientset) {
	t.Helper()
	clientset := fake.NewSimpleClientset(objects...)
	allowAccessReviews(clientset)
	return &BackendK8sCache{
		clients:            &kubeclients.KubeClients{K8s: clientset},
		namespaceGuardName: testNamespaceGuardName,
	}, clientset
}

func TestVerifyNamespaceGuard(t *testing.T) {
	ctx := context.Background()
	ignore := admissionregistrationv1.Ignore

	tests := []struct {
		name      string
		guardName string
		objects   []runtime.Object
		reactor   func(*fake.Clientset)
		wantErr   string
	}{
		{
			name:      "policy and denying binding present",
			guardName: testNamespaceGuardName,
			objects:   []runtime.Object{testNamespaceGuardPolicy(), testNamespaceGuardBinding()},
		},
		{
			name:    "guard name not configured",
			objects: []runtime.Object{testNamespaceGuardPolicy(), testNamespaceGuardBinding()},
			wantErr: "not configured",
		},
		{
			name:      "policy missing",
			guardName: testNamespaceGuardName,
			objects:   []runtime.Object{testNamespaceGuardBinding()},
			wantErr:   "read ValidatingAdmissionPolicy",
		},
		{
			name:      "binding missing",
			guardName: testNamespaceGuardName,
			objects:   []runtime.Object{testNamespaceGuardPolicy()},
			wantErr:   "read ValidatingAdmissionPolicyBinding",
		},
		{
			name:      "policy fails open",
			guardName: testNamespaceGuardName,
			objects: []runtime.Object{
				func() runtime.Object {
					p := testNamespaceGuardPolicy()
					p.Spec.FailurePolicy = &ignore
					return p
				}(),
				testNamespaceGuardBinding(),
			},
			wantErr: "failurePolicy Ignore",
		},
		{
			name:      "binding only warns",
			guardName: testNamespaceGuardName,
			objects: []runtime.Object{
				testNamespaceGuardPolicy(),
				func() runtime.Object {
					b := testNamespaceGuardBinding()
					b.Spec.ValidationActions = []admissionregistrationv1.ValidationAction{admissionregistrationv1.Warn}
					return b
				}(),
			},
			wantErr: "does not deny",
		},
		{
			name:      "binding points at another policy",
			guardName: testNamespaceGuardName,
			objects: []runtime.Object{
				testNamespaceGuardPolicy(),
				func() runtime.Object {
					b := testNamespaceGuardBinding()
					b.Spec.PolicyName = "something-else"
					return b
				}(),
			},
			wantErr: "binds policy",
		},
		{
			name:      "operator may not read the policy",
			guardName: testNamespaceGuardName,
			objects:   []runtime.Object{testNamespaceGuardPolicy(), testNamespaceGuardBinding()},
			reactor: func(c *fake.Clientset) {
				c.PrependReactor("get", "validatingadmissionpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, k8serrors.NewForbidden(
						admissionregistrationv1.Resource("validatingadmissionpolicies"), testNamespaceGuardName,
						fmt.Errorf("denied"))
				})
			},
			wantErr: "forbidden",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.guardName == "" {
				t.Setenv(NamespaceGuardEnvVar, "")
			}
			bc, clientset := newGuardCache(t, tt.objects...)
			bc.namespaceGuardName = tt.guardName
			if tt.reactor != nil {
				tt.reactor(clientset)
			}
			err := bc.verifyNamespaceGuard(ctx)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// agentClusterRole returns the agent ClusterRole setupNVCARBAC wrote.
func agentClusterRole(t *testing.T, clientset *fake.Clientset) *rbacv1.ClusterRole {
	t.Helper()
	cr, err := clientset.RbacV1().ClusterRoles().Get(context.Background(), nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	require.NoError(t, err)
	return cr
}

func hasRule(rules []rbacv1.PolicyRule, group, resource, verb string) bool {
	for _, r := range rules {
		if contains(r.APIGroups, group) && contains(r.Resources, resource) && contains(r.Verbs, verb) {
			return true
		}
	}
	return false
}

func TestSetupNVCARBAC_WithholdsProvisioningWithoutGuard(t *testing.T) {
	ctx := newTestContext()

	t.Run("guard present", func(t *testing.T) {
		bc, clientset := newGuardCache(t, testNamespaceGuardPolicy(), testNamespaceGuardBinding())
		require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))

		rules := agentClusterRole(t, clientset).Rules
		assert.True(t, hasRule(rules, "", "namespaces", "create"))
		assert.True(t, hasRule(rules, rbacv1.GroupName, "rolebindings", "create"))
		assert.True(t, hasRule(rules, rbacv1.GroupName, "clusterroles", "bind"))
	})

	t.Run("guard missing", func(t *testing.T) {
		bc, clientset := newGuardCache(t)
		err := bc.setupNVCARBAC(ctx, k8sBackend())
		require.Error(t, err, "a missing guard must surface as a reconcile error")
		assert.Contains(t, err.Error(), "namespace guard")

		rules := agentClusterRole(t, clientset).Rules
		require.NotEmpty(t, rules, "the agent keeps its read-only role")
		assert.False(t, hasRule(rules, "", "namespaces", "create"))
		assert.False(t, hasRule(rules, rbacv1.GroupName, "rolebindings", "create"))
		assert.False(t, hasRule(rules, rbacv1.GroupName, "clusterroles", "bind"))
	})
}

// TestAgentClusterRole_NoClusterWideSecretsOrImpersonation is the invariant
// the namespaced design exists for. It fails if a cluster-wide rule ever
// again grants Secrets, ConfigMaps, impersonation, a bind other than the
// namespaced role, or a write on a namespaced type that can run code or
// change access.
func TestAgentClusterRole_NoClusterWideSecretsOrImpersonation(t *testing.T) {
	ctx := newTestContext()
	nb := k8sBackend()
	nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
	bc, clientset := newGuardCache(t, testNamespaceGuardPolicy(), testNamespaceGuardBinding())
	require.NoError(t, bc.setupNVCARBAC(ctx, nb))

	writeVerbs := []string{"create", "update", "patch", "delete", "deletecollection", "*"}
	namespacedWorkloads := map[string][]string{
		"":                          {"pods", "pods/exec", "pods/attach", "serviceaccounts", "serviceaccounts/token", "services"},
		"apps":                      {"deployments", "replicasets", "statefulsets", "daemonsets"},
		"batch":                     {"jobs", "cronjobs"},
		"rbac.authorization.k8s.io": {"roles"},
		"networking.k8s.io":         {"networkpolicies"},
	}

	for _, r := range agentClusterRole(t, clientset).Rules {
		for _, g := range r.APIGroups {
			for _, res := range r.Resources {
				if g == "" && (res == "secrets" || res == "configmaps" || res == "*") {
					t.Errorf("agent ClusterRole grants %v on %q cluster-wide", r.Verbs, res)
				}
				if contains(r.Verbs, "impersonate") || contains(r.Verbs, "escalate") {
					t.Errorf("agent ClusterRole grants %v on %s/%s", r.Verbs, g, res)
				}
				if contains(r.Verbs, "bind") &&
					(len(r.ResourceNames) != 1 || r.ResourceNames[0] != k8sutil.NamespacedRoleName) {
					t.Errorf("agent ClusterRole grants bind on %s/%s names %v", g, res, r.ResourceNames)
				}
				if contains(namespacedWorkloads[g], res) {
					for _, v := range writeVerbs {
						if contains(r.Verbs, v) {
							t.Errorf("agent ClusterRole grants %q on %s/%s cluster-wide", v, g, res)
						}
					}
				}
			}
		}
	}
}

func TestOperatorSubject(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		username string
		want     rbacv1.Subject
		wantErr  bool
	}{
		{username: testOperatorUsername, want: rbacv1.Subject{Kind: "ServiceAccount", Namespace: "nvca-operator", Name: "nvca-operator"}},
		{username: "kubernetes-admin", wantErr: true},
		{username: "system:serviceaccount:only-namespace", wantErr: true},
		{username: "system:serviceaccount::name", wantErr: true},
	} {
		t.Run(tt.username, func(t *testing.T) {
			clientset := fake.NewSimpleClientset()
			clientset.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, &authenticationv1.SelfSubjectReview{Status: authenticationv1.SelfSubjectReviewStatus{
					UserInfo: authenticationv1.UserInfo{Username: tt.username},
				}}, nil
			})
			bc := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: clientset}}
			got, err := bc.operatorSubject(ctx)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSetupSystemNamespace_BindsOperatorAndAgent(t *testing.T) {
	ctx := context.Background()
	bc, clientset := newGuardCache(t)
	nb := k8sBackend()
	require.NoError(t, bc.setupSystemNamespace(ctx, nb))

	rb, err := clientset.RbacV1().RoleBindings(getSystemNamespace(nb)).
		Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, k8sutil.NamespacedRoleName, rb.RoleRef.Name)
	assert.ElementsMatch(t, []rbacv1.Subject{
		k8sutil.AgentSubject(getSystemNamespace(nb)),
		{Kind: "ServiceAccount", Namespace: "nvca-operator", Name: "nvca-operator"},
	}, rb.Subjects)
}

func TestReconcileNamespaceGuard(t *testing.T) {
	ctx := newTestContext()
	guard := []runtime.Object{testNamespaceGuardPolicy(), testNamespaceGuardBinding()}
	provisioning := func(t *testing.T, c *fake.Clientset) bool {
		t.Helper()
		return hasNamespaceProvisioning(agentClusterRole(t, c).Rules)
	}

	t.Run("guard removed after install withdraws provisioning", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))
		require.True(t, provisioning(t, clientset))

		require.NoError(t, clientset.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().
			Delete(ctx, testNamespaceGuardName, metav1.DeleteOptions{}))
		err := bc.reconcileNamespaceGuard(ctx, k8sBackend())
		require.Error(t, err)
		assert.False(t, provisioning(t, clientset))

		// Still missing on the next sync: still an error, no flapping.
		require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.False(t, provisioning(t, clientset))
	})

	t.Run("guard restored grants provisioning again", func(t *testing.T) {
		bc, clientset := newGuardCache(t, testNamespaceGuardPolicy())
		require.Error(t, bc.setupNVCARBAC(ctx, k8sBackend()))
		require.False(t, provisioning(t, clientset))

		_, err := clientset.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().
			Create(ctx, testNamespaceGuardBinding(), metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.True(t, provisioning(t, clientset))
	})

	t.Run("transient error leaves RBAC unchanged", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))
		clientset.PrependReactor("get", "validatingadmissionpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewServerTimeout(
				admissionregistrationv1.Resource("validatingadmissionpolicies"), "get", 1)
		})
		require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.True(t, provisioning(t, clientset))
	})

	t.Run("agent role not created yet", func(t *testing.T) {
		bc, _ := newGuardCache(t, guard...)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
	})

	// A fresh install: nothing exists yet. The operator creates the system
	// namespace and binds itself there before anything reads from it.
	t.Run("fresh install bootstraps the system namespace first", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		_, err := clientset.CoreV1().Namespaces().Get(ctx, DefaultNVCASystemNamespace, metav1.GetOptions{})
		require.NoError(t, err)
		rb, err := clientset.RbacV1().RoleBindings(DefaultNVCASystemNamespace).
			Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, k8sutil.NamespacedRoleName, rb.RoleRef.Name)
	})

	// An upgrade from a release whose agent ClusterRole granted Secrets and
	// impersonation everywhere: the old grants go even while the guard is
	// missing, and provisioning stays withheld.
	upgradeRole := func() *rbacv1.ClusterRole {
		return &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"secrets", "configmaps"}, Verbs: []string{"*"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"impersonate"}},
			},
		}
	}
	for name, objects := range map[string][]runtime.Object{
		"upgrade with the guard":    append([]runtime.Object{upgradeRole()}, guard...),
		"upgrade without the guard": {upgradeRole(), testNamespaceGuardPolicy()},
	} {
		t.Run(name+" removes the old cluster-wide grants", func(t *testing.T) {
			bc, clientset := newGuardCache(t, objects...)
			_ = bc.reconcileNamespaceGuard(ctx, k8sBackend())
			rules := agentClusterRole(t, clientset).Rules
			assert.False(t, hasLegacyAgentGrants(rules), "old grants still present: %v", rules)
			_, err := clientset.RbacV1().RoleBindings(DefaultNVCASystemNamespace).
				Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
			require.NoError(t, err, "the operator must bind itself in the system namespace first")
		})
	}
}

// The namespace guard names the system and requests namespaces literally, so
// an NVCFBackend asking for other ones is refused before any agent RBAC is
// written, and a guard without those values fails closed.
func TestCheckGuardedNamespaces(t *testing.T) {
	backend := func(systemNS, requestsNS string) *nvidiaiov1.NVCFBackend {
		nb := &nvidiaiov1.NVCFBackend{ObjectMeta: metav1.ObjectMeta{Namespace: "nvca-operator", Name: "nvcf-backend"}}
		nb.Spec.ClusterConfig.SystemNamespace = systemNS
		nb.Spec.ClusterConfig.RequestsNamespace = requestsNS
		return nb
	}
	for _, tc := range []struct {
		name                      string
		guard, guardSys, guardReq string
		nb                        *nvidiaiov1.NVCFBackend
		wantErr                   bool
	}{
		{name: "defaults match", guard: "g", guardSys: DefaultNVCASystemNamespace,
			guardReq: DefaultNVCARequestsNamespace, nb: backend("", "")},
		{name: "explicit values match", guard: "g", guardSys: "nvca-system", guardReq: "reqs",
			nb: backend("nvca-system", "reqs")},
		{name: "custom system namespace", guard: "g", guardSys: DefaultNVCASystemNamespace,
			guardReq: DefaultNVCARequestsNamespace, nb: backend("custom-system", ""), wantErr: true},
		{name: "custom requests namespace", guard: "g", guardSys: DefaultNVCASystemNamespace,
			guardReq: DefaultNVCARequestsNamespace, nb: backend("", "custom-requests"), wantErr: true},
		{name: "guard without namespaces fails closed", guard: "g", nb: backend("", ""), wantErr: true},
		{name: "no guard configured", nb: backend("custom-system", "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(NamespaceGuardEnvVar, "")
			t.Setenv(GuardedSystemNamespaceEnvVar, "")
			t.Setenv(GuardedRequestsNamespaceEnvVar, "")
			bc := &BackendK8sCache{namespaceGuardName: tc.guard,
				guardedSystemNamespace: tc.guardSys, guardedRequestsNamespace: tc.guardReq,
				clients: &kubeclients.KubeClients{K8s: fake.NewSimpleClientset()}}
			err := bc.checkGuardedNamespaces(context.Background(), tc.nb)
			if tc.wantErr {
				require.ErrorIs(t, err, errUnsupportedNamespace)
				return
			}
			require.NoError(t, err)
		})
	}
}

// The chart's worker.requestsNamespace, carried by the agent config merge
// ConfigMap, overrides the NVCFBackend's requests namespace; the check
// compares the namespace the operator will actually use.
func TestCheckGuardedNamespacesUsesEffectiveRequestsNamespace(t *testing.T) {
	merge := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: "nvca-operator"},
		Data:       map[string]string{agentConfigFile: "agent:\n  requestsNamespace: team-requests\n"},
	}
	newBC := func(guarded string) *BackendK8sCache {
		return &BackendK8sCache{namespaceGuardName: "g", operatorNamespace: "nvca-operator",
			guardedSystemNamespace: DefaultNVCASystemNamespace, guardedRequestsNamespace: guarded,
			clients: &kubeclients.KubeClients{K8s: fake.NewSimpleClientset(merge.DeepCopy())}}
	}
	nb := &nvidiaiov1.NVCFBackend{}
	require.NoError(t, newBC("team-requests").checkGuardedNamespaces(context.Background(), nb))
	require.ErrorIs(t, newBC(DefaultNVCARequestsNamespace).checkGuardedNamespaces(context.Background(), nb),
		errUnsupportedNamespace)
}
