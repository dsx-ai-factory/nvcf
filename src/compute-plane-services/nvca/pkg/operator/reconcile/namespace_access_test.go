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
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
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
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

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

// noClusterRoleWrites fails if the operator wrote a ClusterRole, or created
// a ClusterRoleBinding.
func noClusterRoleWrites(t *testing.T, c *fake.Clientset) {
	t.Helper()
	for _, a := range c.Actions() {
		res := a.GetResource().Resource
		if res == "clusterroles" && a.GetVerb() != "get" && a.GetVerb() != "list" && a.GetVerb() != "delete" {
			t.Errorf("operator wrote a ClusterRole: %s %v", a.GetVerb(), a)
		}
		if res == "clusterrolebindings" && a.GetVerb() == "create" {
			t.Errorf("operator created a ClusterRoleBinding: %v", a)
		}
	}
}

func TestSetupNVCARBAC_BindsTheRolesTheBackendNeeds(t *testing.T) {
	ctx := newTestContext()
	guard := []runtime.Object{testNamespaceGuardPolicy(), testNamespaceGuardBinding()}
	all := []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleNVLink, agentRoleProvisioning}
	for _, tt := range []struct {
		name      string
		mutate    func(*nvidiaiov1.NVCFBackend)
		objects   []runtime.Object
		wantBound []string
		wantErr   string
	}{
		{
			name:      "kubernetes backend with dynamic GPU discovery",
			objects:   guard,
			wantBound: []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleProvisioning},
		},
		{
			name: "static GPU discovery leaves node labels unbound",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
			},
			objects:   guard,
			wantBound: []string{agentRoleCore, agentRoleK8s, agentRoleProvisioning},
		},
		{
			name: "NVLink-optimized attribute binds the NVLink role",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
			},
			objects:   guard,
			wantBound: all,
		},
		{
			name: "another backend gets neither the Kubernetes nor the provisioning role",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
				nb.Spec.ClusterConfig.BackendType = "slurm"
			},
			wantBound: []string{agentRoleCore, agentRoleNodeLabels},
		},
		{
			name:      "missing guard withholds provisioning only",
			wantBound: []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s},
			wantErr:   "namespace guard",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			nb := k8sBackend()
			if tt.mutate != nil {
				tt.mutate(nb)
			}
			bc, clientset := newGuardCache(t, tt.objects...)
			err := bc.setupNVCARBAC(ctx, nb)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.ElementsMatch(t, tt.wantBound, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace))
			noClusterRoleWrites(t, clientset)
		})
	}

	t.Run("custom system namespace binds that agent", func(t *testing.T) {
		nb := k8sBackend()
		nb.Spec.ClusterConfig.SystemNamespace = "custom-system"
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.setupNVCARBAC(ctx, nb))
		assert.ElementsMatch(t, []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleProvisioning},
			boundAgentRoles(t, clientset, "custom-system"))
	})

	t.Run("a role no longer needed is unbound", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.setupNVCARBAC(ctx, k8sBackend()))
		nb := k8sBackend()
		nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
		require.NoError(t, bc.setupNVCARBAC(ctx, nb))
		assert.NotContains(t, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace), agentRoleNodeLabels)
	})

	t.Run("a binding the chart did not install is an error", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, clientset.RbacV1().ClusterRoleBindings().
			Delete(ctx, testAgentRoleBase+"-"+agentRoleK8s, metav1.DeleteOptions{}))
		err := bc.setupNVCARBAC(ctx, k8sBackend())
		require.Error(t, err)
		assert.Contains(t, err.Error(), testAgentRoleBase+"-"+agentRoleK8s)
		noClusterRoleWrites(t, clientset)
	})

	t.Run("without the role name configured nothing is bound", func(t *testing.T) {
		t.Setenv(AgentRoleNameEnvVar, "")
		bc, clientset := newGuardCache(t, guard...)
		err := bc.setupNVCARBAC(ctx, k8sBackend())
		require.ErrorIs(t, err, errAgentRoleNotConfigured)
		assert.Empty(t, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace))
	})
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
		return slices.Contains(boundAgentRoles(t, c, DefaultNVCASystemNamespace), agentRoleProvisioning)
	}

	t.Run("guard removed after install withdraws provisioning", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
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
		require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		require.False(t, provisioning(t, clientset))

		_, err := clientset.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().
			Create(ctx, testNamespaceGuardBinding(), metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.True(t, provisioning(t, clientset))
	})

	t.Run("transient error leaves RBAC unchanged", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		clientset.PrependReactor("get", "validatingadmissionpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewServerTimeout(
				admissionregistrationv1.Resource("validatingadmissionpolicies"), "get", 1)
		})
		require.Error(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.True(t, provisioning(t, clientset))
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
		noClusterRoleWrites(t, clientset)
	})

	t.Run("grants the agent read access in the operator namespace", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		bc.operatorNamespace = "nvca-operator"
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		for name, ref := range map[string]rbacv1.RoleRef{
			testAgentRoleBase + "-read":            {APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: testAgentRoleBase + "-read"},
			testAgentRoleBase + "-validator-reset": {APIGroup: rbacv1.GroupName, Kind: "Role", Name: testAgentRoleBase + "-validator-reset"},
		} {
			rb, err := clientset.RbacV1().RoleBindings("nvca-operator").Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err, name)
			assert.Equal(t, ref, rb.RoleRef)
			assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)}, rb.Subjects)
		}
		_, err := clientset.RbacV1().RoleBindings("nvca-operator").Get(ctx, testAgentRoleBase+"-mirror-read", metav1.GetOptions{})
		assert.True(t, k8serrors.IsNotFound(err), "no mirror source configured, so no mirror grant: %v", err)
	})

	t.Run("grants the agent read access to a separate Secret mirror source", func(t *testing.T) {
		bc, clientset := newGuardCache(t, guard...)
		bc.operatorNamespace = "nvca-operator"
		bc.deploymentConfig.SecretMirrorSourceNamespace = "team-secrets"
		bc.deploymentConfig.SecretMirrorLabelSelector = "mirror=true"
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		rb, err := clientset.RbacV1().RoleBindings("team-secrets").Get(ctx, testAgentRoleBase+"-mirror-read", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, testAgentRoleBase+"-mirror-read", rb.RoleRef.Name)
		assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)}, rb.Subjects)
	})

	t.Run("a read binding with another role is an error, not rewritten", func(t *testing.T) {
		bc, _ := newGuardCache(t, append(guard, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: testAgentRoleBase + "-read", Namespace: "nvca-operator"},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		})...)
		bc.operatorNamespace = "nvca-operator"
		err := bc.reconcileNamespaceGuard(ctx, k8sBackend())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cluster-admin")
	})
}

// legacyAgentRBAC returns the agent ClusterRole and ClusterRoleBinding an
// earlier release created, which granted Secrets and impersonation
// everywhere.
func legacyAgentRBAC() []runtime.Object {
	return []runtime.Object{
		&rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"secrets", "configmaps"}, Verbs: []string{"*"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"impersonate"}},
			},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: nvcaoptypes.NVCAModuleName},
			Subjects:   []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)},
		},
	}
}

// rolloutAgentDeployment returns the agent Deployment in the default system
// namespace, with every pod on the latest template when settled.
func rolloutAgentDeployment(namespacedModel, settled bool) *appsv1.Deployment {
	replicas := int32(2)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: nvcaoptypes.NVCAModuleName, Namespace: DefaultNVCASystemNamespace, Generation: 3},
		Spec:       appsv1.DeploymentSpec{Replicas: &replicas},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, AvailableReplicas: 2,
		},
	}
	if namespacedModel {
		d.Spec.Template.Annotations = map[string]string{AgentRBACModelAnnotation: AgentRBACModelNamespaced}
	}
	if !settled {
		d.Status.Replicas, d.Status.UpdatedReplicas = 3, 1
	}
	return d
}

func workloadNamespace(name, wit string, terminating bool) *corev1.Namespace {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		nvcatypes.WorkloadInstanceTypeLabel: wit,
	}}}
	if terminating {
		ns.Status.Phase = corev1.NamespaceTerminating
	}
	return ns
}

func TestRemoveLegacyAgentRBAC(t *testing.T) {
	ctx := newTestContext()
	legacyGone := func(t *testing.T, c *fake.Clientset) bool {
		t.Helper()
		_, crErr := c.RbacV1().ClusterRoles().Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
		_, crbErr := c.RbacV1().ClusterRoleBindings().Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
		return k8serrors.IsNotFound(crErr) && k8serrors.IsNotFound(crbErr)
	}

	for _, tt := range []struct {
		name       string
		deployment *appsv1.Deployment
	}{
		{name: "no agent Deployment yet"},
		{name: "agent pods still run a template from an earlier release", deployment: rolloutAgentDeployment(false, true)},
		{name: "agent rollout still in progress", deployment: rolloutAgentDeployment(true, false)},
	} {
		t.Run(tt.name+" keeps the old role", func(t *testing.T) {
			objects := legacyAgentRBAC()
			if tt.deployment != nil {
				objects = append(objects, tt.deployment)
			}
			bc, clientset := newGuardCache(t, objects...)
			done, err := bc.removeLegacyAgentRBAC(ctx, k8sBackend())
			require.NoError(t, err)
			assert.False(t, done)
			assert.False(t, legacyGone(t, clientset))
		})
	}

	t.Run("once the agent rollout completes, binds every workload namespace and then deletes", func(t *testing.T) {
		bc, clientset := newGuardCache(t, append(legacyAgentRBAC(), rolloutAgentDeployment(true, true),
			workloadNamespace("sr-one", "miniservice", false),
			workloadNamespace("nvcf-backend", "pod_spec", false),
			workloadNamespace("sr-going", "miniservice", true),
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}},
		)...)
		bc.operatorNamespace = "nvca-operator"
		var order []string
		clientset.PrependReactor("*", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetVerb() == "create" || a.GetVerb() == "update" || a.GetVerb() == "delete" {
				order = append(order, a.GetVerb()+" "+a.GetResource().Resource+" "+a.GetNamespace())
			}
			return false, nil, nil
		})
		done, err := bc.removeLegacyAgentRBAC(ctx, k8sBackend())
		require.NoError(t, err)
		assert.True(t, done)
		assert.True(t, legacyGone(t, clientset))

		for _, ns := range []string{"sr-one", "nvcf-backend"} {
			rb, err := clientset.RbacV1().RoleBindings(ns).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
			require.NoError(t, err, ns)
			assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(DefaultNVCASystemNamespace)}, rb.Subjects)
		}
		for _, ns := range []string{"sr-going", "unrelated"} {
			_, err := clientset.RbacV1().RoleBindings(ns).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
			assert.True(t, k8serrors.IsNotFound(err), "%s must not be bound: %v", ns, err)
		}
		require.Len(t, order, 4)
		assert.Equal(t, []string{"delete clusterrolebindings ", "delete clusterroles "}, order[2:],
			"the old role goes only after every workload namespace is bound")
	})

	t.Run("a namespace that cannot be bound keeps the old role", func(t *testing.T) {
		bc, clientset := newGuardCache(t, append(legacyAgentRBAC(), rolloutAgentDeployment(true, true),
			workloadNamespace("sr-one", "miniservice", false))...)
		clientset.PrependReactor("create", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewForbidden(rbacv1.Resource("rolebindings"), "nvca-namespaced", fmt.Errorf("denied"))
		})
		done, err := bc.removeLegacyAgentRBAC(ctx, k8sBackend())
		require.Error(t, err)
		assert.False(t, done)
		assert.False(t, legacyGone(t, clientset))
	})

	t.Run("nothing to remove", func(t *testing.T) {
		bc, clientset := newGuardCache(t)
		done, err := bc.removeLegacyAgentRBAC(ctx, k8sBackend())
		require.NoError(t, err)
		assert.True(t, done)
		noClusterRoleWrites(t, clientset)
	})

	t.Run("reconcile keeps going while the old role stays", func(t *testing.T) {
		bc, clientset := newGuardCache(t, append(legacyAgentRBAC(), testNamespaceGuardPolicy(), testNamespaceGuardBinding())...)
		require.NoError(t, bc.reconcileNamespaceGuard(ctx, k8sBackend()))
		assert.False(t, legacyGone(t, clientset))
	})
}
