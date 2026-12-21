// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package operator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	nvcabelister "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/client/listers/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/internal/kubeclients"
	nvcaopotel "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/otel"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

const testAgentRoleBase = "nvca-operator-agent"

func testAgentRoleName(suffix string) string {
	if suffix == "" {
		return testAgentRoleBase
	}
	return testAgentRoleBase + "-" + suffix
}

// chartAgentBindings returns the agent ClusterRoleBindings the chart
// installs: one per agent ClusterRole, without subjects.
func chartAgentBindings() []runtime.Object {
	var objs []runtime.Object
	for _, suffix := range agentClusterRoleBindings {
		name := testAgentRoleName(suffix)
		objs = append(objs, &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name},
		})
	}
	return objs
}

func newAgentRolesCache(objects ...runtime.Object) (*BackendK8sCache, *fake.Clientset) {
	clientset := fake.NewSimpleClientset(append(chartAgentBindings(), objects...)...)
	return &BackendK8sCache{
		clients:           &kubeclients.KubeClients{K8s: clientset},
		operatorNamespace: NVCAOperatorNamespace,
		agentRoleBase:     testAgentRoleBase,
	}, clientset
}

// boundAgentRoles returns the suffixes of the agent ClusterRoleBindings that
// bind the agent of systemNS, and fails if any binds someone else.
func boundAgentRoles(t *testing.T, c *fake.Clientset, systemNS string) []string {
	t.Helper()
	var bound []string
	for _, suffix := range agentClusterRoleBindings {
		name := testAgentRoleName(suffix)
		crb, err := c.RbacV1().ClusterRoleBindings().Get(context.Background(), name, metav1.GetOptions{})
		require.NoError(t, err)
		switch len(crb.Subjects) {
		case 0:
		case 1:
			require.Equal(t, k8sutil.AgentSubject(systemNS), crb.Subjects[0], "binding %s", name)
			bound = append(bound, suffix)
		default:
			t.Fatalf("binding %s has subjects %v, want the agent alone", name, crb.Subjects)
		}
	}
	return bound
}

func agentRolesBackend() *nvidiaiov1.NVCFBackend {
	return &nvidiaiov1.NVCFBackend{Spec: nvidiaiov1.NVCFBackendSpec{NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
		AccountConfig: nvidiaiov1.AccountConfig{NCAID: "1234-5678"},
		ClusterConfig: nvidiaiov1.ClusterConfig{ClusterName: "my-cluster"},
	}}}
}

// noClusterRoleWrites fails if the operator created or changed a
// ClusterRole, or created a ClusterRoleBinding. Deleting the agent role of
// an earlier release is allowed.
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

// TestSetAgentRoleBindings_BindsTheRolesTheBackendNeeds checks that the agent is
// the subject of exactly the chart role bindings its NVCFBackend needs.
func TestSetAgentRoleBindings_BindsTheRolesTheBackendNeeds(t *testing.T) {
	ctx := newTestContext()
	for _, tt := range []struct {
		name      string
		mutate    func(*nvidiaiov1.NVCFBackend)
		wantBound []string
	}{
		{
			name:      "kubernetes backend with dynamic GPU discovery",
			wantBound: []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleProvisioning},
		},
		{
			name: "static GPU discovery leaves node labels unbound",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
			},
			wantBound: []string{agentRoleCore, agentRoleK8s, agentRoleProvisioning},
		},
		{
			name: "NVLink-optimized attribute binds the NVLink role",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
			},
			wantBound: []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleNVLink, agentRoleProvisioning},
		},
		{
			name: "another backend gets no Kubernetes or NVLink role",
			mutate: func(nb *nvidiaiov1.NVCFBackend) {
				nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
				nb.Spec.ClusterConfig.BackendType = "slurm"
			},
			wantBound: []string{agentRoleCore, agentRoleNodeLabels},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			nb := agentRolesBackend()
			if tt.mutate != nil {
				tt.mutate(nb)
			}
			bc, clientset := newAgentRolesCache()
			require.NoError(t, bc.setAgentRoleBindings(ctx, nb, nil))
			assert.ElementsMatch(t, tt.wantBound, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace))
			noClusterRoleWrites(t, clientset)
		})
	}

	t.Run("custom system namespace binds that agent", func(t *testing.T) {
		nb := agentRolesBackend()
		nb.Spec.ClusterConfig.SystemNamespace = "custom-system"
		bc, clientset := newAgentRolesCache()
		require.NoError(t, bc.setAgentRoleBindings(ctx, nb, nil))
		assert.ElementsMatch(t, []string{agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleProvisioning},
			boundAgentRoles(t, clientset, "custom-system"))
	})

	t.Run("a role no longer needed is unbound", func(t *testing.T) {
		bc, clientset := newAgentRolesCache()
		require.NoError(t, bc.setAgentRoleBindings(ctx, agentRolesBackend(), nil))
		nb := agentRolesBackend()
		nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
		require.NoError(t, bc.setAgentRoleBindings(ctx, nb, nil))
		assert.NotContains(t, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace), agentRoleNodeLabels)
	})

	t.Run("a binding the chart did not install is an error", func(t *testing.T) {
		bc, clientset := newAgentRolesCache()
		require.NoError(t, clientset.RbacV1().ClusterRoleBindings().
			Delete(ctx, testAgentRoleName(agentRoleK8s), metav1.DeleteOptions{}))
		err := bc.setAgentRoleBindings(ctx, agentRolesBackend(), nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), testAgentRoleName(agentRoleK8s))
		noClusterRoleWrites(t, clientset)
	})

	t.Run("a failing binding does not keep provisioning once the guard is gone", func(t *testing.T) {
		bc, clientset := newAgentRolesCache()
		require.NoError(t, bc.setAgentRoleBindings(ctx, agentRolesBackend(), nil))
		require.Contains(t, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace), agentRoleProvisioning)
		require.NoError(t, clientset.RbacV1().ClusterRoleBindings().
			Delete(ctx, testAgentRoleName(agentRoleCore), metav1.DeleteOptions{}))

		err := bc.setAgentRoleBindings(ctx, agentRolesBackend(), errors.New("guard not enforced"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), testAgentRoleName(agentRoleCore))
		provisioning, err := clientset.RbacV1().ClusterRoleBindings().
			Get(ctx, testAgentRoleName(agentRoleProvisioning), metav1.GetOptions{})
		require.NoError(t, err)
		assert.Empty(t, provisioning.Subjects, "the agent must lose provisioning")
	})

	t.Run("without the role name configured nothing is bound", func(t *testing.T) {
		t.Setenv(AgentRoleNameEnvVar, "")
		bc, clientset := newAgentRolesCache()
		bc.agentRoleBase = ""
		require.ErrorIs(t, bc.setAgentRoleBindings(ctx, agentRolesBackend(), nil), errAgentRoleNotConfigured)
		assert.Empty(t, boundAgentRoles(t, clientset, DefaultNVCASystemNamespace))
	})
}

// TestEnsureAgentReadAccess checks the agent's read access outside the
// namespaces it owns: the operator namespace and the Secret mirror source.
func TestEnsureAgentReadAccess(t *testing.T) {
	ctx := newTestContext()
	agent := k8sutil.AgentSubject(DefaultNVCASystemNamespace)
	read := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: testAgentRoleName(agentRoleRead)}
	reset := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: testAgentRoleName(agentRoleValidatorRst)}
	mirror := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: testAgentRoleName(agentRoleMirrorRead)}
	binding := func(t *testing.T, c *fake.Clientset, ns, name string) *rbacv1.RoleBinding {
		t.Helper()
		rb, err := c.RbacV1().RoleBindings(ns).Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		return rb
	}

	t.Run("grants read and validator reset in the operator namespace", func(t *testing.T) {
		bc, clientset := newAgentRolesCache()
		require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
		for _, ref := range []rbacv1.RoleRef{read, reset} {
			rb := binding(t, clientset, NVCAOperatorNamespace, ref.Name)
			assert.Equal(t, ref, rb.RoleRef)
			assert.Equal(t, []rbacv1.Subject{agent}, rb.Subjects)
		}
	})

	t.Run("grants mirror read in a separate mirror source", func(t *testing.T) {
		bc, clientset := newAgentRolesCache()
		bc.deploymentConfig = nvidiaiov1.DeploymentConfig{SecretMirrorSourceNamespace: "team-secrets", SecretMirrorLabelSelector: "mirror=true"}
		require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
		rb := binding(t, clientset, "team-secrets", mirror.Name)
		assert.Equal(t, mirror, rb.RoleRef)
		assert.Equal(t, []rbacv1.Subject{agent}, rb.Subjects)
	})

	t.Run("follows mirror settings from the agent config merge", func(t *testing.T) {
		mergeCM := func(data string) *corev1.ConfigMap {
			return &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: NVCAOperatorNamespace},
				Data:       map[string]string{agentConfigFile: data},
			}
		}
		for name, tc := range map[string]struct {
			merge string
			want  string
		}{
			"selector set only in the merge": {merge: "agent:\n  secretMirrorLabelSelector: mirror=true\n", want: "team-secrets"},
			"source overridden in the merge": {
				merge: "agent:\n  secretMirrorSourceNamespace: other-secrets\n  secretMirrorLabelSelector: mirror=true\n",
				want:  "other-secrets",
			},
		} {
			t.Run(name, func(t *testing.T) {
				bc, clientset := newAgentRolesCache(mergeCM(tc.merge))
				bc.deploymentConfig = nvidiaiov1.DeploymentConfig{SecretMirrorSourceNamespace: "team-secrets"}
				require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
				assert.Equal(t, []rbacv1.Subject{agent}, binding(t, clientset, tc.want, mirror.Name).Subjects)
				list, err := clientset.RbacV1().RoleBindings("").List(ctx, metav1.ListOptions{})
				require.NoError(t, err)
				for _, rb := range list.Items {
					if rb.RoleRef == mirror {
						assert.Equal(t, tc.want, rb.Namespace, "mirror read granted outside the source")
					}
				}
			})
		}
	})

	for name, cfg := range map[string]nvidiaiov1.DeploymentConfig{
		"no mirror read for the operator namespace": {SecretMirrorSourceNamespace: NVCAOperatorNamespace, SecretMirrorLabelSelector: "mirror=true"},
		"no mirror read without a selector":         {SecretMirrorSourceNamespace: "team-secrets"},
	} {
		t.Run(name, func(t *testing.T) {
			bc, clientset := newAgentRolesCache()
			bc.deploymentConfig = cfg
			require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
			list, err := clientset.RbacV1().RoleBindings("").List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			for _, rb := range list.Items {
				assert.NotEqual(t, mirror, rb.RoleRef, "unexpected mirror read binding %s/%s", rb.Namespace, rb.Name)
			}
		})
	}

	t.Run("removes mirror read from a source that is no longer configured", func(t *testing.T) {
		stale := func(ns string, subjects ...rbacv1.Subject) *rbacv1.RoleBinding {
			return &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: mirror.Name, Namespace: ns},
				RoleRef:    mirror,
				Subjects:   subjects,
			}
		}
		someoneElse := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "reader", Namespace: "team-old"}
		for name, cfg := range map[string]nvidiaiov1.DeploymentConfig{
			"source moved":       {SecretMirrorSourceNamespace: "team-new", SecretMirrorLabelSelector: "mirror=true"},
			"mirroring disabled": {},
		} {
			t.Run(name, func(t *testing.T) {
				bc, clientset := newAgentRolesCache(stale("team-old", agent), stale("team-shared", agent, someoneElse))
				bc.deploymentConfig = cfg
				require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
				_, err := clientset.RbacV1().RoleBindings("team-old").Get(ctx, mirror.Name, metav1.GetOptions{})
				assert.True(t, k8serrors.IsNotFound(err), "the old source keeps mirror read: %v", err)
				binding(t, clientset, "team-shared", mirror.Name)
				if cfg.SecretMirrorSourceNamespace != "" {
					assert.Equal(t, []rbacv1.Subject{agent}, binding(t, clientset, "team-new", mirror.Name).Subjects)
				}
			})
		}
	})

	t.Run("replaces other subjects with the agent", func(t *testing.T) {
		bc, clientset := newAgentRolesCache(&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: read.Name, Namespace: NVCAOperatorNamespace},
			RoleRef:    read,
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:authenticated"}},
		})
		require.NoError(t, bc.ensureAgentReadAccess(ctx, agentRolesBackend()))
		assert.Equal(t, []rbacv1.Subject{agent}, binding(t, clientset, NVCAOperatorNamespace, read.Name).Subjects)
	})

	t.Run("refuses a binding with another role", func(t *testing.T) {
		bc, _ := newAgentRolesCache(&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: read.Name, Namespace: NVCAOperatorNamespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		})
		err := bc.ensureAgentReadAccess(ctx, agentRolesBackend())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cluster-admin")
	})
}

// TestSyncNVCFBackend_BindsAgentRoles checks that a sync binds the agent to
// the chart's agent roles and grants its read access, not only a rollout.
// mockKubeClients holds the chart's agent bindings and the namespace guard.
func TestSyncNVCFBackend_BindsAgentRoles(t *testing.T) {
	ctx := newTestContext()
	clients := mockKubeClients()
	fakeK8s := clients.K8s.(*fake.Clientset)
	backend := getTestNVCFBackendAllFeatures()
	backend.Spec.Overrides = nil
	backend.Spec.ClusterSource = nvcaoptypes.ClusterSourceSelfHosted
	backend.Spec.ClusterConfig.ClusterID = "test-cluster-id"
	backend.Spec.ClusterConfig.ClusterGroupID = "test-cluster-group-id"
	_, err := clients.NVCAOP.NvcfV1().NVCFBackends(NVCAOperatorNamespace).Create(ctx, backend, metav1.CreateOptions{})
	require.NoError(t, err)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, indexer.Add(backend))
	bc := &BackendK8sCache{
		clients:              clients,
		operatorNamespace:    NVCAOperatorNamespace,
		nvcfBackendLister:    nvcabelister.NewNVCFBackendLister(indexer),
		eventRecorder:        record.NewFakeRecorder(200),
		tracer:               nvcaopotel.NewTracer(),
		ngcServiceKeyFetcher: &mockTokenFetcher{token: "randomkey"},
		now:                  time.Now,
		clusterSource:        nvcaoptypes.ClusterSourceSelfHosted,
		agentRoleBase:        testAgentRoleBase,
	}
	_, err = clients.K8s.CoreV1().ConfigMaps(NVCAOperatorNamespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: NVCAOperatorNamespace},
		Data:       map[string]string{agentConfigFile: "agent:\n  logLevel: info\n"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	require.NoError(t, bc.syncNVCFBackend(ctx, backend, false))

	assert.Contains(t, boundAgentRoles(t, fakeK8s, getSystemNamespace(backend)), agentRoleCore)
	rb, err := clients.K8s.RbacV1().RoleBindings(NVCAOperatorNamespace).Get(ctx, testAgentRoleName(agentRoleRead), metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(getSystemNamespace(backend))}, rb.Subjects)
}
