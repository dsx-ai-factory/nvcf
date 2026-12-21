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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/reconcile/clustermgmt"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

var testOperatorSubject = rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}

// TestOperatorSubject checks that the operator derives its own ServiceAccount
// from its authenticated username, and refuses a username that is not one.
func TestOperatorSubject(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		username string
		want     rbacv1.Subject
		wantErr  bool
	}{
		{username: testOperatorUsername, want: testOperatorSubject},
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

func assertNamespaceAccess(t *testing.T, c *fake.Clientset, nb *nvidiaiov1.NVCFBackend, namespace string) {
	t.Helper()
	rb, err := c.RbacV1().RoleBindings(namespace).Get(context.Background(), k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName}, rb.RoleRef)
	assert.ElementsMatch(t, []rbacv1.Subject{k8sutil.AgentSubject(getSystemNamespace(nb)), testOperatorSubject}, rb.Subjects)
}

// TestSetupSystemNamespace_BindsOperatorAndAgent checks that setting up the
// system namespace binds nvca-namespaced to the operator and the agent there.
func TestSetupSystemNamespace_BindsOperatorAndAgent(t *testing.T) {
	ctx := context.Background()
	nb := &nvidiaiov1.NVCFBackend{}
	bc, clientset := newNamespaceCache(t)
	require.NoError(t, bc.setupSystemNamespace(ctx, nb))
	assertNamespaceAccess(t, clientset, nb, getSystemNamespace(nb))
}

// TestSetupRequestsNamespace_BindsOperatorAndAgent checks that setting up the
// requests namespace binds nvca-namespaced to the operator and the agent there.
func TestSetupRequestsNamespace_BindsOperatorAndAgent(t *testing.T) {
	ctx := context.Background()
	nb := &nvidiaiov1.NVCFBackend{}
	bc, clientset := newNamespaceCache(t)
	require.NoError(t, bc.setupRequestsNamespace(ctx, nb, "team-x"))
	assertNamespaceAccess(t, clientset, nb, "team-x")
}

// Without its own identity the operator cannot name itself in the binding,
// so namespace setup fails instead of binding only the agent.
func TestSetupNamespaces_FailWithoutOperatorIdentity(t *testing.T) {
	ctx := context.Background()
	nb := &nvidiaiov1.NVCFBackend{}
	for name, setup := range map[string]func(*BackendK8sCache) error{
		"system":   func(bc *BackendK8sCache) error { return bc.setupSystemNamespace(ctx, nb) },
		"requests": func(bc *BackendK8sCache) error { return bc.setupRequestsNamespace(ctx, nb, "team-x") },
	} {
		t.Run(name, func(t *testing.T) {
			clientset := fake.NewSimpleClientset()
			clientset.PrependReactor("create", "selfsubjectreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewForbidden(authenticationv1.Resource("selfsubjectreviews"), "", errors.New("denied"))
			})
			bc := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: clientset}}
			require.ErrorContains(t, setup(bc), "look up operator identity")
			rbs, err := clientset.RbacV1().RoleBindings("").List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			assert.Empty(t, rbs.Items)
		})
	}
}

// TestRepairNamespaceMarkers checks that each sync restores the labels that
// mark the system and requests namespaces as NVCA's, keeps their other
// metadata, and writes nothing when the labels are already right.
func TestRepairNamespaceMarkers(t *testing.T) {
	ctx := context.Background()
	nb := &nvidiaiov1.NVCFBackend{}
	systemNS, requestsNS := getSystemNamespace(nb), getRequestsNamespace(nb)
	requestsLabels := map[string]string{
		ManagedbyLabelKey:                   nvcaoptypes.NVCAModuleName,
		nvcatypes.WorkloadInstanceTypeLabel: WorkloadInstanceTypeValuePodSpec,
	}
	namespace := func(name string, labels map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      labels,
			Annotations: map[string]string{externalAnnotationKey: "enabled"},
		}}
	}
	withLabels := func(base map[string]string, extra map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range base {
			out[k] = v
		}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}
	countUpdates := func(c *fake.Clientset) *int {
		n := 0
		c.PrependReactor("update", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
			n++
			return false, nil, nil
		})
		return &n
	}
	get := func(t *testing.T, c *fake.Clientset, name string) *corev1.Namespace {
		t.Helper()
		ns, err := c.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		return ns
	}

	t.Run("restores removed and changed labels and keeps everything else", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t,
			namespace(systemNS, map[string]string{externalLabelKey: "platform"}),
			namespace(requestsNS, map[string]string{
				externalLabelKey:                    "platform",
				nvcatypes.WorkloadInstanceTypeLabel: "miniservice",
			}))
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))

		sys := get(t, clientset, systemNS)
		assert.Equal(t, withLabels(getAppLabels(), map[string]string{externalLabelKey: "platform"}), sys.Labels)
		assert.Equal(t, map[string]string{externalAnnotationKey: "enabled"}, sys.Annotations)
		req := get(t, clientset, requestsNS)
		assert.Equal(t, withLabels(requestsLabels, map[string]string{externalLabelKey: "platform"}), req.Labels)
		assert.Equal(t, map[string]string{externalAnnotationKey: "enabled"}, req.Annotations)
	})

	t.Run("writes nothing when the labels are right", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t,
			namespace(systemNS, withLabels(getAppLabels(), nil)),
			namespace(requestsNS, withLabels(requestsLabels, nil)))
		updates := countUpdates(clientset)
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.Zero(t, *updates)
	})

	t.Run("leaves missing namespaces to rollout", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t)
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		list, err := clientset.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.Empty(t, list.Items)
	})

	t.Run("leaves terminating namespaces alone", func(t *testing.T) {
		terminating := namespace(requestsNS, nil)
		now := metav1.Now()
		terminating.DeletionTimestamp = &now
		terminating.Finalizers = []string{"kubernetes"}
		bc, clientset := newNamespaceCache(t, terminating)
		updates := countUpdates(clientset)
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.Zero(t, *updates)
	})

	t.Run("follows the requests namespace from the agent config", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t,
			namespace("team-x", nil), namespace(requestsNS, nil),
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: NVCAOperatorNamespace},
				Data:       map[string]string{agentConfigFile: "agent:\n  requestsNamespace: team-x\n"},
			})
		bc.operatorNamespace = NVCAOperatorNamespace
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.Equal(t, requestsLabels, get(t, clientset, "team-x").Labels)
		assert.Empty(t, get(t, clientset, requestsNS).Labels, "the NVCFBackend's requests namespace is not the effective one")
	})

	t.Run("adds and removes the GXCache label with the feature", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t, namespace(requestsNS, withLabels(requestsLabels, nil)))
		bc.enableGXCache = true
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.Equal(t, "true", get(t, clientset, requestsNS).Labels[clustermgmt.ShaderCacheLabelKey])

		bc.enableGXCache = false
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.NotContains(t, get(t, clientset, requestsNS).Labels, clustermgmt.ShaderCacheLabelKey)
	})

	t.Run("never labels a reserved namespace", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t, namespace("kube-system", nil))
		reserved := &nvidiaiov1.NVCFBackend{Spec: nvidiaiov1.NVCFBackendSpec{NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
			ClusterConfig: nvidiaiov1.ClusterConfig{RequestsNamespace: "kube-system"},
		}}}
		require.NoError(t, bc.repairNamespaceMarkers(ctx, reserved))
		assert.Empty(t, get(t, clientset, "kube-system").Labels)
	})

	t.Run("repairs the requests namespace when the system namespace fails", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t, namespace(systemNS, nil), namespace(requestsNS, nil))
		clientset.PrependReactor("update", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.UpdateAction).GetObject().(*corev1.Namespace).Name == systemNS {
				return true, nil, k8serrors.NewForbidden(corev1.Resource("namespaces"), systemNS, errors.New("denied"))
			}
			return false, nil, nil
		})
		err := bc.repairNamespaceMarkers(ctx, nb)
		require.Error(t, err)
		assert.True(t, k8serrors.IsForbidden(err))
		assert.Equal(t, requestsLabels, get(t, clientset, requestsNS).Labels)
	})

	t.Run("does not flip a requests namespace shared with the system namespace", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t,
			namespace(systemNS, nil),
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: NVCAOperatorNamespace},
				Data:       map[string]string{agentConfigFile: "agent:\n  requestsNamespace: " + systemNS + "\n"},
			})
		bc.operatorNamespace = NVCAOperatorNamespace
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		updates := countUpdates(clientset)
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		require.NoError(t, bc.repairNamespaceMarkers(ctx, nb))
		assert.Zero(t, *updates, "a settled shared namespace is not rewritten")
		assert.Equal(t, "nvca-operator", get(t, clientset, systemNS).Labels["app.kubernetes.io/managed-by"])
	})

	t.Run("returns a failed update", func(t *testing.T) {
		bc, clientset := newNamespaceCache(t, namespace(systemNS, nil))
		clientset.PrependReactor("update", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewForbidden(corev1.Resource("namespaces"), systemNS, errors.New("denied"))
		})
		err := bc.repairNamespaceMarkers(ctx, nb)
		require.Error(t, err)
		assert.True(t, k8serrors.IsForbidden(err))
	})
}
