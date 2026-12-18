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

package nvca

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
)

// TestMain replaces the namespace access step for the package's tests. Fake
// clientsets answer every access review with "denied", so the real step would
// wait out its timeout. The replacement still writes the RoleBinding, so tests
// that inspect it see what production writes.
func TestMain(m *testing.M) {
	ensureNamespaceAccess = bindWithoutWaiting
	os.Exit(m.Run())
}

func bindWithoutWaiting(ctx context.Context, kube kubernetes.Interface, namespace string, subjects []rbacv1.Subject) error {
	_, err := kube.RbacV1().RoleBindings(namespace).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: k8sutil.NamespacedRoleBindingName, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: k8sutil.NamespacedRoleName},
		Subjects:   subjects,
	}, metav1.CreateOptions{})
	if k8serrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// TestEnsureAgentNamespaceAccess runs the production step against a fake
// clientset that grants access, and checks it binds the agent ServiceAccount
// of the configured system namespace.
func TestEnsureAgentNamespaceAccess(t *testing.T) {
	saved := ensureNamespaceAccess
	ensureNamespaceAccess = k8sutil.EnsureNamespaceAccess
	t.Cleanup(func() { ensureNamespaceAccess = saved })

	client := fakek8sclient.NewSimpleClientset()
	client.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authorizationv1.SelfSubjectAccessReview{
			Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true},
		}, nil
	})
	c := &BackendK8sCache{
		clients:         &kubeclients.KubeClients{K8s: client},
		systemNamespace: "custom-system",
	}

	require.NoError(t, c.ensureAgentNamespaceAccess(t.Context(), "sr-1"))

	rb, err := client.RbacV1().RoleBindings("sr-1").Get(t.Context(), k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, k8sutil.NamespacedRoleName, rb.RoleRef.Name)
	assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject("custom-system")}, rb.Subjects)
}

// TestEnsureAgentNamespaceAccess_DeniedFails checks that a namespace the
// agent cannot get access to is reported, not silently used.
func TestEnsureAgentNamespaceAccess_DeniedFails(t *testing.T) {
	saved := ensureNamespaceAccess
	ensureNamespaceAccess = k8sutil.EnsureNamespaceAccess
	t.Cleanup(func() { ensureNamespaceAccess = saved })

	client := fakek8sclient.NewSimpleClientset()
	client.PrependReactor("create", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(rbacv1.Resource("rolebindings"), k8sutil.NamespacedRoleBindingName,
			assert.AnError)
	})
	c := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: client}, systemNamespace: "nvca-system"}

	err := c.ensureAgentNamespaceAccess(t.Context(), "kube-system")
	require.Error(t, err)
	assert.True(t, k8serrors.IsForbidden(err))
}
