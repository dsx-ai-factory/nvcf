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

package k8sutil

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// accessAfter makes the fake clientset deny access reviews until n have
// been made, as a real API server does while its RBAC cache catches up.
func accessAfter(c *fake.Clientset, n int32) *atomic.Int32 {
	var calls atomic.Int32
	c.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		ssar := a.(k8stesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview).DeepCopy()
		ssar.Status.Allowed = calls.Add(1) > n
		return true, ssar, nil
	})
	return &calls
}

func shortAccessTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := NamespaceAccessTimeout
	NamespaceAccessTimeout = d
	t.Cleanup(func() { NamespaceAccessTimeout = old })
}

func TestEnsureNamespaceAccess_CreatesBindingAndWaits(t *testing.T) {
	ctx := context.Background()
	c := fake.NewSimpleClientset()
	calls := accessAfter(c, 2)
	agent := AgentSubject("nvca-system")

	require.NoError(t, EnsureNamespaceAccess(ctx, c, "sr-1", []rbacv1.Subject{agent}))

	rb, err := c.RbacV1().RoleBindings("sr-1").Get(ctx, NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: NamespacedRoleName}, rb.RoleRef)
	assert.Equal(t, []rbacv1.Subject{agent}, rb.Subjects)
	assert.Equal(t, int32(3), calls.Load(), "must keep checking until access is granted")
}

func TestEnsureNamespaceAccess_AddsMissingSubjectAndKeepsOthers(t *testing.T) {
	ctx := context.Background()
	operator := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}
	agent := AgentSubject("nvca-system")
	c := fake.NewSimpleClientset(&rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: NamespacedRoleBindingName, Namespace: "nvca-system"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: NamespacedRoleName},
		Subjects:   []rbacv1.Subject{operator},
	})
	accessAfter(c, 0)

	require.NoError(t, EnsureNamespaceAccess(ctx, c, "nvca-system", []rbacv1.Subject{agent}))

	rb, err := c.RbacV1().RoleBindings("nvca-system").Get(ctx, NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []rbacv1.Subject{operator, agent}, rb.Subjects)
}

func TestEnsureNamespaceAccess_RefusesForeignRoleRef(t *testing.T) {
	ctx := context.Background()
	c := fake.NewSimpleClientset(&rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: NamespacedRoleBindingName, Namespace: "sr-1"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
	})
	accessAfter(c, 0)

	err := EnsureNamespaceAccess(ctx, c, "sr-1", []rbacv1.Subject{AgentSubject("nvca-system")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cluster-admin")
}

func TestEnsureNamespaceAccess_FailsWhenAccessNeverGranted(t *testing.T) {
	shortAccessTimeout(t, 600*time.Millisecond)
	c := fake.NewSimpleClientset()
	accessAfter(c, 1<<30)

	err := EnsureNamespaceAccess(context.Background(), c, "sr-1", []rbacv1.Subject{AgentSubject("nvca-system")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not granted")
}

func TestEnsureNamespaceAccess_FailsWhenAccessReviewErrors(t *testing.T) {
	shortAccessTimeout(t, 600*time.Millisecond)
	c := fake.NewSimpleClientset()
	c.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("access reviews unavailable")
	})

	err := EnsureNamespaceAccess(context.Background(), c, "sr-1", []rbacv1.Subject{AgentSubject("nvca-system")})
	require.Error(t, err, "an access review that cannot run must not count as access")
	assert.Contains(t, err.Error(), "access reviews unavailable")
}

func TestEnsureNamespaceAccess_RejectsEmptyNamespace(t *testing.T) {
	err := EnsureNamespaceAccess(context.Background(), fake.NewSimpleClientset(), "", nil)
	require.Error(t, err)
}

// The operator and the agent can both find the binding missing and both
// create it. The one that loses the create must merge its subject into the
// binding the other created, not drop it.
func TestBindNamespacedRole_MergesAfterLosingCreateRace(t *testing.T) {
	agent := AgentSubject("nvca-system")
	operator := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}
	kube := fake.NewSimpleClientset()
	var raced atomic.Bool
	kube.PrependReactor("create", "rolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if raced.Swap(true) {
			return false, nil, nil
		}
		// The other writer's create lands first.
		winner := a.(k8stesting.CreateAction).GetObject().(*rbacv1.RoleBinding).DeepCopy()
		winner.Subjects = []rbacv1.Subject{agent}
		require.NoError(t, kube.Tracker().Add(winner))
		return true, nil, k8serrors.NewAlreadyExists(rbacv1.Resource("rolebindings"), winner.Name)
	})

	require.NoError(t, BindNamespacedRole(context.Background(), kube, "sr-1", []rbacv1.Subject{operator}))
	rb, err := kube.RbacV1().RoleBindings("sr-1").Get(context.Background(), NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []rbacv1.Subject{agent, operator}, rb.Subjects)
}

// A concurrent update between the read and the write is retried with a
// fresh read instead of failing the caller.
func TestBindNamespacedRole_RetriesUpdateConflict(t *testing.T) {
	agent := AgentSubject("nvca-system")
	operator := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: "nvca-operator", Name: "nvca-operator"}
	kube := fake.NewSimpleClientset(&rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: NamespacedRoleBindingName, Namespace: "sr-1"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: NamespacedRoleName},
		Subjects:   []rbacv1.Subject{operator},
	})
	var conflicts atomic.Int32
	kube.PrependReactor("update", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
		if conflicts.Add(1) == 1 {
			return true, nil, k8serrors.NewConflict(rbacv1.Resource("rolebindings"), NamespacedRoleBindingName, errors.New("modified"))
		}
		return false, nil, nil
	})

	require.NoError(t, BindNamespacedRole(context.Background(), kube, "sr-1", []rbacv1.Subject{agent}))
	rb, err := kube.RbacV1().RoleBindings("sr-1").Get(context.Background(), NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []rbacv1.Subject{operator, agent}, rb.Subjects)
	assert.Equal(t, int32(2), conflicts.Load())
}
