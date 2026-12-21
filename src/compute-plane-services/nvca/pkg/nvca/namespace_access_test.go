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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/storage"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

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

// TestBackendK8sCacheStartBindsAgent checks that the agent binds itself in
// the requests namespace and the model cache namespace while it starts.
func TestBackendK8sCacheStartBindsAgent(t *testing.T) {
	ctx, cancel := context.WithCancel(newTestContext())
	t.Cleanup(cancel)

	b := NewBackendk8sCacheBuilder().WithNamespaceLabels(labels.Set{"foo": "bar"})
	bc, _, err := b.WithClients(mockKubeClients()).Start(ctx)
	require.NoError(t, err)

	for _, namespace := range []string{bc.podInstanceNamespace, storage.ModelCacheInitNamespace} {
		rb, err := bc.clients.K8s.RbacV1().RoleBindings(namespace).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		require.NoError(t, err, "namespace %s", namespace)
		assert.Contains(t, rb.Subjects, k8sutil.AgentSubject(bc.systemNamespace), "namespace %s", namespace)
	}
}

// TestInstanceNamespaceInformerBindsAgent checks that the agent binds itself
// in every function namespace that exists, including those an earlier agent
// version created, and skips namespaces being deleted and namespaces that are
// not NVCA's.
func TestInstanceNamespaceInformerBindsAgent(t *testing.T) {
	ctx, cancel := context.WithCancel(newTestContext())
	t.Cleanup(cancel)

	witLabels := map[string]string{nvcatypes.WorkloadInstanceTypeLabel: nvcatypes.WorkloadInstanceTypeValueMiniService}
	client := fakek8sclient.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-existing", Labels: witLabels}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-terminating", Labels: witLabels},
			Status: corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "customer"}},
	)
	c := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: client}, systemNamespace: "nvca-system"}
	require.NoError(t, c.initInstanceNamespaceInformer(ctx))

	bound := func(namespace string) bool {
		_, err := client.RbacV1().RoleBindings(namespace).Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		return err == nil
	}
	require.Eventually(t, func() bool { return bound("sr-existing") }, 10*time.Second, 50*time.Millisecond)

	// A function namespace created after the agent started is bound too.
	_, err := client.CoreV1().Namespaces().Create(ctx,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-new", Labels: witLabels}}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return bound("sr-new") }, 10*time.Second, 50*time.Millisecond)

	assert.False(t, bound("sr-terminating"))
	assert.False(t, bound("customer"))
}

// TestInstanceNamespaceAccessRetries checks that a failed binding is retried
// rather than dropped.
func TestInstanceNamespaceAccessRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(newTestContext())
	t.Cleanup(cancel)

	client := fakek8sclient.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-1",
		Labels: map[string]string{nvcatypes.WorkloadInstanceTypeLabel: nvcatypes.WorkloadInstanceTypeValueMiniService}}})
	var failures atomic.Int32
	client.PrependReactor("create", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failures.Add(1) <= 2 {
			return true, nil, k8serrors.NewServiceUnavailable("try again")
		}
		return false, nil, nil
	})
	c := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: client}, systemNamespace: "nvca-system"}
	require.NoError(t, c.initInstanceNamespaceInformer(ctx))

	require.Eventually(t, func() bool {
		_, err := client.RbacV1().RoleBindings("sr-1").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
}

// TestEnsureHelmChartRBACFromConfigMap_BindsAgentFirst checks that the agent
// binds itself in the namespace before it grants the instance Role there, and
// grants nothing when it cannot bind itself.
func TestEnsureHelmChartRBACFromConfigMap_BindsAgentFirst(t *testing.T) {
	ctx := newTestContext()
	clients := mockKubeClients()
	bc := &BackendK8sCache{clients: clients, systemNamespace: SystemNamespace}

	_, err := bc.ensureHelmChartRBACFromConfigMap(ctx, "test-ns", newHelmInstanceRBACConfigMap())
	require.NoError(t, err)
	rb, err := clients.K8s.RbacV1().RoleBindings("test-ns").Get(ctx, k8sutil.NamespacedRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, []rbacv1.Subject{k8sutil.AgentSubject(SystemNamespace)}, rb.Subjects)

	denied := mockKubeClients()
	denied.K8s.(*fakek8sclient.Clientset).PrependReactor("create", "rolebindings",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewForbidden(rbacv1.Resource("rolebindings"), "", assert.AnError)
		})
	bc = &BackendK8sCache{clients: denied, systemNamespace: SystemNamespace}
	_, err = bc.ensureHelmChartRBACFromConfigMap(ctx, "test-ns", newHelmInstanceRBACConfigMap())
	require.Error(t, err)
	_, err = denied.K8s.RbacV1().Roles("test-ns").Get(ctx, helmChartInstanceRoleName, metav1.GetOptions{})
	assert.True(t, k8serrors.IsNotFound(err), "no Role may be granted before the agent is bound")
}

// TestNamespaceAccessWorkerDropsGoneNamespaces checks that a failed binding
// is retried only while the namespace exists and is not being deleted.
func TestNamespaceAccessWorkerDropsGoneNamespaces(t *testing.T) {
	now := metav1.Now()
	for _, tc := range []struct {
		name      string
		namespace *corev1.Namespace
		retried   bool
	}{
		{name: "deleted", retried: false},
		{name: "terminating", namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-1"},
			Status: corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating}}, retried: false},
		{name: "being deleted", namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-1",
			DeletionTimestamp: &now, Finalizers: []string{"kubernetes"}}}, retried: false},
		{name: "recreated without the workload label", namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-1"}}},
		{name: "active", namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sr-1",
			Labels: map[string]string{nvcatypes.WorkloadInstanceTypeLabel: "miniservice"}}}, retried: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(newTestContext())
			t.Cleanup(cancel)
			client := fakek8sclient.NewSimpleClientset()
			var bindAttempts atomic.Int32
			client.PrependReactor("create", "rolebindings", func(k8stesting.Action) (bool, runtime.Object, error) {
				bindAttempts.Add(1)
				return true, nil, k8serrors.NewForbidden(rbacv1.Resource("rolebindings"), "", assert.AnError)
			})
			indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			if tc.namespace != nil {
				require.NoError(t, indexer.Add(tc.namespace))
			}
			c := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: client}, systemNamespace: "nvca-system",
				instanceNamespaceLister: corelisters.NewNamespaceLister(indexer)}
			wq := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
			t.Cleanup(wq.ShutDown)
			go c.runNamespaceAccessWorker(ctx, wq)

			wq.Add("sr-1")
			if tc.retried {
				require.Eventually(t, func() bool { return wq.NumRequeues("sr-1") > 0 }, 5*time.Second, 10*time.Millisecond)
				return
			}
			require.Eventually(t, func() bool { return wq.Len() == 0 }, 5*time.Second, 10*time.Millisecond)
			time.Sleep(100 * time.Millisecond)
			assert.Zero(t, wq.NumRequeues("sr-1"), "a gone namespace must not be retried")
			assert.Zero(t, wq.Len())
			assert.Zero(t, bindAttempts.Load(), "the agent must not be bound in a namespace that is not an active instance namespace")
		})
	}
}
