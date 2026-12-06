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

package mscontroller

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/miniservice"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

func newWorkerIdentityScheme(t *testing.T) *runtime.Scheme {
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, rbacv1.AddToScheme(s))
	return s
}

func assertWorkerIdentityMeta(t *testing.T, meta metav1.ObjectMeta, msName string) {
	assert.Equal(t, msName, meta.Labels[nvcatypes.MiniserviceNameLabel])
	assert.Equal(t, "true", meta.Annotations[nvcatypes.InfraObjectAnnotationKey])
}

func TestEnsureWorkerIdentity_CreatesObjects(t *testing.T) {
	ctx := context.Background()
	const ns, msName = "inst-789", "sr-inst-789-miniservice"
	c := fake.NewClientBuilder().WithScheme(newWorkerIdentityScheme(t)).Build()

	require.NoError(t, ensureWorkerIdentity(ctx, c, ns, msName))

	key := client.ObjectKey{Namespace: ns, Name: miniservice.WorkerServiceAccountName}

	sa := &corev1.ServiceAccount{}
	require.NoError(t, c.Get(ctx, key, sa))
	require.NotNil(t, sa.AutomountServiceAccountToken)
	assert.False(t, *sa.AutomountServiceAccountToken)
	assertWorkerIdentityMeta(t, sa.ObjectMeta, msName)

	role := &rbacv1.Role{}
	require.NoError(t, c.Get(ctx, key, role))
	assert.Empty(t, role.Rules)
	assertWorkerIdentityMeta(t, role.ObjectMeta, msName)

	rb := &rbacv1.RoleBinding{}
	require.NoError(t, c.Get(ctx, key, rb))
	workerName := miniservice.WorkerServiceAccountName
	assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: workerName}, rb.RoleRef)
	assert.Equal(t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: workerName, Namespace: ns}}, rb.Subjects)
	assertWorkerIdentityMeta(t, rb.ObjectMeta, msName)

	// A repeat pass changes nothing.
	require.NoError(t, ensureWorkerIdentity(ctx, c, ns, msName))
	for _, obj := range []client.Object{sa, role, rb} {
		again := obj.DeepCopyObject().(client.Object)
		require.NoError(t, c.Get(ctx, key, again))
		assert.Equal(t, obj.GetResourceVersion(), again.GetResourceVersion(), "%T must not be rewritten", obj)
	}
}

func TestEnsureWorkerIdentity_ResetsDriftedRoleAndBinding(t *testing.T) {
	ctx := context.Background()
	const ns, msName = "inst-789", "sr-inst-789-miniservice"
	name := miniservice.WorkerServiceAccountName

	squattedRole := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""},
			Resources: []string{"secrets"},
			Verbs:     []string{"get", "list"},
		}},
	}
	squattedBinding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects: []rbacv1.Subject{
			{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: ns},
			{Kind: rbacv1.ServiceAccountKind, Name: "attacker", Namespace: ns},
		},
	}
	c := fake.NewClientBuilder().WithScheme(newWorkerIdentityScheme(t)).
		WithObjects(squattedRole, squattedBinding).Build()

	require.NoError(t, ensureWorkerIdentity(ctx, c, ns, msName))

	key := client.ObjectKey{Namespace: ns, Name: name}
	role := &rbacv1.Role{}
	require.NoError(t, c.Get(ctx, key, role))
	assert.Empty(t, role.Rules, "worker Role must be reset to grant nothing")

	rb := &rbacv1.RoleBinding{}
	require.NoError(t, c.Get(ctx, key, rb))
	assert.Equal(t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: ns}}, rb.Subjects,
		"worker RoleBinding must be reset to the single worker subject")
}

// roleRef is immutable: a binding with another roleRef is replaced, not updated.
func TestEnsureWorkerIdentity_ReplacesBindingWithOtherRoleRef(t *testing.T) {
	ctx := context.Background()
	const ns, msName = "inst-789", "sr-inst-789-miniservice"
	name := miniservice.WorkerServiceAccountName

	foreign := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: "old-uid"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "edit"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: ns}},
	}
	c := fake.NewClientBuilder().WithScheme(newWorkerIdentityScheme(t)).WithObjects(foreign).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(
				ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption,
			) error {
				if rb, ok := obj.(*rbacv1.RoleBinding); ok {
					stored := &rbacv1.RoleBinding{}
					err := c.Get(ctx, client.ObjectKeyFromObject(rb), stored)
					if err == nil && stored.RoleRef != rb.RoleRef {
						gk := schema.GroupKind{Group: rbacv1.GroupName, Kind: "RoleBinding"}
						return apierrors.NewInvalid(gk, rb.Name, nil)
					}
				}
				return c.Update(ctx, obj, opts...)
			},
		}).Build()

	require.NoError(t, ensureWorkerIdentity(ctx, c, ns, msName))
	require.NoError(t, ensureWorkerIdentity(ctx, c, ns, msName), "a repeat pass must succeed")

	rb := &rbacv1.RoleBinding{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, rb))
	assert.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}, rb.RoleRef)
	assert.NotEqual(t, foreign.UID, rb.UID, "the binding must be a new object")
}

func TestInjectWorkerTokenVolume(t *testing.T) {
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			ServiceAccountName: "default",
			InitContainers:     []corev1.Container{{Name: "init"}},
			Containers:         []corev1.Container{{Name: "utils"}, {Name: "sidecar"}},
		},
	}

	injectWorkerTokenVolume(pod, "cl-abc123")

	assert.Equal(t, miniservice.WorkerServiceAccountName, pod.Spec.ServiceAccountName)
	require.NotNil(t, pod.Spec.AutomountServiceAccountToken)
	assert.False(t, *pod.Spec.AutomountServiceAccountToken)

	require.Len(t, pod.Spec.Volumes, 1)
	vol := pod.Spec.Volumes[0]
	assert.Equal(t, miniserviceWorkerTokenVolumeName, vol.Name)
	require.NotNil(t, vol.Projected)
	require.Len(t, vol.Projected.Sources, 1)
	sat := vol.Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, sat)
	assert.Equal(t, "nvcf-icms:cl-abc123", sat.Audience)
	require.NotNil(t, sat.ExpirationSeconds)
	assert.EqualValues(t, 900, *sat.ExpirationSeconds)
	assert.Equal(t, "token", sat.Path)

	for _, ctr := range pod.Spec.Containers {
		require.Len(t, ctr.VolumeMounts, 1, ctr.Name)
		assert.Equal(t, miniserviceWorkerTokenMountPath, ctr.VolumeMounts[0].MountPath)
		assert.True(t, ctr.VolumeMounts[0].ReadOnly)
		assert.Contains(t, ctr.Env, corev1.EnvVar{Name: "NVCF_TOKEN_FILE_PATH", Value: "/var/run/secrets/tokens/token"})
		assert.Contains(t, ctr.Env, corev1.EnvVar{Name: "NVCF_IDENTITY_SOURCE", Value: "psat"})
	}
	assert.Empty(t, pod.Spec.InitContainers[0].VolumeMounts, "init containers must not receive the worker token")
	assert.Empty(t, pod.Spec.InitContainers[0].Env)
}

func TestEnsureUtilsPodWorkerIdentity_ErrorClasses(t *testing.T) {
	saResource := schema.GroupResource{Resource: "serviceaccounts"}
	tests := []struct {
		name      string
		createErr error
		wantReady bool
		wantErr   string
	}{
		{name: "success injects the token", wantReady: true},
		{name: "transient error requeues silently", createErr: apierrors.NewServerTimeout(saResource, "create", 1)},
		{
			name:      "conflict requeues silently",
			createErr: apierrors.NewConflict(saResource, miniservice.WorkerServiceAccountName, fmt.Errorf("test")),
		},
		{
			name:      "non-transient error is returned",
			createErr: apierrors.NewForbidden(saResource, miniservice.WorkerServiceAccountName, fmt.Errorf("test")),
			wantErr:   "ensure worker identity for MiniService ms-1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(newWorkerIdentityScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
				Create: func(
					ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption,
				) error {
					if _, ok := obj.(*corev1.ServiceAccount); ok && tt.createErr != nil {
						return tt.createErr
					}
					return c.Create(ctx, obj, opts...)
				},
			}).Build()
			r := &Reconciler{Client: c, ControllerOptions: ControllerOptions{ClusterID: "cl-abc"}}
			ms := &v1alpha1.MiniService{
				ObjectMeta: metav1.ObjectMeta{Name: "ms-1"},
				Spec:       v1alpha1.MiniServiceSpec{Namespace: "inst-1"},
			}
			pod := &corev1.Pod{Spec: corev1.PodSpec{
				ServiceAccountName: "default",
				Containers:         []corev1.Container{{Name: "utils"}},
			}}

			ready, err := r.ensureUtilsPodWorkerIdentity(context.Background(), ms, pod)
			assert.Equal(t, tt.wantReady, ready)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)
				assert.False(t, isTerminal(err))
			} else {
				require.NoError(t, err)
			}
			if tt.wantReady {
				assert.Equal(t, miniservice.WorkerServiceAccountName, pod.Spec.ServiceAccountName)
			} else {
				assert.Equal(t, "default", pod.Spec.ServiceAccountName,
					"the pod must not run as the worker SA without its identity objects")
				assert.Empty(t, pod.Spec.Volumes)
			}
		})
	}
}

func TestInjectWorkerTokenIntoInit(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		InitContainers: []corev1.Container{{Name: common.InitContainerName}, {Name: "ess-init"}},
		Containers:     []corev1.Container{{Name: "utils"}},
	}}
	injectWorkerTokenVolume(pod, "cl-abc123")
	injectWorkerTokenIntoInit(&pod.Spec)

	hasTokenMount := func(c corev1.Container) bool {
		for _, m := range c.VolumeMounts {
			if m.Name == miniserviceWorkerTokenVolumeName && m.MountPath == miniserviceWorkerTokenMountPath && m.ReadOnly {
				return true
			}
		}
		return false
	}
	hasTokenEnv := func(c corev1.Container) bool {
		for _, e := range c.Env {
			if e.Name == miniserviceWorkerTokenFilePathEnvKey && e.Value == miniserviceWorkerTokenFilePath {
				return true
			}
		}
		return false
	}
	assert.True(t, hasTokenMount(pod.Spec.InitContainers[0]), "worker-init mounts the projected token")
	assert.True(t, hasTokenEnv(pod.Spec.InitContainers[0]), "worker-init gets the token file env")
	assert.False(t, hasTokenMount(pod.Spec.InitContainers[1]), "other init containers are left alone")
	assert.True(t, hasTokenMount(pod.Spec.Containers[0]), "utils keeps its mount from injectWorkerTokenVolume")
	assert.Len(t, pod.Spec.Volumes, 1, "the volume is added once")
}

func TestWorkerTokenEligible(t *testing.T) {
	function := &v1alpha1.MiniService{}
	task := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{nvcatypes.TaskIDKey: "task-1"}}}
	eligibleEnv := map[string]string{
		workerGrpcEndpointEnvKey: "https://grpc.example.test",
		workerNkeySeedEnvKey:     "test-nkey-seed",
	}
	with := func(key, value string) map[string]string {
		env := map[string]string{}
		for k, v := range eligibleEnv {
			env[k] = v
		}
		if value == "" {
			delete(env, key)
		} else {
			env[key] = value
		}
		return env
	}

	tests := []struct {
		name    string
		ms      client.Object
		env     map[string]string
		want    bool
		wantWhy string
	}{
		{name: "https endpoint and nkey", ms: function, env: eligibleEnv, want: true},
		{name: "https endpoint upper-case scheme", ms: function, env: with(workerGrpcEndpointEnvKey, "HTTPS://grpc.example.test:443"), want: true},
		{name: "default in-cluster http endpoint", ms: function, env: with(workerGrpcEndpointEnvKey, "http://api.nvcf.svc.cluster.local:9090"), wantWhy: workerGrpcEndpointEnvKey},
		{name: "endpoint missing", ms: function, env: with(workerGrpcEndpointEnvKey, ""), wantWhy: workerGrpcEndpointEnvKey},
		{name: "https endpoint without a host", ms: function, env: with(workerGrpcEndpointEnvKey, "https:grpc.example.test"), wantWhy: workerGrpcEndpointEnvKey},
		{name: "https endpoint with an empty host", ms: function, env: with(workerGrpcEndpointEnvKey, "https://:443"), wantWhy: workerGrpcEndpointEnvKey},
		{name: "endpoint without scheme", ms: function, env: with(workerGrpcEndpointEnvKey, "grpc.example.test:443"), wantWhy: workerGrpcEndpointEnvKey},
		{name: "no nkey (NATS token mode)", ms: function, env: with(workerNkeySeedEnvKey, ""), wantWhy: workerNkeySeedEnvKey},
		{name: "blank nkey", ms: function, env: with(workerNkeySeedEnvKey, "  "), wantWhy: workerNkeySeedEnvKey},
		{name: "task", ms: task, env: eligibleEnv, wantWhy: "task"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, why := workerTokenEligible(tt.ms, tt.env)
			assert.Equal(t, tt.want, got)
			if tt.want {
				assert.Empty(t, why)
			} else {
				assert.Contains(t, why, tt.wantWhy)
			}
		})
	}
}
