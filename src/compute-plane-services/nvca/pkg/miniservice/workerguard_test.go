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

package miniservice

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func podTemplate(sa string) corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{Spec: corev1.PodSpec{ServiceAccountName: sa}}
}

func TestValidateWorkloadObject(t *testing.T) {
	infraMeta := metav1.ObjectMeta{Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"}}
	tokenSecretMeta := func(sa string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: "tok", Annotations: map[string]string{corev1.ServiceAccountNameKey: sa}}
	}
	subject := func(kind, name string) []rbacv1.Subject {
		return []rbacv1.Subject{{Kind: kind, APIGroup: rbacv1.GroupName, Name: name}}
	}
	lws := func(template map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata":   map[string]any{"name": "lws"},
			"spec": map[string]any{"leaderWorkerTemplate": map[string]any{
				"workerTemplate": template,
			}},
		}}
	}
	deprecatedSA := corev1.PodTemplateSpec{Spec: corev1.PodSpec{DeprecatedServiceAccount: "nvcf-worker-x"}}
	tests := []struct {
		name    string
		obj     client.Object
		wantErr string
	}{
		{name: "nil object", obj: nil},
		{
			name:    "pod with exact worker SA",
			obj:     &corev1.Pod{Spec: corev1.PodSpec{ServiceAccountName: "nvcf-worker"}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "pod with prefixed worker SA",
			obj:     &corev1.Pod{Spec: corev1.PodSpec{ServiceAccountName: "nvcf-worker-inst-1"}},
			wantErr: "worker ServiceAccount",
		},
		{
			name: "pod with regular SA",
			obj:  &corev1.Pod{Spec: corev1.PodSpec{ServiceAccountName: "miniservice-instance-permissions"}},
		},
		{name: "pod with empty SA", obj: &corev1.Pod{}},
		{
			name:    "pod with worker SA in the deprecated field",
			obj:     &corev1.Pod{Spec: corev1.PodSpec{DeprecatedServiceAccount: "nvcf-worker"}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "deployment with worker SA in the deprecated field",
			obj:     &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: deprecatedSA}},
			wantErr: "worker ServiceAccount",
		},
		{
			name: "pod with regular SA in the deprecated field",
			obj:  &corev1.Pod{Spec: corev1.PodSpec{DeprecatedServiceAccount: "app"}},
		},
		{
			name: "pod with similar but distinct SA",
			obj:  &corev1.Pod{Spec: corev1.PodSpec{ServiceAccountName: "nvcf-workers"}},
		},
		{
			name:    "deployment",
			obj:     &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: podTemplate("nvcf-worker")}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "replicaset",
			obj:     &appsv1.ReplicaSet{Spec: appsv1.ReplicaSetSpec{Template: podTemplate("nvcf-worker")}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "statefulset",
			obj:     &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{Template: podTemplate("nvcf-worker")}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "daemonset",
			obj:     &appsv1.DaemonSet{Spec: appsv1.DaemonSetSpec{Template: podTemplate("nvcf-worker")}},
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "job",
			obj:     &batchv1.Job{Spec: batchv1.JobSpec{Template: podTemplate("nvcf-worker")}},
			wantErr: "worker ServiceAccount",
		},
		{
			name: "cronjob",
			obj: &batchv1.CronJob{Spec: batchv1.CronJobSpec{
				JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: podTemplate("nvcf-worker")}},
			}},
			wantErr: "worker ServiceAccount",
		},
		{
			name: "replicationcontroller",
			obj: &corev1.ReplicationController{Spec: corev1.ReplicationControllerSpec{
				Template: &corev1.PodTemplateSpec{Spec: corev1.PodSpec{ServiceAccountName: "nvcf-worker"}},
			}},
			wantErr: "worker ServiceAccount",
		},
		{name: "replicationcontroller without a template", obj: &corev1.ReplicationController{}},
		{
			name: "deployment with regular SA",
			obj:  &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: podTemplate("app")}},
		},
		{
			name:    "serviceaccount named nvcf-worker",
			obj:     &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker"}},
			wantErr: "reserved worker identity name",
		},
		{
			name: "serviceaccount with other name",
			obj:  &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "app"}},
		},
		{
			name:    "role named nvcf-worker",
			obj:     &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker"}},
			wantErr: "reserved worker identity name",
		},
		{
			name:    "rolebinding named nvcf-worker",
			obj:     &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker"}},
			wantErr: "reserved worker identity name",
		},
		{
			name: "rolebinding granting to worker SA",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "nvcf-worker"}},
			},
			wantErr: "grants permissions to worker ServiceAccount",
		},
		{
			name: "rolebinding granting to the worker SA as a User",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   subject(rbacv1.UserKind, "system:serviceaccount:inst-789:nvcf-worker"),
			},
			wantErr: "grants permissions to worker ServiceAccount",
		},
		{
			name: "rolebinding granting to a prefixed worker SA as a User",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   subject(rbacv1.UserKind, "system:serviceaccount:inst-789:nvcf-worker-x"),
			},
			wantErr: "grants permissions to worker ServiceAccount",
		},
		{
			name: "rolebinding granting to an app SA as a User",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   subject(rbacv1.UserKind, "system:serviceaccount:inst-789:app"),
			},
		},
		{
			name: "rolebinding granting to a plain User named like the worker SA",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: "nvcf-worker"}},
			},
		},
		{
			name: "rolebinding granting to the namespace ServiceAccount group",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   subject(rbacv1.GroupKind, "system:serviceaccounts:inst-789"),
			},
		},
		{
			name: "deployment pod template claiming infra annotation",
			obj: &appsv1.Deployment{
				Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{ObjectMeta: infraMeta}},
			},
			wantErr: "annotation in its template",
		},
		{
			name:    "job pod template claiming infra annotation",
			obj:     &batchv1.Job{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: infraMeta}}},
			wantErr: "annotation in its template",
		},
		{
			name: "cronjob job template claiming infra annotation",
			obj: &batchv1.CronJob{
				Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{ObjectMeta: infraMeta}},
			},
			wantErr: "annotation in its template",
		},
		{
			name: "cronjob pod template claiming infra annotation",
			obj: &batchv1.CronJob{Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{ObjectMeta: infraMeta},
			}}}},
			wantErr: "annotation in its template",
		},
		{
			name: "statefulset pod template with other annotations",
			obj: &appsv1.StatefulSet{Spec: appsv1.StatefulSetSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"app": "x"}},
				},
			}},
		},
		{
			name: "token secret for the worker SA",
			obj: &corev1.Secret{
				ObjectMeta: tokenSecretMeta("nvcf-worker"),
				Type:       corev1.SecretTypeServiceAccountToken,
			},
			wantErr: "requests a token for worker ServiceAccount",
		},
		{
			name: "token secret for an app SA",
			obj: &corev1.Secret{
				ObjectMeta: tokenSecretMeta("app"),
				Type:       corev1.SecretTypeServiceAccountToken,
			},
		},
		{
			name: "opaque secret naming the worker SA",
			obj: &corev1.Secret{
				ObjectMeta: tokenSecretMeta("nvcf-worker"),
				Type:       corev1.SecretTypeOpaque,
			},
		},
		{
			name: "rolebinding granting to app SA",
			obj: &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: "app-binding"},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "app"}},
			},
		},
		{
			name: "workload object claiming infra annotation",
			obj: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
				Name:        "cm",
				Annotations: map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
			}},
			wantErr: "may not carry",
		},
		{name: "unrelated kind", obj: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm"}}},
		{
			name:    "extra kind with worker SA in a nested pod template",
			obj:     lws(map[string]any{"spec": map[string]any{"serviceAccountName": "nvcf-worker"}}),
			wantErr: "worker ServiceAccount",
		},
		{
			name:    "extra kind with worker SA in the deprecated field",
			obj:     lws(map[string]any{"spec": map[string]any{"serviceAccount": "nvcf-worker-x"}}),
			wantErr: "worker ServiceAccount",
		},
		{
			name: "extra kind with infra annotation in a nested pod template",
			obj: lws(map[string]any{"metadata": map[string]any{
				"annotations": map[string]any{nvcatypes.InfraObjectAnnotationKey: "true"},
			}}),
			wantErr: "may not carry",
		},
		{
			name: "extra kind with worker SA inside a list",
			obj: &unstructured.Unstructured{Object: map[string]any{
				"kind":     "Custom",
				"metadata": map[string]any{"name": "c"},
				"spec": map[string]any{"services": []any{
					map[string]any{"podSpec": map[string]any{"serviceAccountName": "nvcf-worker"}},
				}},
			}},
			wantErr: "worker ServiceAccount",
		},
		{
			name: "extra kind with a regular SA and annotations",
			obj: lws(map[string]any{
				"metadata": map[string]any{"annotations": map[string]any{"app": "x"}},
				"spec":     map[string]any{"serviceAccountName": "app"},
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateWorkloadObject(tt.obj)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestValidateWorkloadObjects_JoinsErrors(t *testing.T) {
	err := ValidateWorkloadObjects([]client.Object{
		&corev1.Pod{Spec: corev1.PodSpec{ServiceAccountName: "nvcf-worker"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ok"}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker"}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "worker ServiceAccount")
	assert.Contains(t, err.Error(), "reserved worker identity name")
	assert.NoError(t, ValidateWorkloadObjects(nil))
}

func TestBuildWorkerAuth(t *testing.T) {
	const ns = "inst-789"
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker", Namespace: ns, UID: types.UID("sa-uid")},
	}
	infra := map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"}
	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "utils", Namespace: ns, UID: types.UID("pod-uid"), Annotations: infra},
		Spec:       corev1.PodSpec{ServiceAccountName: "nvcf-worker"},
	}

	t.Run("registers infra-owned worker pod", func(t *testing.T) {
		auth := BuildWorkerAuth(ns, sa, workerPod)
		require.NotNil(t, auth)
		assert.Equal(t, "system:serviceaccount:inst-789:nvcf-worker", auth.Sub)
		assert.Equal(t, ns, auth.Namespace)
		assert.Equal(t, "sa-uid", auth.SAuid)
		assert.Equal(t, []nvcatypes.WorkerIdentifier{{Name: "utils", UID: "pod-uid"}}, auth.WorkerIdentifiers)
	})

	t.Run("ignores pods that bind the SA without the infra annotation", func(t *testing.T) {
		rogue := workerPod.DeepCopy()
		rogue.Name = "rogue"
		rogue.UID = types.UID("rogue-uid")
		rogue.Annotations = nil
		auth := BuildWorkerAuth(ns, sa, workerPod, rogue)
		require.NotNil(t, auth)
		assert.Len(t, auth.WorkerIdentifiers, 1)
		assert.Equal(t, "utils", auth.WorkerIdentifiers[0].Name)
	})

	t.Run("ignores pods with another SA or namespace", func(t *testing.T) {
		otherSA := workerPod.DeepCopy()
		otherSA.Spec.ServiceAccountName = "default"
		otherNS := workerPod.DeepCopy()
		otherNS.Namespace = "elsewhere"
		assert.Nil(t, BuildWorkerAuth(ns, sa, otherSA, otherNS))
	})

	t.Run("nil when SA is missing, misnamed, or has no UID", func(t *testing.T) {
		assert.Nil(t, BuildWorkerAuth(ns, nil, workerPod))
		otherSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns, UID: "x"}}
		assert.Nil(t, BuildWorkerAuth(ns, otherSA, workerPod))
		noUIDSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "nvcf-worker", Namespace: ns}}
		assert.Nil(t, BuildWorkerAuth(ns, noUIDSA, workerPod))
	})
}

func TestWorkerSubjectAndNames(t *testing.T) {
	assert.Equal(t, "system:serviceaccount:ns-a:nvcf-worker", WorkerSubject("ns-a"))
	assert.True(t, IsWorkerServiceAccountName("nvcf-worker"))
	assert.True(t, IsWorkerServiceAccountName("nvcf-worker-abc"))
	assert.False(t, IsWorkerServiceAccountName("nvcf-workers"))
	assert.False(t, IsWorkerServiceAccountName(""))
}
