/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

func TestTranslateReturnsNilWhenCacheArtifactsDisabled(t *testing.T) {
	objs, err := Translate(&common.CacheLaunchSpecification{}, nil, nil, common.WorkerEnv{}, "task-id")

	require.NoError(t, err)
	assert.Nil(t, objs)
}

func TestTranslateCreatesPVCAndInitJob(t *testing.T) {
	objs, err := Translate(
		&common.CacheLaunchSpecification{
			CacheArtifacts: true,
			CacheSize:      1,
		},
		map[string]string{
			common.InitImageEnv:                      "nvcr.io/nvidia/init:latest",
			common.SecretsAssertionTokenEnv:          "assertion-token",
			common.ContainerRegistriesCredentialsEnv: "registry-cred",
			common.SidecarRegistryCredentialEnv:      "sidecar-cred",
		},
		[]*corev1.Secret{{ObjectMeta: metav1ObjectMeta("pull-secret")}},
		common.WorkerEnv{},
		"task-id",
	)

	require.NoError(t, err)
	require.Len(t, objs, 2)

	pvc, ok := objs[0].(*corev1.PersistentVolumeClaim)
	require.True(t, ok)
	assert.Equal(t, "rw-pvc-task-id", pvc.Name)
	storageRequest := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.Equal(t, int64(minCacheSize), storageRequest.Value())

	job, ok := objs[1].(*batchv1.Job)
	require.True(t, ok)
	assert.Equal(t, "writer-job-task-id", job.Name)
	assert.Equal(t, "nvcr.io/nvidia/init:latest", job.Spec.Template.Spec.Containers[0].Image)
	assert.Equal(t, "pull-secret", job.Spec.Template.Spec.ImagePullSecrets[0].Name)
	jobEnv := envNames(job.Spec.Template.Spec.Containers[0].Env)
	assert.NotContains(t, jobEnv, common.SecretsAssertionTokenEnv)
	assert.NotContains(t, jobEnv, common.ContainerRegistriesCredentialsEnv)
	assert.NotContains(t, jobEnv, common.SidecarRegistryCredentialEnv)
	assert.Contains(t, jobEnv, common.InitImageEnv)
}

func TestNewModelDataVolumeMounts(t *testing.T) {
	mounts := NewModelDataVolumeMounts()

	require.Len(t, mounts, 2)
	assert.Equal(t, ModelDataVolumeName, mounts[0].Name)
	assert.Equal(t, ModelDirPath, mounts[0].MountPath)
	assert.Equal(t, ModelDataVolumeName, mounts[1].Name)
	assert.Equal(t, ResourceDirPath, mounts[1].MountPath)
}

func envNames(envs []corev1.EnvVar) []string {
	names := make([]string, 0, len(envs))
	for _, env := range envs {
		names = append(names, env.Name)
	}
	return names
}

func metav1ObjectMeta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name}
}

func TestTranslateWriterJobReadsCredentialsFromSecret(t *testing.T) {
	env := map[string]string{
		common.InitImageEnv:                      "nvcr.io/nvidia/init:latest",
		"FUNCTION_ID":                            "fn-123",
		"NVCF_WORKER_TOKEN":                      "nvcf-worker-token-value-0001",
		"NVCT_WORKER_TOKEN":                      "nvct-worker-token-value-0002",
		common.TracingAccessTokenEnv:             "tracing-access-token-value-03",
		common.NKeySeedEnv:                       "nkey-seed-value-000000000004",
		common.SecretsAssertionTokenEnv:          "assertion-token-value-000005",
		"FUTURE_DEBUG_TOKEN":                     "future-debug-token-value-006",
		common.ContainerRegistriesCredentialsEnv: "registry-credential-value-07",
	}
	workerEnv := common.NewWorkerEnv("sr-abc", env)
	objs, err := Translate(&common.CacheLaunchSpecification{CacheArtifacts: true},
		env, nil, workerEnv, "handle")
	require.NoError(t, err)
	require.NoError(t, common.CheckNoWorkerCredentialValues(env, objs),
		"the writer Job holds no credential value")

	job := objs[1].(*batchv1.Job)
	byName := map[string]corev1.EnvVar{}
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		byName[e.Name] = e
	}
	secretName := workerEnv.SecretName()
	for _, k := range []string{"NVCF_WORKER_TOKEN", "NVCT_WORKER_TOKEN", common.TracingAccessTokenEnv} {
		e, ok := byName[k]
		require.True(t, ok, "%s is given to the writer", k)
		assert.Empty(t, e.Value, k)
		require.NotNil(t, e.ValueFrom, k)
		require.NotNil(t, e.ValueFrom.SecretKeyRef, k)
		assert.Equal(t, secretName, e.ValueFrom.SecretKeyRef.Name, k)
		assert.Equal(t, k, e.ValueFrom.SecretKeyRef.Key, k)
	}
	for _, k := range []string{
		common.NKeySeedEnv, common.SecretsAssertionTokenEnv, "FUTURE_DEBUG_TOKEN",
		common.ContainerRegistriesCredentialsEnv,
	} {
		assert.NotContains(t, byName, k, "the writer does not read %s", k)
	}
	assert.Equal(t, "fn-123", byName["FUNCTION_ID"].Value, "plain settings keep their values")
}

func TestTranslateWriterJobFailsWithoutMatchingSecret(t *testing.T) {
	env := map[string]string{"NVCF_WORKER_TOKEN": "nvcf-worker-token-value-0001"}
	_, err := Translate(&common.CacheLaunchSpecification{CacheArtifacts: true},
		env, nil, common.WorkerEnv{}, "handle")
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN",
		"a credential the Secret does not hold fails the translation, never becomes a literal")
}
