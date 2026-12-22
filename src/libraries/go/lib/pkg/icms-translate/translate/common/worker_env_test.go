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

package common

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func TestWorkerEnvClassification(t *testing.T) {
	tests := []struct {
		key          string
		wantRegistry bool
		wantSecret   bool
	}{
		{key: "NVCF_WORKER_TOKEN", wantSecret: true},
		{key: "NVCT_WORKER_TOKEN", wantSecret: true},
		{key: SecretsAssertionTokenEnv, wantSecret: true},
		{key: "TRACING_ACCESS_TOKEN", wantSecret: true},
		{key: "NKEY_SEED", wantSecret: true},
		// A credential added later is protected by its name alone.
		{key: "FUTURE_DEBUG_TOKEN", wantSecret: true},
		{key: "SOME_CLIENT_SECRET", wantSecret: true},
		{key: ContainerRegistriesCredentialsEnv, wantRegistry: true},
		{key: HelmRegistriesCredentialsEnv, wantRegistry: true},
		{key: SidecarRegistryCredentialEnv, wantRegistry: true},
		{key: FunctionContainerCredentialEnvLegacy, wantRegistry: true},
		{key: TaskContainerCredentialEnvLegacy, wantRegistry: true},
		{key: WorkerCredentialEnvLegacy, wantRegistry: true},
		// Names that only contain a credential word are plain settings.
		{key: "FUNCTION_SECRETS_PRESENT"},
		{key: "TOKEN_ENDPOINT"},
		{key: "FUNCTION_ID"},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			assert.Equal(t, tt.wantRegistry, IsWorkerRegistryCredentialEnv(tt.key))
			assert.Equal(t, tt.wantSecret, IsWorkerSecretEnv(tt.key))
		})
	}
}

func TestWorkerEnvEnvVars(t *testing.T) {
	all := map[string]string{
		"FUNCTION_ID":                     "fn-123",
		"NVCF_WORKER_TOKEN":               "wt-123",
		"NKEY_SEED":                       "seed-123",
		SecretsAssertionTokenEnv:          "",
		ContainerRegistriesCredentialsEnv: "registry-cred",
	}
	w := NewWorkerEnv("request", all)

	secret := w.Secret()
	require.NotNil(t, secret)
	assert.Equal(t, WorkerCredentialsSecretName("request"), secret.Name)
	assert.Equal(t, corev1.SecretTypeOpaque, secret.Type)
	assert.Equal(t, map[string]string{"NVCF_WORKER_TOKEN": "wt-123", "NKEY_SEED": "seed-123"}, secret.StringData)

	envs, err := w.EnvVars(all)
	require.NoError(t, err)
	byName := map[string]corev1.EnvVar{}
	for _, e := range envs {
		byName[e.Name] = e
	}
	assert.NotContains(t, byName, ContainerRegistriesCredentialsEnv)
	assert.Equal(t, corev1.EnvVar{Name: "FUNCTION_ID", Value: "fn-123"}, byName["FUNCTION_ID"])
	// An empty credential leaks nothing, and code that checks for it still sees it unset.
	assert.Equal(t, corev1.EnvVar{Name: SecretsAssertionTokenEnv}, byName[SecretsAssertionTokenEnv])
	for _, k := range []string{"NVCF_WORKER_TOKEN", "NKEY_SEED"} {
		e := byName[k]
		assert.Empty(t, e.Value)
		require.NotNil(t, e.ValueFrom)
		require.NotNil(t, e.ValueFrom.SecretKeyRef)
		assert.Equal(t, secret.Name, e.ValueFrom.SecretKeyRef.Name)
		assert.Equal(t, k, e.ValueFrom.SecretKeyRef.Key)
	}

	// Extra settings that are not credentials are allowed.
	extended := map[string]string{"NVCF_WORKER_TOKEN": "wt-123", "LLM_REQUEST_ROUTER_ADDRESS": "router:443"}
	_, err = w.EnvVars(extended)
	require.NoError(t, err)
}

func TestWorkerEnvRejectsCredentialsMissingFromSecret(t *testing.T) {
	w := NewWorkerEnv("request", map[string]string{"NVCF_WORKER_TOKEN": "wt-123"})

	_, err := w.EnvVars(map[string]string{"NVCF_WORKER_TOKEN": "other-value"})
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN")
	_, err = w.EnvVars(map[string]string{"NEW_TOKEN": "new-value"})
	require.ErrorContains(t, err, "NEW_TOKEN")
	_, err = w.EnvVar("NEW_TOKEN", "new-value")
	require.Error(t, err)
}

func TestWorkerEnvWithoutCredentials(t *testing.T) {
	w := NewWorkerEnv("request", map[string]string{"FUNCTION_ID": "fn-123", SecretsAssertionTokenEnv: ""})
	assert.Nil(t, w.Secret())
}

func TestWorkerCredentialsSecretNameIsValid(t *testing.T) {
	name := WorkerCredentialsSecretName(strings.Repeat("a", 300))
	assert.Empty(t, validation.IsDNS1123Subdomain(name))
}

func TestWithoutWorkerRegistryCredentials(t *testing.T) {
	in := map[string]string{"FUNCTION_ID": "fn-123", SidecarRegistryCredentialEnv: "cred", "NVCF_WORKER_TOKEN": "wt"}
	assert.Equal(t, map[string]string{"FUNCTION_ID": "fn-123", "NVCF_WORKER_TOKEN": "wt"}, WithoutWorkerRegistryCredentials(in))
	assert.Contains(t, in, SidecarRegistryCredentialEnv, "the input is not modified")
}
