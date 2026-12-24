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
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		{key: "SERVICE_API_KEY", wantSecret: true},
		{key: "REGISTRY_AUTH", wantSecret: true},
		{key: "PRIVATE_KEY", wantSecret: true},
		{key: ContainerRegistriesCredentialsEnv, wantRegistry: true},
		{key: HelmRegistriesCredentialsEnv, wantRegistry: true},
		{key: SidecarRegistryCredentialEnv, wantRegistry: true},
		{key: FunctionContainerCredentialEnvLegacy, wantRegistry: true},
		{key: TaskContainerCredentialEnvLegacy, wantRegistry: true},
		{key: WorkerCredentialEnvLegacy, wantRegistry: true},
		// Names that only contain a credential word are plain settings.
		{key: "FUNCTION_SECRETS_PRESENT"},
		{key: "TOKEN_ENDPOINT"},
		{key: "LLM_CREDENTIAL_MANAGER_IMAGE"},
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
	assert.Equal(t, w.SecretName(), secret.Name)
	assert.True(t, strings.HasPrefix(secret.Name, WorkerCredentialsSecretPrefix))
	assert.True(t, strings.HasSuffix(secret.Name, "-request"))
	assert.Equal(t, corev1.SecretTypeOpaque, secret.Type)
	assert.Equal(t, map[string]string{"NVCF_WORKER_TOKEN": "wt-123", "NKEY_SEED": "seed-123"}, secret.StringData)

	envs, err := w.EnvVars(WorkerUtilsContainer, all)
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
	_, err = w.EnvVars(WorkerRouterContainer, extended)
	require.NoError(t, err)
}

func TestWorkerEnvRejectsCredentialsMissingFromSecret(t *testing.T) {
	w := NewWorkerEnv("request", map[string]string{"NVCF_WORKER_TOKEN": "wt-123"})

	_, err := w.EnvVars(WorkerUtilsContainer, map[string]string{"NVCF_WORKER_TOKEN": "other-value"})
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN")
	_, err = w.EnvVars(WorkerUtilsContainer, map[string]string{"NEW_TOKEN": "new-value"})
	require.ErrorContains(t, err, "NEW_TOKEN")
	_, err = w.EnvVar("NEW_TOKEN", "new-value")
	require.Error(t, err)
}

func TestWorkerEnvWithoutCredentials(t *testing.T) {
	w := NewWorkerEnv("request", map[string]string{"FUNCTION_ID": "fn-123", SecretsAssertionTokenEnv: ""})
	assert.Nil(t, w.Secret())
}

func TestWorkerCredentialsSecretNameIsValid(t *testing.T) {
	creds := map[string]string{"NVCF_WORKER_TOKEN": "wt-123"}
	name := WorkerCredentialsSecretName(strings.Repeat("a", 300), creds)
	assert.Empty(t, validation.IsDNS1123Subdomain(name))
	assert.Equal(t, WorkerCredentialsSecretName("", creds), name[:len(WorkerCredentialsSecretName("", creds))],
		"truncation keeps the credentials digest")
	assert.Empty(t, validation.IsDNS1123Subdomain(WorkerCredentialsSecretName("", creds)))

	// The prefix, digest and separator take 51 characters, so 202 characters
	// of the request name fit. Cut points on a separator must not end the name.
	for _, nameBase := range []string{
		strings.Repeat("a", 201) + "-b",
		strings.Repeat("a", 201) + ".b",
		strings.Repeat("a", 200) + "--b",
		strings.Repeat("a", 201) + "-",
	} {
		name := WorkerCredentialsSecretName(nameBase, creds)
		assert.Empty(t, validation.IsDNS1123Subdomain(name), "request name of %d characters", len(nameBase))
		assert.True(t, strings.HasPrefix(name, WorkerCredentialsSecretName("", creds)), "the digest is kept")
	}
}

// TestWorkerCredentialsSecretNameNotDerivable checks that the Secret name
// cannot be derived from the request name alone: a workload's own pods know
// the request name but not its credentials.
func TestWorkerCredentialsSecretNameNotDerivable(t *testing.T) {
	a := WorkerCredentialsSecretName("sr-abc", map[string]string{"NVCF_WORKER_TOKEN": "token-a", NKeySeedEnv: "seed"})
	assert.Equal(t, a, WorkerCredentialsSecretName("sr-abc", map[string]string{NKeySeedEnv: "seed", "NVCF_WORKER_TOKEN": "token-a"}),
		"the same credentials give the same name")
	assert.NotEqual(t, a, WorkerCredentialsSecretName("sr-abc", map[string]string{"NVCF_WORKER_TOKEN": "token-b", NKeySeedEnv: "seed"}),
		"other credential values give another name")
	assert.NotEqual(t, a, WorkerCredentialsSecretName("sr-abc", map[string]string{"NVCF_WORKER_TOKEN": "token-a"}),
		"other credential keys give another name")
	for _, guess := range []string{WorkerCredentialsSecretPrefix + "sr-abc", "sr-abc", WorkerCredentialsSecretPrefix + "sr-abc-sr-abc"} {
		assert.NotEqual(t, guess, a)
	}
	assert.Len(t, strings.TrimSuffix(strings.TrimPrefix(a, WorkerCredentialsSecretPrefix), "-sr-abc"), 32,
		"128 bits of digest")
}

func TestWorkerEnvKeepsNKeySeedForUtilsOnly(t *testing.T) {
	all := map[string]string{NKeySeedEnv: "seed-123", "NVCF_WORKER_TOKEN": "wt-123"}
	w := NewWorkerEnv("request", all)
	require.Contains(t, w.Secret().StringData, NKeySeedEnv)

	names := func(c WorkerContainer) map[string]bool {
		envs, err := w.EnvVars(c, all)
		require.NoError(t, err)
		m := map[string]bool{}
		for _, e := range envs {
			m[e.Name] = true
		}
		return m
	}
	assert.True(t, names(WorkerUtilsContainer)[NKeySeedEnv])
	init := names(WorkerInitContainer)
	assert.False(t, init[NKeySeedEnv], "init must not get %s", NKeySeedEnv)
	assert.True(t, init["NVCF_WORKER_TOKEN"], "init keeps the other credentials")
	router := names(WorkerRouterContainer)
	for k := range router {
		assert.False(t, IsWorkerSecretEnv(k), "the router client reads no credential, so it must not get %s", k)
	}
}

func TestWorkerEnvEnvVarFrom(t *testing.T) {
	w := NewWorkerEnv("request", map[string]string{TracingAccessTokenEnv: "trace-123"})

	e, err := w.EnvVarFrom("OTEL_TRACING_ACCESS_TOKEN", TracingAccessTokenEnv, "trace-123")
	require.NoError(t, err)
	assert.Equal(t, "OTEL_TRACING_ACCESS_TOKEN", e.Name)
	assert.Empty(t, e.Value)
	require.NotNil(t, e.ValueFrom)
	assert.Equal(t, TracingAccessTokenEnv, e.ValueFrom.SecretKeyRef.Key)
	assert.Equal(t, w.SecretName(), e.ValueFrom.SecretKeyRef.Name)

	e, err = w.EnvVarFrom("OTEL_TRACING_ACCESS_TOKEN", TracingAccessTokenEnv, "")
	require.NoError(t, err)
	assert.Equal(t, corev1.EnvVar{Name: "OTEL_TRACING_ACCESS_TOKEN"}, e, "an empty credential stays an empty env var")

	_, err = w.EnvVarFrom("OTEL_TRACING_ACCESS_TOKEN", TracingAccessTokenEnv, "other")
	require.Error(t, err)
}

// TestWorkerEnvDeliversCredentialsVerbatim records that a credential read from
// the Secret is not expanded by Kubernetes, unlike a literal env value, where
// $(VAR) is replaced and $$ becomes $. The Secret holds the value unchanged.
func TestWorkerEnvDeliversCredentialsVerbatim(t *testing.T) {
	value := "a$(FUNCTION_ID)b$$c"
	w := NewWorkerEnv("request", map[string]string{"NVCF_WORKER_TOKEN": value})
	assert.Equal(t, value, w.Secret().StringData["NVCF_WORKER_TOKEN"])
	envs, err := w.EnvVars(WorkerUtilsContainer, map[string]string{"NVCF_WORKER_TOKEN": value})
	require.NoError(t, err)
	require.Len(t, envs, 1)
	assert.Empty(t, envs[0].Value, "no literal value for Kubernetes to expand")
	require.NotNil(t, envs[0].ValueFrom)
}

func TestWorkerCacheWriterEnv(t *testing.T) {
	in := map[string]string{
		"FUNCTION_ID":                "fn-123",
		"NVCF_WORKER_TOKEN":          "wt",
		"NVCT_WORKER_TOKEN":          "tt",
		TracingAccessTokenEnv:        "trace",
		NKeySeedEnv:                  "seed",
		SecretsAssertionTokenEnv:     "assertion",
		"FUTURE_DEBUG_TOKEN":         "future",
		SidecarRegistryCredentialEnv: "cred",
	}
	assert.Equal(t, map[string]string{
		"FUNCTION_ID":         "fn-123",
		"NVCF_WORKER_TOKEN":   "wt",
		"NVCT_WORKER_TOKEN":   "tt",
		TracingAccessTokenEnv: "trace",
	}, WorkerCacheWriterEnv(in), "only the credentials the writer reads, never ones added later")
	assert.Contains(t, in, NKeySeedEnv, "the input is not modified")

	for _, k := range []string{"NVCF_WORKER_TOKEN", "NVCT_WORKER_TOKEN", TracingAccessTokenEnv} {
		assert.True(t, IsWorkerCacheWriterCredential(k), k)
	}
	for _, k := range []string{NKeySeedEnv, SecretsAssertionTokenEnv, "FUTURE_DEBUG_TOKEN", SidecarRegistryCredentialEnv} {
		assert.False(t, IsWorkerCacheWriterCredential(k), k)
	}
}

func TestCheckNoWorkerCredentialValues(t *testing.T) {
	const (
		token    = "worker-token-0123456789"
		registry = "registry-cred-0123456789"
	)
	all := map[string]string{
		"NVCF_WORKER_TOKEN":               token,
		ContainerRegistriesCredentialsEnv: registry,
		TracingAccessTokenEnv:             "unused",
		"FUNCTION_ID":                     "function-id-0123456789",
	}
	pod := func(c corev1.Container) *corev1.Pod {
		p := &corev1.Pod{}
		p.Name = "utils"
		p.Spec.Containers = []corev1.Container{c}
		return p
	}
	tests := []struct {
		name    string
		obj     metav1.Object
		wantErr string
	}{
		{name: "plain settings", obj: pod(corev1.Container{Name: "utils", Env: []corev1.EnvVar{{Name: "FUNCTION_ID", Value: "function-id-0123456789"}}})},
		{name: "reference", obj: pod(corev1.Container{Name: "utils", Env: []corev1.EnvVar{{Name: "NVCF_WORKER_TOKEN", ValueFrom: &corev1.EnvVarSource{}}}})},
		{name: "tracing placeholder", obj: pod(corev1.Container{Name: "utils", Env: []corev1.EnvVar{{Name: "MODE", Value: "unused"}}})},
		{
			name:    "copy under another name",
			obj:     pod(corev1.Container{Name: "utils", Env: []corev1.EnvVar{{Name: "OTHER", Value: token}}}),
			wantErr: "container utils env OTHER holds the value of worker credential NVCF_WORKER_TOKEN",
		},
		{
			name:    "embedded in a longer value",
			obj:     pod(corev1.Container{Name: "utils", Env: []corev1.EnvVar{{Name: "AUTH_HEADER", Value: "Bearer " + token}}}),
			wantErr: "NVCF_WORKER_TOKEN",
		},
		{
			name:    "registry credential under another name",
			obj:     pod(corev1.Container{Name: "init", Env: []corev1.EnvVar{{Name: "PULL", Value: registry}}}),
			wantErr: ContainerRegistriesCredentialsEnv,
		},
		{
			name:    "container argument",
			obj:     pod(corev1.Container{Name: "utils", Args: []string{"--token=" + token}}),
			wantErr: "container utils command or arg 0",
		},
		{
			name: "ConfigMap data",
			obj: func() metav1.Object {
				cm := &corev1.ConfigMap{Data: map[string]string{"config.yaml": "token: " + token}}
				cm.Name = "otel-config"
				return cm
			}(),
			wantErr: "data config.yaml",
		},
		{
			name: "Secrets are not checked",
			obj: func() metav1.Object {
				s := &corev1.Secret{StringData: map[string]string{"NVCF_WORKER_TOKEN": token}}
				s.Name = "creds"
				return s
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckNoWorkerCredentialValues(all, []metav1.Object{tt.obj})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), token, "the error must not contain the value")
			assert.NotContains(t, err.Error(), registry, "the error must not contain the value")
		})
	}
}

// TestCheckNoWorkerCredentialValuesNoExemptObject checks that no object may
// hold a credential value, including a model cache writer Job.
func TestCheckNoWorkerCredentialValuesNoExemptObject(t *testing.T) {
	const token = "worker-token-0123456789"
	j := &batchv1.Job{}
	j.Name = "writer-job-handle"
	j.Spec.Template.Spec.Containers = []corev1.Container{{Name: "init", Env: []corev1.EnvVar{
		{Name: "NVCF_WORKER_TOKEN", Value: token},
	}}}
	require.ErrorContains(t,
		CheckNoWorkerCredentialValues(map[string]string{"NVCF_WORKER_TOKEN": token}, []metav1.Object{j}),
		"writer-job-handle")
}

// TestCheckNoWorkerCredentialValuesShortValues checks that short credentials
// are checked too: as a whole value at any length, and inside longer strings
// from minEmbeddedCredentialLength characters. Only the known tracing key
// placeholders are skipped, and only for the tracing key.
func TestCheckNoWorkerCredentialValuesShortValues(t *testing.T) {
	podWithEnv := func(value string) []metav1.Object {
		p := &corev1.Pod{}
		p.Name = "utils"
		p.Spec.Containers = []corev1.Container{{Name: "utils", Env: []corev1.EnvVar{{Name: "OTHER", Value: value}}}}
		return []metav1.Object{p}
	}
	tests := []struct {
		name    string
		key     string
		value   string
		envVal  string
		wantErr bool
	}{
		{name: "5 characters, whole value", key: "SERVICE_PASSWORD", value: "pa55w", envVal: "pa55w", wantErr: true},
		{name: "5 characters, inside a longer value", key: "SERVICE_PASSWORD", value: "pa55w", envVal: "xpa55wx"},
		{name: "8 characters, whole value", key: "SERVICE_PASSWORD", value: "pa55word", envVal: "pa55word", wantErr: true},
		// A documented limit: below minEmbeddedCredentialLength, only whole values match.
		{name: "8 characters, inside a longer value", key: "SERVICE_PASSWORD", value: "pa55word", envVal: "user:pa55word"},
		{name: "15 characters, whole value", key: "NVCF_WORKER_TOKEN", value: "token-123456789", envVal: "token-123456789", wantErr: true},
		{name: "16 characters, inside a longer value", key: "NVCF_WORKER_TOKEN", value: "token-1234567890", envVal: "Bearer token-1234567890", wantErr: true},
		{name: "tracing placeholder unused", key: TracingAccessTokenEnv, value: "unused", envVal: "unused"},
		{name: "tracing placeholder from the Vault template", key: TracingAccessTokenEnv, value: "dummy-worker-tracing", envVal: "dummy-worker-tracing"},
		{name: "placeholder text is checked for other credentials", key: "NVCF_WORKER_TOKEN", value: "unused", envVal: "unused", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckNoWorkerCredentialValues(map[string]string{tt.key: tt.value}, podWithEnv(tt.envVal))
			if tt.wantErr {
				require.ErrorContains(t, err, tt.key)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestWorkerEnvCredentialFiles(t *testing.T) {
	all := map[string]string{
		"FUNCTION_ID":                     "fn-123",
		"NVCF_WORKER_TOKEN":               "wt-123",
		NKeySeedEnv:                       "seed-123",
		SecretsAssertionTokenEnv:          "",
		ContainerRegistriesCredentialsEnv: "registry-cred",
	}
	w := NewWorkerEnv("request", all).WithCredentialFiles(true)

	byName := func(envs []corev1.EnvVar) map[string]corev1.EnvVar {
		m := map[string]corev1.EnvVar{}
		for _, e := range envs {
			m[e.Name] = e
		}
		return m
	}
	utils, err := w.EnvVars(WorkerUtilsContainer, all)
	require.NoError(t, err)
	u := byName(utils)
	assert.Equal(t, WorkerCredentialsDir+"/NVCF_WORKER_TOKEN", u["NVCF_WORKER_TOKEN_FILE"].Value)
	assert.Equal(t, WorkerCredentialsDir+"/"+NKeySeedEnv, u[NKeySeedEnv+"_FILE"].Value)
	assert.NotContains(t, u, "NVCF_WORKER_TOKEN", "the credential itself is not in the environment")
	assert.NotContains(t, u, NKeySeedEnv)
	assert.NotContains(t, u, ContainerRegistriesCredentialsEnv)
	assert.Equal(t, "fn-123", u["FUNCTION_ID"].Value, "plain settings keep their values")
	assert.Equal(t, corev1.EnvVar{Name: SecretsAssertionTokenEnv}, u[SecretsAssertionTokenEnv], "empty credentials stay empty env vars")

	init, err := w.EnvVars(WorkerInitContainer, all)
	require.NoError(t, err)
	assert.NotContains(t, byName(init), NKeySeedEnv+"_FILE", "init does not read the NKey seed")

	router, err := w.EnvVars(WorkerRouterContainer, all)
	require.NoError(t, err)
	r := byName(router)
	assert.NotContains(t, r, "NVCF_WORKER_TOKEN", "the router client reads no credential")
	assert.NotContains(t, r, "NVCF_WORKER_TOKEN_FILE", "the router client reads no credential")
	assert.Equal(t, "fn-123", r["FUNCTION_ID"].Value, "the router client keeps plain settings")

	off, err := NewWorkerEnv("request", all).EnvVars(WorkerUtilsContainer, all)
	require.NoError(t, err)
	assert.NotNil(t, byName(off)["NVCF_WORKER_TOKEN"].ValueFrom, "without credential files nothing changes")
}

func TestWorkerEnvMountCredentials(t *testing.T) {
	all := map[string]string{"NVCF_WORKER_TOKEN": "wt-123", NKeySeedEnv: "seed-123", "FUNCTION_ID": "fn-123"}
	w := NewWorkerEnv("request", all).WithCredentialFiles(true)
	spec := corev1.PodSpec{
		InitContainers: []corev1.Container{{Name: InitContainerName}},
		Containers:     []corev1.Container{{Name: UtilsContainerName}},
	}
	require.NoError(t, w.MountCredentials(&spec, InitContainerName, WorkerInitContainer, all))
	require.NoError(t, w.MountCredentials(&spec, UtilsContainerName, WorkerUtilsContainer, all))

	require.Len(t, spec.Volumes, 2)
	items := func(c WorkerContainer) []string {
		for _, v := range spec.Volumes {
			if v.Name == "worker-creds-"+string(c) {
				require.NotNil(t, v.Secret)
				assert.Equal(t, w.SecretName(), v.Secret.SecretName)
				require.NotNil(t, v.Secret.DefaultMode)
				assert.Equal(t, int32(0o440), *v.Secret.DefaultMode)
				var keys []string
				for _, it := range v.Secret.Items {
					assert.Equal(t, it.Key, it.Path)
					keys = append(keys, it.Key)
				}
				return keys
			}
		}
		t.Fatalf("no credentials volume for %s", c)
		return nil
	}
	assert.Equal(t, []string{"NVCF_WORKER_TOKEN"}, items(WorkerInitContainer), "init gets only the credentials it reads")
	assert.Equal(t, []string{NKeySeedEnv, "NVCF_WORKER_TOKEN"}, items(WorkerUtilsContainer))
	for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
		require.Len(t, c.VolumeMounts, 1, c.Name)
		assert.Equal(t, WorkerCredentialsDir, c.VolumeMounts[0].MountPath)
		assert.True(t, c.VolumeMounts[0].ReadOnly, "credential files are mounted read only")
	}
	require.NotNil(t, spec.SecurityContext)
	require.NotNil(t, spec.SecurityContext.FSGroup, "the pod gets an fsGroup so the files are readable")

	require.ErrorContains(t, w.MountCredentials(&spec, "absent", WorkerUtilsContainer, all), `container "absent" not found`)
	require.ErrorContains(t, w.MountCredentials(&spec, UtilsContainerName, WorkerUtilsContainer, all), "already exists")

	empty := corev1.PodSpec{Containers: []corev1.Container{{Name: UtilsContainerName}}}
	require.NoError(t, w.MountCredentials(&empty, UtilsContainerName, WorkerRouterContainer, all))
	assert.Empty(t, empty.Volumes, "a container that cannot read files gets none")
	require.NoError(t, NewWorkerEnv("request", all).MountCredentials(&empty, UtilsContainerName, WorkerUtilsContainer, all))
	assert.Empty(t, empty.Volumes, "without credential files nothing is mounted")
	require.NoError(t, w.MountCredentials(&empty, UtilsContainerName, WorkerUtilsContainer, map[string]string{"FUNCTION_ID": "fn"}))
	assert.Empty(t, empty.Volumes, "no credentials, no volume")
}
