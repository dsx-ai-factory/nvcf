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

package function

import (
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// testDockerConfig returns a docker config with a made-up login for host. The
// auth value is built at runtime so that secret scanners do not take the
// fixture for a real credential.
func testDockerConfig(host, password string) string {
	auth := base64.StdEncoding.EncodeToString([]byte("user:" + password))
	return fmt.Sprintf(`{"auths":{%q:{"auth":%q}}}`, host, auth)
}

var (
	testContainerRegistriesCred = base64.StdEncoding.EncodeToString(
		[]byte(`{"k8sSecrets":[` + testDockerConfig("nvcr.io", "workload-pw") + `]}`))
	testHelmRegistriesCred = base64.StdEncoding.EncodeToString(
		[]byte(`{"k8sSecrets":[` + testDockerConfig("helm.example.com", "helm-pw") + `]}`))
	testSidecarRegistryCred = base64.StdEncoding.EncodeToString(
		[]byte(testDockerConfig("nvcr.io", "sidecar-pw")))
)

// testWorkerSecretEnv holds credentials that containers must read from the
// worker credentials Secret. FUTURE_DEBUG_TOKEN stands for a credential added
// to the worker environment later: it must be protected without a code change.
var testWorkerSecretEnv = map[string]string{
	"NVCF_WORKER_TOKEN":             "worker-token-value",
	common.SecretsAssertionTokenEnv: "assertion-token-value",
	"TRACING_ACCESS_TOKEN":          "tracing-token-value",
	"NKEY_SEED":                     "nkey-seed-value",
	"FUTURE_DEBUG_TOKEN":            "future-token-value",
}

// testWorkerRegistryEnv holds registry credentials that no container may get.
var testWorkerRegistryEnv = map[string]string{
	common.ContainerRegistriesCredentialsEnv:    testContainerRegistriesCred,
	common.HelmRegistriesCredentialsEnv:         testHelmRegistriesCred,
	common.SidecarRegistryCredentialEnv:         testSidecarRegistryCred,
	common.FunctionContainerCredentialEnvLegacy: "legacy-inference-cred-value",
	common.WorkerCredentialEnvLegacy:            "legacy-sidecar-cred-value",
}

func withWorkerCredentials(base map[string]string) map[string]string {
	env := map[string]string{"FUNCTION_SECRETS_PRESENT": "true"}
	for _, m := range []map[string]string{base, testWorkerSecretEnv, testWorkerRegistryEnv} {
		for k, v := range m {
			env[k] = v
		}
	}
	return env
}

// TestTranslateKeepsWorkerCredentialsOutOfPodSpecs checks every function
// translation path: no credential value is written into a pod spec, registry
// credentials reach no container, and the init and worker containers still get
// every other credential through the worker credentials Secret.
func TestTranslateKeepsWorkerCredentialsOutOfPodSpecs(t *testing.T) {
	llmEnv := map[string]string{
		"LLM_REQUEST_ROUTER_ADDRESS":        "llm-router.example.com:443",
		"INFERENCE_PORT":                    "8080",
		"HELM_CHART_INFERENCE_SERVICE_NAME": "inference-svc",
		"NVCF_FQDN_GRPC":                    "grpc.example.com",
		"FUNCTION_ID":                       "function-id",
	}
	tests := []struct {
		name              string
		msg               func() CreationQueueMessage
		sidecarDeployment bool
		workerContainer   string
		// The Helm utils Deployment has no init container.
		noInitContainer bool
	}{
		{name: "container", msg: newContainerFunctionMessage, workerContainer: common.UtilsContainerName},
		{name: "helm", msg: newHelmFunctionMessage, workerContainer: common.UtilsContainerName},
		{
			name: "container with sidecar deployment", msg: newContainerFunctionMessage,
			sidecarDeployment: true, workerContainer: common.UtilsContainerName,
		},
		{
			name: "helm with sidecar deployment", msg: newHelmFunctionMessage,
			sidecarDeployment: true, workerContainer: common.UtilsContainerName, noInitContainer: true,
		},
		{
			name: "container LLM",
			msg: func() CreationQueueMessage {
				msg := newContainerFunctionMessage()
				msg.Details.FunctionType = FunctionTypeLLM
				return msg
			},
			workerContainer: LLMWorkerContainerName,
		},
		{
			name: "helm LLM",
			msg: func() CreationQueueMessage {
				msg := newHelmFunctionMessage()
				msg.Details.FunctionType = FunctionTypeLLM
				return msg
			},
			workerContainer: LLMWorkerContainerName,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := tt.msg()
			base, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
			require.NoError(t, err)
			if msg.Details.FunctionType == FunctionTypeLLM {
				for k, v := range llmEnv {
					base[k] = v
				}
			}
			msg.LaunchSpecification.EnvironmentB64 = encodeTextEnv(withWorkerCredentials(base))

			objs, err := Translate(msg, TranslateConfig{
				TranslateConfig:     newFunctionTranslateConfig(nil),
				SidecarAsDeployment: tt.sidecarDeployment,
			})
			require.NoError(t, err)

			assertNoCredentialValuesInPodSpecs(t, objs)

			secret := findWorkerCredentialsSecret(t, objs)
			assert.Equal(t, testWorkerSecretEnv, secret.StringData)
			for k := range testWorkerRegistryEnv {
				assert.NotContains(t, secret.StringData, k)
			}

			specs := podSpecs(objs)
			require.NotEmpty(t, specs)
			checked := []corev1.Container{findContainerInSpecs(t, specs, tt.workerContainer, false)}
			if !tt.noInitContainer {
				checked = append(checked, findContainerInSpecs(t, specs, common.InitContainerName, true))
			}
			for _, c := range checked {
				for k, v := range testWorkerSecretEnv {
					assertEnvFromWorkerSecret(t, objs, c.Env, k, v)
				}
				assert.Equal(t, "true", envSliceToMap(c.Env)["FUNCTION_SECRETS_PRESENT"],
					"%s: plain settings keep their literal value", c.Name)
			}
		})
	}
}

// TestTranslateWithoutCredentialsCreatesNoSecret checks that a workload whose
// environment has no credentials gets no worker credentials Secret.
func TestTranslateWithoutCredentialsCreatesNoSecret(t *testing.T) {
	objs, err := Translate(newContainerFunctionMessage(), TranslateConfig{
		TranslateConfig: newFunctionTranslateConfig(nil),
	})
	require.NoError(t, err)
	for _, obj := range objs {
		if s, ok := obj.(*corev1.Secret); ok {
			assert.NotEqual(t, common.WorkerCredentialsSecretName("request"), s.Name)
		}
	}
}

func assertNoCredentialValuesInPodSpecs(t *testing.T, objs []metav1.Object) {
	t.Helper()
	credentials := map[string]string{}
	for _, m := range []map[string]string{testWorkerSecretEnv, testWorkerRegistryEnv} {
		for k, v := range m {
			credentials[v] = k
		}
	}
	for _, spec := range podSpecs(objs) {
		for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
			for _, e := range c.Env {
				if key, ok := credentials[e.Value]; ok {
					t.Errorf("container %s: env %s holds the value of %s in the pod spec", c.Name, e.Name, key)
				}
				if _, ok := testWorkerRegistryEnv[e.Name]; ok {
					t.Errorf("container %s: registry credential %s is in its environment", c.Name, e.Name)
				}
			}
		}
	}
}

func podSpecs(objs []metav1.Object) []corev1.PodSpec {
	var specs []corev1.PodSpec
	for _, obj := range objs {
		switch o := obj.(type) {
		case *corev1.Pod:
			specs = append(specs, o.Spec)
		case *appsv1.Deployment:
			specs = append(specs, o.Spec.Template.Spec)
		case *batchv1.Job:
			specs = append(specs, o.Spec.Template.Spec)
		}
	}
	return specs
}

func findContainerInSpecs(t *testing.T, specs []corev1.PodSpec, name string, initContainer bool) corev1.Container {
	t.Helper()
	for _, spec := range specs {
		containers := spec.Containers
		if initContainer {
			containers = spec.InitContainers
		}
		for _, c := range containers {
			if c.Name == name {
				return c
			}
		}
	}
	t.Fatalf("container %q not found", name)
	return corev1.Container{}
}

func findWorkerCredentialsSecret(t *testing.T, objs []metav1.Object) *corev1.Secret {
	t.Helper()
	name := common.WorkerCredentialsSecretName("request")
	var found *corev1.Secret
	for _, obj := range objs {
		if s, ok := obj.(*corev1.Secret); ok && s.Name == name {
			require.Nil(t, found, "worker credentials Secret %s is translated twice", name)
			found = s
		}
	}
	require.NotNil(t, found, "worker credentials Secret %s not translated", name)
	assert.Equal(t, corev1.SecretTypeOpaque, found.Type)
	return found
}

// assertEnvFromWorkerSecret checks that env var key reads want from the worker
// credentials Secret in objs.
func assertEnvFromWorkerSecret(t *testing.T, objs []metav1.Object, envs []corev1.EnvVar, key, want string) {
	t.Helper()
	secret := findWorkerCredentialsSecret(t, objs)
	assertEnvRefsWorkerSecret(t, envs, key, secret.Name)
	assert.Equal(t, want, secret.StringData[key], "worker credentials Secret value of %s", key)
}

func assertEnvRefsWorkerSecret(t *testing.T, envs []corev1.EnvVar, key, secretName string) {
	t.Helper()
	for _, e := range envs {
		if e.Name != key {
			continue
		}
		assert.Empty(t, e.Value, "%s must not have a literal value", key)
		require.NotNil(t, e.ValueFrom, "%s must reference the worker credentials Secret", key)
		require.NotNil(t, e.ValueFrom.SecretKeyRef, "%s must reference the worker credentials Secret", key)
		assert.Equal(t, secretName, e.ValueFrom.SecretKeyRef.Name)
		assert.Equal(t, key, e.ValueFrom.SecretKeyRef.Key)
		return
	}
	t.Errorf("env %s not found", key)
}
