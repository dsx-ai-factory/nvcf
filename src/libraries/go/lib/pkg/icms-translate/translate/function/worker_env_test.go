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
	"sort"
	"strings"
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

// testAssertionToken returns an unsigned JWT in the shape of a secrets
// assertion token. Telemetry translation reads its secret paths.
func testAssertionToken() string {
	enc := base64.RawURLEncoding.EncodeToString
	header := enc([]byte(`{"alg":"none","typ":"JWT"}`))
	claims := enc([]byte(`{"assertion":{"namespace":"nvcf","secretPaths":["accounts/nca-id/secrets","functions/function-id/versions/function-version-id"]}}`))
	return header + "." + claims + "."
}

// testWorkerSecretEnv holds credentials that containers must read from the
// worker credentials Secret. FUTURE_DEBUG_TOKEN stands for a credential added
// to the worker environment later: it must be protected without a code change.
// Every value is long enough for CheckNoWorkerCredentialValues to look for it.
var testWorkerSecretEnv = map[string]string{
	"NVCF_WORKER_TOKEN":             "worker-token-value-0123456789",
	common.SecretsAssertionTokenEnv: testAssertionToken(),
	common.TracingAccessTokenEnv:    "tracing-token-value-0123456789",
	common.NKeySeedEnv:              "nkey-seed-value-0123456789",
	"FUTURE_DEBUG_TOKEN":            "future-token-value-0123456789",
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

// testCollectorImages selects the BYOO collector version: v1 at or below
// common.ByooVersionCutOff, v2 above it.
var testCollectorImages = map[string]string{
	"v1": "registry.example.com/org/byoo-otel-collector:0.100.0",
	"v2": "registry.example.com/org/byoo-otel-collector:1.2.3",
}

func withTelemetry(msg *CreationQueueMessage, env map[string]string, version string) {
	env[common.OTelContainerEnv] = testCollectorImages[version]
	telemetries := &common.TelemetriesLaunchSpecification{}
	telemetries.Telemetries.Logs = &common.Telemetry{Protocol: "http", Provider: "SPLUNK", Endpoint: "endpoint", Name: "logs"}
	telemetries.Telemetries.Metrics = &common.Telemetry{Protocol: "http", Provider: "GRAFANA_CLOUD", Endpoint: "endpoint", Name: "metrics"}
	msg.LaunchSpecification.Telemetries = telemetries
}

// TestTranslateKeepsWorkerCredentialsOutOfPodSpecs checks every function
// translation path, with and without telemetry and with both collector
// versions: no credential value is in any object, registry credentials reach no
// container, worker containers read their credentials from the worker
// credentials Secret, NKEY_SEED reaches only worker-utils, and the collector
// reads the tracing token from the Secret too.
func TestTranslateKeepsWorkerCredentialsOutOfPodSpecs(t *testing.T) {
	llmEnv := map[string]string{
		"LLM_REQUEST_ROUTER_ADDRESS":        "llm-router.example.com:443",
		"INFERENCE_PORT":                    "8080",
		"HELM_CHART_INFERENCE_SERVICE_NAME": "inference-svc",
		"NVCF_FQDN_GRPC":                    "grpc.example.com",
		"FUNCTION_ID":                       "function-id",
	}
	paths := []struct {
		name              string
		msg               func() CreationQueueMessage
		sidecarDeployment bool
		llm               bool
		// The Helm utils Deployment has no init container.
		noInitContainer bool
		// Only the bare-pod translators run the BYOO collector.
		noTelemetry bool
		// The container sidecar Deployment translator has no model cache writer.
		noCacheWriter bool
	}{
		{name: "container", msg: newContainerFunctionMessage},
		{name: "helm", msg: newHelmFunctionMessage},
		{name: "container with sidecar deployment", msg: newContainerFunctionMessage, sidecarDeployment: true, noTelemetry: true, noCacheWriter: true},
		{name: "helm with sidecar deployment", msg: newHelmFunctionMessage, sidecarDeployment: true, noInitContainer: true, noTelemetry: true},
		{name: "container LLM", msg: newContainerFunctionMessage, llm: true},
		{name: "helm LLM", msg: newHelmFunctionMessage, llm: true},
	}
	for _, p := range paths {
		for _, telemetry := range []string{"", "v1", "v2"} {
			if telemetry != "" && p.noTelemetry {
				continue
			}
			name := p.name
			if telemetry != "" {
				name += " with collector " + telemetry
			}
			t.Run(name, func(t *testing.T) {
				msg := p.msg()
				base, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
				require.NoError(t, err)
				workerContainer := common.UtilsContainerName
				if p.llm {
					msg.Details.FunctionType = FunctionTypeLLM
					workerContainer = LLMWorkerContainerName
					for k, v := range llmEnv {
						base[k] = v
					}
				}
				env := withWorkerCredentials(base)
				if telemetry != "" {
					withTelemetry(&msg, env, telemetry)
				}
				msg.LaunchSpecification.EnvironmentB64 = encodeTextEnv(env)
				msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
					CacheArtifacts: true, CacheHandle: "handle", CacheSize: 1,
				}

				tcfg := TranslateConfig{
					TranslateConfig:     newFunctionTranslateConfig(nil),
					SidecarAsDeployment: p.sidecarDeployment,
				}
				tcfg.FluentbitEnabled = telemetry != ""
				objs, err := Translate(msg, tcfg)
				require.NoError(t, err)

				assertNoCredentialValues(t, objs)

				secret := findWorkerCredentialsSecret(t, objs)
				assert.Equal(t, testWorkerSecretEnv, secret.StringData)

				specs := podSpecs(objs)
				require.NotEmpty(t, specs)
				worker := findContainerInSpecs(t, specs, workerContainer, false)
				if p.llm {
					// The router client reads no credential. The credential
					// manager gets the worker token and writes it to the file
					// the router client reads.
					for k := range testWorkerSecretEnv {
						assertNoEnv(t, worker, k)
					}
					_, manager := workerContainerInObjs(t, objs, llmCredentialManagerContainerName)
					assertEnvFromWorkerSecret(t, objs, manager.Env, "NVCF_WORKER_TOKEN", testWorkerSecretEnv["NVCF_WORKER_TOKEN"])
				} else {
					for k, v := range testWorkerSecretEnv {
						assertEnvFromWorkerSecret(t, objs, worker.Env, k, v)
					}
				}
				assert.Equal(t, "true", envSliceToMap(worker.Env)["FUNCTION_SECRETS_PRESENT"],
					"plain settings keep their literal value")

				if !p.noInitContainer {
					init := findContainerInSpecs(t, specs, common.InitContainerName, true)
					for k, v := range testWorkerSecretEnv {
						if k == common.NKeySeedEnv {
							continue
						}
						assertEnvFromWorkerSecret(t, objs, init.Env, k, v)
					}
					assertNoEnv(t, init, common.NKeySeedEnv)
				}

				if telemetry != "" {
					collector := findContainerInSpecs(t, specs, common.ByooOTelCollectorPodNameBase, false)
					assertEnvRefsWorkerSecretKey(t, collector.Env, "OTEL_TRACING_ACCESS_TOKEN",
						secret.Name, common.TracingAccessTokenEnv)
				}

				if !p.noCacheWriter {
					assertCacheWriterReadsWorkerSecret(t, objs, secret.Name)
				}
			})
		}
	}
}

// TestTranslateWithoutCredentialsCreatesNoSecret checks that a workload whose
// environment has no credentials, or only empty ones, gets no worker
// credentials Secret and no references to one.
func TestTranslateWithoutCredentialsCreatesNoSecret(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty credentials=%t", empty), func(t *testing.T) {
			msg := newContainerFunctionMessage()
			if empty {
				env, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
				require.NoError(t, err)
				for k := range testWorkerSecretEnv {
					env[k] = ""
				}
				msg.LaunchSpecification.EnvironmentB64 = encodeTextEnv(env)
			}
			objs, err := Translate(msg, TranslateConfig{TranslateConfig: newFunctionTranslateConfig(nil)})
			require.NoError(t, err)
			for _, obj := range objs {
				if s, ok := obj.(*corev1.Secret); ok {
					assert.False(t, strings.HasPrefix(s.Name, common.WorkerCredentialsSecretPrefix),
						"no worker credentials Secret: %s", s.Name)
				}
			}
			for _, spec := range podSpecs(objs) {
				for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
					for _, e := range c.Env {
						if e.ValueFrom != nil {
							assert.Nil(t, e.ValueFrom.SecretKeyRef, "%s: env %s", c.Name, e.Name)
						}
					}
				}
			}
		})
	}
}

// TestTranslateCacheWriterKeepsOnlyPermittedCredentials checks the one
// permitted exception: the model cache writer Job runs in a shared namespace,
// so it keeps the worker and tracing tokens as literal values. It gets no other
// credential: not registry credentials, NKEY_SEED, or one added later.
// assertCacheWriterReadsWorkerSecret checks that the model cache writer Job
// reads the credentials worker-init uses from the worker credentials Secret and
// gets no other credential.
func assertCacheWriterReadsWorkerSecret(t *testing.T, objs []metav1.Object, secretName string) {
	t.Helper()
	var job *batchv1.Job
	for _, obj := range objs {
		if j, ok := obj.(*batchv1.Job); ok && j.Name == "writer-job-handle" {
			job = j
		}
	}
	require.NotNil(t, job, "model cache writer Job not translated")
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	writer := job.Spec.Template.Spec.Containers[0]
	for _, k := range []string{"NVCF_WORKER_TOKEN", common.TracingAccessTokenEnv} {
		assertEnvRefsWorkerSecret(t, writer.Env, k, secretName)
	}
	for _, k := range []string{common.NKeySeedEnv, common.SecretsAssertionTokenEnv, "FUTURE_DEBUG_TOKEN"} {
		assertNoEnv(t, writer, k)
	}
	for k := range testWorkerRegistryEnv {
		assertNoEnv(t, writer, k)
	}
}

// assertNoCredentialValues independently checks that no credential value from
// the test environment appears in any object other than a Secret: not in env
// values, commands, args or ConfigMap data, and not as part of a longer string.
func assertNoCredentialValues(t *testing.T, objs []metav1.Object) {
	t.Helper()
	credentials := map[string]string{}
	for _, m := range []map[string]string{testWorkerSecretEnv, testWorkerRegistryEnv} {
		for k, v := range m {
			credentials[k] = v
		}
	}
	check := func(where, text string) {
		for k, v := range credentials {
			if strings.Contains(text, v) {
				t.Errorf("%s holds the value of %s", where, k)
			}
		}
	}
	for _, obj := range objs {
		if cm, ok := obj.(*corev1.ConfigMap); ok {
			for name, data := range cm.Data {
				check("ConfigMap "+cm.Name+" "+name, data)
			}
		}
	}
	for _, spec := range podSpecs(objs) {
		for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
			for _, e := range c.Env {
				check("container "+c.Name+" env "+e.Name, e.Value)
				if _, ok := testWorkerRegistryEnv[e.Name]; ok {
					t.Errorf("container %s: registry credential %s is in its environment", c.Name, e.Name)
				}
			}
			for _, a := range append(append([]string{}, c.Command...), c.Args...) {
				check("container "+c.Name+" arg", a)
			}
		}
	}
}

func assertNoEnv(t *testing.T, c corev1.Container, name string) {
	t.Helper()
	for _, e := range c.Env {
		assert.NotEqual(t, name, e.Name, "container %s must not get %s", c.Name, name)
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
	var found *corev1.Secret
	for _, obj := range objs {
		if s, ok := obj.(*corev1.Secret); ok && strings.HasPrefix(s.Name, common.WorkerCredentialsSecretPrefix) {
			require.Nil(t, found, "worker credentials Secret is translated twice: %s", s.Name)
			found = s
		}
	}
	require.NotNil(t, found, "worker credentials Secret not translated")
	assert.True(t, strings.HasSuffix(found.Name, "-request"), found.Name)
	assert.Equal(t, common.WorkerCredentialsSecretName("request", found.StringData), found.Name,
		"the name is derived from the credentials it holds")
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
	assertEnvRefsWorkerSecretKey(t, envs, key, secretName, key)
}

func assertEnvRefsWorkerSecretKey(t *testing.T, envs []corev1.EnvVar, name, secretName, key string) {
	t.Helper()
	for _, e := range envs {
		if e.Name != name {
			continue
		}
		assert.Empty(t, e.Value, "%s must not have a literal value", name)
		require.NotNil(t, e.ValueFrom, "%s must reference the worker credentials Secret", name)
		require.NotNil(t, e.ValueFrom.SecretKeyRef, "%s must reference the worker credentials Secret", name)
		assert.Equal(t, secretName, e.ValueFrom.SecretKeyRef.Name)
		assert.Equal(t, key, e.ValueFrom.SecretKeyRef.Key)
		return
	}
	t.Errorf("env %s not found", name)
}

// workerContainerInObjs returns the pod spec and container named name in objs,
// from the pod spec that holds it: a Pod, a Deployment or a Job.
func workerContainerInObjs(t *testing.T, objs []metav1.Object, name string) (corev1.PodSpec, corev1.Container) {
	t.Helper()
	for _, spec := range podSpecs(objs) {
		for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
			if c.Name == name {
				return spec, c
			}
		}
	}
	t.Fatalf("container %q not found", name)
	return corev1.PodSpec{}, corev1.Container{}
}

// assertCredentialFiles checks that container c in spec reads exactly
// wantKeys from files: NAME_FILE points at each, the credential itself is not
// in its environment, and its only credentials volume holds just those keys
// from secretName, read only.
func assertCredentialFiles(t *testing.T, spec corev1.PodSpec, c corev1.Container, secretName string, wantKeys []string) {
	t.Helper()
	env := envSliceToMap(c.Env)
	for _, k := range wantKeys {
		assert.Equal(t, common.WorkerCredentialsDir+"/"+k, env[k+"_FILE"], "%s: %s_FILE", c.Name, k)
		assert.NotContains(t, env, k, "%s: %s must not be in the environment", c.Name, k)
	}
	for _, e := range c.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			assert.NotEqual(t, secretName, e.ValueFrom.SecretKeyRef.Name, "%s: %s still reads the Secret", c.Name, e.Name)
		}
	}
	var mountName string
	for _, m := range c.VolumeMounts {
		if m.MountPath == common.WorkerCredentialsDir {
			require.Empty(t, mountName, "%s: two credential mounts", c.Name)
			mountName = m.Name
			assert.True(t, m.ReadOnly, "%s: credential files are read only", c.Name)
		}
	}
	require.NotEmpty(t, mountName, "%s: no credential mount", c.Name)
	for _, v := range spec.Volumes {
		if v.Name != mountName {
			continue
		}
		require.NotNil(t, v.Secret, "%s: credential volume is a Secret", c.Name)
		assert.Equal(t, secretName, v.Secret.SecretName)
		var keys []string
		for _, it := range v.Secret.Items {
			keys = append(keys, it.Key)
		}
		sort.Strings(keys)
		want := append([]string{}, wantKeys...)
		sort.Strings(want)
		assert.Equal(t, want, keys, "%s: the volume holds only the container's credentials", c.Name)
		require.NotNil(t, spec.SecurityContext)
		require.NotNil(t, spec.SecurityContext.FSGroup, "%s: the pod needs an fsGroup to read the files", c.Name)
		return
	}
	t.Fatalf("%s: volume %q not in the pod spec", c.Name, mountName)
}

// TestTranslateWorkerCredentialFiles checks every function translation path
// with credential files on: worker containers read their credentials from
// files and from nowhere else, a v2 collector reads only the tracing token
// from a file, a v1 collector, which cannot read files, keeps reading the
// Secret, the LLM router client gets no credential at all, and no credential
// value is in any object.
func TestTranslateWorkerCredentialFiles(t *testing.T) {
	llmEnv := map[string]string{
		"LLM_REQUEST_ROUTER_ADDRESS":        "llm-router.example.com:443",
		"INFERENCE_PORT":                    "8080",
		"HELM_CHART_INFERENCE_SERVICE_NAME": "inference-svc",
		"NVCF_FQDN_GRPC":                    "grpc.example.com",
		"FUNCTION_ID":                       "function-id",
	}
	initKeys := []string{"NVCF_WORKER_TOKEN", common.SecretsAssertionTokenEnv, common.TracingAccessTokenEnv, "FUTURE_DEBUG_TOKEN"}
	utilsKeys := append([]string{common.NKeySeedEnv}, initKeys...)
	paths := []struct {
		name              string
		msg               func() CreationQueueMessage
		sidecarDeployment bool
		llm               bool
		noInitContainer   bool
		cacheWriter       bool
		// collector is the collector config version, or empty for no telemetry.
		collector string
	}{
		{name: "container", msg: newContainerFunctionMessage, cacheWriter: true, collector: "v2"},
		{name: "helm", msg: newHelmFunctionMessage, cacheWriter: true, collector: "v2"},
		{name: "container with v1 collector", msg: newContainerFunctionMessage, collector: "v1"},
		{name: "container with sidecar deployment", msg: newContainerFunctionMessage, sidecarDeployment: true},
		{name: "helm with sidecar deployment", msg: newHelmFunctionMessage, sidecarDeployment: true, noInitContainer: true, cacheWriter: true},
		{name: "container LLM", msg: newContainerFunctionMessage, llm: true},
		{name: "helm LLM", msg: newHelmFunctionMessage, llm: true},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			msg := p.msg()
			base, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
			require.NoError(t, err)
			if p.llm {
				msg.Details.FunctionType = FunctionTypeLLM
				for k, v := range llmEnv {
					base[k] = v
				}
			}
			env := withWorkerCredentials(base)
			if p.collector != "" {
				withTelemetry(&msg, env, p.collector)
			}
			msg.LaunchSpecification.EnvironmentB64 = encodeTextEnv(env)
			msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
				CacheArtifacts: true, CacheHandle: "handle", CacheSize: 1,
			}
			tcfg := TranslateConfig{TranslateConfig: newFunctionTranslateConfig(nil), SidecarAsDeployment: p.sidecarDeployment}
			tcfg.WorkerCredentialFiles = true
			tcfg.FluentbitEnabled = p.collector != ""
			objs, err := Translate(msg, tcfg)
			require.NoError(t, err)

			assertNoCredentialValues(t, objs)
			secret := findWorkerCredentialsSecret(t, objs)

			if !p.noInitContainer {
				// The cache writer Job also runs a container named init.
				spec, c := initContainerOutsideJobs(t, objs)
				assertCredentialFiles(t, spec, c, secret.Name, initKeys)
			}
			if p.llm {
				spec, c := workerContainerInObjs(t, objs, llmCredentialManagerContainerName)
				assertCredentialFiles(t, spec, c, secret.Name, []string{"NVCF_WORKER_TOKEN"})
				_, router := workerContainerInObjs(t, objs, LLMWorkerContainerName)
				for k := range testWorkerSecretEnv {
					assertNoEnv(t, router, k)
					assertNoEnv(t, router, k+"_FILE")
				}
				for _, m := range router.VolumeMounts {
					assert.NotEqual(t, common.WorkerCredentialsDir, m.MountPath, "the router client mounts no credential files")
				}
			} else {
				spec, c := workerContainerInObjs(t, objs, common.UtilsContainerName)
				assertCredentialFiles(t, spec, c, secret.Name, utilsKeys)
			}
			switch p.collector {
			case "v2":
				// The collector reads only the tracing token, from its own file.
				spec, collector := workerContainerInObjs(t, objs, common.ByooOTelCollectorPodNameBase)
				env := envSliceToMap(collector.Env)
				assert.Equal(t, common.WorkerCredentialsDir+"/"+common.TracingAccessTokenEnv, env["OTEL_TRACING_ACCESS_TOKEN_FILE"])
				assert.NotContains(t, env, "OTEL_TRACING_ACCESS_TOKEN")
				assertCredentialFiles(t, spec, corev1.Container{
					Name:         collector.Name,
					Env:          []corev1.EnvVar{{Name: common.TracingAccessTokenEnv + "_FILE", Value: env["OTEL_TRACING_ACCESS_TOKEN_FILE"]}},
					VolumeMounts: collector.VolumeMounts,
				}, secret.Name, []string{common.TracingAccessTokenEnv})
			case "v1":
				// A v1 collector predates OTEL_TRACING_ACCESS_TOKEN_FILE.
				_, collector := workerContainerInObjs(t, objs, common.ByooOTelCollectorPodNameBase)
				assertEnvRefsWorkerSecretKey(t, collector.Env, "OTEL_TRACING_ACCESS_TOKEN", secret.Name, common.TracingAccessTokenEnv)
				for _, m := range collector.VolumeMounts {
					assert.NotEqual(t, common.WorkerCredentialsDir, m.MountPath, "a v1 collector gets no credential files")
				}
			}
			if p.cacheWriter {
				for _, obj := range objs {
					if job, ok := obj.(*batchv1.Job); ok {
						assertCredentialFiles(t, job.Spec.Template.Spec, job.Spec.Template.Spec.Containers[0], secret.Name,
							[]string{"NVCF_WORKER_TOKEN", common.TracingAccessTokenEnv})
					}
				}
			}
		})
	}
}

// initContainerOutsideJobs returns the worker-init init container of the
// workload, not the cache writer Job's container.
func initContainerOutsideJobs(t *testing.T, objs []metav1.Object) (corev1.PodSpec, corev1.Container) {
	t.Helper()
	var rest []metav1.Object
	for _, obj := range objs {
		if _, ok := obj.(*batchv1.Job); !ok {
			rest = append(rest, obj)
		}
	}
	return workerContainerInObjs(t, rest, common.InitContainerName)
}
