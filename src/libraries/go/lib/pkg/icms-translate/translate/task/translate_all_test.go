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

package task

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// TestTranslateContainerCreatesTaskPod verifies resources generated for a container task.
func TestTranslateContainerCreatesTaskPod(t *testing.T) {
	objs, err := Translate(
		newTaskMessage(false),
		newTaskTranslateConfig(),
	)

	require.NoError(t, err)
	pod := findTaskPodByName(t, objs, "0-request-task")
	require.Len(t, pod.Spec.InitContainers, 1)
	assert.Equal(t, common.InitContainerName, pod.Spec.InitContainers[0].Name)
	assert.Equal(t, "nvcr.io/nvidia/init:latest", pod.Spec.InitContainers[0].Image)
	assert.Equal(t, common.WorkerInitUID, *pod.Spec.InitContainers[0].SecurityContext.RunAsUser)
	assert.True(t, *pod.Spec.InitContainers[0].SecurityContext.RunAsNonRoot)
	assert.Equal(t, common.WorkerInitUID, *pod.Spec.SecurityContext.FSGroup)

	taskContainer := findTaskContainerByName(t, pod.Spec.Containers, taskContainerName)
	assert.Equal(t, "nvcr.io/nvidia/task:latest", taskContainer.Image)
	assert.Equal(t, []string{"--input", "value"}, taskContainer.Args)
	assert.Equal(t, corev1.RestartPolicyNever, pod.Spec.RestartPolicy)

	utilsContainer := findTaskContainerByName(t, pod.Spec.Containers, common.UtilsContainerName)
	assertTaskUtilsMetricsPort(t, utilsContainer)
	assert.Equal(t, "nvcr.io/nvidia/utils:latest", utilsContainer.Image)
	assert.Equal(t, string(common.UploadResult), envValue(utilsContainer.Env, resultHandlingStratEnvKey))
}

// TestTranslateContainerWithCacheAndSecrets verifies cache and secret resources for a container task.
func TestTranslateContainerWithCacheAndSecrets(t *testing.T) {
	msg := newTaskMessage(false)
	msg.LaunchSpecification.EnvironmentB64 = encodeTaskTextEnv(map[string]string{
		common.ContainerTaskImageEnv:    "nvcr.io/nvidia/task:latest",
		common.UtilsImageEnv:            "nvcr.io/nvidia/utils:latest",
		common.InitImageEnv:             "nvcr.io/nvidia/init:latest",
		common.ESSAgentContainerEnv:     "nvcr.io/nvidia/ess:latest",
		common.TaskContainerEnvEnv:      base64.StdEncoding.EncodeToString([]byte(`[{"key":"TASK_ENV","value":"value"}]`)),
		common.SecretsAssertionTokenEnv: "assertion-token",
		common.TaskSecretsPresentEnv:    "true",
		"TERMINATION_GRACE_PERIOD":      "PT2H",
	})
	msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
		CacheArtifacts: true,
		CacheHandle:    "cache-handle",
		CacheSize:      1,
	}

	objs, err := Translate(msg, newTaskTranslateConfig())
	require.NoError(t, err)

	pod := findTaskPodByName(t, objs, "0-request-task")
	assert.Equal(t, int64(2*60*60), *pod.Spec.TerminationGracePeriodSeconds)
	assert.Equal(t, "value", envValue(findTaskContainerByName(t, pod.Spec.Containers, taskContainerName).Env, "TASK_ENV"))
	assert.Equal(t, "ess", findTaskContainerByName(t, pod.Spec.Containers, "ess").Name)
	require.Len(t, pod.Spec.InitContainers, 2)
	assert.Equal(t, "ess-init", pod.Spec.InitContainers[1].Name)

	assert.NotNil(t, findTaskPVCByName(t, objs, "rw-pvc-cache-handle"))
	assert.NotNil(t, findTaskJobByName(t, objs, "writer-job-cache-handle"))
}

// TestTranslateHelmChartCreatesUtilsPod verifies resources generated for a Helm task.
func TestTranslateHelmChartCreatesUtilsPod(t *testing.T) {
	objs, err := Translate(
		newTaskMessage(true),
		TranslateConfig{
			TranslateConfig: common.TranslateConfig{
				ObjectNameBase:               "request",
				InstanceTypeLabelSelectorKey: "node.kubernetes.io/instance-type",
			},
		},
	)

	require.NoError(t, err)
	pod := findTaskPodByName(t, objs, common.UtilsPodName)
	assert.Equal(t, corev1.RestartPolicyNever, pod.Spec.RestartPolicy)
	assert.Equal(t, int64(60*60), *pod.Spec.TerminationGracePeriodSeconds)
	require.Len(t, pod.Spec.InitContainers, 1)
	assert.Equal(t, common.InitContainerName, pod.Spec.InitContainers[0].Name)
	assert.Equal(t, "nvcr.io/nvidia/init:latest", pod.Spec.InitContainers[0].Image)
	assert.Equal(t, common.WorkerInitUID, *pod.Spec.InitContainers[0].SecurityContext.RunAsUser)
	assert.True(t, *pod.Spec.InitContainers[0].SecurityContext.RunAsNonRoot)
	assert.Equal(t, common.WorkerInitUID, *pod.Spec.SecurityContext.FSGroup)

	utilsContainer := findTaskContainerByName(t, pod.Spec.Containers, common.UtilsContainerName)
	assertTaskUtilsMetricsPort(t, utilsContainer)
	assert.Equal(t, "nvcr.io/nvidia/utils:latest", utilsContainer.Image)
	assert.Equal(t, "request-task", envValue(utilsContainer.Env, "INSTANCE_ID"))
	assert.Equal(t, string(common.UploadResult), envValue(utilsContainer.Env, resultHandlingStratEnvKey))
	assert.NotNil(t, findTaskVolumeByName(t, pod.Spec.Volumes, "task-data").EmptyDir)
}

func TestTranslateHelmChartWithCacheAndSecrets(t *testing.T) {
	msg := newTaskMessage(true)
	msg.LaunchSpecification.EnvironmentB64 = encodeTaskTextEnv(map[string]string{
		common.UtilsImageEnv:            "nvcr.io/nvidia/utils:latest",
		common.InitImageEnv:             "nvcr.io/nvidia/init:latest",
		common.ESSAgentContainerEnv:     "nvcr.io/nvidia/ess:latest",
		common.SecretsAssertionTokenEnv: "assertion-token",
		common.TaskSecretsPresentEnv:    "true",
		"TERMINATION_GRACE_PERIOD":      "PT2H",
	})
	msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
		CacheArtifacts: true,
		CacheHandle:    "helm-cache",
		CacheSize:      1,
	}

	objs, err := Translate(
		msg,
		TranslateConfig{
			TranslateConfig: common.TranslateConfig{
				ObjectNameBase:               "request",
				InstanceTypeLabelSelectorKey: "node.kubernetes.io/instance-type",
			},
		},
	)
	require.NoError(t, err)

	pod := findTaskPodByName(t, objs, common.UtilsPodName)
	assert.Equal(t, int64(2*60*60), *pod.Spec.TerminationGracePeriodSeconds)
	assert.Equal(t, "ess", findTaskContainerByName(t, pod.Spec.Containers, "ess").Name)
	require.Len(t, pod.Spec.InitContainers, 2)
	assert.Equal(t, "ess-init", pod.Spec.InitContainers[1].Name)
	assert.NotNil(t, findTaskPVCByName(t, objs, "rw-pvc-helm-cache"))
	assert.NotNil(t, findTaskJobByName(t, objs, "writer-job-helm-cache"))
}

func TestTranslateTaskRejectsInvalidContainerInputs(t *testing.T) {
	cases := []struct {
		name            string
		env             map[string]string
		wantErr         string
		wantErrContains bool
	}{
		{
			name: "invalid termination grace period",
			env: map[string]string{
				common.ContainerTaskImageEnv: "nvcr.io/nvidia/task:latest",
				common.UtilsImageEnv:         "nvcr.io/nvidia/utils:latest",
				common.InitImageEnv:          "nvcr.io/nvidia/init:latest",
				"TERMINATION_GRACE_PERIOD":   "not-a-duration",
			},
			wantErr:         "parse worker env termination grace period",
			wantErrContains: true,
		},
		{
			name: "invalid task args",
			env: map[string]string{
				common.ContainerTaskImageEnv: "nvcr.io/nvidia/task:latest",
				common.UtilsImageEnv:         "nvcr.io/nvidia/utils:latest",
				common.InitImageEnv:          "nvcr.io/nvidia/init:latest",
				common.TaskContainerArgsEnv:  `"unterminated`,
			},
			wantErr:         "parse container args",
			wantErrContains: true,
		},
		{
			name: "missing workload image",
			env: map[string]string{
				common.UtilsImageEnv: "nvcr.io/nvidia/utils:latest",
				common.InitImageEnv:  "nvcr.io/nvidia/init:latest",
			},
			wantErr: "no workload container image found",
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			msg := newTaskMessage(false)
			msg.LaunchSpecification.EnvironmentB64 = encodeTaskTextEnv(tt.env)

			_, err := Translate(msg, newTaskTranslateConfig())
			if tt.wantErrContains {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.EqualError(t, err, tt.wantErr)
			}
		})
	}
}

func TestTaskDeepCopy(t *testing.T) {
	telemetries := &common.TelemetriesLaunchSpecification{}
	telemetries.Telemetries.Logs = &common.Telemetry{
		Protocol: "http",
		Provider: "SPLUNK",
		Endpoint: "https://logs.example.com",
		Name:     "logs",
	}
	src := &LaunchSpecification{
		ContainerImage: "nvcr.io/nvidia/task:latest",
		EnvironmentB64: "env",
		Telemetries:    telemetries,
		HelmChartLaunchSpecification: &common.HelmChartLaunchSpecification{
			HelmChartURL: "https://helm.example.com/chart.tgz",
			Values:       []byte("replicas: 1"),
		},
		CacheLaunchSpecification: &common.CacheLaunchSpecification{
			CacheArtifacts: true,
			CacheHandle:    "cache-handle",
			CacheSize:      1 << 30,
		},
	}

	copied := src.DeepCopy()
	require.NotNil(t, copied)
	src.Telemetries.Telemetries.Logs.Name = "changed"
	src.HelmChartLaunchSpecification.Values[0] = 'R'
	src.CacheLaunchSpecification.CacheHandle = "changed"

	assert.Equal(t, "logs", copied.Telemetries.Telemetries.Logs.Name)
	assert.Equal(t, []byte("replicas: 1"), copied.HelmChartLaunchSpecification.Values)
	assert.Equal(t, "cache-handle", copied.CacheLaunchSpecification.CacheHandle)

	details := (&Details{TaskID: "task-id", TaskType: "default"}).DeepCopy()
	require.NotNil(t, details)
	assert.Equal(t, "task-id", details.TaskID)

	var nilDetails *Details
	var nilLaunchSpec *LaunchSpecification
	assert.Nil(t, nilDetails.DeepCopy())
	assert.Nil(t, nilLaunchSpec.DeepCopy())
}

func newTaskMessage(helm bool) CreationQueueMessage {
	msg := CreationQueueMessage{
		CreationQueueMessageMetadata: common.CreationQueueMessageMetadata{
			RequestID:         "request-id",
			MessageBatchID:    "batch-id",
			NCAID:             "nca-id",
			InstanceCount:     1,
			InstanceTypeValue: "g5",
			GPUType:           "A100",
			RequestedGPUCount: 1,
		},
		Details: Details{
			TaskID:   "task-id",
			TaskType: "default",
		},
		LaunchSpecification: LaunchSpecification{
			ContainerImage: "nvcr.io/nvidia/task:latest",
			EnvironmentB64: encodeTaskTextEnv(map[string]string{
				common.ContainerTaskImageEnv: "nvcr.io/nvidia/task:latest",
				common.UtilsImageEnv:         "nvcr.io/nvidia/utils:latest",
				common.InitImageEnv:          "nvcr.io/nvidia/init:latest",
				common.TaskContainerArgsEnv:  "--input value",
			}),
			CloudProvider:          "aws",
			ICMSEnvironment:        "test",
			MaxRuntimeDuration:     "PT10M",
			MaxQueuedDuration:      "PT1M",
			ResultHandlingStrategy: common.UploadResult,
		},
	}
	if helm {
		msg.LaunchSpecification.ContainerImage = ""
		msg.LaunchSpecification.HelmChartLaunchSpecification = &common.HelmChartLaunchSpecification{
			HelmChartURL: "https://helm.example.com/charts/test-chart-0.1.0.tgz",
		}
	}
	return msg
}

func newTaskTranslateConfig() TranslateConfig {
	return TranslateConfig{
		TranslateConfig: common.TranslateConfig{
			ObjectNameBase:               "request",
			InstanceTypeLabelSelectorKey: "node.kubernetes.io/instance-type",
			WorkloadResources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{
					"nvidia.com/gpu": resource.MustParse("1"),
				},
			},
		},
	}
}

func encodeTaskTextEnv(envs map[string]string) string {
	keys := make([]string, 0, len(envs))
	for key := range envs {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	lines := make([]string, 0, len(keys))
	for _, key := range keys {
		lines = append(lines, fmt.Sprintf("%s=%s", key, envs[key]))
	}

	return base64.StdEncoding.EncodeToString([]byte(strings.Join(lines, "\n")))
}

func findTaskPodByName(t *testing.T, objs []metav1.Object, name string) *corev1.Pod {
	t.Helper()

	for _, obj := range objs {
		pod, ok := obj.(*corev1.Pod)
		if ok && pod.Name == name {
			return pod
		}
	}

	t.Fatalf("pod %q not found", name)
	return nil
}

func findTaskContainerByName(t *testing.T, containers []corev1.Container, name string) corev1.Container {
	t.Helper()

	for _, container := range containers {
		if container.Name == name {
			return container
		}
	}

	t.Fatalf("container %q not found", name)
	return corev1.Container{}
}

// assertTaskUtilsMetricsPort verifies the named worker-utils metrics port for tasks.
func assertTaskUtilsMetricsPort(t *testing.T, container corev1.Container) {
	t.Helper()
	assert.Equal(t, []corev1.ContainerPort{{
		Name:          common.WorkerMetricsPortName,
		ContainerPort: common.UtilsMetricsPort,
		Protocol:      corev1.ProtocolTCP,
	}}, container.Ports)
}

// findTaskVolumeByName returns the named task volume source or fails the test.
func findTaskVolumeByName(t *testing.T, volumes []corev1.Volume, name string) corev1.VolumeSource {
	t.Helper()

	for _, volume := range volumes {
		if volume.Name == name {
			return volume.VolumeSource
		}
	}

	t.Fatalf("volume %q not found", name)
	return corev1.VolumeSource{}
}

func findTaskPVCByName(t *testing.T, objs []metav1.Object, name string) *corev1.PersistentVolumeClaim {
	t.Helper()

	for _, obj := range objs {
		pvc, ok := obj.(*corev1.PersistentVolumeClaim)
		if ok && pvc.Name == name {
			return pvc
		}
	}

	t.Fatalf("persistent volume claim %q not found", name)
	return nil
}

func findTaskJobByName(t *testing.T, objs []metav1.Object, name string) metav1.Object {
	t.Helper()

	for _, obj := range objs {
		if obj.GetName() == name {
			return obj
		}
	}

	t.Fatalf("job %q not found", name)
	return nil
}

func envValue(envs []corev1.EnvVar, name string) string {
	for _, env := range envs {
		if env.Name == name {
			return env.Value
		}
	}
	return ""
}

// TestTranslateContainerWithEmptyHelmChartKey covers a container task message
// that carries "helmChart": "" (or null). encoding/json allocates the embedded
// Helm pointer for such a key, so a nil check alone would route the task to
// the Helm translation.
func TestTranslateContainerWithEmptyHelmChartKey(t *testing.T) {
	for _, raw := range []string{`""`, `null`} {
		t.Run(raw, func(t *testing.T) {
			var spec LaunchSpecification
			require.NoError(t, json.Unmarshal([]byte(`{"containerImage":"nvcr.io/nvidia/task:latest","helmChart":`+raw+`}`), &spec))
			require.NotNil(t, spec.HelmChartLaunchSpecification, "decoder allocates the embedded pointer")
			assert.False(t, spec.HelmChartLaunchSpecification.Defined())

			msg := newTaskMessage(false)
			msg.LaunchSpecification.HelmChartLaunchSpecification = spec.HelmChartLaunchSpecification
			objs, err := Translate(msg, newTaskTranslateConfig())
			require.NoError(t, err)
			findTaskPodByName(t, objs, "0-request-task")
		})
	}
}

// testDockerConfig returns a docker config with a made-up login for host. The
// auth value is built at runtime so that secret scanners do not take the
// fixture for a real credential.
func testDockerConfig(host, password string) string {
	auth := base64.StdEncoding.EncodeToString([]byte("user:" + password))
	return fmt.Sprintf(`{"auths":{%q:{"auth":%q}}}`, host, auth)
}

// TestTranslateKeepsWorkerCredentialsOutOfTaskPodSpecs checks container and
// Helm tasks, with and without telemetry and with both collector versions: no
// credential value is in any object, registry credentials reach no container,
// init and utils read their credentials from the worker credentials Secret,
// and the collector reads the tracing token from it too.
func TestTranslateKeepsWorkerCredentialsOutOfTaskPodSpecs(t *testing.T) {
	enc := base64.RawURLEncoding.EncodeToString
	assertionToken := enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		enc([]byte(`{"assertion":{"namespace":"nvct","secretPaths":["accounts/nca-id/secrets","tasks/task-id/secrets"]}}`)) + "."
	secretEnv := map[string]string{
		"NVCT_WORKER_TOKEN":             "task-token-value-0123456789",
		common.SecretsAssertionTokenEnv: assertionToken,
		common.TracingAccessTokenEnv:    "tracing-token-value-0123456789",
	}
	registryEnv := map[string]string{
		common.ContainerRegistriesCredentialsEnv: base64.StdEncoding.EncodeToString(
			[]byte(`{"k8sSecrets":[` + testDockerConfig("nvcr.io", "workload-pw") + `]}`)),
		common.SidecarRegistryCredentialEnv: base64.StdEncoding.EncodeToString(
			[]byte(testDockerConfig("nvcr.io", "sidecar-pw"))),
		common.TaskContainerCredentialEnvLegacy: "legacy-task-cred-value-0123",
	}
	collectorImages := map[string]string{
		"v1": "registry.example.com/org/byoo-otel-collector:0.100.0",
		"v2": "registry.example.com/org/byoo-otel-collector:1.2.3",
	}
	for _, helm := range []bool{false, true} {
		for _, telemetry := range []string{"", "v1", "v2"} {
			t.Run(fmt.Sprintf("helm=%t collector=%q", helm, telemetry), func(t *testing.T) {
				msg := newTaskMessage(helm)
				env, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
				require.NoError(t, err)
				for _, m := range []map[string]string{secretEnv, registryEnv} {
					for k, v := range m {
						env[k] = v
					}
				}
				if telemetry != "" {
					env[common.OTelContainerEnv] = collectorImages[telemetry]
					telemetries := &common.TelemetriesLaunchSpecification{}
					telemetries.Telemetries.Logs = &common.Telemetry{Protocol: "http", Provider: "SPLUNK", Endpoint: "endpoint", Name: "logs"}
					msg.LaunchSpecification.Telemetries = telemetries
				}
				msg.LaunchSpecification.EnvironmentB64 = encodeTaskTextEnv(env)
				msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
					CacheArtifacts: true, CacheHandle: "handle", CacheSize: 1,
				}

				objs, err := Translate(msg, newTaskTranslateConfig())
				require.NoError(t, err)

				secretName := common.NewWorkerEnv("request", env).SecretName()
				var secret *corev1.Secret
				for _, obj := range objs {
					if s, ok := obj.(*corev1.Secret); ok && s.Name == secretName {
						secret = s
					}
				}
				require.NotNil(t, secret, "worker credentials Secret not translated")
				assert.Equal(t, secretEnv, secret.StringData)

				refs := map[string]map[string]string{}
				for _, obj := range objs {
					if cm, ok := obj.(*corev1.ConfigMap); ok {
						for name, data := range cm.Data {
							for k, v := range secretEnv {
								assert.NotContains(t, data, v, "ConfigMap %s %s holds %s", cm.Name, name, k)
							}
						}
					}
					var spec corev1.PodSpec
					prefix := ""
					switch o := obj.(type) {
					case *corev1.Pod:
						spec = o.Spec
					case *batchv1.Job:
						spec = o.Spec.Template.Spec
						prefix = "writer/"
					default:
						continue
					}
					for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
						c.Name = prefix + c.Name
						refs[c.Name] = map[string]string{}
						for _, e := range c.Env {
							for _, m := range []map[string]string{secretEnv, registryEnv} {
								for k, v := range m {
									assert.NotContains(t, e.Value, v, "%s: env %s holds %s", c.Name, e.Name, k)
								}
							}
							assert.NotContains(t, registryEnv, e.Name, "%s: registry credential in env", c.Name)
							if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && e.ValueFrom.SecretKeyRef.Name == secretName {
								refs[c.Name][e.Name] = e.ValueFrom.SecretKeyRef.Key
							}
						}
					}
				}
				for _, c := range []string{common.InitContainerName, common.UtilsContainerName} {
					require.Contains(t, refs, c)
					for k := range secretEnv {
						assert.Equal(t, k, refs[c][k], "%s: %s must reference the worker credentials Secret", c, k)
					}
				}
				writer := "writer/" + common.InitContainerName
				require.Contains(t, refs, writer, "model cache writer Job not translated")
				assert.Equal(t, map[string]string{
					"NVCT_WORKER_TOKEN":          "NVCT_WORKER_TOKEN",
					common.TracingAccessTokenEnv: common.TracingAccessTokenEnv,
				}, refs[writer], "the writer reads only the credentials worker-init uses, from the Secret")
				if telemetry != "" {
					require.Contains(t, refs, common.ByooOTelCollectorPodNameBase)
					assert.Equal(t, common.TracingAccessTokenEnv,
						refs[common.ByooOTelCollectorPodNameBase]["OTEL_TRACING_ACCESS_TOKEN"])
				}
			})
		}
	}
}

// TestTranslateTaskWorkerCredentialFiles checks container and Helm tasks with
// credential files on: init and utils read their credentials from files and
// from nowhere else, the model cache writer too, and no credential value is in
// any object.
func TestTranslateTaskWorkerCredentialFiles(t *testing.T) {
	enc := base64.RawURLEncoding.EncodeToString
	assertionToken := enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		enc([]byte(`{"assertion":{"namespace":"nvct","secretPaths":["accounts/nca-id/secrets","tasks/task-id/secrets"]}}`)) + "."
	secretEnv := map[string]string{
		"NVCT_WORKER_TOKEN":             "task-token-value-0123456789",
		common.SecretsAssertionTokenEnv: assertionToken,
		common.TracingAccessTokenEnv:    "tracing-token-value-0123456789",
	}
	for _, helm := range []bool{false, true} {
		t.Run(fmt.Sprintf("helm=%t", helm), func(t *testing.T) {
			msg := newTaskMessage(helm)
			env, err := common.DecodeEnvironmentB64(msg.LaunchSpecification.EnvironmentB64, common.EnvDecoderText)
			require.NoError(t, err)
			for k, v := range secretEnv {
				env[k] = v
			}
			msg.LaunchSpecification.EnvironmentB64 = encodeTaskTextEnv(env)
			msg.LaunchSpecification.CacheLaunchSpecification = &common.CacheLaunchSpecification{
				CacheArtifacts: true, CacheHandle: "handle", CacheSize: 1,
			}
			tcfg := newTaskTranslateConfig()
			tcfg.WorkerCredentialFiles = true
			objs, err := Translate(msg, tcfg)
			require.NoError(t, err)
			secretName := common.NewWorkerEnv("request", env).SecretName()

			checked := map[string]bool{}
			for _, obj := range objs {
				var spec corev1.PodSpec
				switch o := obj.(type) {
				case *corev1.Pod:
					spec = o.Spec
				case *batchv1.Job:
					spec = o.Spec.Template.Spec
				default:
					continue
				}
				volumes := map[string]corev1.Volume{}
				for _, v := range spec.Volumes {
					volumes[v.Name] = v
				}
				for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
					for _, e := range c.Env {
						for k, v := range secretEnv {
							assert.NotContains(t, e.Value, v, "%s: env %s holds %s", c.Name, e.Name, k)
						}
						if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
							assert.NotEqual(t, secretName, e.ValueFrom.SecretKeyRef.Name, "%s: %s still reads the Secret", c.Name, e.Name)
						}
					}
					if c.Name != common.InitContainerName && c.Name != common.UtilsContainerName {
						continue
					}
					want := []string{"NVCT_WORKER_TOKEN", common.SecretsAssertionTokenEnv, common.TracingAccessTokenEnv}
					if _, isJob := obj.(*batchv1.Job); isJob {
						want = []string{"NVCT_WORKER_TOKEN", common.TracingAccessTokenEnv}
					}
					envs := map[string]string{}
					for _, e := range c.Env {
						envs[e.Name] = e.Value
					}
					for _, k := range want {
						assert.Equal(t, common.WorkerCredentialsDir+"/"+k, envs[k+"_FILE"], "%s: %s_FILE", c.Name, k)
					}
					var vol corev1.Volume
					for _, m := range c.VolumeMounts {
						if m.MountPath == common.WorkerCredentialsDir {
							assert.True(t, m.ReadOnly)
							vol = volumes[m.Name]
						}
					}
					require.NotNil(t, vol.Secret, "%s: credential volume", c.Name)
					assert.Equal(t, secretName, vol.Secret.SecretName)
					var keys []string
					for _, it := range vol.Secret.Items {
						keys = append(keys, it.Key)
					}
					sort.Strings(keys)
					sort.Strings(want)
					assert.Equal(t, want, keys, "%s: the volume holds only the container's credentials", c.Name)
					checked[fmt.Sprintf("%T/%s", obj, c.Name)] = true
				}
			}
			assert.True(t, checked["*v1.Pod/"+common.InitContainerName], "init checked")
			assert.True(t, checked["*v1.Pod/"+common.UtilsContainerName], "utils checked")
			assert.True(t, checked["*v1.Job/"+common.InitContainerName], "cache writer checked")
		})
	}
}
