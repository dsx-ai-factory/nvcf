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
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

func assertCanonicalPylonBootstrapArgs(t *testing.T, args []string) {
	t.Helper()

	var backendConnectivityArgs, initialInputTPSArgs []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "--backend-connectivity=") {
			backendConnectivityArgs = append(backendConnectivityArgs, arg)
		}
		if strings.HasPrefix(arg, "--initial-input-tps=") {
			initialInputTPSArgs = append(initialInputTPSArgs, arg)
		}
		assert.False(t, strings.HasPrefix(arg, "--reverse-tunnel"))
		assert.False(t, strings.HasPrefix(arg, "--do-calibration"))
	}
	assert.Equal(t, []string{"--backend-connectivity=reverse"}, backendConnectivityArgs)
	assert.Equal(t, []string{"--initial-input-tps=100"}, initialInputTPSArgs)
}

func healthPathArgs(args []string) []string {
	var healthPaths []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "--upstream-health-path=") {
			healthPaths = append(healthPaths, arg)
		}
	}
	return healthPaths
}

func maxEngineConcurrencyArgs(args []string) []string {
	var maxEngineConcurrency []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "--max-engine-concurrency=") {
			maxEngineConcurrency = append(maxEngineConcurrency, arg)
		}
	}
	return maxEngineConcurrency
}

// TestNewLLMRouterClientContainer verifies Pylon configuration and validation.
func TestNewLLMRouterClientContainer(t *testing.T) {
	type spec struct {
		name       string
		ls         *LaunchSpecification
		allEnvSet  map[string]string
		tcfg       TranslateConfig
		instanceID string
		isHelm     bool
		expError   string
		validate   func(t *testing.T, c corev1.Container)
	}

	cases := []spec{
		{
			name: "deployment concurrency overrides legacy environment value",
			ls: &LaunchSpecification{
				MaxRequestConcurrency: 64,
			},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"INFERENCE_PORT":             "8080",
				"MAX_REQUEST_CONCURRENCY":    "11",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-123",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, LLMWorkerContainerName, c.Name)
				assert.Equal(t, "nvcr.io/0651155215864979/ncp-dev/stargate-client:0.4.0", llmRouterClientImageDefault)
				assert.Equal(t, llmRouterClientImageDefault, c.Image)
				assert.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)

				assert.Contains(t, c.Args, "--upstream-http-base-url=http://127.0.0.1:8080")
				assert.Contains(t, c.Args, "--stargate-address=llm-router.example.com:443")
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "llm-router.example.com:443", envMap["LLM_REQUEST_ROUTER_ADDRESS"])
				assert.Equal(t, "llm-router.example.com:443", envMap["STARGATE_ADDRESS"])
				assert.Contains(t, c.Args, "--inference-server-id=inst-123")
				assert.Contains(t, c.Args, "--auth-token-file=/var/run/llm/worker-token")
				assert.Equal(t, []string{"--max-engine-concurrency=64"}, maxEngineConcurrencyArgs(c.Args))
				assertCanonicalPylonBootstrapArgs(t, c.Args)
				assert.NotContains(t, c.Args, "--quic-insecure")
			},
		},
		{
			name: "configured default stargate address without env returns error",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"INFERENCE_PORT": "9090",
			},
			tcfg: TranslateConfig{
				DefaultStargateAddress: "default-stargate.example.com:443",
			},
			expError: "LLM request router address is not set " +
				"(LLM_REQUEST_ROUTER_ADDRESS env or STARGATE_ADDRESS legacy env)",
		},
		{
			name: "LLM request router env controls when both env names are present",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"STARGATE_ADDRESS":           "legacy-router.example.com:443",
				"INFERENCE_PORT":             "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-both",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--stargate-address=llm-router.example.com:443")
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "llm-router.example.com:443", envMap["LLM_REQUEST_ROUTER_ADDRESS"])
				assert.Equal(t, "legacy-router.example.com:443", envMap["STARGATE_ADDRESS"])
			},
		},
		{
			name: "environment value alone does not set engine concurrency",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS":                  "stargate.example.com:443",
				"INFERENCE_PORT":                    "8080",
				"HELM_CHART_INFERENCE_SERVICE_NAME": "my-inference-svc",
				"MAX_REQUEST_CONCURRENCY":           "32",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-789",
			isHelm:     true,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--upstream-http-base-url=http://my-inference-svc:8080")
				assert.Empty(t, maxEngineConcurrencyArgs(c.Args))
			},
		},
		{
			name: "default deployment concurrency of 1 does not set engine concurrency",
			ls: &LaunchSpecification{
				MaxRequestConcurrency: 1,
			},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"INFERENCE_PORT":             "8080",
				"MAX_REQUEST_CONCURRENCY":    "1",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-default",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Empty(t, maxEngineConcurrencyArgs(c.Args))
			},
		},
		{
			name: "helm mode with namespace",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS":                  "stargate.example.com:443",
				"INFERENCE_PORT":                    "8080",
				"HELM_CHART_INFERENCE_SERVICE_NAME": "my-inference-svc",
			},
			tcfg: TranslateConfig{
				TranslateConfig: common.TranslateConfig{
					Namespace: "my-namespace",
				},
			},
			instanceID: "inst-789",
			isHelm:     true,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--upstream-http-base-url=http://my-inference-svc.my-namespace.svc.cluster.local:8080")
			},
		},
		{
			name: "QUIC insecure enabled",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg: TranslateConfig{
				StargateQUICInsecure: true,
			},
			instanceID: "inst-quic",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--quic-insecure")
			},
		},
		{
			name: "custom router client image from env",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				llmRouterClientImageEnv: "custom-registry.io/llm-router:v1",
				"STARGATE_ADDRESS":      "stargate.example.com:443",
				"INFERENCE_PORT":        "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-custom",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, "custom-registry.io/llm-router:v1", c.Image)
			},
		},
		{
			name: "models with LLM config produce --model-name args",
			ls: &LaunchSpecification{
				Models: Models{
					{Name: "model-a", LLMModelConfig: &LLMModelConfig{Tokenizer: "tok-a"}},
					{Name: "model-b"},
					{Name: "model-c", LLMModelConfig: &LLMModelConfig{Tokenizer: "tok-c"}},
				},
			},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-models",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--model-name=model-a")
				assert.NotContains(t, c.Args, "--model-name=model-b")
				assert.Contains(t, c.Args, "--model-name=model-c")
			},
		},
		{
			name: "no models produces no --model-name args",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-no-models",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				for _, arg := range c.Args {
					assert.NotContains(t, arg, "--model-name=")
				}
				assert.Empty(t, maxEngineConcurrencyArgs(c.Args))
			},
		},
		{
			name:      "missing request router address from env and config returns error",
			ls:        &LaunchSpecification{},
			allEnvSet: map[string]string{},
			tcfg:      TranslateConfig{},
			expError: "LLM request router address is not set " +
				"(LLM_REQUEST_ROUTER_ADDRESS env or STARGATE_ADDRESS legacy env)",
		},
		{
			name: "request router env overrides config default",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "env-llm-router.example.com:443",
				"INFERENCE_PORT":             "8080",
			},
			tcfg: TranslateConfig{
				DefaultStargateAddress: "config-stargate.example.com:443",
			},
			instanceID: "inst-override",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Contains(t, c.Args, "--stargate-address=env-llm-router.example.com:443")
			},
		},
		{
			name: "resource requests and limits are set",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-resources",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, *resource.NewMilliQuantity(500, resource.DecimalSI), c.Resources.Requests[corev1.ResourceCPU])
				assert.Equal(t, *resource.NewQuantity(512*1<<20, resource.BinarySI), c.Resources.Requests[corev1.ResourceMemory])
				assert.Equal(t, *resource.NewMilliQuantity(1000, resource.DecimalSI), c.Resources.Limits[corev1.ResourceCPU])
				assert.Equal(t, *resource.NewQuantity(1024*1<<20, resource.BinarySI), c.Resources.Limits[corev1.ResourceMemory])
			},
		},
		{
			name: "volume mount is configured",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-vol",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				require.Len(t, c.VolumeMounts, 2)
				assert.Equal(t, "llm", c.VolumeMounts[0].Name)
				assert.Equal(t, "/var/run/llm", c.VolumeMounts[0].MountPath)
				assert.Equal(t, "config-data", c.VolumeMounts[1].Name)
				assert.Equal(t, ConfigDirPath, c.VolumeMounts[1].MountPath)
			},
		},
		{
			name: "INSTANCE_ID and SHARED_CONFIG_DIR and WORKER_TOKEN_PATH envs are set",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-env-check",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "inst-env-check", envMap["INSTANCE_ID"])
				assert.Equal(t, ConfigDirPath, envMap["SHARED_CONFIG_DIR"])
				assert.Equal(t, "/var/run/llm/worker-token", envMap["WORKER_TOKEN_PATH"])
				assert.Equal(t, "stargate.example.com:443", envMap["LLM_REQUEST_ROUTER_ADDRESS"])
				assert.Equal(t, "stargate.example.com:443", envMap["STARGATE_ADDRESS"])
			},
		},
		{
			name: "declared health endpoint is passed to pylon",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS":          "stargate.example.com:443",
				"INFERENCE_PORT":            "8080",
				"INFERENCE_HEALTH_ENDPOINT": "/v1/health/ready",
				"INFERENCE_HEALTH_PORT":     "8080",
				"INFERENCE_HEALTH_PROTOCOL": "http",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-health",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, []string{"--upstream-health-path=/v1/health/ready"}, healthPathArgs(c.Args))
			},
		},
		{
			name: "health endpoint on a port other than the inference port is skipped",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS":          "stargate.example.com:443",
				"INFERENCE_PORT":            "8080",
				"INFERENCE_HEALTH_ENDPOINT": "/custom/ready",
				"INFERENCE_HEALTH_PORT":     "9090",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-health-port",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Empty(t, healthPathArgs(c.Args))
			},
		},
		{
			name: "gRPC health protocol is skipped",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS":          "stargate.example.com:443",
				"INFERENCE_PORT":            "8080",
				"INFERENCE_HEALTH_ENDPOINT": "/grpc.health.v1.Health/Check",
				"INFERENCE_HEALTH_PROTOCOL": "gRPC",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-health-grpc",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Empty(t, healthPathArgs(c.Args))
			},
		},
		{
			name: "readiness gate probes pylon for a helm function with a sidecar health check",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"INFERENCE_PORT":             "80",
				"INFERENCE_HEALTH_ENDPOINT":  "/ready",
				"INFERENCE_HEALTH_PORT":      "8001",
				"INFERENCE_HEALTH_PROTOCOL":  "HTTP",
				"PYLON_READINESS_GATE":       "true",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-readiness",
			isHelm:     true,
			validate: func(t *testing.T, c corev1.Container) {
				require.NotNil(t, c.ReadinessProbe)
				assert.Equal(t, &corev1.HTTPGetAction{
					Path: "/ready",
					Port: intstr.FromString(common.WorkerMetricsPortName),
				}, c.ReadinessProbe.HTTPGet)
				assert.Contains(t, c.Args, "--readiness-gate")
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "true", envMap["PYLON_READINESS_GATE"])
				assert.Equal(t, "8001", envMap["INFERENCE_HEALTH_PORT"])
			},
		},
		{
			name: "no declared health endpoint leaves the pylon defaults in place",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"STARGATE_ADDRESS": "stargate.example.com:443",
				"INFERENCE_PORT":   "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-health-absent",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				assert.Empty(t, healthPathArgs(c.Args))
				assert.NotContains(t, c.Args, "--readiness-gate")
				assert.Nil(t, c.ReadinessProbe)
			},
		},
		{
			name: "container function with a Pylon that has /ready gets the readiness gate",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"LLM_ROUTER_CLIENT_IMAGE":    "registry.example.com/nvcf/pylon:0.34.0",
				"INFERENCE_PORT":             "8080",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-defaults",
			isHelm:     false,
			validate:   assertPylonReadinessGateOn,
		},
		{
			name: "helm function with a Pylon that has /ready gets the readiness gate",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS":        "llm-router.example.com:443",
				"LLM_ROUTER_CLIENT_IMAGE":           "registry.example.com/nvcf/pylon:0.34.0",
				"INFERENCE_PORT":                    "80",
				"HELM_CHART_INFERENCE_SERVICE_NAME": "frontend",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-defaults-helm",
			isHelm:     true,
			validate:   assertPylonReadinessGateOn,
		},
		{
			name: "gRPC health check gets no readiness gate",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"LLM_ROUTER_CLIENT_IMAGE":    "registry.example.com/nvcf/pylon:0.34.0",
				"INFERENCE_PORT":             "8080",
				"INFERENCE_HEALTH_PROTOCOL":  "gRPC",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-defaults-grpc",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				envMap := envSliceToMap(c.Env)
				assert.NotContains(t, envMap, "PYLON_READINESS_GATE")
				assert.NotContains(t, c.Args, "--readiness-gate")
				assert.Nil(t, c.ReadinessProbe)
			},
		},
		{
			name: "cluster override turns the readiness gate off",
			ls:   &LaunchSpecification{},
			allEnvSet: map[string]string{
				"LLM_REQUEST_ROUTER_ADDRESS": "llm-router.example.com:443",
				"LLM_ROUTER_CLIENT_IMAGE":    "registry.example.com/nvcf/pylon:0.34.0",
				"INFERENCE_PORT":             "8080",
				"PYLON_READINESS_GATE":       "false",
			},
			tcfg:       TranslateConfig{},
			instanceID: "inst-overrides-off",
			isHelm:     false,
			validate: func(t *testing.T, c corev1.Container) {
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "false", envMap["PYLON_READINESS_GATE"])
				assert.NotContains(t, c.Args, "--readiness-gate")
				assert.Nil(t, c.ReadinessProbe)
			},
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			c, err := newLLMRouterClientContainer(tt.ls, tt.allEnvSet, tt.tcfg, tt.instanceID, tt.isHelm)
			if tt.expError != "" {
				assert.EqualError(t, err, tt.expError)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []corev1.ContainerPort{{
				Name:          common.WorkerMetricsPortName,
				ContainerPort: llmMetricsPort,
				Protocol:      corev1.ProtocolTCP,
			}}, c.Ports)
			tt.validate(t, c)
		})
	}
}

func assertPylonReadinessGateOn(t *testing.T, c corev1.Container) {
	envMap := envSliceToMap(c.Env)
	assert.Equal(t, "true", envMap["PYLON_READINESS_GATE"])
	assert.Contains(t, c.Args, "--readiness-gate")
	require.NotNil(t, c.ReadinessProbe)
}

func TestSetPylonReadinessGateDefault(t *testing.T) {
	cases := []struct {
		name     string
		image    string
		env      map[string]string
		wantGate string // "" leaves PYLON_READINESS_GATE unset
	}{
		{name: "first release with the default", image: "nvcf/pylon:0.34.0", wantGate: "true"},
		{name: "later release with digest", image: "nvcf/pylon:0.34.1@sha256:0be1b80d", wantGate: "true"},
		{name: "prerelease of the first release with the default", image: "nvcf/pylon:0.34.0-rc.1", wantGate: "true"},
		{name: "release with /ready before the default", image: "nvcf/pylon:0.33.0"},
		{name: "last release before the default", image: "nvcf/pylon:0.33.5"},
		{name: "explicit gate on a release before the default is kept", image: "nvcf/pylon:0.33.1",
			env: map[string]string{"PYLON_READINESS_GATE": "true"}, wantGate: "true"},
		{name: "registry with a port", image: "registry.example.com:5000/nvcf/pylon:0.34.0", wantGate: "true"},
		{name: "release without /ready", image: "nvcf/pylon:0.32.1"},
		{name: "non-semver tag", image: "nvcf/pylon:latest"},
		{name: "digest only", image: "nvcf/pylon@sha256:0be1b80d"},
		{name: "v-prefixed tag", image: "nvcf/pylon:v0.34.0"},
		{name: "prerelease of a release without /ready", image: "nvcf/pylon:0.32.1-rc.1"},
		{name: "gRPC health check", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_PROTOCOL": "gRPC"}},
		{name: "gRPC health check with spaces and upper case", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_PROTOCOL": " GRPC "}},
		{name: "override turns the gate off", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"PYLON_READINESS_GATE": "false"}, wantGate: "false"},
		{name: "explicit gate on an older release is kept", image: "nvcf/pylon:0.32.1",
			env: map[string]string{"PYLON_READINESS_GATE": "true"}, wantGate: "true"},
		{name: "explicit gate with a value Pylon rejects is kept", image: "nvcf/pylon:0.34.0",
			env:      map[string]string{"PYLON_READINESS_GATE": "true", "INFERENCE_HEALTH_TIMEOUT": "30s"},
			wantGate: "true"},
		{name: "valid health check values", image: "nvcf/pylon:0.34.0",
			env: map[string]string{
				"INFERENCE_HEALTH_PORT":                   " 8001 ",
				"INFERENCE_HEALTH_EXPECTED_RESPONSE_CODE": "204",
				"INFERENCE_HEALTH_TIMEOUT":                "PT1M0.5S",
			},
			wantGate: "true"},
		{name: "zero port and status mean unset", image: "nvcf/pylon:0.34.0",
			env: map[string]string{
				"INFERENCE_HEALTH_PORT":                   "0",
				"INFERENCE_HEALTH_EXPECTED_RESPONSE_CODE": "0",
			},
			wantGate: "true"},
		{name: "health path with a query string", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_ENDPOINT": "/health?mode=ready"}},
		{name: "health path without a query string", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_ENDPOINT": "/ready"}, wantGate: "true"},
		{name: "port out of range", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_PORT": "70000"}},
		{name: "non-numeric port", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_PORT": "http"}},
		{name: "status below 100", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_EXPECTED_RESPONSE_CODE": "99"}},
		{name: "status above 999", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_EXPECTED_RESPONSE_CODE": "1000"}},
		{name: "Go duration timeout", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "30s"}},
		{name: "date-based timeout", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "P1D"}},
		{name: "empty time part", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT"}},
		{name: "fractional minutes", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT0.5M"}},
		{name: "malformed seconds", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT1.2.3S"}},
		// The timeout cases below come from Pylon's
		// iso8601_duration_parses_the_control_plane_timeout_format test; PT and
		// P1D are above, and the 2^64 cases match Pylon's Duration range.
		{name: "Pylon accepts PT10S", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT10S"}, wantGate: "true"},
		{name: "Pylon accepts PT1M30S", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT1M30S"}, wantGate: "true"},
		{name: "Pylon accepts PT2H", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT2H"}, wantGate: "true"},
		{name: "Pylon accepts PT0.5S", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT0.5S"}, wantGate: "true"},
		{name: "Pylon accepts PT0S", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT0S"}, wantGate: "true"},
		{name: "Pylon rejects PT-1S", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT-1S"}},
		{name: "Pylon rejects PT1.5M", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT1.5M"}},
		{name: "Pylon rejects PT30S1H", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT30S1H"}},
		{name: "Pylon rejects 2^64 seconds", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT18446744073709551616S"}},
		{name: "Pylon rejects 2^64 hours", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT18446744073709551616H"}},
		{name: "largest timeout the control plane sends", image: "nvcf/pylon:0.34.0",
			env: map[string]string{"INFERENCE_HEALTH_TIMEOUT": "PT2562047788015215H30M7S"}, wantGate: "true"},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			envSet := maps.Clone(tt.env)
			if envSet == nil {
				envSet = map[string]string{}
			}
			want := maps.Clone(envSet)
			if tt.wantGate != "" {
				want["PYLON_READINESS_GATE"] = tt.wantGate
			}

			setPylonReadinessGateDefault(envSet, tt.image)

			assert.Equal(t, want, envSet)
		})
	}
}

func TestLLMWorkerReadinessProbe(t *testing.T) {
	cases := []struct {
		name         string
		gate         string
		protocol     string
		hasReadiness bool
	}{
		{name: "switch unset", gate: "", protocol: "HTTP", hasReadiness: false},
		{name: "switch off", gate: "false", protocol: "HTTP", hasReadiness: false},
		{name: "switch not a boolean", gate: "yes", protocol: "HTTP", hasReadiness: false},
		{name: "Go boolean that Pylon rejects", gate: "1", protocol: "HTTP", hasReadiness: false},
		{name: "upper case that Pylon rejects", gate: "TRUE", protocol: "HTTP", hasReadiness: false},
		{name: "switch on", gate: "true", protocol: "HTTP", hasReadiness: true},
		{name: "switch on, protocol unset", gate: "true", protocol: "", hasReadiness: true},
		{name: "switch on, gRPC health check", gate: "true", protocol: "gRPC", hasReadiness: false},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			probe := llmWorkerReadinessProbe(map[string]string{
				"PYLON_READINESS_GATE":      tt.gate,
				"INFERENCE_HEALTH_PROTOCOL": tt.protocol,
			})

			if !tt.hasReadiness {
				assert.Nil(t, probe)
				return
			}
			// Pylon's /ready replaces the utils readiness probe, timings included.
			var utils corev1.Container
			common.MutateUtilsProbes(&utils)
			expected := *utils.ReadinessProbe
			expected.HTTPGet = &corev1.HTTPGetAction{
				Path: "/ready",
				Port: intstr.FromString(common.WorkerMetricsPortName),
			}
			assert.Equal(t, &expected, probe)
		})
	}
}

func TestNewLLMCredentialManagerContainer(t *testing.T) {
	type spec struct {
		name      string
		allEnvSet map[string]string
		tcfg      TranslateConfig
		validate  func(t *testing.T, c corev1.Container)
	}

	cases := []spec{
		{
			name: "default credential manager image",
			allEnvSet: map[string]string{
				"NVCF_WORKER_TOKEN":   "test-token",
				"NVCF_FQDN_GRPC":      "grpc.example.com",
				"FUNCTION_ID":         "func-123",
				"FUNCTION_VERSION_ID": "ver-456",
				"NCA_ID":              "nca-789",
			},
			tcfg: TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, "llm-credential-manager", c.Name)
				assert.Equal(t, llmCredentialManagerImageDefault, c.Image)
				assert.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)
			},
		},
		{
			name: "custom credential manager image from env",
			allEnvSet: map[string]string{
				llmCredentialManagerImageEnv: "custom-registry.io/cred-mgr:v2",
			},
			tcfg: TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, "custom-registry.io/cred-mgr:v2", c.Image)
			},
		},
		{
			name: "env vars are propagated",
			allEnvSet: map[string]string{
				"NVCF_WORKER_TOKEN":   "my-token",
				"NVCF_FQDN_GRPC":      "grpc.test.com",
				"FUNCTION_ID":         "f-001",
				"FUNCTION_VERSION_ID": "fv-002",
				"NCA_ID":              "n-003",
			},
			tcfg: TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				envMap := envSliceToMap(c.Env)
				assertEnvRefsWorkerSecret(t, c.Env, "NVCF_WORKER_TOKEN",
					common.WorkerCredentialsSecretName("", map[string]string{"NVCF_WORKER_TOKEN": "my-token"}))
				assert.NotContains(t, envMap, "NVCF_WORKER_TOKEN")
				assert.Equal(t, "grpc.test.com", envMap["NVCF_FQDN_GRPC"])
				assert.Equal(t, "f-001", envMap["FUNCTION_ID"])
				assert.Equal(t, "fv-002", envMap["FUNCTION_VERSION_ID"])
				assert.Equal(t, "n-003", envMap["NCA_ID"])
				assert.Equal(t, ConfigDirPath, envMap["SHARED_CONFIG_DIR"])
				assert.Equal(t, "/var/run/llm/worker-token", envMap["WORKER_TOKEN_PATH"])
			},
		},
		{
			name:      "empty env set uses defaults for image and empty env values",
			allEnvSet: map[string]string{},
			tcfg:      TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, llmCredentialManagerImageDefault, c.Image)
				envMap := envSliceToMap(c.Env)
				assert.Equal(t, "", envMap["NVCF_WORKER_TOKEN"])
				assert.Equal(t, "", envMap["NVCF_FQDN_GRPC"])
			},
		},
		{
			name:      "resource requests and limits",
			allEnvSet: map[string]string{},
			tcfg:      TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				assert.Equal(t, *resource.NewMilliQuantity(125, resource.DecimalSI), c.Resources.Requests[corev1.ResourceCPU])
				assert.Equal(t, *resource.NewQuantity(64*1<<20, resource.BinarySI), c.Resources.Requests[corev1.ResourceMemory])
				assert.Equal(t, *resource.NewMilliQuantity(250, resource.DecimalSI), c.Resources.Limits[corev1.ResourceCPU])
				assert.Equal(t, *resource.NewQuantity(128*1<<20, resource.BinarySI), c.Resources.Limits[corev1.ResourceMemory])
			},
		},
		{
			name:      "volume mount is configured",
			allEnvSet: map[string]string{},
			tcfg:      TranslateConfig{},
			validate: func(t *testing.T, c corev1.Container) {
				require.Len(t, c.VolumeMounts, 2)
				assert.Equal(t, "llm", c.VolumeMounts[0].Name)
				assert.Equal(t, "/var/run/llm", c.VolumeMounts[0].MountPath)
				assert.Equal(t, "config-data", c.VolumeMounts[1].Name)
				assert.Equal(t, ConfigDirPath, c.VolumeMounts[1].MountPath)
			},
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			c, err := newLLMCredentialManagerContainer(tt.allEnvSet, tt.tcfg)
			require.NoError(t, err)
			tt.validate(t, c)
		})
	}
}

func TestNewLLMClientVolumes(t *testing.T) {
	vols := newLLMClientVolumes()

	require.Len(t, vols, 1)
	assert.Equal(t, "llm", vols[0].Name)
	require.NotNil(t, vols[0].VolumeSource.EmptyDir)
}

func envSliceToMap(envs []corev1.EnvVar) map[string]string {
	m := make(map[string]string, len(envs))
	for _, e := range envs {
		if e.ValueFrom == nil {
			m[e.Name] = e.Value
		}
	}
	return m
}
