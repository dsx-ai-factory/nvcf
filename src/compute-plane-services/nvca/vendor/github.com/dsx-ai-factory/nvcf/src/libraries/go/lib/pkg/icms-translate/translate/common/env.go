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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	InstanceTypeEnvVarLegacy = "INSTANCE_TYPE"
	InstanceTypeNameEnvVar   = "INSTANCE_TYPE_NAME"
	InstanceTypeValueEnvVar  = "INSTANCE_TYPE_VALUE"

	ICMSEnvironmentEnv = "ICMS_ENVIRONMENT"
	GPUNameEnv         = "GPU_NAME"
	GPUCountEnv        = "ATTACHED_GPU_COUNT"

	CloudProviderEnv = "NVCF_CLOUD_PROVIDER"

	// Worker image envs
	UtilsImageEnv             = "UTILS_CONTAINER"
	InitImageEnv              = "INIT_CONTAINER"
	BYOOOTelCollectorImageEnv = "BYOO_OTEL_COLLECTOR_CONTAINER"
	NICLLSUtilsImageEnv       = "NICLLS_CONTAINER"
	ESSAgentContainerEnv      = "ESS_AGENT_CONTAINER"

	// Workload image envs
	ContainerFunctionImageEnv = "INFERENCE_CONTAINER"
	ContainerTaskImageEnv     = "TASK_CONTAINER"

	// Container args/env configuration
	InferenceContainerArgsEnv = "INFERENCE_CONTAINER_ARGS"
	InferenceContainerEnvEnv  = "INFERENCE_CONTAINER_ENV"
	TaskContainerArgsEnv      = "TASK_CONTAINER_ARGS"
	TaskContainerEnvEnv       = "TASK_CONTAINER_ENV"

	// WorkerPullSecretEnv contains the worker pull secret.
	WorkerPullSecretEnv = "SIDECAR_CREDENTIAL" //nolint:gosec // false positive: env var name, not credential

	// NCAIDEnv is the NCA ID.
	NCAIDEnv = "NVCF_NCA_ID"
	// NVCTNCAIDEnv is the NCA ID for the task.
	NVCTNCAIDEnv = "NVCT_NCA_ID"
	// FunctionIDEnv is the function ID.
	FunctionIDEnv = "NVCF_FUNCTION_ID"
	// FunctionVersionIDEnv is the function version ID.
	FunctionVersionIDEnv = "NVCF_FUNCTION_VERSION_ID"
	// FunctionNameEnv is the function name.
	FunctionNameEnv = "NVCF_FUNCTION_NAME"
	// AssetDirEnv is the asset directory.
	AssetDirEnv = "NVCF_ASSET_DIR"
	// LargeOutputDirEnv is the large output directory.
	LargeOutputDirEnv = "NVCF_LARGE_OUTPUT_DIR"
	// BackendEnv is the backend.
	BackendEnv = "NVCF_BACKEND"
	// InstanceTypeEnv is the instance type.
	InstanceTypeEnv = "NVCF_INSTANCETYPE"
	// InstanceTypeValueEnv is the instance type value.
	InstanceTypeValueEnv = "NVCF_INSTANCETYPE_VALUE"
	// RegionEnv is the region.
	RegionEnv = "NVCF_REGION"
	// TaskIDEnv is the task ID.
	TaskIDEnv = "NVCT_TASK_ID"
	// TaskNameEnv is the task name.
	TaskNameEnv = "NVCT_TASK_NAME"
	// EnvironmentEnv is the environment.
	EnvironmentEnv = "NVCF_ENV"

	// FunctionNameEncodedEnvKey is encoded function name env var.
	FunctionNameEncodedEnvKey = "FUNCTION_NAME"

	// TaskNameEncodedEnvKey is encoded task name env var.
	TaskNameEncodedEnvKey = "TASK_NAME"

	// NCAIDEncodedEnvKey is the NCA ID key in encoded environment.
	NCAIDEncodedEnvKey = "NCA_ID"

	// Deprecated: Use CloudProviderEnv. This will be removed once the utils container migrates to using NVCF_ prefixes on env vars
	CloudProviderEnvDep = "CLOUD_PROVIDER"

	// Task result envs
	NVCTProgressFilePathEnvKey = "NVCT_PROGRESS_FILE_PATH"
	NVCTResultsDirEnvKey       = "NVCT_RESULTS_DIR"
	NVCTTaskDir                = "/var/task"
	NVCTTaskResultsDir         = NVCTTaskDir + "/results"
	NVCTTaskProgressFilePath   = NVCTTaskResultsDir + "/progress"
)

var (
	WorkerImageEnvs = []string{
		UtilsImageEnv,
		InitImageEnv,
		BYOOOTelCollectorImageEnv,
		NICLLSUtilsImageEnv,
		ESSAgentContainerEnv,
	}
	WorkloadImageEnvs = []string{
		ContainerFunctionImageEnv,
		ContainerTaskImageEnv,
	}
)

func MakeWorkloadEnvVars(workloadType MessageAction) []corev1.EnvVar {
	workloadEnvVars := []corev1.EnvVar{
		{
			Name: RegionEnv,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nvcf.nvidia.io/region']"},
			},
		},
		{
			Name: InstanceTypeEnv,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nvcf.nvidia.io/instance-type-name']"},
			},
		},
		{
			Name: InstanceTypeValueEnv,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nvcf.nvidia.io/instance-type-value']"},
			},
		},
		{
			Name: BackendEnv,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nvcf.nvidia.io/backend']"},
			},
		},
		{
			Name: EnvironmentEnv,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nvcf.nvidia.io/environment']"},
			},
		},
	}

	// Add function-related env vars if the workload is a function creation.
	switch workloadType {
	case FunctionCreationAction:
		workloadEnvVars = append(workloadEnvVars,
			corev1.EnvVar{
				Name: NCAIDEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nca-id']"},
				},
			},
			corev1.EnvVar{
				Name: FunctionIDEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels['function-id']"},
				},
			},
			corev1.EnvVar{
				Name: FunctionVersionIDEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels['function-version-id']"},
				},
			},
			corev1.EnvVar{
				Name: FunctionNameEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['function-name']"},
				},
			},
		)
	case TaskCreationAction:
		// Add task-related env vars if the workload is a task creation.
		workloadEnvVars = append(workloadEnvVars,
			corev1.EnvVar{
				Name: NVCTNCAIDEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['nca-id']"},
				},
			},
			corev1.EnvVar{
				Name: TaskIDEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels['task-id']"},
				},
			},
			corev1.EnvVar{
				Name: TaskNameEnv,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['task-name']"},
				},
			},
		)
		workloadEnvVars = append(workloadEnvVars, MakeNVCTResultEnvs()...)
	default:
		// If the workload is not a function or task creation, return nil.
		return nil
	}

	return workloadEnvVars
}

func MakeNVCTResultEnvs() (envs []corev1.EnvVar) {
	envs = []corev1.EnvVar{
		{Name: NVCTProgressFilePathEnvKey, Value: NVCTTaskProgressFilePath},
		{Name: NVCTResultsDirEnvKey, Value: NVCTTaskResultsDir},
	}
	return envs
}

// GetEncodedVarByKey decodes the base64 environment variables and returns the encoded variable if found.
func GetEncodedVarByKey(envB64 string, key string) (string, error) {
	envs, err := DecodeEnvironmentB64(envB64, EnvDecoderText)
	if err != nil {
		return "", fmt.Errorf("failed to decode environment: %w", err)
	}
	return envs[key], nil
}

// workerRegistryCredentialEnvs are worker environment keys that hold image or
// chart registry credentials. Translation turns them into image pull and chart
// download Secrets, and no worker container reads them, so they never go into
// a container's environment.
var workerRegistryCredentialEnvs = map[string]bool{
	ContainerRegistriesCredentialsEnv:    true,
	HelmRegistriesCredentialsEnv:         true,
	SidecarRegistryCredentialEnv:         true,
	FunctionContainerCredentialEnvLegacy: true,
	TaskContainerCredentialEnvLegacy:     true,
	WorkerCredentialEnvLegacy:            true,
}

// workerSecretEnvSuffixes mark a worker environment key as a credential. A key
// is matched by suffix so that a credential added to the worker environment
// later is kept out of pod specs without a change here. Matching a key that is
// not a credential is harmless: the container still gets the value, read from
// the worker credentials Secret.
var workerSecretEnvSuffixes = []string{
	"TOKEN", "CREDENTIAL", "CREDENTIALS", "SEED", "SECRET", "PASSWORD", "PRIVATE_KEY",
}

// IsWorkerRegistryCredentialEnv reports whether name is a registry credential
// that must not be put in any container's environment.
func IsWorkerRegistryCredentialEnv(name string) bool {
	return workerRegistryCredentialEnvs[name]
}

// IsWorkerSecretEnv reports whether name is a worker credential that containers
// must read from the worker credentials Secret instead of a literal env value.
func IsWorkerSecretEnv(name string) bool {
	if IsWorkerRegistryCredentialEnv(name) {
		return false
	}
	for _, suffix := range workerSecretEnvSuffixes {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

// WorkerCredentialsSecretName returns the name of the Secret that holds the
// worker credentials of the workload whose objects are named from nameBase.
func WorkerCredentialsSecretName(nameBase string) string {
	return fmtImagePullSecretName("nvcf-worker-creds-" + nameBase)
}

// WorkerEnv builds worker container environments that keep credentials out of
// pod specs. Credentials go into one Secret, and containers reference its keys.
type WorkerEnv struct {
	secretName string
	secret     map[string]string
}

// NewWorkerEnv collects the credentials in allEnvSet. Registry credentials are
// left out, and so are empty values, which leak nothing.
func NewWorkerEnv(nameBase string, allEnvSet map[string]string) WorkerEnv {
	w := WorkerEnv{
		secretName: WorkerCredentialsSecretName(nameBase),
		secret:     map[string]string{},
	}
	for k, v := range allEnvSet {
		if v != "" && IsWorkerSecretEnv(k) {
			w.secret[k] = v
		}
	}
	return w
}

// Secret returns the Secret that EnvVars references, or nil when there are no
// credentials. It must be created before any object that uses EnvVars.
func (w WorkerEnv) Secret() *corev1.Secret {
	if len(w.secret) == 0 {
		return nil
	}
	data := make(map[string]string, len(w.secret))
	for k, v := range w.secret {
		data[k] = v
	}
	s := &corev1.Secret{}
	s.Name = w.secretName
	s.Type = corev1.SecretTypeOpaque
	s.StringData = data
	return s
}

// EnvVars converts envSet into container env vars. Registry credentials are
// dropped, credentials become references to the worker credentials Secret,
// and everything else keeps its literal value. envSet may extend the
// environment NewWorkerEnv was built from with keys that are not credentials.
// A credential that is not in the Secret with the same value is an error, so a
// credential is never written into a pod spec.
func (w WorkerEnv) EnvVars(envSet map[string]string) ([]corev1.EnvVar, error) {
	envs := make([]corev1.EnvVar, 0, len(envSet))
	for k, v := range envSet {
		if IsWorkerRegistryCredentialEnv(k) {
			continue
		}
		if v == "" || !IsWorkerSecretEnv(k) {
			envs = append(envs, corev1.EnvVar{Name: k, Value: v})
			continue
		}
		env, err := w.EnvVar(k, v)
		if err != nil {
			return nil, err
		}
		envs = append(envs, env)
	}
	return envs, nil
}

// EnvVar returns an env var named name that reads the credential value from
// the worker credentials Secret. value must be the credential's value in the
// environment NewWorkerEnv was built from.
func (w WorkerEnv) EnvVar(name, value string) (corev1.EnvVar, error) {
	if value == "" {
		return corev1.EnvVar{Name: name}, nil
	}
	if stored, ok := w.secret[name]; !ok || stored != value {
		return corev1.EnvVar{}, fmt.Errorf("worker credential %s is not in Secret %s", name, w.secretName)
	}
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: w.secretName},
				Key:                  name,
			},
		},
	}, nil
}

// WithoutWorkerRegistryCredentials returns a copy of envSet without registry
// credentials.
func WithoutWorkerRegistryCredentials(envSet map[string]string) map[string]string {
	out := make(map[string]string, len(envSet))
	for k, v := range envSet {
		if !IsWorkerRegistryCredentialEnv(k) {
			out[k] = v
		}
	}
	return out
}
