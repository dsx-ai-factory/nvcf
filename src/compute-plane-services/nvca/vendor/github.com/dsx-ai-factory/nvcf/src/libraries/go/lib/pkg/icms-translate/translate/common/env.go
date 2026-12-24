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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	translateutil "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/util"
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

// workerSecretEnvSuffixes mark a worker environment key as a credential. This
// is a naming rule: a credential whose name matches none of these suffixes is
// not protected by it, and CheckNoWorkerCredentialValues does not know its value
// either. Matching a key that is not a credential is harmless: the container
// still gets the value, read from the worker credentials Secret.
var workerSecretEnvSuffixes = []string{
	"TOKEN", "CREDENTIAL", "CREDENTIALS", "SEED", "SECRET", "PASSWORD", "KEY", "AUTH",
}

// WorkerContainer names a container that gets the worker environment.
type WorkerContainer string

const (
	// WorkerInitContainer is the worker-init container.
	WorkerInitContainer WorkerContainer = "init"
	// WorkerUtilsContainer is the worker-utils container, or worker-task in a task pod.
	WorkerUtilsContainer WorkerContainer = "utils"
	// WorkerRouterContainer is the LLM router client, which replaces utils in LLM functions.
	WorkerRouterContainer WorkerContainer = "llm-router"
	// WorkerCacheWriterContainer is worker-init in a model cache writer Job.
	WorkerCacheWriterContainer WorkerContainer = "cache-writer"
	// WorkerCredentialManagerContainer is the LLM credential manager.
	WorkerCredentialManagerContainer WorkerContainer = "llm-credentials"
	// WorkerCollectorContainer is the BYOO telemetry collector, which reads
	// only the tracing token.
	WorkerCollectorContainer WorkerContainer = "collector"
)

// WorkerCredentialsDir is where a container that reads its credentials from
// files finds them, one file per credential named after it.
const WorkerCredentialsDir = "/var/run/nvcf/credentials"

// workerCredentialFileMode lets the container read its credential files
// through the pod's fsGroup, whichever user its image runs as. The files are
// visible only in the containers that mount them.
const workerCredentialFileMode int32 = 0o440

// workerFileReaders are the containers whose images read a credential from
// the file named by NAME_FILE. A v1 collector cannot, so it keeps reading its
// tracing token from the Secret through an env var.
var workerFileReaders = map[WorkerContainer]bool{
	WorkerInitContainer:              true,
	WorkerUtilsContainer:             true,
	WorkerCacheWriterContainer:       true,
	WorkerCredentialManagerContainer: true,
	WorkerCollectorContainer:         true,
}

// workerCredentialReaders lists the only containers that may get a credential.
// A credential that is not listed goes to every worker container.
var workerCredentialReaders = map[string][]WorkerContainer{
	// Only worker-utils authenticates to NATS with the NKey seed.
	NKeySeedEnv: {WorkerUtilsContainer},
}

const (
	// NKeySeedEnv is the shared NATS NKey seed in nkey worker authentication mode.
	NKeySeedEnv = "NKEY_SEED"
	// TracingAccessTokenEnv is the access token for the tracing backend.
	TracingAccessTokenEnv = "TRACING_ACCESS_TOKEN" //nolint:gosec // env var name, not a credential
)

// workerCredentialFreeContainers read no worker credential, so they get none.
// The LLM router client authenticates with the token file that the credential
// manager writes, and reads no credential from its environment.
var workerCredentialFreeContainers = map[WorkerContainer]bool{
	WorkerRouterContainer: true,
}

// workerCredentialAllowed reports whether container c may get credential key.
func workerCredentialAllowed(c WorkerContainer, key string) bool {
	if workerCredentialFreeContainers[c] {
		return false
	}
	readers, restricted := workerCredentialReaders[key]
	if !restricted {
		return true
	}
	for _, r := range readers {
		if r == c {
			return true
		}
	}
	return false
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

// WorkerCredentialsSecretPrefix starts the name of every worker credentials
// Secret.
const WorkerCredentialsSecretPrefix = "nvcf-worker-creds-"

// WorkerCredentialsSecretName returns the name of the Secret that holds
// credentials for the workload whose objects are named from nameBase.
//
// The name includes a digest of the credentials. A Helm chart runs in the same
// namespace as its workload's Secret, and the kubelet resolves a secretKeyRef
// without an RBAC check, so a chart that could derive the name from its release
// name could read the credentials. The digest makes the name unknown to anyone
// who does not already hold the credentials. It comes before nameBase so that
// truncating a long name keeps it. Truncation can end the name on a separator,
// which a DNS subdomain name may not, so trailing separators are removed.
func WorkerCredentialsSecretName(nameBase string, credentials map[string]string) string {
	keys := make([]string, 0, len(credentials))
	for k := range credentials {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write([]byte(credentials[k]))
		h.Write([]byte{0})
	}
	name := WorkerCredentialsSecretPrefix + hex.EncodeToString(h.Sum(nil))[:32]
	if nameBase != "" {
		name += "-" + nameBase
	}
	return strings.TrimRight(fmtImagePullSecretName(name), "-.")
}

// WorkerEnv builds worker container environments that keep credentials out of
// pod specs. Credentials go into one Secret, and containers reference its keys.
//
// Values read from a Secret are not expanded by Kubernetes, unlike literal env
// values, where $(VAR) and $$ are expanded. A container therefore gets a
// credential exactly as the control plane sent it.
type WorkerEnv struct {
	secretName string
	secret     map[string]string
	// files gives containers that can read them their credentials as files,
	// so the credentials stay out of the process environment.
	files bool
}

// NewWorkerEnv collects the credentials in allEnvSet. Registry credentials are
// left out, and so are empty values, which leak nothing.
func NewWorkerEnv(nameBase string, allEnvSet map[string]string) WorkerEnv {
	w := WorkerEnv{secret: map[string]string{}}
	for k, v := range allEnvSet {
		if v != "" && IsWorkerSecretEnv(k) {
			w.secret[k] = v
		}
	}
	w.secretName = WorkerCredentialsSecretName(nameBase, w.secret)
	return w
}

// WithCredentialFiles returns w set to give credentials as files, when on, to
// the containers whose images read them that way: EnvVars then sets NAME_FILE
// to the path of the credential's file, and MountCredentials mounts the
// files. Other containers keep reading credentials from the Secret.
func (w WorkerEnv) WithCredentialFiles(on bool) WorkerEnv {
	w.files = on
	return w
}

func (w WorkerEnv) usesFiles(c WorkerContainer) bool {
	return w.files && workerFileReaders[c]
}

// SecretName returns the name of the Secret that EnvVars references.
func (w WorkerEnv) SecretName() string {
	return w.secretName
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

// EnvVars converts envSet into the env vars of worker container c. Registry
// credentials are dropped, and so are credentials that c does not read.
// Other credentials become references to the worker credentials Secret, or,
// with credential files on and a container that reads them, NAME_FILE set to
// the credential's file. Everything else keeps its literal value. envSet may
// extend the environment NewWorkerEnv was built from with keys that are not
// credentials. A credential that is not in the Secret with the same value is
// an error.
func (w WorkerEnv) EnvVars(c WorkerContainer, envSet map[string]string) ([]corev1.EnvVar, error) {
	envs := make([]corev1.EnvVar, 0, len(envSet))
	for k, v := range envSet {
		if IsWorkerRegistryCredentialEnv(k) {
			continue
		}
		if v == "" || !IsWorkerSecretEnv(k) {
			envs = append(envs, corev1.EnvVar{Name: k, Value: v})
			continue
		}
		if !workerCredentialAllowed(c, k) {
			continue
		}
		env, err := w.EnvVar(k, v)
		if err != nil {
			return nil, err
		}
		if w.usesFiles(c) {
			env = corev1.EnvVar{Name: k + nvkitFileEnvSuffix, Value: WorkerCredentialsDir + "/" + k}
		}
		envs = append(envs, env)
	}
	return envs, nil
}

// nvkitFileEnvSuffix matches the suffix the workers' configuration reads a
// setting's file path from.
const nvkitFileEnvSuffix = "_FILE"

// credentialFileKeys returns the credentials that container c reads from files
// for envSet: the ones EnvVars points at files.
func (w WorkerEnv) credentialFileKeys(c WorkerContainer, envSet map[string]string) []string {
	if !w.usesFiles(c) {
		return nil
	}
	var keys []string
	for k, v := range envSet {
		if v == "" || IsWorkerRegistryCredentialEnv(k) || !IsWorkerSecretEnv(k) || !workerCredentialAllowed(c, k) {
			continue
		}
		if _, ok := w.secret[k]; ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// MountCredentials mounts the credential files of the container named
// containerName in spec, which runs as worker container c with the env vars
// EnvVars(c, envSet) gave it. The volume holds only those credentials, read
// only, at WorkerCredentialsDir. It does nothing when c reads no credentials
// from files. The pod gets an fsGroup if it has none, so that the container
// can read the files whichever user it runs as.
func (w WorkerEnv) MountCredentials(spec *corev1.PodSpec, containerName string, c WorkerContainer, envSet map[string]string) error {
	keys := w.credentialFileKeys(c, envSet)
	if len(keys) == 0 {
		return nil
	}
	var container *corev1.Container
	for _, list := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range list {
			if list[i].Name == containerName {
				container = &list[i]
			}
		}
	}
	if container == nil {
		return fmt.Errorf("mount worker credentials: container %q not found", containerName)
	}
	items := make([]corev1.KeyToPath, len(keys))
	for i, k := range keys {
		items[i] = corev1.KeyToPath{Key: k, Path: k}
	}
	mode := workerCredentialFileMode
	volumeName := "worker-creds-" + string(c)
	for _, v := range spec.Volumes {
		if v.Name == volumeName {
			return fmt.Errorf("mount worker credentials: volume %q already exists", volumeName)
		}
	}
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: volumeName,
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName:  w.secretName,
			Items:       items,
			DefaultMode: &mode,
		}},
	})
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name:      volumeName,
		MountPath: WorkerCredentialsDir,
		ReadOnly:  true,
	})
	EnsureWorkerInitFSGroup(spec)
	return nil
}

// EnvVar returns an env var named name that reads credential name from the
// worker credentials Secret. value must be the credential's value in the
// environment NewWorkerEnv was built from.
func (w WorkerEnv) EnvVar(name, value string) (corev1.EnvVar, error) {
	return w.EnvVarFrom(name, name, value)
}

// EnvVarFrom returns an env var named envName that reads credential key from
// the worker credentials Secret, for a consumer that expects the credential
// under another name. value must be the credential's value in the environment
// NewWorkerEnv was built from. An empty value gives an empty env var.
func (w WorkerEnv) EnvVarFrom(envName, key, value string) (corev1.EnvVar, error) {
	if value == "" {
		return corev1.EnvVar{Name: envName}, nil
	}
	if stored, ok := w.secret[key]; !ok || stored != value {
		return corev1.EnvVar{}, fmt.Errorf("worker credential %s is not in Secret %s", key, w.secretName)
	}
	return corev1.EnvVar{
		Name: envName,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: w.secretName},
				Key:                  key,
			},
		},
	}, nil
}

// workerCacheWriterCredentials are the only credentials a model cache writer
// Job gets: the ones worker-init reads. Like every worker container, the
// writer reads them from the worker credentials Secret.
var workerCacheWriterCredentials = map[string]bool{
	"NVCF_WORKER_TOKEN":   true,
	"NVCT_WORKER_TOKEN":   true,
	TracingAccessTokenEnv: true,
}

// IsWorkerCacheWriterCredential reports whether a model cache writer Job gets
// credential key.
func IsWorkerCacheWriterCredential(key string) bool {
	return workerCacheWriterCredentials[key]
}

// WorkerCacheWriterEnv returns the environment of a model cache writer Job,
// for WorkerEnv.EnvVars: every setting except credentials, plus the
// credentials the writer reads.
// Registry credentials and every other credential, including ones added to
// the worker environment later, are dropped.
func WorkerCacheWriterEnv(envSet map[string]string) map[string]string {
	out := make(map[string]string, len(envSet))
	for k, v := range envSet {
		if IsWorkerRegistryCredentialEnv(k) {
			continue
		}
		if IsWorkerSecretEnv(k) && !IsWorkerCacheWriterCredential(k) {
			continue
		}
		out[k] = v
	}
	return out
}

// workerCredentialPlaceholders are configured values of a credential that are
// not secret, so CheckNoWorkerCredentialValues does not look for them. The
// self-managed control plane sends the tracing key "unused" by default, and the
// nvcf-api Vault Agent template sets "dummy-worker-tracing".
var workerCredentialPlaceholders = map[string]map[string]bool{
	TracingAccessTokenEnv: {"unused": true, "dummy-worker-tracing": true},
}

// minEmbeddedCredentialLength is the shortest credential value that
// CheckNoWorkerCredentialValues also looks for inside longer strings. Shorter
// values are only matched as a whole value: a short, word-like value such as
// "worker-token" also occurs in fixed settings like a file path, and matching
// it there would reject a valid workload. Real tokens are far longer.
const minEmbeddedCredentialLength = 16

// CheckNoWorkerCredentialValues returns an error if a translated object holds
// the value of a credential from allEnvSet: in a container's env value,
// command or args, or in ConfigMap data. Registry credentials and credentials
// matched by IsWorkerSecretEnv are checked. A value of at least
// minEmbeddedCredentialLength characters is also found inside a longer string;
// a shorter one only as a whole value. Empty values and known placeholders are
// not checked, and neither are Secrets. Errors name the object, the field and
// the credential, never the value.
func CheckNoWorkerCredentialValues(allEnvSet map[string]string, objs []metav1.Object) error {
	keys := make([]string, 0, len(allEnvSet))
	for k, v := range allEnvSet {
		if v == "" || workerCredentialPlaceholders[k][v] {
			continue
		}
		if IsWorkerSecretEnv(k) || IsWorkerRegistryCredentialEnv(k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)

	check := func(obj metav1.Object, where, text string) error {
		for _, k := range keys {
			v := allEnvSet[k]
			if text != v && (len(v) < minEmbeddedCredentialLength || !strings.Contains(text, v)) {
				continue
			}
			return fmt.Errorf("%T %s: %s holds the value of worker credential %s", obj, obj.GetName(), where, k)
		}
		return nil
	}

	for _, obj := range objs {
		if cm, ok := obj.(*corev1.ConfigMap); ok {
			for name, data := range cm.Data {
				if err := check(obj, "data "+name, data); err != nil {
					return err
				}
			}
			continue
		}
		spec := translateutil.PodSpecOf(obj)
		if spec == nil {
			continue
		}
		containers := append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...)
		for _, c := range containers {
			for _, e := range c.Env {
				if err := check(obj, "container "+c.Name+" env "+e.Name, e.Value); err != nil {
					return err
				}
			}
			for i, a := range append(append([]string{}, c.Command...), c.Args...) {
				if err := check(obj, fmt.Sprintf("container %s command or arg %d", c.Name, i), a); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
