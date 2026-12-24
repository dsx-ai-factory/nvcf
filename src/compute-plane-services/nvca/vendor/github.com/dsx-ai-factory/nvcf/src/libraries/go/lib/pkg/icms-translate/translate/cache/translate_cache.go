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
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

const (
	ModelDataVolumeName = "model-data"
	ModelDirPath        = "/config/models"
	ResourceDirPath     = "/config/resources"
)

// NVMesh will fail if the cache size is less than 1Gi
const minCacheSize = 1 << 30 // 1Gi

// Translate returns the model cache writer's read-write PVC and Job. The Job
// reads its credentials from workerEnv's Secret, which must exist in the Job's
// namespace before the Job starts.
func Translate(
	cacheLaunchSpec *common.CacheLaunchSpecification,
	allEnvSet map[string]string,
	workerImagePullSecrets []*corev1.Secret,
	workerEnv common.WorkerEnv,
	altCacheHandle string,
) (objs []metav1.Object, err error) {
	if !cacheLaunchSpec.CacheArtifacts {
		return nil, nil
	}

	cls := *cacheLaunchSpec

	if cls.CacheHandle == "" {
		cls.CacheHandle = altCacheHandle
	}
	if cls.CacheSize < minCacheSize {
		cls.CacheSize = minCacheSize
	}

	imagePullSecretRefs := make([]corev1.LocalObjectReference, len(workerImagePullSecrets))
	for i, pullSecret := range workerImagePullSecrets {
		imagePullSecretRefs[i].Name = pullSecret.Name
	}

	cachePVC := newBlockDeviceRWPVC(cls)
	cacheInitJob, err := newInitJob(cls, allEnvSet, workerEnv,
		cachePVC,
		imagePullSecretRefs,
	)
	if err != nil {
		return nil, err
	}

	objs = append(objs, cachePVC, cacheInitJob)

	return objs, nil
}

func NewModelDataVolumeMounts() []corev1.VolumeMount {
	return []corev1.VolumeMount{
		{
			Name:      ModelDataVolumeName,
			MountPath: ModelDirPath,
		},
		{
			Name:      ModelDataVolumeName,
			MountPath: ResourceDirPath,
		},
	}
}

func newBlockDeviceRWPVC(cacheLaunchSpec common.CacheLaunchSpecification) *corev1.PersistentVolumeClaim {
	volumeMode := corev1.PersistentVolumeFilesystem
	scName := "nvcf-sc"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rw-pvc-" + cacheLaunchSpec.CacheHandle,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:  &volumeMode,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: *resource.NewQuantity(cacheLaunchSpec.CacheSize, resource.BinarySI),
				},
			},
			StorageClassName: &scName,
		},
	}
	return pvc
}

func newInitJob(
	cacheLaunchSpec common.CacheLaunchSpecification,
	allEnvSet map[string]string,
	workerEnv common.WorkerEnv,
	cachePVC *corev1.PersistentVolumeClaim,
	imagePullSecrets []corev1.LocalObjectReference,
) (*batchv1.Job, error) {
	systemID := int64(65532)
	termGPSeconds := int64(1)
	backoffLimit := int32(3)
	completions := int32(1)
	parallelism := int32(1)

	initContainerImage := allEnvSet[common.InitImageEnv]

	// Volumes
	var volumes []corev1.Volume

	configDir := "/config/shared"
	configVolume := corev1.Volume{
		Name: "config-data",
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	}
	volumes = append(volumes, configVolume)

	modelsDir := "/config/models"
	resourcesDir := "/config/resources"
	modelsVolume := corev1.Volume{
		Name: ModelDataVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: cachePVC.Name,
			},
		},
	}
	volumes = append(volumes, modelsVolume)

	instanceDir := common.NVCFInfoDir
	instanceVolume := common.NewInstanceDataVolume()
	volumes = append(volumes, instanceVolume)

	// Volume mounts.
	initContainerVolumeMounts := []corev1.VolumeMount{
		{
			Name:      modelsVolume.Name,
			MountPath: modelsDir,
		},
		{
			Name:      modelsVolume.Name,
			MountPath: resourcesDir,
		},
		{
			Name:      configVolume.Name,
			MountPath: configDir,
		},
		{
			Name:      instanceVolume.Name,
			MountPath: instanceDir,
		},
	}

	// The writer gets only the credentials worker-init reads, as references to
	// the worker credentials Secret. That leaves out the assertion token, so
	// worker-init, configured as a downloader, does not start ess init.
	envs, err := workerEnv.EnvVars(common.WorkerCacheWriterContainer, common.WorkerCacheWriterEnv(allEnvSet))
	if err != nil {
		return nil, fmt.Errorf("model cache writer env: %w", err)
	}
	common.SortEnvs(envs)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "writer-job-" + cacheLaunchSpec.CacheHandle,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoffLimit,
			Completions:  &completions,
			Parallelism:  &parallelism,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Name: "writer-" + cacheLaunchSpec.CacheHandle,
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					SecurityContext: &corev1.PodSecurityContext{
						FSGroup: &systemID,
					},
					ImagePullSecrets:              imagePullSecrets,
					TerminationGracePeriodSeconds: &termGPSeconds,
					Containers: []corev1.Container{
						{
							Name:  common.InitContainerName,
							Image: initContainerImage,
							SecurityContext: &corev1.SecurityContext{
								RunAsUser:  &systemID,
								RunAsGroup: &systemID,
							},
							VolumeMounts: initContainerVolumeMounts,
							Env:          envs,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
	if err := workerEnv.MountCredentials(&job.Spec.Template.Spec, common.InitContainerName,
		common.WorkerCacheWriterContainer, common.WorkerCacheWriterEnv(allEnvSet)); err != nil {
		return nil, fmt.Errorf("model cache writer credentials: %w", err)
	}
	return job, nil
}
