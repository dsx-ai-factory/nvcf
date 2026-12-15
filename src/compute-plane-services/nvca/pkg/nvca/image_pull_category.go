/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package nvca

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nvcametrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics/workloadtypes"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// workerContainerNames are the containers NVCF adds to a container function or task Pod next to the
// workload's own container (named inference or task). The set is deliberately an allowlist: a
// container that is not listed stays a workload container, so a new sidecar is charged to the
// workload owner, as before, until it is listed here.
var workerContainerNames = map[string]struct{}{
	"init":                      {},
	"utils":                     {},
	"ess":                       {},
	"ess-init":                  {},
	"llm-worker":                {},
	"llm-credential-manager":    {},
	"byoo-otel-collector":       {},
	"fluentbit-logs":            {},
	"nvcf-trust-bundle-install": {},
	"model-cache-init":          {},
}

// onlyWorkerContainersFailedImagePull reports whether every container of the Pod that cannot pull its
// image is one NVCF added, and at least one cannot. A Pod where a workload container also cannot pull
// is not one: the owner's image is broken whatever else failed.
func onlyWorkerContainersFailedImagePull(ps corev1.PodStatus) bool {
	issues, ok := k8sutil.ImagePullIssuesReported(ps)
	if !ok {
		return false
	}
	for _, issue := range issues {
		if _, worker := workerContainerNames[issue.Name]; !worker {
			return false
		}
	}
	return true
}

// purgeFailureCategory is the failure category of a purged Pod: the one of its state, except for two
// reclassifications that are each behind a feature flag. An image pull failure of NVCF's own containers
// is worker_image_pull. A Pod that stays unscheduled because a claim it uses cannot bind is a storage
// failure, not no_capacity.
func (c K8sComputeBackend) purgeFailureCategory(ctx context.Context, state types.ICMSInstanceState, pod *corev1.Pod) workloadtypes.FailureCategory {
	category := nvcametrics.ICMSInstanceStateToFailureCategory(state)
	if c.bk8s.featureFlagFetcher == nil {
		return category
	}
	switch {
	case category == workloadtypes.FailureCategoryImagePull &&
		c.bk8s.featureFlagFetcher.IsFeatureFlagEnabled(featureflag.WorkerImagePullCategory) &&
		onlyWorkerContainersFailedImagePull(pod.Status):
		return workloadtypes.FailureCategoryWorkerImagePull
	case category == workloadtypes.FailureCategoryNoCapacity &&
		c.bk8s.featureFlagFetcher.IsFeatureFlagEnabled(featureflag.UnscheduledStorageCategory):
		return c.unscheduledStorageCategory(ctx, pod, category)
	}
	return category
}

// unscheduledStorageCategory returns the storage failure category when a claim the Pod mounts has
// failed to bind, and fallback otherwise, including when a claim cannot be read. A shared (ReadWriteMany)
// claim is shared_storage, any other is persistent_storage.
func (c K8sComputeBackend) unscheduledStorageCategory(ctx context.Context, pod *corev1.Pod,
	fallback workloadtypes.FailureCategory,
) workloadtypes.FailureCategory {
	claims := c.clients.K8s.CoreV1().PersistentVolumeClaims(pod.Namespace)
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil {
			continue
		}
		pvc, err := claims.Get(ctx, volume.PersistentVolumeClaim.ClaimName, metav1.GetOptions{})
		if err != nil || !c.claimFailedToBind(pvc) {
			continue
		}
		if slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) {
			return workloadtypes.FailureCategorySharedStorage
		}
		return workloadtypes.FailureCategoryPersistentStorage
	}
	return fallback
}
