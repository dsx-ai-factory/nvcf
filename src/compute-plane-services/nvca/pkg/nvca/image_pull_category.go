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
	corev1 "k8s.io/api/core/v1"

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

// purgeFailureCategory is the failure category of a purged Pod: the one of its state, except an image
// pull failure of NVCF's own containers when WorkerImagePullCategory is enabled.
func (c K8sComputeBackend) purgeFailureCategory(state types.ICMSInstanceState, ps corev1.PodStatus) workloadtypes.FailureCategory {
	category := nvcametrics.ICMSInstanceStateToFailureCategory(state)
	if category == workloadtypes.FailureCategoryImagePull && c.bk8s.featureFlagFetcher != nil &&
		c.bk8s.featureFlagFetcher.IsFeatureFlagEnabled(featureflag.WorkerImagePullCategory) &&
		onlyWorkerContainersFailedImagePull(ps) {
		return workloadtypes.FailureCategoryWorkerImagePull
	}
	return category
}
