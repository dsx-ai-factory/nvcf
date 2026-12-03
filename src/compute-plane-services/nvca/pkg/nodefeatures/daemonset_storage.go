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

package nodefeatures

import (
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	internalutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util"
)

// daemonSetStorageByNode sums the effective ephemeral-storage requests of the
// DaemonSet pods in pods by the node each one is bound to. The effective request
// follows the scheduler: the larger of the largest init container and the sum of
// the containers, with restartable (sidecar) init containers added to the sum,
// plus the pod overhead. Pods not bound to a node yet and pods in a terminal phase
// are skipped, since the scheduler does not count them against a node; pods that
// are terminating still count until they are gone. Nodes whose DaemonSet pods
// request no ephemeral storage are left out of the result.
func daemonSetStorageByNode(pods []*v1.Pod) map[string]resource.Quantity {
	byNode := map[string]resource.Quantity{}
	for _, pod := range pods {
		if !isBoundDaemonSetPod(pod) {
			continue
		}
		requests, _ := internalutil.PodRequestsAndLimits(pod)
		storage, ok := requests[v1.ResourceEphemeralStorage]
		if !ok || storage.IsZero() {
			continue
		}
		sum := byNode[pod.Spec.NodeName]
		sum.Add(storage)
		byNode[pod.Spec.NodeName] = sum
	}
	return byNode
}

// isBoundDaemonSetPod reports whether pod is controlled by an apps DaemonSet,
// is bound to a node, and has not reached a terminal phase.
func isBoundDaemonSetPod(pod *v1.Pod) bool {
	if pod.Spec.NodeName == "" || pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	return owner != nil && owner.Kind == "DaemonSet" && strings.HasPrefix(owner.APIVersion, "apps/")
}

// subDaemonSetStorage returns storage, an allocatable ephemeral storage, less
// daemonSetStorage, the ephemeral storage that DaemonSet pods request out of it,
// clamped at zero. exhausted reports whether the DaemonSet pods request all of it.
// storage is not modified.
func subDaemonSetStorage(storage, daemonSetStorage resource.Quantity) (left resource.Quantity, exhausted bool) {
	if daemonSetStorage.IsZero() {
		return storage.DeepCopy(), false
	}
	if storage.Cmp(daemonSetStorage) <= 0 {
		return *resource.NewQuantity(0, storage.Format), true
	}
	left = storage.DeepCopy()
	left.Sub(daemonSetStorage)
	return left, false
}
