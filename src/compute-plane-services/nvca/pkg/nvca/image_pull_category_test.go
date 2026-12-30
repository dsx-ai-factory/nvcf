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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics/workloadtypes"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// imagePullCapturingClient records the payloads posted to ICMS.
type imagePullCapturingClient struct {
	instanceStatusICMSClient

	pmu      sync.Mutex
	payloads []types.ICMSInstanceStatusUpdateRequest
}

func (m *imagePullCapturingClient) PostInstanceStatusUpdate(ctx context.Context, requestID, instanceID string,
	payload *types.ICMSInstanceStatusUpdateRequest,
) error {
	m.pmu.Lock()
	m.payloads = append(m.payloads, *payload)
	m.pmu.Unlock()
	return m.instanceStatusICMSClient.PostInstanceStatusUpdate(ctx, requestID, instanceID, payload)
}

func imagePullFailingPod(name string, failing ...string) *v1.Pod {
	started := metav1.NewTime(time.Now().Add(-time.Hour))
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: RequestsNamespace,
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Status: v1.PodStatus{
			Phase:      v1.PodPending,
			StartTime:  &started,
			Conditions: []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionTrue}},
		},
	}
	for _, container := range failing {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, v1.ContainerStatus{
			Name:  container,
			Image: "registry.example.com/" + container + ":1",
			State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "pull failed"}},
		})
	}
	return pod
}

func imagePullPass(t *testing.T, flag bool, failing ...string) types.ICMSInstanceStatusUpdateRequest {
	t.Helper()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	icms := &imagePullCapturingClient{}
	loop := newInstanceStatusLoop(t, icms, req, imagePullFailingPod("0-sr", failing...))
	if flag {
		loop.ff.EnabledFFs = append(loop.ff.EnabledFFs, featureflag.WorkerImagePullCategory)
	}
	loop.pass(newTestContext(), t)
	require.Len(t, icms.payloads, 1)
	return icms.payloads[0]
}

func TestImagePullPurge_FailureCategory(t *testing.T) {
	tests := []struct {
		name     string
		flag     bool
		failing  []string
		category string
	}{
		{"workload container", true, []string{"inference"}, "image_pull"},
		{"task container", true, []string{"task"}, "image_pull"},
		{"utils container", true, []string{"utils"}, "worker_image_pull"},
		{"several worker containers", true, []string{"utils", "ess"}, "worker_image_pull"},
		{"worker and workload containers", true, []string{"utils", "inference"}, "image_pull"},
		{"unlisted sidecar stays with the workload", true, []string{"mystery-sidecar"}, "image_pull"},
		{"flag disabled", false, []string{"utils"}, "image_pull"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := imagePullPass(t, tc.flag, tc.failing...)
			// The reported state is the same whatever the category.
			assert.Equal(t, types.ICMSInstanceFailedImagePullIssues, p.TerminationCause)
			assert.Equal(t, types.ICMSInstanceTerminated, p.InstanceState)
			assert.Equal(t, tc.category, p.FailureCategory)
		})
	}
}

// The category describes the Pod the purge removed. When a workload container also cannot pull by the
// time the Pod is read again for the delete, the purge is not a worker-only failure, whatever the read
// that decided to purge it showed.
func TestImagePullPurge_CategoryComesFromThePodThatWasRemoved(t *testing.T) {
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	stale := imagePullFailingPod("0-sr", "utils")
	live := imagePullFailingPod("0-sr", "utils", "inference")
	loop := newInstanceStatusLoop(t, &imagePullCapturingClient{}, req, live)
	loop.ff.EnabledFFs = append(loop.ff.EnabledFFs, featureflag.WorkerImagePullCategory)
	backend := loop.ag.backendk8scache.icmsRequestHelper.(K8sComputeBackend)

	purged, removed := backend.deleteInstancePodForPurge(newTestContext(), "0-sr", stale, req,
		types.ICMSInstanceFailedImagePullIssues)

	require.True(t, purged)
	require.NotNil(t, removed)
	assert.Equal(t, workloadtypes.FailureCategoryImagePull,
		backend.purgeFailureCategory(newTestContext(), types.ICMSInstanceFailedImagePullIssues, removed))
	assert.Equal(t, workloadtypes.FailureCategoryWorkerImagePull,
		backend.purgeFailureCategory(newTestContext(), types.ICMSInstanceFailedImagePullIssues, stale),
		"the earlier read alone would have named it worker-only")
}
