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

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nvcametrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics/workloadtypes"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// capturingICMSClient records the payloads posted to ICMS, by instance.
type capturingICMSClient struct {
	instanceStatusICMSClient

	pmu      sync.Mutex
	payloads map[string][]types.ICMSInstanceStatusUpdateRequest
}

func (m *capturingICMSClient) PostInstanceStatusUpdate(ctx context.Context, requestID, instanceID string,
	payload *types.ICMSInstanceStatusUpdateRequest,
) error {
	m.pmu.Lock()
	if m.payloads == nil {
		m.payloads = map[string][]types.ICMSInstanceStatusUpdateRequest{}
	}
	m.payloads[instanceID] = append(m.payloads[instanceID], *payload)
	m.pmu.Unlock()
	return m.instanceStatusICMSClient.PostInstanceStatusUpdate(ctx, requestID, instanceID, payload)
}

func terminationRequestFor(requestID string, label map[string]string, instanceIDs ...string) *nvcav2beta1.ICMSRequest {
	return &nvcav2beta1.ICMSRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "sr-termination", Namespace: RequestsNamespace, Labels: label},
		Spec: nvcav2beta1.ICMSRequestSpec{
			RequestID:          requestID,
			Action:             common.TerminationAction,
			TerminationMsgInfo: nvcav2beta1.ICMSTerminationMessageInfo{InstanceIds: instanceIDs},
		},
	}
}

func notFoundPass(t *testing.T, termination *nvcav2beta1.ICMSRequest) types.ICMSInstanceStatusUpdateRequest {
	t.Helper()
	now := time.Now().UTC()
	ctx := core.WithClock(newTestContext(), func() time.Time { return now })
	reportedAt := metav1.NewTime(now.Add(-time.Minute))
	// The Pod of 0-sr is gone.
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusCompletionAcknowledged,
		instanceStatusInstance("0-sr", types.ICMSInstanceRunning, &reportedAt))
	icms := &capturingICMSClient{}
	loop := newInstanceStatusLoop(t, icms, req)
	if termination != nil {
		require.NoError(t, loop.srIndexer.Add(termination))
	}
	loop.pass(ctx, t)
	require.Len(t, icms.payloads["0-sr"], 1)
	return icms.payloads["0-sr"][0]
}

// A Pod that nothing asked NVCA to remove is reported as not found.
func TestNotFoundInstance_ExternalRemovalIsReportedAsNotFound(t *testing.T) {
	p := notFoundPass(t, nil)
	assert.Equal(t, types.ICMSInstanceFailedNotFound, p.TerminationCause)
	assert.Equal(t, "not_found", p.FailureCategory)
}

// A Pod removed because ICMS asked for the instance to be terminated is not a platform failure.
func TestNotFoundInstance_RequestedTerminationIsNotNotFound(t *testing.T) {
	p := notFoundPass(t, terminationRequestFor("req-instance-status", nil, "0-sr"))
	assert.Equal(t, types.ICMSInstanceTerminated, p.InstanceState)
	assert.Equal(t, types.ICMSRequestInstanceTerminatedByUser, p.Status)
	assert.Empty(t, p.TerminationCause)
	assert.Empty(t, p.FailureCategory)
}

// A maintenance eviction is reported with its own cause, not as not found.
func TestNotFoundInstance_MaintenanceEvictionKeepsItsCategory(t *testing.T) {
	p := notFoundPass(t, terminationRequestFor("req-instance-status",
		map[string]string{SQSMessageIDKey: "evict-maint-1"}, "0-sr"))
	assert.Equal(t, types.ICMSInstanceTerminatedServiceMaintenance, p.TerminationCause)
	assert.Equal(t, "service_maintenance", p.FailureCategory)
}

// A termination request for other instances, or another request, does not excuse the missing Pod.
func TestNotFoundInstance_UnrelatedTerminationRequestIsIgnored(t *testing.T) {
	for name, term := range map[string]*nvcav2beta1.ICMSRequest{
		"other instance": terminationRequestFor("req-instance-status", nil, "1-sr"),
		"other request":  terminationRequestFor("another-request", nil, "0-sr"),
	} {
		t.Run(name, func(t *testing.T) {
			p := notFoundPass(t, term)
			assert.Equal(t, "not_found", p.FailureCategory)
		})
	}
}

// A maintenance eviction of a gone Pod is counted once as a workload failure with its own category,
// and a user termination, which has no failure category, is not counted.
func TestNotFoundInstance_MaintenanceEvictionIsCountedOnce(t *testing.T) {
	count := func(t *testing.T, termination *nvcav2beta1.ICMSRequest, category workloadtypes.FailureCategory) float64 {
		t.Helper()
		now := time.Now().UTC()
		ctx := core.WithClock(newTestContext(), func() time.Time { return now })
		reportedAt := metav1.NewTime(now.Add(-time.Minute))
		req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusCompletionAcknowledged,
			instanceStatusInstance("0-sr", types.ICMSInstanceRunning, &reportedAt))
		loop := newInstanceStatusLoop(t, &capturingICMSClient{}, req)
		require.NoError(t, loop.srIndexer.Add(termination))
		for range 2 {
			loop.pass(ctx, t)
			loop.syncCache(t)
			now = now.Add(6 * time.Minute)
		}
		m := nvcametrics.FromContext(ctx)
		return promtestutil.ToFloat64(m.WorkloadResultTotal.WithLabelValues(m.WithDefaultLabelValues(
			string(workloadtypes.WorkloadTypeContainer),
			string(nvcametrics.ActionToWorkloadKind(common.FunctionCreationAction)),
			string(workloadtypes.WorkloadStatusFailure),
			string(category),
		)...))
	}

	eviction := terminationRequestFor("req-instance-status", map[string]string{SQSMessageIDKey: "evict-maint-1"}, "0-sr")
	assert.Equal(t, float64(1), count(t, eviction, workloadtypes.FailureCategoryServiceMaintenance))

	undeploy := terminationRequestFor("req-instance-status", nil, "0-sr")
	assert.Equal(t, float64(0), count(t, undeploy, workloadtypes.FailureCategoryNotFound))
}
