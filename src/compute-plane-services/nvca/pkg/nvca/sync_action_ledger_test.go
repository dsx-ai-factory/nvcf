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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/record"

	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// payloadICMSClient records the payloads posted to ICMS.
type payloadICMSClient struct {
	instanceStatusICMSClient

	pmu      sync.Mutex
	payloads []types.ICMSInstanceStatusUpdateRequest
}

func (m *payloadICMSClient) PostInstanceStatusUpdate(ctx context.Context, requestID, instanceID string,
	payload *types.ICMSInstanceStatusUpdateRequest,
) error {
	m.pmu.Lock()
	m.payloads = append(m.payloads, *payload)
	m.pmu.Unlock()
	return m.instanceStatusICMSClient.PostInstanceStatusUpdate(ctx, requestID, instanceID, payload)
}

// The corrective action that terminates an instance ICMS thinks is alive reports it terminated by
// sync action. The ledger must record that with its category, and the instance must be recorded as
// reported terminated, so that the missing Pod is not reported again as not found.
func TestHandleInstanceStatusSyncAction_TerminateRecordsLedgerEventAndReportedState(t *testing.T) {
	ctx := newTestContext()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	icms := &payloadICMSClient{}
	loop := newInstanceStatusLoop(t, icms, req)
	recorder := record.NewFakeRecorder(10)
	loop.ag.backendk8scache.eventRecorder = recorder

	is := req.Status.Instances["0-sr"]
	require.NoError(t, loop.ag.handleInstanceStatusSyncAction(ctx, req, is, ICMSInstanceReconcileTerminateAndUpdate))

	require.Len(t, icms.payloads, 1)
	assert.Equal(t, types.ICMSInstanceTerminatedDuetoSyncAction, icms.payloads[0].TerminationCause)
	assert.Equal(t, "sync_action", icms.payloads[0].FailureCategory)

	events := drainEvents(recorder)
	require.Len(t, events, 1, "one ledger event for the corrective action: %v", events)
	assert.Contains(t, events[0], "0-sr is terminated")
	assert.Contains(t, events[0], string(types.ICMSInstanceTerminatedDuetoSyncAction))
	assert.Contains(t, events[0], "sync_action")

	st := loop.stored(t).Status.Instances["0-sr"]
	assert.Equal(t, string(types.ICMSInstanceTerminated), st.LastReportedStatus)
	assert.NotNil(t, st.LastReportedTimestamp)
}

// A failed post records nothing: neither a ledger event nor a reported state.
func TestHandleInstanceStatusSyncAction_FailedPostRecordsNothing(t *testing.T) {
	ctx := newTestContext()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	icms := &payloadICMSClient{}
	icms.failPosts = map[string]bool{"0-sr": true}
	loop := newInstanceStatusLoop(t, icms, req)
	recorder := record.NewFakeRecorder(10)
	loop.ag.backendk8scache.eventRecorder = recorder

	err := loop.ag.handleInstanceStatusSyncAction(ctx, req, req.Status.Instances["0-sr"], ICMSInstanceReconcileTerminateAndUpdate)

	require.Error(t, err)
	assert.Empty(t, drainEvents(recorder))
	st := loop.stored(t).Status.Instances["0-sr"]
	assert.Equal(t, string(types.ICMSInstanceStarted), st.LastReportedStatus)
}

// Correcting only the state ICMS holds does not terminate anything, so it carries no category and
// records no terminated state.
func TestHandleInstanceStatusSyncAction_UpdateOnlyIsNotATermination(t *testing.T) {
	ctx := newTestContext()
	reportedAt := metav1.Now()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceRunning, &reportedAt))
	icms := &payloadICMSClient{}
	loop := newInstanceStatusLoop(t, icms, req)
	recorder := record.NewFakeRecorder(10)
	loop.ag.backendk8scache.eventRecorder = recorder

	require.NoError(t, loop.ag.handleInstanceStatusSyncAction(ctx, req, req.Status.Instances["0-sr"], ICMSInstanceReconcileUpdateOnly))

	require.Len(t, icms.payloads, 1)
	assert.Empty(t, icms.payloads[0].FailureCategory)
	assert.Empty(t, drainEvents(recorder))
	assert.Equal(t, string(types.ICMSInstanceRunning), loop.stored(t).Status.Instances["0-sr"].LastReportedStatus)
}

// ICMS can report an instance NVCA already recorded as terminated as still shutting down, which is
// corrected again. That repeat must not record a second event: it would replace the first terminal
// event of the attempt, which can be a real failure.
func TestHandleInstanceStatusSyncAction_RepeatedTerminationRecordsNoEvent(t *testing.T) {
	ctx := newTestContext()
	reportedAt := metav1.Now()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceTerminated, &reportedAt))
	icms := &payloadICMSClient{}
	loop := newInstanceStatusLoop(t, icms, req)
	recorder := record.NewFakeRecorder(10)
	loop.ag.backendk8scache.eventRecorder = recorder

	require.NoError(t, loop.ag.handleInstanceStatusSyncAction(ctx, req, req.Status.Instances["0-sr"], ICMSInstanceReconcileTerminateAndUpdate))

	assert.Len(t, icms.payloads, 1, "ICMS is still corrected")
	assert.Empty(t, drainEvents(recorder))
}
