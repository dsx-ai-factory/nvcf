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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"

	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func storedIntents(t *testing.T, loop *instanceStatusLoop) map[string]removalIntent {
	t.Helper()
	return decodeRemovalIntents(loop.stored(t).Annotations[ICMSRequestRemovalIntentsAnnotation])
}

// The sync loop removes an instance's Pod while a status pass still works from a copy of the request
// listed before that. The pass finds the Pod gone, and must report what the sync loop recorded, not
// not_found, although its own copy shows nothing.
func TestRemovalIntent_StaleStatusPassReportsTheRecordedRemoval(t *testing.T) {
	now := time.Now().UTC()
	ctx := core.WithClock(newTestContext(), func() time.Time { return now })
	reportedAt := metav1.NewTime(now.Add(-time.Minute))
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusCompletionAcknowledged,
		instanceStatusInstance("0-sr", types.ICMSInstanceRunning, &reportedAt))
	icms := &capturingICMSClient{}
	loop := newInstanceStatusLoop(t, icms, req) // the Pod is gone
	// The intent is stored, but the cache the pass lists from has not seen it.
	require.NoError(t, loop.ag.backendk8scache.recordRemovalIntent(ctx, req, "0-sr",
		intentFor(types.ICMSInstanceTerminatedDuetoSyncAction)))
	require.Empty(t, loop.srIndexer.List()[0].(*nvcav2beta1.ICMSRequest).Annotations)

	loop.pass(ctx, t)

	require.Len(t, icms.payloads["0-sr"], 1)
	p := icms.payloads["0-sr"][0]
	assert.Equal(t, types.ICMSInstanceTerminatedDuetoSyncAction, p.TerminationCause)
	assert.Equal(t, "sync_action", p.FailureCategory)
}

// The corrective action records its intent before it removes the Pod.
func TestRemovalIntent_PreconditionFailureRecordsItBeforeRemoving(t *testing.T) {
	ctx := newTestContext()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	loop := newInstanceStatusLoop(t, &capturingICMSClient{}, req, instanceStatusPod("0-sr"))

	require.NoError(t, loop.ag.handleInstanceStatusPreconditionFailure(ctx, req, "0-sr"))

	assert.Equal(t, types.ICMSInstanceTerminatedPreconditionFailure, storedIntents(t, loop)["0-sr"].Cause)
	assert.Equal(t, "precondition_failure", storedIntents(t, loop)["0-sr"].Category)
}

// A purge of a failing Pod records its state and category, so that when its own report is lost the
// next pass still reports the cause and not not_found.
func TestRemovalIntent_BadStatePurgeRecordsItsCause(t *testing.T) {
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	loop := newInstanceStatusLoop(t, &capturingICMSClient{}, req, instanceStatusFailingPod("0-sr"))
	loop.ag.backendk8scache.eventRecorder = record.NewFakeRecorder(10)

	loop.pass(newTestContext(), t)

	intent := storedIntents(t, loop)["0-sr"]
	assert.Equal(t, types.ICMSInstanceFailedCreateContainerError, intent.Cause)
	assert.Equal(t, "create_container_error", intent.Category)
}

func TestRemovalIntent_ClearAndRecordAreIndependentPerInstance(t *testing.T) {
	ctx := newTestContext()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil),
		instanceStatusInstance("1-sr", types.ICMSInstanceStarted, nil))
	loop := newInstanceStatusLoop(t, &capturingICMSClient{}, req)
	bk := loop.ag.backendk8scache

	require.NoError(t, bk.recordRemovalIntent(ctx, req, "0-sr", intentFor(types.ICMSInstanceTerminatedDuetoSyncAction)))
	require.NoError(t, bk.recordRemovalIntent(ctx, req, "1-sr", intentFor(types.ICMSInstanceTerminatedPreconditionFailure)))
	assert.Len(t, storedIntents(t, loop), 2)

	bk.clearRemovalIntent(ctx, req, "0-sr")
	assert.Equal(t, map[string]removalIntent{"1-sr": intentFor(types.ICMSInstanceTerminatedPreconditionFailure)}, storedIntents(t, loop))
	bk.clearRemovalIntent(ctx, req, "1-sr")
	assert.NotContains(t, loop.stored(t).Annotations, ICMSRequestRemovalIntentsAnnotation)
}

// A Pod nothing recorded a removal for is still reported as not found.
func TestRemovalIntent_NoIntentStaysNotFound(t *testing.T) {
	p := notFoundPass(t, nil)
	assert.Equal(t, "not_found", p.FailureCategory)
}
