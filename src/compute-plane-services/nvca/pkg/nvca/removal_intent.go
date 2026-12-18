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
	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"

	nvcametrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// ICMSRequestRemovalIntentsAnnotation records, per instance, why NVCA itself is removing the instance's
// Pod. It is written before the Pod is deleted, so whoever later finds the Pod gone can tell a removal
// NVCA decided on from one that nothing asked for, even when the report of the removal was lost or is
// still being made. The value is a JSON object keyed by instance ID. An instance ID can be too long for
// an annotation name, so one annotation holds them all.
const ICMSRequestRemovalIntentsAnnotation = "nvca.nvcf.nvidia.io/removal-intents"

// removalIntent is why NVCA is removing an instance, in the terms its terminal report uses.
type removalIntent struct {
	Cause    types.ICMSInstanceState `json:"cause"`
	Category string                  `json:"category,omitempty"`
}

func decodeRemovalIntents(raw string) map[string]removalIntent {
	intents := map[string]removalIntent{}
	if raw == "" {
		return intents
	}
	if err := json.Unmarshal([]byte(raw), &intents); err != nil || intents == nil {
		return map[string]removalIntent{}
	}
	return intents
}

// recordRemovalIntent durably records that NVCA is about to remove the instance. It is best effort for
// the caller, which must still remove the instance when this fails: the report then falls back to what
// it was before. A request already recording the same intent is not written again.
func (c *BackendK8sCache) recordRemovalIntent(ctx context.Context, req *nvcav2beta1.ICMSRequest,
	instanceID string, intent removalIntent,
) error {
	if existing, ok := decodeRemovalIntents(req.Annotations[ICMSRequestRemovalIntentsAnnotation])[instanceID]; ok && existing == intent {
		return nil
	}
	client := c.clients.BART.NvcaV2beta1().ICMSRequests(req.Namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest, err := client.Get(ctx, req.Name, metav1.GetOptions{})
		if metrics := nvcametrics.FromContext(ctx); metrics != nil {
			metrics.TrackK8sAPICall("icmsrequest", err)
		}
		if err != nil {
			return err
		}
		intents := decodeRemovalIntents(latest.Annotations[ICMSRequestRemovalIntentsAnnotation])
		intents[instanceID] = intent
		raw, err := json.Marshal(intents)
		if err != nil {
			return err
		}
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations[ICMSRequestRemovalIntentsAnnotation] = string(raw)
		_, err = client.Update(ctx, latest, metav1.UpdateOptions{})
		return err
	})
}

// clearRemovalIntent drops the recorded intent of an instance whose removal did not happen, so that a
// later removal that nothing asked for is not taken for this one.
func (c *BackendK8sCache) clearRemovalIntent(ctx context.Context, req *nvcav2beta1.ICMSRequest, instanceID string) {
	client := c.clients.BART.NvcaV2beta1().ICMSRequests(req.Namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest, err := client.Get(ctx, req.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		intents := decodeRemovalIntents(latest.Annotations[ICMSRequestRemovalIntentsAnnotation])
		if _, ok := intents[instanceID]; !ok {
			return nil
		}
		delete(intents, instanceID)
		if len(intents) == 0 {
			delete(latest.Annotations, ICMSRequestRemovalIntentsAnnotation)
		} else {
			raw, err := json.Marshal(intents)
			if err != nil {
				return err
			}
			latest.Annotations[ICMSRequestRemovalIntentsAnnotation] = string(raw)
		}
		_, err = client.Update(ctx, latest, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		core.GetLogger(ctx).WithError(err).WithField("instanceID", instanceID).
			Warn("Failed to clear the recorded removal reason of an instance that was not removed")
	}
}

// removalIntentFor reads the recorded intent from the request as stored, not from the copy the caller
// listed: a copy taken before the intent was recorded does not show it, which is the case this exists
// for. It reports false when there is none or the request cannot be read.
func (c *BackendK8sCache) removalIntentFor(ctx context.Context, req *nvcav2beta1.ICMSRequest, instanceID string) (removalIntent, bool) {
	latest, err := c.clients.BART.NvcaV2beta1().ICMSRequests(req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
	if metrics := nvcametrics.FromContext(ctx); metrics != nil {
		metrics.TrackK8sAPICall("icmsrequest", err)
	}
	if err != nil {
		return removalIntent{}, false
	}
	intent, ok := decodeRemovalIntents(latest.Annotations[ICMSRequestRemovalIntentsAnnotation])[instanceID]
	return intent, ok
}

// recordRemovalIntentOrWarn records the intent and logs when it cannot, because removing the instance
// does not wait on it.
func (c *BackendK8sCache) recordRemovalIntentOrWarn(ctx context.Context, req *nvcav2beta1.ICMSRequest,
	instanceID string, intent removalIntent,
) {
	if err := c.recordRemovalIntent(ctx, req, instanceID, intent); err != nil {
		core.GetLogger(ctx).WithError(err).WithField("instanceID", instanceID).
			Warn("Failed to record why the instance is being removed, a missing Pod may be reported as not found")
	}
}

// removalIntentPayload is the terminated report for an instance NVCA removed for the recorded reason.
func removalIntentPayload(intent removalIntent) types.ICMSInstanceStatusUpdateRequest {
	return types.ICMSInstanceStatusUpdateRequest{
		Status:           types.ICMSRequestInstanceTerminatedByService,
		InstanceState:    types.ICMSInstanceTerminated,
		Action:           common.TerminationAction,
		RequestState:     types.ICMSInstanceRequestClosed,
		TerminationCause: intent.Cause,
		SystemFailure:    string(intent.Cause),
		FailureCategory:  intent.Category,
	}
}

// intentFor builds the intent for a removal that ends in the given instance state.
func intentFor(cause types.ICMSInstanceState) removalIntent {
	return removalIntent{Cause: cause, Category: string(nvcametrics.ICMSInstanceStateToFailureCategory(cause))}
}
