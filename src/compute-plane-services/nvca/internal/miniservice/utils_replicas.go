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

package mscontroller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// ConditionUtilsHA is the MiniService status condition that records an HA utils instance: status True, message the
// record as JSON. NVCA writes it after it created the utils Deployment. The instance service accounts cannot write
// MiniService status, so the record identifies the instance's utils Deployment later, and it is what keeps an existing
// HA instance recognized and unshrunk when the configuration changes. (An annotation would not do: the controller only
// patches status and finalizers.)
const ConditionUtilsHA = "UtilsHA"

// utilsHARecord is what NVCA records, in the UtilsHA condition message as JSON, when it creates an HA utils Deployment.
// Besides the replica count it keeps what discovery and cleanup need after the Deployment is gone: the Deployment UID,
// so surviving ReplicaSets and pods can still be found through the ownership chain, and the termination grace period,
// so cleanup waits as long as it was configured to without reading a pod. Fields written by earlier builds (template
// digests) are ignored when read.
type utilsHARecord struct {
	Replicas      int32     `json:"replicas"`
	DeploymentUID types.UID `json:"deploymentUID,omitempty"`
	// TerminationGracePeriodSeconds is the utils pod's grace period, nil when the pod template did not set one.
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
}

// recordedUtilsHA returns the HA record of ms, if there is a valid one. A bare number in the message, written by an
// earlier build, is read as a record with only the replica count.
func recordedUtilsHA(ms *v1alpha1.MiniService) (utilsHARecord, bool) {
	if ms == nil {
		return utilsHARecord{}, false
	}
	c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
	if c == nil || c.Status != metav1.ConditionTrue {
		return utilsHARecord{}, false
	}
	var rec utilsHARecord
	if err := json.Unmarshal([]byte(c.Message), &rec); err != nil {
		n, perr := strconv.ParseInt(c.Message, 10, 32)
		if perr != nil {
			return utilsHARecord{}, false
		}
		rec = utilsHARecord{Replicas: int32(n)}
	}
	if rec.Replicas < 2 {
		return utilsHARecord{}, false
	}
	return rec, true
}

// recordedUtilsHAReplicas returns the replica count NVCA recorded when it created an HA utils instance, or 0 for none.
func recordedUtilsHAReplicas(ms *v1alpha1.MiniService) int32 {
	rec, ok := recordedUtilsHA(ms)
	if !ok {
		return 0
	}
	return rec.Replicas
}

// recordUtilsHA records that an HA utils instance exists. It returns true if the condition changed.
func recordUtilsHA(ms *v1alpha1.MiniService, rec utilsHARecord) bool {
	msg, err := json.Marshal(rec)
	if err != nil {
		return false
	}
	return meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
		Type: ConditionUtilsHA, Status: metav1.ConditionTrue, Reason: "UtilsDeploymentCreated",
		Message: string(msg), ObservedGeneration: ms.Generation,
	})
}

// bareUtilsPodReason is the UtilsHA condition reason, with status False, that records an instance created with the bare
// utils pod.
const bareUtilsPodReason = "BareUtilsPod"

// recordBareUtilsPod records that the instance was created with the bare utils pod, so a later install pass keeps that
// form even after the pod is lost. An HA record is never replaced.
func recordBareUtilsPod(ms *v1alpha1.MiniService) bool {
	if c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA); c != nil && c.Status == metav1.ConditionTrue {
		return false
	}
	return meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
		Type: ConditionUtilsHA, Status: metav1.ConditionFalse, Reason: bareUtilsPodReason,
		Message: "the instance uses the bare utils pod", ObservedGeneration: ms.Generation,
	})
}

// recordBareUtilsPodAfterApply records the bare form of an instance whose install applied the bare utils pod (hautils).
// It is recorded once the bare pod exists, also when a later object of the same apply failed (applyErr), so the
// instance keeps that form if the pod is lost before the install completes and HA is allowed by then. A task always gets
// the bare pod and needs no record.
func (r *Reconciler) recordBareUtilsPodAfterApply(ctx context.Context, ms *v1alpha1.MiniService, hautils utilsInfra,
	applyErr error) {
	if !utilsHAImplemented || hautils.Apply == nil || hautils.Deployment != nil || isTaskObject(ms) {
		return
	}
	if applyErr == nil || r.bareUtilsPodExists(ctx, ms) {
		recordBareUtilsPod(ms)
	}
}

// bareUtilsPodExists reports whether the bare utils pod of ms exists. A read error counts as not existing: the record is
// then written by the next pass that creates or finds the pod.
func (r *Reconciler) bareUtilsPodExists(ctx context.Context, ms *v1alpha1.MiniService) bool {
	pod := &corev1.Pod{}
	return r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, pod) == nil
}

// recordedBareUtilsPod reports whether the instance was recorded as created with the bare utils pod.
func recordedBareUtilsPod(ms *v1alpha1.MiniService) bool {
	c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == bareUtilsPodReason
}

// newUtilsHARecord builds the record from the Deployment NVCA created.
func newUtilsHARecord(replicas int32, dep *appsv1.Deployment) utilsHARecord {
	rec := utilsHARecord{Replicas: replicas}
	if dep != nil {
		rec.DeploymentUID = dep.UID
		rec.TerminationGracePeriodSeconds = dep.Spec.Template.Spec.TerminationGracePeriodSeconds
	}
	return rec
}

// planUtilsReplicas decides the utils replicas from the requested count and the recorded existing HA count. An existing
// HA instance keeps its count: a configuration change never shrinks or grows it. Otherwise the requested count, at
// least 1.
func planUtilsReplicas(requested, existing int32) int32 {
	if existing > 1 {
		return existing
	}
	return max(requested, 1)
}

// effectiveUtilsReplicas plans the replicas for ms and logs when an existing HA instance keeps a count that differs from
// the HA replica count.
func (r *Reconciler) effectiveUtilsReplicas(log logr.Logger, ms *v1alpha1.MiniService) int32 {
	existing := recordedUtilsHAReplicas(ms)
	n := planUtilsReplicas(utilsHAReplicaCount, existing)
	if existing > 1 && existing != utilsHAReplicaCount {
		log.V(1).Info("Keeping the replica count of an existing HA instance", "replicas", existing, "configured", utilsHAReplicaCount)
	}
	return n
}

// haUtilsPodUIDs returns the UIDs of the utils replicas of ms, found through the ownership chain from the recorded or
// live utils Deployment. Empty for an instance without HA utils.
func (r *Reconciler) haUtilsPodUIDs(ctx context.Context, ms *v1alpha1.MiniService) (map[types.UID]bool, error) {
	pods, err := listHAUtilsPods(ctx, r.Client, ms)
	if err != nil {
		return nil, err
	}
	out := make(map[types.UID]bool, len(pods))
	for _, p := range pods {
		out[p.UID] = true
	}
	return out, nil
}

// recordOwnedUtilsHA records the HA instance after its utils Deployment was applied. Only a Deployment this MiniService
// controls is recorded: the record's UID is how replicas are found later, so recording a Deployment someone else created
// under the reserved name would count its pods as utils replicas. A Deployment that another owner holds is a terminal
// error. requeue is set when the read fails transiently or finds no Deployment: the client reads from a cache that may
// not have seen the create yet.
func (r *Reconciler) recordOwnedUtilsHA(ctx context.Context, ms *v1alpha1.MiniService, replicas int32) (requeue bool, err error) {
	dep := &appsv1.Deployment{}
	err = r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: UtilsDeploymentName}, dep)
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil && k8sutil.IsTransientK8sError(err):
		return true, nil
	case err != nil:
		return false, err
	case !ownedBy(dep.OwnerReferences, "MiniService", ms.UID):
		return false, reconcile.TerminalError(fmt.Errorf("a Deployment named %q that this instance does not own exists in "+
			"the instance namespace; utils HA reserves the name for the utils replicas", UtilsDeploymentName))
	}
	recordUtilsHA(ms, newUtilsHARecord(replicas, dep))
	return false, nil
}
