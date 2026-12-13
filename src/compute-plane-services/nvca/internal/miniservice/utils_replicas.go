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
	logf "sigs.k8s.io/controller-runtime/pkg/log"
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
	clearUtilsFormPending(ms)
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
	clearUtilsFormPending(ms)
	return meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
		Type: ConditionUtilsHA, Status: metav1.ConditionFalse, Reason: bareUtilsPodReason,
		Message: "the instance uses the bare utils pod", ObservedGeneration: ms.Generation,
	})
}

// recordBareUtilsPodAfterApply records the bare form of an instance whose install applied the bare utils pod (hautils).
// It is recorded unless the API server reports that the bare pod does not exist, also when a later object of the same
// apply failed (applyErr), so the instance keeps that form if the pod is lost before the install completes and HA is
// allowed by then. A failed existence check records the bare form too: the pod may exist, and an instance created bare
// must not change form. A task always gets the bare pod and needs no record.
func (r *Reconciler) recordBareUtilsPodAfterApply(ctx context.Context, ms *v1alpha1.MiniService, hautils utilsInfra,
	applyErr error) {
	if hautils.Apply == nil || hautils.Deployment != nil || isTaskObject(ms) {
		return
	}
	if applyErr == nil || !r.bareUtilsPodMissing(ctx, ms) {
		recordBareUtilsPod(ms)
	}
}

// bareUtilsPodMissing reports whether the API server says the bare utils pod of ms does not exist. It reads the API
// server: the pod may have been created in this pass. A read error is not proof that the pod is missing.
func (r *Reconciler) bareUtilsPodMissing(ctx context.Context, ms *v1alpha1.MiniService) bool {
	pod := &corev1.Pod{}
	err := r.uncachedReader().Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, pod)
	switch {
	case err == nil:
		return false
	case apierrors.IsNotFound(err):
		return true
	case k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error reading the utils pod, recording its bare form",
			"error", err.Error())
	default:
		logf.FromContext(ctx).Error(err, "Cannot read the utils pod, recording its bare form")
	}
	return false
}

// utilsFormPendingReason is the UtilsHA condition reason, with status Unknown, that marks an instance whose first
// install pass ran on a build that records the utils form. Until the form is recorded, the marker tells such an
// instance from one whose install started on an older build, which recorded no form.
const utilsFormPendingReason = "UtilsFormPending"

// markUtilsFormPending sets the pending marker on an instance's first install pass (observedGeneration 0), unless a
// form is already recorded. recordUtilsHA and recordBareUtilsPod replace it. A task always gets the bare pod and is not
// marked.
func markUtilsFormPending(ms *v1alpha1.MiniService) {
	if ms.Status.ObservedGeneration != 0 || isTaskObject(ms) ||
		meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA) != nil {
		return
	}
	meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
		Type: ConditionUtilsHA, Status: metav1.ConditionUnknown, Reason: utilsFormPendingReason,
		Message: "the utils form is not decided yet", ObservedGeneration: ms.Generation,
	})
}

// clearUtilsFormPending removes the pending marker before a form is recorded, so the record takes the place in the
// condition list it had before the marker existed.
func clearUtilsFormPending(ms *v1alpha1.MiniService) {
	if c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA); c != nil &&
		c.Reason == utilsFormPendingReason {
		meta.RemoveStatusCondition(&ms.Status.Conditions, ConditionUtilsHA)
	}
}

// installStartedByOlderBuild reports whether an install pass of ms runs after an earlier pass of a build that recorded
// no utils form: the instance has been reconciled (observedGeneration set) and has no UtilsHA condition, not even the
// pending marker. Such an instance was created with the bare utils pod.
func installStartedByOlderBuild(ms *v1alpha1.MiniService) bool {
	return ms.Status.ObservedGeneration != 0 && meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA) == nil
}

// recordedBareUtilsPod reports whether the instance was recorded as created with the bare utils pod.
func recordedBareUtilsPod(ms *v1alpha1.MiniService) bool {
	c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == bareUtilsPodReason
}

// newUtilsHARecord builds the record from the Deployment NVCA created. The record describes that Deployment, so its
// replica count wins over the planned one: an existing or replacement Deployment can run a count other than this pass
// planned. A count below 2 is not an HA record, so then the planned count is kept.
func newUtilsHARecord(replicas int32, dep *appsv1.Deployment) utilsHARecord {
	rec := utilsHARecord{Replicas: replicas}
	if dep != nil {
		rec.DeploymentUID = dep.UID
		rec.TerminationGracePeriodSeconds = dep.Spec.Template.Spec.TerminationGracePeriodSeconds
		if n := dep.Spec.Replicas; n != nil && *n > 1 {
			rec.Replicas = *n
		}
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

// haUtilsPodUIDsIn returns the UIDs of the utils replicas of ms among objs, found through the ownership chain from the
// listed and the recorded utils Deployment. It reads only the objects cleanup already listed, so a failed Deployment
// read does not hide the replicas. Both identities count: a Deployment replaced under the same name can leave replicas
// of the recorded one still terminating. It is nil only for an instance without HA utils: no HA record and no owned
// utils Deployment listed. A recorded HA instance gets a non-nil map even when no replica is found, so callers can tell
// it from a bare-pod instance.
func haUtilsPodUIDsIn(ms *v1alpha1.MiniService, objs []client.Object) map[types.UID]bool {
	depUIDs := map[types.UID]bool{}
	rec, recorded := recordedUtilsHA(ms)
	if recorded && rec.DeploymentUID != "" {
		depUIDs[rec.DeploymentUID] = true
	}
	for _, o := range objs {
		if d, ok := o.(*appsv1.Deployment); ok && d.Name == UtilsDeploymentName &&
			ownedBy(d.OwnerReferences, miniServiceGroupKind, ms.UID) {
			depUIDs[d.UID] = true
		}
	}
	if len(depUIDs) == 0 {
		if recorded {
			// A record from an older NVCA carries no Deployment UID: with the Deployment gone, no replica is found
			// through the chain, but the instance is still HA.
			return map[types.UID]bool{}
		}
		return nil
	}
	rsUIDs := map[types.UID]bool{}
	for _, o := range objs {
		rs, ok := o.(*appsv1.ReplicaSet)
		if !ok {
			continue
		}
		for uid := range depUIDs {
			if ownedBy(rs.OwnerReferences, deploymentGroupKind, uid) {
				rsUIDs[rs.UID] = true
			}
		}
	}
	out := map[types.UID]bool{}
	for _, o := range objs {
		p, ok := o.(*corev1.Pod)
		if !ok {
			continue
		}
		for _, ref := range p.OwnerReferences {
			if isControllerRefOfKind(ref, replicaSetGroupKind) && rsUIDs[ref.UID] {
				out[p.UID] = true
				break
			}
		}
	}
	return out
}

// isUtilsPodInCleanup reports whether cleanup keeps p out of the workload objects as a utils pod. haUtilsPods holds the
// replicas found through the owner chain of an HA instance's utils Deployment, and is nil for an instance without one.
// An HA instance has no bare utils pod, so there the name utils is not reserved: a chart Pod with that name is a
// workload object and is deleted with the workload.
func isUtilsPodInCleanup(p *corev1.Pod, haUtilsPods map[types.UID]bool) bool {
	if haUtilsPods == nil {
		return k8sutil.IsUtilsPod(p)
	}
	return haUtilsPods[p.UID] || k8sutil.HasInfraWorkerContainer(p)
}

// recordOwnedUtilsHA records the HA instance after its utils Deployment was applied. Only a Deployment this MiniService
// controls is recorded: the record's UID is how replicas are found later, so recording a Deployment someone else created
// under the reserved name would count its pods as utils replicas. A Deployment that another owner holds is a terminal
// error. The Deployment is read from the API server, not the cache: a cached copy can still show an owned Deployment
// that was deleted and recreated under the same name, and the install init gate must only pass on the identity the API
// server holds. requeue is set when the read fails transiently or finds no Deployment.
func (r *Reconciler) recordOwnedUtilsHA(ctx context.Context, ms *v1alpha1.MiniService, replicas int32) (requeue bool, err error) {
	dep := &appsv1.Deployment{}
	err = r.uncachedReader().Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: UtilsDeploymentName}, dep)
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error reading the utils Deployment to record it, will retry",
			"error", err.Error())
		return true, nil
	case err != nil:
		return false, err
	case !ownedBy(dep.OwnerReferences, miniServiceGroupKind, ms.UID):
		return false, reconcile.TerminalError(fmt.Errorf("a Deployment named %q that this instance does not own "+
			"exists in the instance namespace; utils HA reserves the name for the utils replicas", UtilsDeploymentName))
	}
	recordUtilsHA(ms, newUtilsHARecord(replicas, dep))
	return false, nil
}
