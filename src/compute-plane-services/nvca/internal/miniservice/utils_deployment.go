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
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

const (
	// UtilsDeploymentName is the name of the utils Deployment. It matches the name of the bare utils pod: an instance has
	// either the pod (one replica) or the Deployment (HA), never both. Its pods are named utils-<hash>.
	UtilsDeploymentName = common.UtilsPodName

	// maxRequestConcurrencyEnv is the utils container env that limits requests in flight for one utils process.
	maxRequestConcurrencyEnv = "MAX_REQUEST_CONCURRENCY"
)

// ErrUtilsHAConcurrency means the utils pod has no usable concurrency limit to split across replicas.
var ErrUtilsHAConcurrency = errors.New("utils concurrency cannot be split across replicas")

// utilsHAPlan is the outcome of preparing an HA utils Deployment.
type utilsHAPlan struct {
	// Replicas is the number of replicas the Deployment runs. It is below the request when the total concurrency is
	// smaller than the request, so that no replica runs with a limit of zero.
	Replicas int32
	// PerReplica is the limit in the pod template, the smaller share when the total does not divide evenly.
	PerReplica int32
	// Reason is set when the plan differs from what was asked.
	Reason string
}

// splitUtilsConcurrency divides the total instance concurrency across replicas. The template carries floor(total /
// replicas), the share every replica starts with; with two replicas and an odd total NVCA gives one replica the extra
// slot through its own pod annotation (ensureUtilsConcurrencyShares), so the shares add up to the total (5 is 3 and 2).
// The worker clamps its limit to at least 1, so when the total is smaller than the request the replicas are reduced to
// the total.
func splitUtilsConcurrency(total, requested int32) (replicas, perReplica int32, reason string) {
	if total < 1 || requested < 1 {
		return 1, max(total, 1), ""
	}
	replicas = requested
	if total < requested {
		replicas = total
		reason = fmt.Sprintf("total concurrency %d is below the requested %d replicas, using %d", total, requested, total)
	}
	perReplica = total / replicas
	if r := total % replicas; r != 0 && reason == "" {
		reason = fmt.Sprintf("total concurrency %d does not divide by %d replicas, %d replica(s) get %d and the others %d",
			total, replicas, r, perReplica+1, perReplica)
	}
	return replicas, perReplica, reason
}

func utilsContainerIndex(spec *corev1.PodSpec) int {
	for i := range spec.Containers {
		if spec.Containers[i].Name == common.UtilsContainerName {
			return i
		}
	}
	return -1
}

// utilsTotalConcurrency reads the total concurrency from the utils container env.
func utilsTotalConcurrency(spec *corev1.PodSpec) (int32, error) {
	i := utilsContainerIndex(spec)
	if i < 0 {
		return 0, fmt.Errorf("%w: no %q container", ErrUtilsHAConcurrency, common.UtilsContainerName)
	}
	for _, e := range spec.Containers[i].Env {
		if e.Name != maxRequestConcurrencyEnv {
			continue
		}
		n, err := strconv.ParseInt(e.Value, 10, 32)
		if err != nil || n < 1 {
			return 0, fmt.Errorf("%w: %s=%q", ErrUtilsHAConcurrency, maxRequestConcurrencyEnv, e.Value)
		}
		return int32(n), nil
	}
	return 0, fmt.Errorf("%w: %s is not set", ErrUtilsHAConcurrency, maxRequestConcurrencyEnv)
}

func setEnv(c *corev1.Container, name, value string) {
	for i := range c.Env {
		if c.Env[i].Name == name {
			c.Env[i].Value, c.Env[i].ValueFrom = value, nil
			return
		}
	}
	c.Env = append(c.Env, corev1.EnvVar{Name: name, Value: value})
}

// utilsSelectorLabels are the labels the utils Deployment selects on: the utils role label and the MiniService name.
func utilsSelectorLabels(ms *v1alpha1.MiniService) map[string]string {
	return map[string]string{
		nvcatypes.PodRoleLabelKey:      nvcatypes.PodRoleValueUtils,
		nvcatypes.MiniserviceNameLabel: ms.Name,
	}
}

// buildUtilsDeployment builds the HA utils Deployment from the fully prepared utils pod. The pod is the source of truth:
// NVCA has already set its env, resources and volumes, so the Deployment template carries the same init containers,
// containers and volumes, not a re-translated variant. What changes is only what replication needs:
//
//   - the utils role label in the template and the selector, and a MiniService controller owner reference (the first
//     link of the owner chain replicas are found by),
//   - MAX_REQUEST_CONCURRENCY on the utils container, split so the instance total holds,
//   - a pod anti-affinity so replicas use different nodes: soft (a preference) by default, required in the enforced
//     mode (applyUtilsReplicaSpreading),
//   - rolling update with maxSurge 0 and maxUnavailable 1, so the rollout never adds a pod above the replica count.
//     Terminating pods are not counted: a replacement can start while the old pod is still shutting down,
//   - no node pinning from the source pod.
//
// The infra annotation and the instance labels are added by the infra mutators when the object is created, as for the
// bare pod. All replicas carry the same instance id, so the control plane sees one instance served by several workers.
func buildUtilsDeployment(ms *v1alpha1.MiniService, pod *corev1.Pod, requested int32) (*appsv1.Deployment, utilsHAPlan, error) {
	total, err := utilsTotalConcurrency(&pod.Spec)
	if err != nil {
		return nil, utilsHAPlan{}, err
	}
	replicas, per, reason := splitUtilsConcurrency(total, requested)
	plan := utilsHAPlan{Replicas: replicas, PerReplica: per, Reason: reason}
	if replicas < 2 {
		return nil, plan, nil
	}

	selector := utilsSelectorLabels(ms)
	labels := map[string]string{}
	for k, v := range pod.Labels {
		labels[k] = v
	}
	for k, v := range selector {
		labels[k] = v
	}
	annotations := map[string]string{}
	for k, v := range pod.Annotations {
		annotations[k] = v
	}
	depAnnotations := map[string]string{}
	for k, v := range annotations {
		depAnnotations[k] = v
	}
	depAnnotations[utilsTotalConcurrencyAnnotation] = strconv.FormatInt(int64(total), 10)

	spec := *pod.Spec.DeepCopy()
	spec.NodeName = ""
	setEnv(&spec.Containers[utilsContainerIndex(&spec)], maxRequestConcurrencyEnv, strconv.FormatInt(int64(per), 10))
	if spec.Affinity == nil {
		spec.Affinity = &corev1.Affinity{}
	}
	if spec.Affinity.PodAntiAffinity == nil {
		spec.Affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
	}
	spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(
		spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
		utilsReplicaAntiAffinityTerm(selector))

	addMeteringLeaderSupport(&spec)
	excludeOtherReplicaLogs(&spec)
	addLogReaderSupport(&spec)

	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        UtilsDeploymentName,
			Namespace:   ms.Spec.Namespace,
			Labels:      labels,
			Annotations: depAnnotations,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         v1alpha1.SchemeGroupVersion.String(),
				Kind:               "MiniService",
				Name:               ms.Name,
				UID:                ms.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas:             ptr.To(replicas),
			RevisionHistoryLimit: ptr.To(int32(2)),
			Selector:             &metav1.LabelSelector{MatchLabels: selector},
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxSurge:       ptr.To(intstr.FromInt32(0)),
					MaxUnavailable: ptr.To(intstr.FromInt32(1)),
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
				Spec:       spec,
			},
		},
	}
	return dep, plan, nil
}

// listHAUtilsPods returns the utils pods of an HA instance, found through the ownership chain by UID: the Deployment
// must be owned by ms, the ReplicaSets by that Deployment, the pods by those ReplicaSets. A pod that only carries the
// label, or only names a ReplicaSet, is not returned, so an unrelated pod is not counted as a replica and does not hide a
// missing one.
func listHAUtilsPods(ctx context.Context, c client.Client, ms *v1alpha1.MiniService) ([]*corev1.Pod, error) {
	dep, err := getOwnedUtilsDeployment(ctx, c, ms)
	if err != nil {
		return nil, err
	}
	if dep == nil {
		if rec, recorded := recordedUtilsHA(ms); !recorded || rec.DeploymentUID == "" {
			return nil, nil
		}
	}
	return listReplicaPodsOf(ctx, c, ms, dep)
}

// listReplicaPodsOf returns the utils replicas of ms that belong to dep (OwnedHAUtilsPods). Callers that already hold
// the Deployment pass it, so the Deployment and its replicas come from one identity.
func listReplicaPodsOf(ctx context.Context, c client.Reader, ms *v1alpha1.MiniService, dep *appsv1.Deployment) ([]*corev1.Pod, error) {
	// Pods are listed before ReplicaSets: a ReplicaSet exists before its pods, so every listed pod's ReplicaSet is in
	// the second list. The other order drops the pods of a ReplicaSet created between the two lists.
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ms.Spec.Namespace)); err != nil {
		return nil, err
	}
	rss := &appsv1.ReplicaSetList{}
	if err := c.List(ctx, rss, client.InNamespace(ms.Spec.Namespace)); err != nil {
		return nil, err
	}
	ptrs := make([]*corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		ptrs = append(ptrs, &pods.Items[i])
	}
	return OwnedHAUtilsPods(ms, dep, rss.Items, ptrs), nil
}

// OwnedHAUtilsPods returns the utils replicas of ms among pods, through the ownership chain by UID: the utils Deployment
// must be controlled by ms, the ReplicaSets by that Deployment, the pods by those ReplicaSets. dep is the Deployment named
// utils in the instance namespace, or nil when it does not exist. When it is gone, for example during cleanup, the
// Deployment UID NVCA recorded in the MiniService status still identifies its ReplicaSets and pods. A pod that only
// carries the label, or only names a ReplicaSet, is not returned, so a forged pod cannot be counted or registered.
func OwnedHAUtilsPods(ms *v1alpha1.MiniService, dep *appsv1.Deployment, rss []appsv1.ReplicaSet,
	pods []*corev1.Pod) []*corev1.Pod {
	var depUID types.UID
	switch rec, recorded := recordedUtilsHA(ms); {
	case dep != nil && ownedBy(dep.OwnerReferences, miniServiceGroupKind, ms.UID):
		depUID = dep.UID
	case recorded && rec.DeploymentUID != "":
		depUID = rec.DeploymentUID
	default:
		return nil
	}
	rsUIDs := map[types.UID]bool{}
	for i := range rss {
		if ownedBy(rss[i].OwnerReferences, deploymentGroupKind, depUID) {
			rsUIDs[rss[i].UID] = true
		}
	}
	var out []*corev1.Pod
	for _, p := range pods {
		for _, o := range p.OwnerReferences {
			if isControllerRefOfKind(o, replicaSetGroupKind) && rsUIDs[o.UID] {
				out = append(out, p)
				break
			}
		}
	}
	// The cache lists pods in no fixed order. Sorted by name, the combined status and its message stay the same for the
	// same pod states, so an unchanged instance does not write its status again.
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// confirmedHAUtilsInitState runs the HA init gate on the cached utils Deployment and approves it only when the API server
// still holds that Deployment and the replica that passed the gate. The cache can still show a Deployment the API server
// has already replaced, and its replicas say nothing about the replacement's init; it can also still show a replica that
// is already deleted, terminating or no longer initialized. Wait for the cache then. A Deployment being deleted does
// not approve either. Only an approval costs the extra reads.
func (r *Reconciler) confirmedHAUtilsInitState(ctx context.Context, ms *v1alpha1.MiniService,
	icmsReq *nvcav2beta1.ICMSRequest, log logr.Logger, cached *appsv1.Deployment) (bool, reconcile.Result, error) {
	initialized, res, err := r.haUtilsInitReplica(ctx, ms, icmsReq, cached)
	if err != nil || initialized == nil {
		return false, res, err
	}
	pod := &corev1.Pod{}
	err = r.uncachedReader().Get(ctx, client.ObjectKeyFromObject(initialized), pod)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error confirming the initialized utils replica, will retry", "error", err.Error())
		return false, reconcile.Result{Requeue: true}, nil
	case apierrors.IsNotFound(err), err == nil && (pod.UID != initialized.UID || pod.DeletionTimestamp != nil):
		log.V(1).Info("The initialized utils replica is gone, replaced or terminating, waiting for the cache",
			"pod", initialized.Name, "podUID", initialized.UID)
		return false, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return false, reconcile.Result{}, err
	}
	// The API server copy decides: a replica that is no longer initialized or has turned terminally bad there does not
	// pass the gate, and the next pass checks the other replicas.
	timeout := getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig)
	if !isInitContainersComplete(pod) || getPodStatus(pod, r.K8sTimeConfig, timeout).TerminalBad {
		log.V(1).Info("The initialized utils replica no longer passes the init gate, waiting for the cache",
			"pod", pod.Name, "podUID", pod.UID)
		return false, reconcile.Result{Requeue: true}, nil
	}
	// The Deployment is read last, so a replacement or deletion before or during the replica read is seen.
	live, err := getOwnedUtilsDeployment(ctx, r.uncachedReader(), ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error confirming the utils Deployment, will retry", "error", err.Error())
		return false, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return false, reconcile.Result{}, err
	case live == nil || live.UID != cached.UID:
		log.V(1).Info("The cached utils Deployment was replaced on the API server, waiting for the cache",
			"cachedUID", cached.UID)
		return false, reconcile.Result{Requeue: true}, nil
	case live.DeletionTimestamp != nil:
		log.V(1).Info("The utils Deployment is being deleted, waiting", "deploymentUID", live.UID)
		return false, reconcile.Result{Requeue: true}, nil
	}
	// The recovery is durable before the gate approves: a later loss must find it (replacementWindow).
	if recorded, err := r.recordReplicaRecovered(ctx, live, timeout, r.now()); err != nil || !recorded {
		return false, reconcile.Result{Requeue: !recorded && err == nil}, err
	}
	return true, reconcile.Result{}, nil
}

// recordReplicaRecovered stores, on the utils Deployment, when a replica last passed the init gate. A replacement
// deadline is only stored while no listed replica has completed init, so a replica that passes ends that shortage, and
// any later loss is a new one. The pod that proved it can be gone by the next list (removed at once) and the
// Deployment's status may show no trace of the loss (Available False since its creation, no replica counted), so this
// time is kept as the evidence: replacementWindow gives a shortage after it a full window of its own.
//
// It writes only when the stored evidence does not already end the current shortage (replicaRecoveryRecorded): every
// write is a Deployment event that runs the reconcile again, and an approval that changes nothing must not cause one.
// The write merges this one annotation into dep, which the gate confirmed on the API server just before, so it does not
// wait on other writes to the Deployment. The patch carries dep's UID as a precondition: a Deployment replaced under
// the same name after that check is rejected (uidPreconditionFailed), never marked recovered. recorded is false when
// the write did not land (a conflict, a replaced Deployment, the Deployment gone, a transient error): the gate then
// waits and runs again rather than approve without the evidence. Any other error is returned.
func (r *Reconciler) recordReplicaRecovered(ctx context.Context, dep *appsv1.Deployment, timeout time.Duration,
	now time.Time) (recorded bool, err error) {
	if replicaRecoveryRecorded(dep, timeout) {
		return true, nil
	}
	at := now.UTC().Format(time.RFC3339Nano)
	patch, err := uidCheckedAnnotationPatch(dep.UID, map[string]string{replicaRecoveredAtAnnotation: at})
	if err != nil {
		return false, fmt.Errorf("build the utils replica recovery patch for %s: %w", dep.Name, err)
	}
	switch err := r.Client.Patch(ctx, dep, patch); {
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err) || uidPreconditionFailed(err) ||
		(err != nil && k8sutil.IsTransientK8sError(err)):
		logf.FromContext(ctx).V(1).Info("Cannot record the utils replica recovery yet, will retry",
			"deployment", dep.Name,
			"error", err.Error())
		return false, nil
	case err != nil:
		return false, fmt.Errorf("record the utils replica recovery on %s: %w", dep.Name, err)
	}
	return true, nil
}

// uidCheckedAnnotationPatch returns a JSON merge patch that sets annotations on the object with uid. The uid is a
// precondition: the API server rejects the patch when the object stored under the name has another uid
// (uidPreconditionFailed).
func uidCheckedAnnotationPatch(uid types.UID, annotations map[string]string) (client.Patch, error) {
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": uid, "annotations": annotations}})
	if err != nil {
		return nil, err
	}
	return client.RawPatch(types.MergePatchType, body), nil
}

// uidPreconditionFailed reports whether err rejects a patch whose metadata.uid names another object than the one
// stored under its name. The API server treats that uid as a change of the immutable field and answers Invalid with
// the metadata.uid cause, not Conflict.
func uidPreconditionFailed(err error) bool {
	var status apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &status) || status.Status().Details == nil {
		return false
	}
	return slices.ContainsFunc(status.Status().Details.Causes, func(c metav1.StatusCause) bool {
		return c.Field == "metadata.uid"
	})
}

// replicaRecoveryRecorded reports whether dep already holds a recovery that ends its current shortage: one recorded
// after the stored wait started, or any one while no wait is stored (replacementWindow then gives the next shortage a
// window from its own start).
func replicaRecoveryRecorded(dep *appsv1.Deployment, timeout time.Duration) bool {
	recovered, err := time.Parse(time.RFC3339Nano, dep.Annotations[replicaRecoveredAtAnnotation])
	if err != nil {
		return false
	}
	stored, err := time.Parse(time.RFC3339Nano, dep.Annotations[replicaWaitUntilAnnotation])
	return err != nil || recovered.After(stored.Add(-timeout))
}

// reconcileStaleUtilsRecord handles a cached utils Deployment whose UID differs from the recorded one. The API server
// decides: when it holds the same owned Deployment, the record is the stale side (for example the status write that
// recorded a recreated Deployment failed), so the record is rewritten and the gate runs on that Deployment. Otherwise
// the cache has not caught up, and the gate waits: the replicas of an unconfirmed copy must not decide it.
func (r *Reconciler) reconcileStaleUtilsRecord(ctx context.Context, ms *v1alpha1.MiniService,
	icmsReq *nvcav2beta1.ICMSRequest, log logr.Logger, cached *appsv1.Deployment) (bool, reconcile.Result, error) {
	live, err := getOwnedUtilsDeployment(ctx, r.uncachedReader(), ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error confirming the utils Deployment, will retry", "error", err.Error())
		return false, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return false, reconcile.Result{}, err
	case live == nil || live.UID != cached.UID:
		log.V(1).Info("Cached utils Deployment differs from the recorded one, waiting for the cache",
			"cachedUID", cached.UID)
		return false, reconcile.Result{Requeue: true}, nil
	}
	log.Info("Recording the utils Deployment the API server holds in place of a stale record", "deploymentUID", live.UID)
	recordUtilsHA(ms, newUtilsHARecord(recordedUtilsHAReplicas(ms), live))
	// The Deployment can be replaced between this read and the replica check: confirm it again before approving.
	return r.confirmedHAUtilsInitState(ctx, ms, icmsReq, log, live)
}

// matchesRecordedDeployment reports whether dep is the Deployment NVCA recorded for ms. A record without a UID, from an
// older NVCA, matches any owned Deployment.
func matchesRecordedDeployment(ms *v1alpha1.MiniService, dep *appsv1.Deployment) bool {
	rec, recorded := recordedUtilsHA(ms)
	return !recorded || rec.DeploymentUID == "" || rec.DeploymentUID == dep.UID
}

// getOwnedUtilsDeployment returns the utils Deployment of ms, or nil when it does not exist or is not controlled by ms.
// A chart Deployment that happens to be named utils is not the utils Deployment.
func getOwnedUtilsDeployment(ctx context.Context, c client.Reader, ms *v1alpha1.MiniService) (*appsv1.Deployment, error) {
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: UtilsDeploymentName}, dep); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !ownedBy(dep.OwnerReferences, miniServiceGroupKind, ms.UID) {
		return nil, nil
	}
	return dep, nil
}

var (
	miniServiceGroupKind = v1alpha1.SchemeGroupVersion.WithKind("MiniService").GroupKind()
	deploymentGroupKind  = appsv1.SchemeGroupVersion.WithKind("Deployment").GroupKind()
	replicaSetGroupKind  = appsv1.SchemeGroupVersion.WithKind("ReplicaSet").GroupKind()
)

// ownedBy reports whether refs hold a controller reference to the object of kind gk with uid. The API group is
// checked too: a chart can set an owner reference of the same kind name from another group.
func ownedBy(refs []metav1.OwnerReference, gk schema.GroupKind, uid types.UID) bool {
	for _, o := range refs {
		if isControllerRefOfKind(o, gk) && o.UID == uid {
			return true
		}
	}
	return false
}

func isControllerRefOfKind(o metav1.OwnerReference, gk schema.GroupKind) bool {
	if o.Kind != gk.Kind || o.Controller == nil || !*o.Controller {
		return false
	}
	gv, err := schema.ParseGroupVersion(o.APIVersion)
	return err == nil && gv.Group == gk.Group
}

// utilsInfra is what an install reconciliation does about the utils object.
type utilsInfra struct {
	// Apply is the object to create or apply, or nil when nothing must be created this time.
	Apply client.Object
	// Deployment is the HA Deployment of the instance, new or already existing, or nil for a bare pod.
	Deployment *appsv1.Deployment
	Plan       utilsHAPlan
	// Requeue is true when a read the decision needs failed transiently: the install retries silently.
	Requeue bool
	// Unrecoverable says why the install cannot complete: the HA instance's Deployment is gone and may not be rebuilt,
	// and a bare pod must not be added. Retrying does not help.
	Unrecoverable string
}

// utilsInfraObject decides the utils object NVCA creates: the bare pod, or the HA Deployment when the path is enabled,
// more than one replica is requested, and the prepared pod has a concurrency limit that allows at least one request per
// replica. It falls back to the bare pod otherwise, and says why in the log. The plan's Replicas is above 1 only for a
// Deployment.
//
// An instance keeps the form it already has. One that has HA utils (a Deployment NVCA owns, or an HA record) never gets
// a bare pod, and one that has or recorded the bare pod never gets a Deployment, whatever the switches say: the next
// install reconciliation after a configuration change or a rollback would otherwise
// create a bare utils pod next to the replicas, exceeding the instance concurrency and duplicating metering. Its
// Deployment is left as it is (no template change), and a recorded Deployment that vanished is rebuilt only while the
// path is allowed.
func (r *Reconciler) utilsInfraObject(ctx context.Context, log logr.Logger, ms *v1alpha1.MiniService, pod *corev1.Pod) (utilsInfra, error) {
	// A Helm task's completion is read from its single utils pod exiting, and a Deployment would recreate that pod, so
	// tasks always get the bare utils pod. Replicas also need delegated worker tokens (D3): without them a replacement
	// started after the bootstrap credential window could not authenticate. So HA needs worker identity on the cluster
	// (not self-hosted or no PSAT: off) and the token mounted in this instance's prepared utils pod, which NVCA does only
	// for a worker that can use it (workerTokenEligible). An instance's request decides that, so it does not change.
	mode, _ := NormalizeUtilsHAMode(r.UtilsHAMode)
	workerToken := r.WorkerIdentityEnabled && podCarriesWorkerToken(pod)
	allowed := mode != UtilsHAModeNone && workerToken && !isTaskObject(ms)
	recorded := recordedUtilsHAReplicas(ms)
	hadHA := recorded > 1
	if mode != UtilsHAModeNone && !workerToken && !hadHA {
		log.V(1).Info("Utils HA needs delegated worker tokens, using one utils pod")
	}

	// The Deployment is read even with HA off: an instance that has one must never also get a bare pod. When the cache
	// has none and this pass may create or rebuild a Deployment, the API server is asked: the cache may not have
	// delivered a Deployment an earlier pass just created. Otherwise the cache is enough: HA is switched on or off only
	// by an agent restart, and the restarted agent syncs its cache before it reconciles, so an instance without HA pays
	// no extra API call.
	existing, err := getOwnedUtilsDeployment(ctx, r.Client, ms)
	if err == nil && existing == nil && (allowed || hadHA) {
		existing, err = getOwnedUtilsDeployment(ctx, r.uncachedReader(), ms)
	}
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error reading the utils Deployment, will retry", "error", err.Error())
		return utilsInfra{Requeue: true}, nil
	case err != nil:
		return utilsInfra{}, err
	}
	if existing != nil {
		replicas := recorded
		if replicas < 2 && existing.Spec.Replicas != nil {
			replicas = *existing.Spec.Replicas
		}
		log.V(1).Info("Utils Deployment exists, leaving it as it is", "replicas", replicas)
		return utilsInfra{Deployment: existing, Plan: utilsHAPlan{Replicas: replicas}}, nil
	}
	if !hadHA && recordedBareUtilsPod(ms) {
		// The instance was created with the bare pod: recreate it, also after it was lost, whatever the switches say now.
		log.V(1).Info("The instance was created with the bare utils pod, keeping that form")
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	if !hadHA && installStartedByOlderBuild(ms) {
		// An older build started this install with the bare pod and recorded no form. Keep that form, also after the
		// pod was lost, so the instance does not change form during its install.
		log.V(1).Info("The install started on a build that records no utils form, keeping the bare utils pod")
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	if !hadHA && allowed {
		// The reverse transition: the install created the bare pod while HA was not allowed, and HA was switched on before
		// the install finished. Keep the form that exists, so the instance never has a bare pod and replicas together. The
		// read skips the cache, which may not have delivered a bare pod the install created just before. Without HA the
		// bare pod is the only form, so nothing is read.
		bare := &corev1.Pod{}
		key := client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}
		switch err := r.uncachedReader().Get(ctx, key, bare); {
		case err == nil:
			log.V(1).Info("A bare utils pod exists, keeping that form for this instance")
			return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
		case k8sutil.IsTransientK8sError(err):
			log.V(1).Info("Transient error reading the utils pod, will retry", "error", err.Error())
			return utilsInfra{Requeue: true}, nil
		case !apierrors.IsNotFound(err):
			return utilsInfra{}, err
		}
	}
	if !allowed {
		if hadHA {
			log.Info("Utils HA is switched off for an HA instance whose Deployment is gone, not creating a bare utils pod", "replicas", recorded)
			return utilsInfra{Plan: utilsHAPlan{Replicas: recorded}, Unrecoverable: "utils HA is switched off"}, nil
		}
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	replicas := r.effectiveUtilsReplicas(log, ms)
	if replicas < 2 {
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	dep, haPlan, err := buildUtilsDeployment(ms, pod, replicas)
	if err == nil && dep != nil {
		applyUtilsReplicaSpreading(dep, mode)
	}
	if err != nil {
		log.Info("Utils replicas not possible, using one utils pod", "reason", err.Error())
		if hadHA {
			return utilsInfra{Plan: utilsHAPlan{Replicas: recorded}, Unrecoverable: "utils replicas are not possible: " + err.Error()}, nil
		}
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	if haPlan.Reason != "" {
		log.Info("Utils replicas adjusted", "reason", haPlan.Reason, "replicas", haPlan.Replicas, "perReplica", haPlan.PerReplica)
	}
	if dep == nil {
		// The concurrency leaves room for one replica only.
		if hadHA {
			log.Info("Utils replicas reduced to one for an HA instance whose Deployment is gone, not creating a bare utils pod", "replicas", recorded)
			return utilsInfra{Plan: utilsHAPlan{Replicas: recorded}, Unrecoverable: "the concurrency leaves room for one utils replica only"}, nil
		}
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	return utilsInfra{Apply: dep, Deployment: dep, Plan: haPlan}, nil
}

// utilsInfraForInstall is utilsInfraObject for the install pass: with delegated worker tokens on, the pod template of a
// new or rebuilt HA Deployment also gives worker-init the projected token (injectWorkerTokenIntoInit). The decision
// comes first, so an instance that falls back to the bare pod keeps worker-init on the bootstrap token, and an existing
// Deployment is left as it is.
func (r *Reconciler) utilsInfraForInstall(ctx context.Context, log logr.Logger, ms *v1alpha1.MiniService,
	pod *corev1.Pod) (utilsInfra, error) {
	hautils, err := r.utilsInfraObject(ctx, log, ms, pod)
	if err != nil {
		return hautils, err
	}
	if dep, ok := hautils.Apply.(*appsv1.Deployment); ok && podCarriesWorkerToken(pod) {
		injectWorkerTokenIntoInit(&dep.Spec.Template.Spec)
	}
	return hautils, nil
}

// chartObjectHoldsUtilsDeploymentKey returns the rendered chart object that has the utils Deployment's key, or nil. The
// create step skips an object whose key exists, so such a chart object would be dropped silently next to the HA
// Deployment.
func chartObjectHoldsUtilsDeploymentKey(ctx context.Context, scheme *runtime.Scheme, objs []client.Object) client.Object {
	for _, o := range objs {
		if o.GetName() != UtilsDeploymentName {
			continue
		}
		if gvk := getObjectGVKOrUnknown(ctx, scheme, o); gvk.Group == appsv1.GroupName && gvk.Kind == "Deployment" {
			return o
		}
	}
	return nil
}

// errUtilsDeploymentKeyReserved is the update error for a chart that renders the HA utils Deployment's key.
var errUtilsDeploymentKeyReserved = fmt.Errorf("the chart renders a Deployment named %q, which utils HA reserves for "+
	"the utils replicas of this instance; update the values so the chart does not render it", UtilsDeploymentName)

// updateCollidesWithUtilsDeployment reports whether a workload update must be rejected because a rendered chart object
// has the key of the instance's utils Deployment: server-side apply would patch the replicas' Deployment. Instances with
// a bare utils pod keep the name available to the chart. requeue is set on a transient read error.
func (r *Reconciler) updateCollidesWithUtilsDeployment(ctx context.Context, ms *v1alpha1.MiniService,
	objs []client.Object) (collides, requeue bool, err error) {
	if chartObjectHoldsUtilsDeploymentKey(ctx, r.Client.Scheme(), objs) == nil {
		return false, false, nil
	}
	if recordedUtilsHAReplicas(ms) > 0 {
		return true, false, nil
	}
	dep, err := getOwnedUtilsDeployment(ctx, r.Client, ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error reading the utils Deployment for the collision check, will retry",
			"error", err.Error())
		return false, true, nil
	case err != nil:
		return false, false, err
	}
	return dep != nil, false, nil
}

// haUtilsInitState decides whether the install may proceed past the utils init containers of an HA instance. It waits
// for the first utils replica whose init containers completed: the init containers write the files workload pods read,
// and any replica can have written them. It does not wait for a replica to be serving, which would be a startup
// cycle, and a replica that is stuck does not block a healthy one. It is terminal only when
// every replica is terminally bad and no replica is missing, or a missing replica has not appeared within the
// scheduling timeout. proceed is true when the install may continue, otherwise result says to wait. dep is the
// instance's utils Deployment; its replicas are listed through it.
func (r *Reconciler) haUtilsInitState(ctx context.Context, ms *v1alpha1.MiniService, icmsReq *nvcav2beta1.ICMSRequest,
	dep *appsv1.Deployment) (proceed bool, result reconcile.Result, err error) {
	initialized, result, err := r.haUtilsInitReplica(ctx, ms, icmsReq, dep)
	return initialized != nil, result, err
}

// haUtilsInitReplica is haUtilsInitState that also returns the replica that passed the gate, so the approval can be
// confirmed on that replica. It is nil when the install may not continue.
func (r *Reconciler) haUtilsInitReplica(ctx context.Context, ms *v1alpha1.MiniService, icmsReq *nvcav2beta1.ICMSRequest,
	dep *appsv1.Deployment) (initialized *corev1.Pod, result reconcile.Result, err error) {
	pods, err := listReplicaPodsOf(ctx, r.Client, ms, dep)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error listing the utils replicas, will retry", "error", err.Error())
		return nil, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return nil, reconcile.Result{}, err
	}
	timeout := getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig)
	now := r.now()
	if len(pods) > 0 {
		r.markFirstMeteringLeader(ctx, ms, icmsReq, dep, pods)
	}
	terminal := 0
	var lastReason string
	var waiting []*corev1.Pod
	var active []*corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			// A terminating replica is on its way out. It must neither let the install proceed nor count as a failure.
			continue
		}
		active = append(active, p)
		if st := getPodStatus(p, r.K8sTimeConfig, timeout); st.TerminalBad {
			terminal++
			lastReason = fmt.Sprintf("%s: %s", st.Status, st.Reason)
			continue
		}
		if replicaNeverStarted(p, r.K8sTimeConfig, timeout, now) {
			terminal++
			lastReason = fmt.Sprintf("%s: %s", podFailedContainerStuck, podNeverStartedReason)
			continue
		}
		if isInitContainersComplete(p) {
			return p, reconcile.Result{}, nil
		}
		waiting = append(waiting, p)
	}
	if len(active) == 0 {
		// No live replica: none created yet, or all terminating. Wait as long as a pod may wait to schedule, counted from
		// the Deployment's creation or the last replica loss, then fail: a Deployment that never creates a replica
		// (quota, admission) would otherwise keep the operation waiting forever.
		if replicaWaitStart(dep, pods).IsZero() {
			return nil, reconcile.Result{Requeue: true}, nil
		}
		if res, done, err := r.replacementWait(ctx, dep, pods, timeout, now); err != nil || !done {
			return nil, res, err
		}
		if res, appeared, err := r.liveReplicaAppeared(ctx, ms, dep, timeout); err != nil || appeared {
			return nil, res, err
		}
		return nil, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("no utils replica was running within %s", timeout))
	}
	if terminal == len(active) {
		desired := desiredUtilsReplicas(ms, dep)
		// A replica that does not exist yet, or replaces one that is terminating or failed (for example evicted), may still
		// complete init. Wait for it as long as a pod may wait to schedule.
		running := 0
		for _, p := range active {
			if p.Status.Phase != corev1.PodFailed {
				running++
			}
		}
		if int32(running) < desired {
			if res, done, err := r.replacementWait(ctx, dep, pods, timeout, now); err != nil || !done {
				return nil, res, err
			}
		}
		// The ReplicaSet can replace a failed replica (for example an evicted one) after the first list.
		if res, appeared, err := r.liveReplicaAppeared(ctx, ms, dep, timeout); err != nil || appeared {
			return nil, res, err
		}
		return nil, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("every utils replica is terminally bad, last: %s", lastReason))
	}
	// A replica that stays unscheduled, or whose init stalls (for example an image pull), may produce no further pod
	// event: check again at its next deadline.
	wait, ok := nextSchedulingDeadline(waiting, timeout, now)
	if initWait, initOK := nextInitDeadline(waiting, r.K8sTimeConfig, now); initOK && (!ok || initWait < wait) {
		wait, ok = initWait, true
	}
	if startWait, startOK := nextPreStartCheck(waiting, timeout, now); startOK && (!ok || startWait < wait) {
		wait, ok = startWait, true
	}
	endWait, endOK := nextNeverStartedDeadline(waiting, r.K8sTimeConfig, timeout, now)
	if endOK && (!ok || endWait < wait) {
		wait, ok = endWait, true
	}
	if ok {
		// The deadline was chosen against now; the requeue timer starts after the leader and share writes above.
		return nil, reconcile.Result{RequeueAfter: max(wait-r.now().Sub(now), podSchedulingRequeueSlack)}, nil
	}
	return nil, reconcile.Result{}, nil
}

// nextPreStartCheck returns how long until the gate checks again a replica that is bound to a node but that the kubelet
// has not started (no start time). Such a replica has no launch time, so neither the scheduling nor the init deadlines
// cover it, and a node that never starts it may produce no further pod event. The check runs one scheduling timeout
// after the replica was bound (its PodScheduled transition, or its creation when that time is not set), then every
// scheduling timeout, plus podSchedulingRequeueSlack. ok is false when no listed replica is in that state.
func nextPreStartCheck(pods []*corev1.Pod, schedulingTimeout time.Duration, now time.Time) (time.Duration, bool) {
	var next time.Duration
	found := false
	for _, p := range pods {
		if !boundNotStarted(p) {
			continue
		}
		bound := p.CreationTimestamp.Time
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodScheduled && !c.LastTransitionTime.IsZero() {
				bound = c.LastTransitionTime.Time
			}
		}
		wait := schedulingTimeout
		if !bound.IsZero() {
			if until := bound.Add(schedulingTimeout).Sub(now); until > 0 {
				wait = until
			}
		}
		if wait += podSchedulingRequeueSlack; !found || wait < next {
			next, found = wait, true
		}
	}
	return next, found
}

// podNeverStartedReason is the HA init gate's reason for a replica that is bound to a node and never started.
const podNeverStartedReason = "PodNeverStarted"

// boundNotStarted reports whether p is bound to a node, has no start time and has not completed init.
func boundNotStarted(p *corev1.Pod) bool {
	return k8sutil.IsPodScheduled(p.Status) && (p.Status.StartTime == nil || p.Status.StartTime.IsZero()) &&
		!isInitContainersComplete(p)
}

// neverStartedAt is when the HA init gate gives up on a replica that is bound to a node and never started: its creation
// plus the scheduling timeout and the launch timeout of a pod whose init fails. getPodStatus has no launch time for
// such a replica, so none of its timeouts applies; the creation time is the one bound the scheduler cannot rewrite. ok
// is false without a creation time.
func neverStartedAt(p *corev1.Pod, cfg *k8sutil.TimeConfig, schedulingTimeout time.Duration) (time.Time, bool) {
	if p.CreationTimestamp.IsZero() {
		return time.Time{}, false
	}
	return p.CreationTimestamp.Add(schedulingTimeout + cfg.PodLaunchThresholdMinutesOnInitFailure), true
}

// replicaNeverStarted reports whether p is bound to a node and was not started by neverStartedAt: the HA init gate
// counts it as terminally bad. The bare utils pod gate does not use it.
func replicaNeverStarted(p *corev1.Pod, cfg *k8sutil.TimeConfig, schedulingTimeout time.Duration, now time.Time) bool {
	at, ok := neverStartedAt(p, cfg, schedulingTimeout)
	return ok && boundNotStarted(p) && now.After(at)
}

// nextNeverStartedDeadline returns how long until the first listed replica that is bound and not started reaches
// neverStartedAt, plus podSchedulingRequeueSlack. ok is false when none is waiting for it.
func nextNeverStartedDeadline(pods []*corev1.Pod, cfg *k8sutil.TimeConfig, schedulingTimeout time.Duration,
	now time.Time) (time.Duration, bool) {
	var next time.Duration
	found := false
	for _, p := range pods {
		at, ok := neverStartedAt(p, cfg, schedulingTimeout)
		if !ok || !boundNotStarted(p) || !at.After(now) {
			continue
		}
		if wait := at.Sub(now) + podSchedulingRequeueSlack; !found || wait < next {
			next, found = wait, true
		}
	}
	return next, found
}

// uncachedReader reads the API server without the cache, or the client when no API reader is set (unit tests).
func (r *Reconciler) uncachedReader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

// liveReplicaAppeared lists the replicas again after the replacement deadline was confirmed expired, before the init
// gate fails the install. The first list was read before that check, so a replica created in between was not counted;
// when one is live and not terminally bad, the gate checks it on the next pass instead of failing. The list reads the API
// server, not the cache: the informer may not have delivered a replica created just before. Without a live replica the
// utils Deployment is read again, after the list: when it was deleted or replaced under the same name, the expired
// deadline belongs to a Deployment that is gone, so the next pass checks the current one instead of failing the install.
func (r *Reconciler) liveReplicaAppeared(ctx context.Context, ms *v1alpha1.MiniService, dep *appsv1.Deployment,
	timeout time.Duration) (result reconcile.Result, appeared bool, err error) {
	pods, err := listReplicaPodsOf(ctx, r.uncachedReader(), ms, dep)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error listing the utils replicas again, will retry",
			"error", err.Error())
		return reconcile.Result{Requeue: true}, true, nil
	case err != nil:
		return reconcile.Result{}, false, err
	}
	listed := r.now()
	for _, p := range pods {
		if p.DeletionTimestamp == nil && !getPodStatus(p, r.K8sTimeConfig, timeout).TerminalBad &&
			!replicaNeverStarted(p, r.K8sTimeConfig, timeout, listed) {
			return reconcile.Result{Requeue: true}, true, nil
		}
	}
	// The Deployment is read after the replicas, so a deletion or replacement before or during the list is seen.
	current, err := getOwnedUtilsDeployment(ctx, r.uncachedReader(), ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error reading the utils Deployment again, will retry",
			"error", err.Error())
		return reconcile.Result{Requeue: true}, true, nil
	case err != nil:
		return reconcile.Result{}, false, err
	case current == nil || current.UID != dep.UID:
		logf.FromContext(ctx).V(1).Info("The utils Deployment was deleted or replaced while waiting for a replica, " +
			"checking the current one on the next pass")
		return reconcile.Result{Requeue: true}, true, nil
	}
	// The API server can show a loss the cached list did not: a replica that recovered and was lost again after the
	// first list. That is a new shortage with its own window; the next pass stores it once the cache has caught up.
	// Terminal replicas that the ReplicaSet does not replace leave no shortage, and get no window.
	now := r.now()
	if activeReplicaCount(pods) >= desiredUtilsReplicas(ms, current) {
		return reconcile.Result{}, false, nil
	}
	if until, _ := replacementWindow(current, pods, timeout, now); until.After(now) {
		logf.FromContext(ctx).V(1).Info("A replica loss the cache has not shown yet opens a new wait, will retry",
			"until", until)
		return reconcile.Result{Requeue: true}, true, nil
	}
	return reconcile.Result{}, false, nil
}

// replicaWaitUntilAnnotation on the utils Deployment keeps the latest deadline the init gate granted for a replacement
// replica. The pods and conditions it was computed from can disappear (a terminating pod is removed, the Available
// condition was already False), so it is stored to keep a later pass from ending the wait earlier.
const replicaWaitUntilAnnotation = "nvca.nvcf.nvidia.io/utils-replica-wait-until"

// replicaRecoveredAtAnnotation on the utils Deployment keeps when a replica last passed the init gate
// (recordReplicaRecovered): every shortage after it is a new one.
const replicaRecoveredAtAnnotation = "nvca.nvcf.nvidia.io/utils-replica-recovered-at"

// replacementDeadline returns when the wait for a replacement replica ends (replacementWindow). A new deadline is
// stored on the Deployment; a failed write is returned, and the next pass computes it again. Every write is checked
// against the version the Deployment was read at, so a Deployment replaced under the same name does not take this one's
// deadline. An expired deadline is confirmed the same way before the gate ends the wait: the cached Deployment can lag
// the pod removal, and then miss a later deadline a pass already stored; the check fails with a conflict and the pass
// is repeated.
func (r *Reconciler) replacementDeadline(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	timeout time.Duration, now time.Time) (time.Time, error) {
	deadline, keep := replacementWindow(dep, pods, timeout, now)
	if keep && deadline.After(now) {
		return deadline, nil
	}
	// The deadline must be durable before the gate relies on it: the pods it was computed from can be gone next time.
	patch := client.MergeFromWithOptions(dep.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if deadline.After(now) {
		if dep.Annotations == nil {
			dep.Annotations = map[string]string{}
		}
		dep.Annotations[replicaWaitUntilAnnotation] = deadline.UTC().Format(time.RFC3339Nano)
	}
	if perr := r.Client.Patch(ctx, dep, patch); perr != nil {
		return time.Time{}, fmt.Errorf("store the utils replica wait deadline on %s: %w", dep.Name, perr)
	}
	return deadline, nil
}

// replacementWindow returns the end of the wait for a replacement replica, and keep when it is the stored deadline of
// the current shortage, unchanged.
//
// The stored deadline belongs to one shortage, which starts one scheduling timeout before it. While no replica has
// recovered since that start, the stored deadline holds as it is: a replacement that fails or is deleted before its
// init completes is part of the same shortage and does not extend the wait, so a ReplicaSet that keeps creating
// replicas that fail cannot hold the install forever. A replica that completed init after the start, or a change of the
// Deployment's Available condition after it, ends that shortage: a later loss is a new one and gets a full window,
// measured from replicaWaitStart. A new window never ends before an open one an earlier pass stored.
//
// A replica can be lost without a trace the list shows: it was removed at once, and the Deployment's Available
// condition has not turned False yet. The Deployment status still counts it then (its replicas are the pods that are
// neither deleted nor finished), so when it counts more than the list holds, the loss is taken as now. That happens
// only when a shortage starts: the window is granted once and not renewed after it expires, so a status that keeps
// counting a replica cannot hold the install forever.
func replacementWindow(dep *appsv1.Deployment, pods []*corev1.Pod, timeout time.Duration,
	now time.Time) (deadline time.Time, keep bool) {
	stored, err := time.Parse(time.RFC3339Nano, dep.Annotations[replicaWaitUntilAnnotation])
	if err == nil && !replicaRecoveredSince(dep, pods, stored.Add(-timeout)) {
		return stored, true
	}
	deadline = replicaWaitStart(dep, pods).Add(timeout)
	// A shortage after a confirmed recovery, without a deadline of its own yet, is new: its loss happened after the
	// recovery, at a time nothing may show, so it gets a full window from now. Its stored deadline then starts after
	// the recovery and holds.
	recovered, rerr := time.Parse(time.RFC3339Nano, dep.Annotations[replicaRecoveredAtAnnotation])
	newAfterRecovery := rerr == nil && (err != nil || stored.Add(-timeout).Before(recovered))
	if dep.Status.Replicas > activeReplicaCount(pods) || newAfterRecovery {
		deadline = latest(deadline, now.Add(timeout))
	}
	if err == nil {
		deadline = latest(deadline, stored)
	}
	return deadline, err == nil && deadline.Equal(stored)
}

// replicaRecoveredSince reports whether the shortage that started at since has ended: a replica passed the init gate
// after it (recordReplicaRecovered), a listed replica completed init after it, or the Deployment became Available
// after it. A transition to unavailable is a loss and never ends the shortage.
func replicaRecoveredSince(dep *appsv1.Deployment, pods []*corev1.Pod, since time.Time) bool {
	if t, err := time.Parse(time.RFC3339Nano, dep.Annotations[replicaRecoveredAtAnnotation]); err == nil &&
		t.After(since) {
		return true
	}
	// Only becoming available ends a shortage; a transition to unavailable is a loss, not a recovery.
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentAvailable && c.Status == corev1.ConditionTrue &&
			c.LastTransitionTime.After(since) {
			return true
		}
	}
	for _, p := range pods {
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodInitialized && c.Status == corev1.ConditionTrue &&
				c.LastTransitionTime.After(since) {
				return true
			}
		}
	}
	return false
}

// desiredUtilsReplicas is the replica count the instance should run: the recorded one, or the Deployment's.
func desiredUtilsReplicas(ms *v1alpha1.MiniService, dep *appsv1.Deployment) int32 {
	desired := recordedUtilsHAReplicas(ms)
	if desired == 0 && dep.Spec.Replicas != nil {
		desired = *dep.Spec.Replicas
	}
	return desired
}

// activeReplicaCount counts the listed replicas the Deployment status counts: not being deleted and not finished.
func activeReplicaCount(pods []*corev1.Pod) int32 {
	var n int32
	for _, p := range pods {
		if p.DeletionTimestamp == nil && p.Status.Phase != corev1.PodFailed && p.Status.Phase != corev1.PodSucceeded {
			n++
		}
	}
	return n
}

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// replacementWait is the init gate's result while it waits for a replacement replica: a requeue at the deadline, or
// until no wait is left (done). A failed write of the deadline requeues silently when transient or when the Deployment
// is gone, and surfaces otherwise.
func (r *Reconciler) replacementWait(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	timeout time.Duration, now time.Time) (result reconcile.Result, done bool, err error) {
	deadline, err := r.replacementDeadline(ctx, dep, pods, timeout, now)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		logf.FromContext(ctx).V(1).Info("Transient error storing the utils replica wait deadline, will retry",
			"error", err.Error())
		return reconcile.Result{Requeue: true}, false, nil
	case apierrors.IsNotFound(err):
		// The Deployment was deleted after it was read; the next pass sees what is left.
		logf.FromContext(ctx).V(1).Info("The utils Deployment is gone, will retry", "error", err.Error())
		return reconcile.Result{Requeue: true}, false, nil
	case err != nil:
		return reconcile.Result{}, false, err
	}
	// Measured after the deadline write, so a slow write does not push the requeue past the deadline.
	if until := deadline.Sub(r.now()); until > 0 {
		return reconcile.Result{RequeueAfter: until + podSchedulingRequeueSlack}, false, nil
	}
	return reconcile.Result{}, true, nil
}

// replicaWaitStart is when the wait for a live replica starts: the latest of the Deployment's creation, the start of a
// listed replica's deletion, the failure of a listed replica, and the time the Deployment became unavailable, so
// replacements of lost replicas get a full scheduling window. The Available condition keeps that time after the deleted
// pods are gone.
func replicaWaitStart(dep *appsv1.Deployment, pods []*corev1.Pod) time.Time {
	start := dep.CreationTimestamp.Time
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentAvailable && c.Status == corev1.ConditionFalse && c.LastTransitionTime.After(start) {
			start = c.LastTransitionTime.Time
		}
	}
	for _, p := range pods {
		if p.DeletionTimestamp == nil {
			if failed := podFailedAt(p); failed.After(start) {
				start = failed
			}
			continue
		}
		deleted := p.DeletionTimestamp.Time
		if p.DeletionGracePeriodSeconds != nil {
			deleted = deleted.Add(-time.Duration(*p.DeletionGracePeriodSeconds) * time.Second)
		}
		if deleted.After(start) {
			start = deleted
		}
	}
	return start
}

// podFailedAt is when a Failed pod failed: the latest of its condition transitions and its containers' termination
// times. A condition can keep an older time (a pod that was never ready), a container's termination is when it
// stopped. It is zero for other pods.
func podFailedAt(p *corev1.Pod) time.Time {
	var failed time.Time
	if p.Status.Phase != corev1.PodFailed {
		return failed
	}
	for _, c := range p.Status.Conditions {
		if c.LastTransitionTime.After(failed) {
			failed = c.LastTransitionTime.Time
		}
	}
	for _, statuses := range [][]corev1.ContainerStatus{p.Status.InitContainerStatuses, p.Status.ContainerStatuses} {
		for _, cs := range statuses {
			if t := cs.State.Terminated; t != nil && t.FinishedAt.After(failed) {
				failed = t.FinishedAt.Time
			}
		}
	}
	return failed
}

// markFirstMeteringLeader grants metering while the install waits for the first replica's init containers, so
// worker-init of that replica sees the grant and meters the instance's startup. The status path keeps the grant current
// afterwards. It also sets the replicas' concurrency shares, so utils starts with its own share, and their log reader
// marks. A failure here only delays the grant, the marks or the shares, so it is logged and the install goes on.
func (r *Reconciler) markFirstMeteringLeader(ctx context.Context, ms *v1alpha1.MiniService,
	icmsReq *nvcav2beta1.ICMSRequest, dep *appsv1.Deployment, pods []*corev1.Pod) {
	r.queueMeteringRenewal(ms)
	// An update runs this gate while replicas already serve: pick the leader with the status path's replica statuses,
	// mode and unreachable-node filter, so the gate and the status path agree and the mark does not move back and forth
	// between them.
	byWorkerReadiness := ms.Spec.WorkloadConfig.IsFeatureFlagEnabled(featureflag.StatusByWorkerReadiness)
	if byWorkerReadiness {
		var err error
		if pods, err = r.withoutUnreachableSidecarException(ctx, pods); err != nil {
			logUtilsAnnotationError(ctx, err, "Cannot mark the metering leader yet")
			return
		}
	}
	statuses := make([]ObjectStatus, len(pods))
	for i, p := range pods {
		st, err := r.checkPodStatus(ctx, p, icmsReq)
		if err != nil {
			logUtilsAnnotationError(ctx, err, "Cannot mark the metering leader yet")
			return
		}
		statuses[i] = st
	}
	if err := r.ensureMeteringLeader(ctx, ms, pods, statuses, byWorkerReadiness); err != nil {
		logUtilsAnnotationError(ctx, err, "Cannot mark the metering leader yet")
	}
	if err := r.ensureUtilsConcurrencyShares(ctx, dep, pods); err != nil {
		logUtilsAnnotationError(ctx, err, "Cannot set the utils concurrency shares yet")
	}
	if err := r.ensureLogReaders(ctx, dep, pods); err != nil {
		logUtilsAnnotationError(ctx, err, "Cannot set the utils log reader marks yet")
	}
}

// logUtilsAnnotationError logs a failed leader or share write of the install: a transient API error at verbose level,
// as the next pass retries it, any other error (for example Forbidden) as an error, so operators see why it is missing.
func logUtilsAnnotationError(ctx context.Context, err error, msg string) {
	if k8sutil.IsTransientK8sError(err) {
		logf.FromContext(ctx).V(1).Info(msg, "err", err.Error())
		return
	}
	logf.FromContext(ctx).Error(err, msg)
}

// utilsInitState decides whether install or a workload update may proceed past the utils init containers, for a bare
// utils pod or an HA instance's replicas. It is the one place both paths use. When no utils object exists at all,
// missingIsTerminal says whether that is an error (an update, the utils objects must exist by then) or something to wait
// for (an install, they may still be creating).
func (r *Reconciler) utilsInitState(ctx context.Context, ms *v1alpha1.MiniService, icmsReq *nvcav2beta1.ICMSRequest,
	log logr.Logger, missingIsTerminal bool) (proceed bool, result reconcile.Result, err error) {
	if recordedUtilsHAReplicas(ms) > 0 {
		// A recorded HA instance is decided by its replicas. A chart can render a Pod named utils, and that pod must not
		// stand in for them.
		dep, derr := getOwnedUtilsDeployment(ctx, r.Client, ms)
		switch {
		case derr != nil && k8sutil.IsTransientK8sError(derr):
			log.V(1).Info("Transient error reading the utils Deployment, will retry", "error", derr.Error())
			return false, reconcile.Result{Requeue: true}, nil
		case derr != nil:
			return false, reconcile.Result{}, derr
		case dep != nil && !matchesRecordedDeployment(ms, dep):
			return r.reconcileStaleUtilsRecord(ctx, ms, icmsReq, log, dep)
		case dep != nil:
			return r.confirmedHAUtilsInitState(ctx, ms, icmsReq, log, dep)
		case missingIsTerminal:
			return r.confirmedMissingUtilsDeployment(ctx, ms, log)
		default:
			log.V(1).Info("Utils Deployment not found yet, waiting for creation")
			return false, reconcile.Result{Requeue: true}, nil
		}
	}
	pod := &corev1.Pod{}
	switch err := r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, pod); {
	case err == nil:
		// Ensure the pod is in a healthy state so an initialized but errored pod does not result in a workload apply.
		timeout := getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig)
		if status := getPodStatus(pod, r.K8sTimeConfig, timeout); status.TerminalBad {
			return false, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("utils pod is %s: %s", status.Status, status.Reason))
		}
		if !isInitContainersComplete(pod) {
			// The bare pod keeps the behavior of a release without utils HA: the next pod event checks it again, or its
			// scheduling deadline while it is not scheduled.
			log.V(1).Info("Utils pod init containers have not completed, waiting for initialization event")
			return false, reconcile.Result{RequeueAfter: r.utilsPodInitRequeueAfter(ctx, pod, timeout)}, nil
		}
		log.V(1).Info("Utils pod init containers have completed")
		return true, reconcile.Result{}, nil
	case apierrors.IsNotFound(err):
		// No bare pod: this may be an HA instance. Only the owned utils Deployment makes it one.
		dep, derr := getOwnedUtilsDeployment(ctx, r.Client, ms)
		switch {
		case derr != nil && k8sutil.IsTransientK8sError(derr):
			log.V(1).Info("Transient error reading the utils Deployment, will retry", "error", derr.Error())
			return false, reconcile.Result{Requeue: true}, nil
		case derr != nil:
			return false, reconcile.Result{}, derr
		case dep != nil:
			return r.confirmedHAUtilsInitState(ctx, ms, icmsReq, log, dep)
		case missingIsTerminal:
			log.Error(err, "Utils pod expected to be found but was not")
			return false, reconcile.Result{}, reconcile.TerminalError(err)
		default:
			log.V(1).Info("Utils pod not found yet, waiting for creation")
			return false, reconcile.Result{Requeue: true}, nil
		}
	case k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error getting utils pod, will retry", "error", err)
		return false, reconcile.Result{Requeue: true}, nil
	default:
		log.Error(err, "Non-transient error getting utils pod")
		return false, reconcile.Result{}, err
	}
}

// confirmedMissingUtilsDeployment fails an update of a recorded HA instance whose utils Deployment the cache does not
// hold, but only once the API server confirms it is gone: the cache can lag a Deployment it has not delivered yet.
func (r *Reconciler) confirmedMissingUtilsDeployment(ctx context.Context, ms *v1alpha1.MiniService,
	log logr.Logger) (bool, reconcile.Result, error) {
	live, err := getOwnedUtilsDeployment(ctx, r.uncachedReader(), ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error confirming the utils Deployment is gone, will retry", "error", err.Error())
		return false, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return false, reconcile.Result{}, err
	case live != nil:
		log.V(1).Info("The utils Deployment exists on the API server but not in the cache yet, waiting for the cache",
			"deploymentUID", live.UID)
		return false, reconcile.Result{Requeue: true}, nil
	}
	// The terminal error is logged by the controller; it names the instance's namespace.
	return false, reconcile.Result{}, reconcile.TerminalError(
		fmt.Errorf("the utils Deployment of this HA instance in namespace %s is gone", ms.Spec.Namespace))
}

// logGracePeriodLookupError logs a failed lookup of the utils grace period before the caller falls back to the default:
// transient API errors at V(1), others as errors.
func logGracePeriodLookupError(ctx context.Context, ms *v1alpha1.MiniService, op string, err error) {
	log := logf.FromContext(ctx).WithValues("miniservice", ms.Name, "namespace", ms.Spec.Namespace)
	if k8sutil.IsTransientK8sError(err) {
		log.V(1).Info("Cannot "+op+" for the utils grace period, using the default", "error", err)
		return
	}
	log.Error(err, "Cannot "+op+" for the utils grace period, using the default")
}

// utilsTerminationGracePeriod returns the termination grace period of the utils pod, which sets how long cleanup waits for
// workload objects to delete before deleting infrastructure. It is looked up in this order: the instance's utils
// Deployment template (the replicas share it), then the value NVCA recorded for the HA instance when the Deployment is
// gone, then the bare utils pod. A replica left behind by a deleted Deployment is never used. ok is false when none is
// found.
func (r *Reconciler) utilsTerminationGracePeriod(ctx context.Context, ms *v1alpha1.MiniService) (time.Duration, bool) {
	// An HA instance is resolved before the bare pod: a chart can render a Pod named utils next to the replicas, and it
	// must not set how long cleanup waits.
	dep, derr := getOwnedUtilsDeployment(ctx, r.Client, ms)
	if derr != nil {
		logGracePeriodLookupError(ctx, ms, "read the utils Deployment", derr)
	}
	if derr == nil && dep != nil {
		if g := dep.Spec.Template.Spec.TerminationGracePeriodSeconds; g != nil {
			return time.Duration(*g) * time.Second, true
		}
	}
	// The Deployment is gone. What NVCA recorded when it created it is trusted, a pod is not: a chart could create pods
	// that look like replicas, and they must not set how long cleanup waits.
	if rec, ok := recordedUtilsHA(ms); ok {
		if rec.TerminationGracePeriodSeconds != nil {
			return time.Duration(*rec.TerminationGracePeriodSeconds) * time.Second, true
		}
		return 0, false
	}
	if dep == nil {
		pod := &corev1.Pod{}
		switch err := r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, pod); {
		case err == nil:
			if pod.Spec.TerminationGracePeriodSeconds != nil {
				return time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second, true
			}
			return 0, false
		case !apierrors.IsNotFound(err):
			logGracePeriodLookupError(ctx, ms, "read the utils pod", err)
		}
	}
	// No record (an instance created before the record held it): replicas found through the Deployment, if it still
	// exists. A failed Deployment read was logged above, and listing through it would fail again.
	if derr != nil {
		return 0, false
	}
	pods, err := listHAUtilsPods(ctx, r.Client, ms)
	if err != nil {
		logGracePeriodLookupError(ctx, ms, "list the utils replicas", err)
	} else {
		for _, p := range pods {
			if p.Spec.TerminationGracePeriodSeconds != nil {
				return time.Duration(*p.Spec.TerminationGracePeriodSeconds) * time.Second, true
			}
		}
	}
	return 0, false
}

const (
	// UtilsHAModeNone keeps one bare utils pod per instance (the default).
	UtilsHAModeNone = "none"
	// UtilsHAModePreferred runs two utils replicas and places them on separate nodes when possible (soft pod
	// anti-affinity).
	UtilsHAModePreferred = "preferred"
	// UtilsHAModeEnforced runs two utils replicas that never share a node (hard pod anti-affinity): a replica with no
	// other eligible node stays Pending.
	UtilsHAModeEnforced = "enforced"

	// utilsHAReplicaCount is the number of utils replicas of an HA instance.
	// TODO(#4351): make the replica count configurable per cluster, default 2.
	utilsHAReplicaCount int32 = 2
)

// NormalizeUtilsHAMode returns the utils HA mode for v and whether v was valid. Empty is the default, none. An unknown
// value is reported as invalid and treated as none.
func NormalizeUtilsHAMode(v string) (string, bool) {
	switch m := strings.ToLower(strings.TrimSpace(v)); m {
	case "", UtilsHAModeNone:
		return UtilsHAModeNone, true
	case UtilsHAModePreferred, UtilsHAModeEnforced:
		return m, true
	default:
		return UtilsHAModeNone, false
	}
}

// applyUtilsReplicaSpreading turns the replica anti-affinity buildUtilsDeployment writes (preferred, hostname topology,
// selecting this instance's replicas) into a required term when the HA mode is enforced. Other affinity terms of the
// prepared pod are left as they are.
func applyUtilsReplicaSpreading(dep *appsv1.Deployment, mode string) {
	if m, _ := NormalizeUtilsHAMode(mode); m != UtilsHAModeEnforced {
		return
	}
	aff := dep.Spec.Template.Spec.Affinity
	if aff == nil || aff.PodAntiAffinity == nil {
		return
	}
	if dep.Spec.Selector == nil {
		return
	}
	pa := aff.PodAntiAffinity
	generated := utilsReplicaAntiAffinityTerm(dep.Spec.Selector.MatchLabels)
	// Only the term NVCA generated moves. It is the last one buildUtilsDeployment appended; a source term, even one that
	// looks the same, stays a preference.
	prefs := pa.PreferredDuringSchedulingIgnoredDuringExecution
	for i := len(prefs) - 1; i >= 0; i-- {
		if reflect.DeepEqual(prefs[i], generated) {
			pa.RequiredDuringSchedulingIgnoredDuringExecution = append(pa.RequiredDuringSchedulingIgnoredDuringExecution, prefs[i].PodAffinityTerm)
			pa.PreferredDuringSchedulingIgnoredDuringExecution = append(prefs[:i:i], prefs[i+1:]...)
			return
		}
	}
}

// utilsReplicaAntiAffinityTerm is the soft anti-affinity buildUtilsDeployment adds so an instance's replicas prefer
// separate nodes.
func utilsReplicaAntiAffinityTerm(selector map[string]string) corev1.WeightedPodAffinityTerm {
	return corev1.WeightedPodAffinityTerm{
		Weight: 100,
		PodAffinityTerm: corev1.PodAffinityTerm{
			TopologyKey:   corev1.LabelHostname,
			LabelSelector: &metav1.LabelSelector{MatchLabels: selector},
		},
	}
}
