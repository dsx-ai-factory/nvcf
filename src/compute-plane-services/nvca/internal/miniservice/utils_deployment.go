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
	"errors"
	"fmt"
	"reflect"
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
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
//   - a soft pod anti-affinity so replicas prefer different nodes (a preference, never a requirement),
//   - rolling update with maxSurge 0 and maxUnavailable 1, so old and new pods never exceed the replica count,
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
	rss := &appsv1.ReplicaSetList{}
	if err := c.List(ctx, rss, client.InNamespace(ms.Spec.Namespace)); err != nil {
		return nil, err
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ms.Spec.Namespace)); err != nil {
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
	case dep != nil && ownedBy(dep.OwnerReferences, "MiniService", ms.UID):
		depUID = dep.UID
	case recorded && rec.DeploymentUID != "":
		depUID = rec.DeploymentUID
	default:
		return nil
	}
	rsUIDs := map[types.UID]bool{}
	for i := range rss {
		if ownedBy(rss[i].OwnerReferences, "Deployment", depUID) {
			rsUIDs[rss[i].UID] = true
		}
	}
	var out []*corev1.Pod
	for _, p := range pods {
		for _, o := range p.OwnerReferences {
			if o.Kind == "ReplicaSet" && o.Controller != nil && *o.Controller && rsUIDs[o.UID] {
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

// getOwnedUtilsDeployment returns the utils Deployment of ms, or nil when it does not exist or is not controlled by ms.
// A chart Deployment that happens to be named utils is not the utils Deployment.
func getOwnedUtilsDeployment(ctx context.Context, c client.Client, ms *v1alpha1.MiniService) (*appsv1.Deployment, error) {
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: UtilsDeploymentName}, dep); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !ownedBy(dep.OwnerReferences, "MiniService", ms.UID) {
		return nil, nil
	}
	return dep, nil
}

func ownedBy(refs []metav1.OwnerReference, kind string, uid types.UID) bool {
	for _, o := range refs {
		if o.Kind == kind && o.Controller != nil && *o.Controller && o.UID == uid {
			return true
		}
	}
	return false
}

// utilsHAImplemented is false until every path that looks at the utils pod by name is HA aware: status and
// WorkersHealthy (status.go), the update path, the cleanup grace period, and webhook classification of Deployment pods.
// While it is false the Deployment path never runs, whatever the options say. Tests set it to exercise the path.
var utilsHAImplemented = false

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
	// The Deployment is read even with HA off: an instance that has one must never also get a bare pod.
	existing, err := getOwnedUtilsDeployment(ctx, r.Client, ms)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		log.V(1).Info("Transient error reading the utils Deployment, will retry", "error", err.Error())
		return utilsInfra{Requeue: true}, nil
	case err != nil:
		return utilsInfra{}, err
	}
	recorded := recordedUtilsHAReplicas(ms)
	if existing != nil {
		replicas := recorded
		if replicas < 2 && existing.Spec.Replicas != nil {
			replicas = *existing.Spec.Replicas
		}
		log.V(1).Info("Utils Deployment exists, leaving it as it is", "replicas", replicas)
		return utilsInfra{Deployment: existing, Plan: utilsHAPlan{Replicas: replicas}}, nil
	}
	hadHA := recorded > 1
	if !hadHA && recordedBareUtilsPod(ms) {
		// The instance was created with the bare pod: recreate it, also after it was lost, whatever the switches say now.
		log.V(1).Info("The instance was created with the bare utils pod, keeping that form")
		return utilsInfra{Apply: pod, Plan: utilsHAPlan{Replicas: 1}}, nil
	}
	if !hadHA {
		// The reverse transition: the install created the bare pod while HA was not allowed, and HA was switched on before
		// the install finished. Keep the form that exists, so the instance never has a bare pod and replicas together.
		bare := &corev1.Pod{}
		switch err := r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, bare); {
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
	// A Helm task's completion is read from its single utils pod exiting, and a Deployment would recreate that pod, so
	// tasks always get the bare utils pod. Replicas also need delegated worker tokens (D3): without them a replacement
	// started after the bootstrap credential window could not authenticate. The HA mode turns them on in the agent
	// (workerIdentityEnabled), so this only stays false when the cluster cannot issue them (not self-hosted or no PSAT).
	mode, _ := NormalizeUtilsHAMode(r.UtilsHAMode)
	allowed := utilsHAImplemented && mode != UtilsHAModeNone && r.WorkerIdentityEnabled && !isTaskObject(ms)
	if utilsHAImplemented && mode != UtilsHAModeNone && !r.WorkerIdentityEnabled && !hadHA {
		log.V(1).Info("Utils HA needs delegated worker tokens, using one utils pod")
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
	pods, err := listReplicaPodsOf(ctx, r.Client, ms, dep)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		return false, reconcile.Result{Requeue: true}, nil
	case err != nil:
		return false, reconcile.Result{}, err
	}
	timeout := getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig)
	now := r.now()
	if len(pods) > 0 {
		r.markFirstMeteringLeader(ctx, dep, pods, timeout)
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
		if isInitContainersComplete(p) {
			return true, reconcile.Result{}, nil
		}
		waiting = append(waiting, p)
	}
	if len(active) == 0 {
		// No live replica: none created yet, or all terminating. Wait as long as a pod may wait to schedule, counted from
		// the Deployment's creation or the last replica loss, then fail: a Deployment that never creates a replica
		// (quota, admission) would otherwise keep the operation waiting forever.
		if replicaWaitStart(dep, pods).IsZero() {
			return false, reconcile.Result{Requeue: true}, nil
		}
		if res, done, err := r.replacementWait(ctx, dep, pods, timeout, now); err != nil || !done {
			return false, res, err
		}
		if res, appeared, err := r.liveReplicaAppeared(ctx, ms, dep, timeout); err != nil || appeared {
			return false, res, err
		}
		return false, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("no utils replica was running within %s", timeout))
	}
	if terminal == len(active) {
		desired := recordedUtilsHAReplicas(ms)
		if desired == 0 && dep.Spec.Replicas != nil {
			desired = *dep.Spec.Replicas
		}
		// A replica that does not exist yet, or replaces one that is terminating, may still complete init. Wait for it as
		// long as a pod may wait to schedule.
		if int32(len(active)) < desired {
			if res, done, err := r.replacementWait(ctx, dep, pods, timeout, now); err != nil || !done {
				return false, res, err
			}
		}
		// The ReplicaSet can replace a failed replica (for example an evicted one) after the first list.
		if res, appeared, err := r.liveReplicaAppeared(ctx, ms, dep, timeout); err != nil || appeared {
			return false, res, err
		}
		return false, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("every utils replica is terminally bad, last: %s", lastReason))
	}
	// A replica that stays unscheduled, or whose init stalls (for example an image pull), may produce no further pod
	// event: check again at its next deadline.
	wait, ok := nextSchedulingDeadline(waiting, timeout, now)
	if initWait, initOK := nextInitDeadline(waiting, r.K8sTimeConfig, now); initOK && (!ok || initWait < wait) {
		wait, ok = initWait, true
	}
	if ok {
		return false, reconcile.Result{RequeueAfter: wait}, nil
	}
	return false, reconcile.Result{}, nil
}

// liveReplicaAppeared lists the replicas again after the replacement deadline was confirmed expired, before the init
// gate fails the install. The first list was read before that check, so a replica created in between was not counted;
// when one is live and not terminally bad, the gate checks it on the next pass instead of failing. The list reads the API
// server, not the cache: the informer may not have delivered a replica created just before.
func (r *Reconciler) liveReplicaAppeared(ctx context.Context, ms *v1alpha1.MiniService, dep *appsv1.Deployment,
	timeout time.Duration) (result reconcile.Result, appeared bool, err error) {
	var reader client.Reader = r.Client
	if r.apiReader != nil {
		reader = r.apiReader
	}
	pods, err := listReplicaPodsOf(ctx, reader, ms, dep)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		return reconcile.Result{Requeue: true}, true, nil
	case err != nil:
		return reconcile.Result{}, false, err
	}
	for _, p := range pods {
		if p.DeletionTimestamp == nil && !getPodStatus(p, r.K8sTimeConfig, timeout).TerminalBad {
			return reconcile.Result{Requeue: true}, true, nil
		}
	}
	return reconcile.Result{}, false, nil
}

// replicaWaitUntilAnnotation on the utils Deployment keeps the latest deadline the init gate granted for a replacement
// replica. The pods and conditions it was computed from can disappear (a terminating pod is removed, the Available
// condition was already False), so it is stored to keep a later pass from ending the wait earlier.
const replicaWaitUntilAnnotation = "nvca.nvcf.nvidia.io/utils-replica-wait-until"

// replacementDeadline returns when the wait for a replacement replica ends: the scheduling timeout after
// replicaWaitStart, and never before a deadline an earlier pass granted. A new, later deadline is stored on the
// Deployment; a failed write is logged, and the next pass computes it again. Every write is checked against the version
// the Deployment was read at, so a Deployment replaced under the same name does not take this one's deadline. An
// expired deadline is confirmed the same way before the gate ends the wait: the cached Deployment can lag the pod
// removal, and then miss a later deadline a pass already stored; the check fails with a conflict and the pass is
// repeated.
func (r *Reconciler) replacementDeadline(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	timeout time.Duration, now time.Time) (time.Time, error) {
	deadline := replicaWaitStart(dep, pods).Add(timeout)
	stored, err := time.Parse(time.RFC3339Nano, dep.Annotations[replicaWaitUntilAnnotation])
	keep := err == nil && !stored.Before(deadline)
	if keep {
		deadline = stored
	}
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

// replacementWait is the init gate's result while it waits for a replacement replica: a requeue at the deadline, or
// until no wait is left (done). A failed write of the deadline requeues silently when transient and surfaces otherwise.
func (r *Reconciler) replacementWait(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	timeout time.Duration, now time.Time) (result reconcile.Result, done bool, err error) {
	deadline, err := r.replacementDeadline(ctx, dep, pods, timeout, now)
	switch {
	case err != nil && k8sutil.IsTransientK8sError(err):
		return reconcile.Result{Requeue: true}, false, nil
	case err != nil:
		return reconcile.Result{}, false, err
	}
	if until := deadline.Sub(now); until > 0 {
		return reconcile.Result{RequeueAfter: until + podSchedulingRequeueSlack}, false, nil
	}
	return reconcile.Result{}, true, nil
}

// replicaWaitStart is when the wait for a live replica starts: the latest of the Deployment's creation, the start of a
// listed replica's deletion, and the time the Deployment became unavailable, so replacements of lost replicas get a full
// scheduling window. The Available condition keeps that time after the deleted pods are gone.
func replicaWaitStart(dep *appsv1.Deployment, pods []*corev1.Pod) time.Time {
	start := dep.CreationTimestamp.Time
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentAvailable && c.Status == corev1.ConditionFalse && c.LastTransitionTime.After(start) {
			start = c.LastTransitionTime.Time
		}
	}
	for _, p := range pods {
		if p.DeletionTimestamp == nil {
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

// markFirstMeteringLeader marks the metering leader while the install waits for the first replica's init containers,
// so worker-init of that replica sees the mark and meters the instance's startup. The status path keeps the mark up to
// date afterwards. It also sets the replicas' concurrency shares, so utils starts with its own share. A failure here only
// delays the mark or the shares, so it is logged and the install goes on.
func (r *Reconciler) markFirstMeteringLeader(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod,
	timeout time.Duration) {
	statuses := make([]ObjectStatus, len(pods))
	for i, p := range pods {
		statuses[i] = getPodStatus(p, r.K8sTimeConfig, timeout)
	}
	// No replica serves before its init containers complete, so the status mode does not change the choice.
	if err := r.ensureMeteringLeader(ctx, dep, pods, statuses, false); err != nil {
		logUtilsAnnotationError(ctx, err, "Cannot mark the metering leader yet")
	}
	if err := r.ensureUtilsConcurrencyShares(ctx, dep, pods); err != nil {
		logUtilsAnnotationError(ctx, err, "Cannot set the utils concurrency shares yet")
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
			return false, reconcile.Result{Requeue: true}, nil
		case derr != nil:
			return false, reconcile.Result{}, derr
		case dep != nil:
			return r.haUtilsInitState(ctx, ms, icmsReq, dep)
		case missingIsTerminal:
			err := fmt.Errorf("the utils Deployment of this HA instance is gone")
			log.Error(err, "Utils replicas expected to be found but were not")
			return false, reconcile.Result{}, reconcile.TerminalError(err)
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
		// The clock is read before the status, so a deadline that passes in between is seen by the status check, and
		// every deadline still ahead of the status check is ahead of now too.
		now := r.now()
		if status := getPodStatus(pod, r.K8sTimeConfig, timeout); status.TerminalBad {
			return false, reconcile.Result{}, reconcile.TerminalError(fmt.Errorf("utils pod is %s: %s", status.Status, status.Reason))
		}
		if !isInitContainersComplete(pod) {
			log.V(1).Info("Utils pod init containers have not completed, waiting for initialization event")
			// A stalled init may produce no further pod event: check again at its next deadline.
			if wait, ok := nextInitDeadline([]*corev1.Pod{pod}, r.K8sTimeConfig, now); ok {
				return false, reconcile.Result{RequeueAfter: wait}, nil
			}
			return false, reconcile.Result{}, nil
		}
		log.V(1).Info("Utils pod init containers have completed")
		return true, reconcile.Result{}, nil
	case apierrors.IsNotFound(err):
		// No bare pod: this may be an HA instance. Only the owned utils Deployment makes it one.
		dep, derr := getOwnedUtilsDeployment(ctx, r.Client, ms)
		switch {
		case derr != nil && k8sutil.IsTransientK8sError(derr):
			return false, reconcile.Result{Requeue: true}, nil
		case derr != nil:
			return false, reconcile.Result{}, derr
		case dep != nil:
			return r.haUtilsInitState(ctx, ms, icmsReq, dep)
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

// utilsTerminationGracePeriod returns the termination grace period of the utils pod, which sets how long cleanup waits for
// workload objects to delete before deleting infrastructure. It is looked up in this order: the instance's utils
// Deployment template (the replicas share it), then the value NVCA recorded for the HA instance when the Deployment is
// gone, then the bare utils pod. A replica left behind by a deleted Deployment is never used. ok is false when none is
// found.
func (r *Reconciler) utilsTerminationGracePeriod(ctx context.Context, ms *v1alpha1.MiniService) (time.Duration, bool) {
	// An HA instance is resolved before the bare pod: a chart can render a Pod named utils next to the replicas, and it
	// must not set how long cleanup waits.
	dep, derr := getOwnedUtilsDeployment(ctx, r.Client, ms)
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
		if err := r.Client.Get(ctx, client.ObjectKey{Namespace: ms.Spec.Namespace, Name: common.UtilsPodName}, pod); err == nil {
			if pod.Spec.TerminationGracePeriodSeconds != nil {
				return time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second, true
			}
			return 0, false
		}
	}
	// No record (an instance created before the record held it): replicas found through the Deployment, if it still exists.
	if pods, err := listHAUtilsPods(ctx, r.Client, ms); err == nil {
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
