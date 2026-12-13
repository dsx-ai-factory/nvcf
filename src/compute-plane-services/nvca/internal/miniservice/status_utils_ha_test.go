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
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	promdto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice/chartcache"
	nvcak8sutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
)

const statusHANS = "sr-status-ha"

func statusMS(byWorkerReadiness bool, recorded string) *v1alpha1.MiniService {
	ms := &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "status-ha-ms", UID: "status-ms-uid", Generation: 1},
		Spec:       v1alpha1.MiniServiceSpec{Namespace: statusHANS, ICMSRequestName: "status-ha-icms"},
	}
	if byWorkerReadiness {
		ms.Spec.WorkloadConfig = &v1alpha1.WorkloadConfig{FeatureFlags: map[string]bool{featureflag.StatusByWorkerReadiness: true}}
	}
	if recorded != "" {
		ms.Status.Conditions = []metav1.Condition{{Type: ConditionUtilsHA, Status: metav1.ConditionTrue, Reason: "UtilsDeploymentCreated", Message: recorded}}
	}
	return ms
}

func ownedUtilsDeployment() []client.Object {
	ctrl := func(kind, name string, uid types.UID) metav1.OwnerReference {
		return ctrlRef(kind, name, uid)
	}
	return []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: statusHANS, UID: "status-dep-uid",
			OwnerReferences: []metav1.OwnerReference{ctrl("MiniService", "status-ha-ms", "status-ms-uid")}},
			Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))}},
		&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: statusHANS, UID: "status-rs-uid",
			OwnerReferences: []metav1.OwnerReference{ctrl("Deployment", UtilsDeploymentName, "status-dep-uid")}}},
	}
}

func replicaPod(name string, now time.Time, mutate func(p *corev1.Pod)) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: statusHANS,
			OwnerReferences: []metav1.OwnerReference{ctrlRef("ReplicaSet", "utils-h1", "status-rs-uid")}},
		Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyAlways, Containers: []corev1.Container{{Name: common.UtilsContainerName}}},
	}
	mutate(p)
	return p
}

// servingReplica is a running pod whose worker container is ready.
func servingReplica(name string, now time.Time) *corev1.Pod {
	return replicaPod(name, now, func(p *corev1.Pod) {
		p.Status = corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &metav1.Time{Time: now.Add(-3 * time.Hour)},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Time{Time: now.Add(-time.Hour)}},
			},
			ContainerStatuses: []corev1.ContainerStatus{{Name: common.UtilsContainerName, Ready: true}},
		}
	})
}

// failingReplica is a pod whose worker has been in ImagePullBackOff for longer than the degradation period.
func failingReplica(name string, now time.Time) *corev1.Pod {
	return replicaPod(name, now, func(p *corev1.Pod) {
		p.Status = corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &metav1.Time{Time: now.Add(-2 * time.Hour)},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: corev1.ConditionFalse},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.Time{Time: now.Add(-40 * time.Minute)}},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  common.UtilsContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "back-off"}},
			}},
		}
	})
}

// startingReplica is a pod that is scheduled and still starting.
func startingReplica(name string, now time.Time) *corev1.Pod {
	return replicaPod(name, now, func(p *corev1.Pod) {
		p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
		p.Status = corev1.PodStatus{
			Phase:      corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: common.UtilsContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
			}},
		}
	})
}

type statusRun struct {
	ms  *v1alpha1.MiniService
	res reconcile.Result
	err error
}

func runStatus(t *testing.T, ms *v1alpha1.MiniService, now time.Time, objs ...client.Object) statusRun {
	t.Helper()
	r, ctx, icmsReq := statusReconciler(t, ms, now, nil, objs...)
	res, err := r.doStatus(ctx, ms, icmsReq)
	return statusRun{ms: ms, res: res, err: err}
}

// statusReconciler builds the Reconciler runStatus uses; m may be nil (no metrics).
func statusReconciler(t *testing.T, ms *v1alpha1.MiniService, now time.Time, m *metrics.Metrics,
	objs ...client.Object) (*Reconciler, context.Context, *nvcav2beta1.ICMSRequest) {
	t.Helper()
	ctx := newTestContext()
	icmsReq := &nvcav2beta1.ICMSRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "status-ha-icms", Namespace: "nvcf-backend"},
		Spec:       nvcav2beta1.ICMSRequestSpec{Action: common.RequestICMSInstances},
	}
	all := append([]client.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: statusHANS}}}, objs...)
	c, _ := newFakeClient(mgrScheme, all...)
	cache := chartcache.New(t.TempDir())
	require.NoError(t, cache.Start(ctx))
	r := &Reconciler{
		ControllerOptions:     ControllerOptions{K8sTimeConfig: (&nvcak8sutil.TimeConfig{}).Complete(), Metrics: m},
		Client:                c,
		Decoder:               serializer.NewCodecFactory(mgrScheme).UniversalDeserializer(),
		chartCache:            cache,
		newPermissionsChecker: newFakePermissionsChecker,
		now:                   func() time.Time { return now },
	}
	require.NoError(t, r.saveRenderedData(ctx, ms, []byte("[]")))
	return r, ctx, icmsReq
}

func cond(ms *v1alpha1.MiniService, t string) *metav1.Condition {
	return meta.FindStatusCondition(ms.Status.Conditions, t)
}

func isTerminalErr(err error) bool { return err != nil && errors.Is(err, reconcile.TerminalError(nil)) }

func TestSummarizeUtilsReplicas(t *testing.T) {
	now := time.Now()
	statuses := func(pods ...*corev1.Pod) []ObjectStatus {
		out := make([]ObjectStatus, len(pods))
		tc := (&nvcak8sutil.TimeConfig{}).Complete()
		for i, p := range pods {
			out[i] = getPodStatus(p, tc, time.Hour)
		}
		return out
	}
	sum := func(pods ...*corev1.Pod) utilsReplicasSummary {
		return summarizeUtilsReplicas(int32(len(pods)), pods, statuses(pods...))
	}

	t.Run("one serving replica next to a failing replacement is healthy", func(t *testing.T) {
		s := sum(servingReplica("a", now), failingReplica("b", now))
		assert.EqualValues(t, 1, s.Serving)
		assert.EqualValues(t, 1, s.Failed)
		assert.False(t, s.Status.TerminalBad, "a failing replacement must not fail the instance")
		assert.False(t, s.Status.Pending)
		assert.Contains(t, s.Status.Reason, "1 of 2 utils replicas serving, 1 failing")
	})
	t.Run("all replicas failed is terminal", func(t *testing.T) {
		s := sum(failingReplica("a", now), failingReplica("b", now))
		assert.True(t, s.Status.TerminalBad)
		assert.Contains(t, s.Status.Reason, "all 2 utils replicas failed")
		assert.NotNil(t, s.Status.AdditionalPodStatus, "worker issue reasons are carried from a failed replica")
	})
	t.Run("worker issue details do not depend on replica order", func(t *testing.T) {
		pods := []*corev1.Pod{failingReplica("a", now), failingReplica("b", now)}
		degraded := &nvcak8sutil.PodDegraded{Containers: []nvcak8sutil.ContainerDegraded{{Name: "worker"}}}
		noDetails := ObjectStatus{Object: pods[0], TerminalBad: true, Status: statusFailed}
		withDetails := ObjectStatus{Object: pods[1], TerminalBad: true, Status: statusFailed,
			AdditionalPodStatus: &AdditionalPodStatus{Degraded: degraded}}
		for _, sts := range [][]ObjectStatus{{noDetails, withDetails}, {withDetails, noDetails}} {
			s := summarizeUtilsReplicas(2, pods, sts)
			require.True(t, s.Status.TerminalBad)
			require.NotNil(t, s.Status.AdditionalPodStatus)
			require.NotNil(t, s.Status.AdditionalPodStatus.Degraded)
			assert.Equal(t, degraded.Containers, s.Status.AdditionalPodStatus.Degraded.Containers)
		}
	})
	t.Run("the worker container of a later degraded replica is kept", func(t *testing.T) {
		pods := []*corev1.Pod{failingReplica("a", now), failingReplica("b", now)}
		st := func(p *corev1.Pod, container string) ObjectStatus {
			return ObjectStatus{Object: p, TerminalBad: true, Status: statusFailed, AdditionalPodStatus: &AdditionalPodStatus{
				Degraded: &nvcak8sutil.PodDegraded{Containers: []nvcak8sutil.ContainerDegraded{{Name: container}}}}}
		}
		s := summarizeUtilsReplicas(2, pods, []ObjectStatus{st(pods[0], "sidecar"), st(pods[1], "worker")})
		require.NotNil(t, s.Status.AdditionalPodStatus.Degraded)
		assert.Equal(t, []nvcak8sutil.ContainerDegraded{{Name: "sidecar"}, {Name: "worker"}},
			s.Status.AdditionalPodStatus.Degraded.Containers)
	})
	t.Run("a failed replica with another starting is not terminal", func(t *testing.T) {
		s := sum(failingReplica("a", now), startingReplica("b", now))
		assert.False(t, s.Status.TerminalBad, "a replacement is coming")
		assert.True(t, s.Status.Pending)
	})
	t.Run("two serving", func(t *testing.T) {
		s := sum(servingReplica("a", now), servingReplica("b", now))
		assert.EqualValues(t, 2, s.Serving)
		assert.Equal(t, statusRunning, s.Status.Status)
	})
	t.Run("no replicas yet is pending, not terminal", func(t *testing.T) {
		s := summarizeUtilsReplicas(2, nil, nil)
		assert.True(t, s.Status.Pending)
		assert.True(t, s.Status.Scheduling)
		assert.False(t, s.Status.TerminalBad)
	})
	t.Run("a pod that is ready by status but terminally bad does not serve", func(t *testing.T) {
		p := servingReplica("a", now)
		bad := getPodStatus(p, (&nvcak8sutil.TimeConfig{}).Complete(), time.Hour)
		bad.TerminalBad = true
		s := summarizeUtilsReplicas(1, []*corev1.Pod{p}, []ObjectStatus{bad})
		assert.EqualValues(t, 0, s.Serving)
		assert.True(t, s.Status.TerminalBad)
	})
}

func TestHAStatusOneHealthyReplicaAlongsideAFailingReplacement(t *testing.T) {
	now := time.Now()
	objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now))

	t.Run("worker readiness mode: workers healthy, message says one is failing", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionTrue, c.Status)
		assert.Contains(t, c.Message, "1 of 2 utils replicas serving, 1 failing")
		assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
	})
	t.Run("aggressive mode: no terminal error, instance running", func(t *testing.T) {
		run := runStatus(t, statusMS(false, "2"), now, objs...)
		require.NoError(t, run.err, "a failing replacement must not fail the instance")
		assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
		assert.Equal(t, metav1.ConditionTrue, cond(run.ms, v1alpha1.MiniServiceConditionObjectsHealthy).Status)
	})
}

func TestHAStatusAllReplicasUnavailable(t *testing.T) {
	now := time.Now()
	objs := append(ownedUtilsDeployment(), failingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now))

	t.Run("worker readiness mode: terminal worker state", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.Error(t, run.err)
		assert.True(t, isTerminalErr(run.err))
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionFalse, c.Status)
		assert.Equal(t, "WorkerTerminalBadState", c.Reason)
	})
	t.Run("aggressive mode, degraded workers: the existing degraded path, not healthy", func(t *testing.T) {
		run := runStatus(t, statusMS(false, "2"), now, objs...)
		require.Error(t, run.err)
		assert.True(t, isTerminalErr(run.err))
		c := cond(run.ms, v1alpha1.MiniServiceConditionObjectsHealthy)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionFalse, c.Status)
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonDegradedWorker, c.Reason, "all replicas degraded takes the existing degraded-worker path")
		assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
	})
	t.Run("aggressive mode, other failure: the existing backoff grace period, then the instance fails", func(t *testing.T) {
		podFailed := func(name string) *corev1.Pod {
			p := replicaPod(name, now, func(p *corev1.Pod) {})
			p.Status.Phase = corev1.PodFailed
			return p
		}
		failedObjs := append(ownedUtilsDeployment(), podFailed("utils-h1-a"), podFailed("utils-h1-b"))
		ms := statusMS(false, "2")

		first := runStatus(t, ms, now, failedObjs...)
		assert.NoError(t, first.err, "the first failure is inside the existing backoff window")
		c := cond(first.ms, v1alpha1.MiniServiceConditionObjectsHealthy)
		require.NotNil(t, c)
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonObjectsFailedWithinBackoffTimeout, c.Reason)
		timeCfg := (&nvcak8sutil.TimeConfig{}).Complete()
		assert.Equal(t, timeCfg.FailingObjectsBackoffRequeueInterval, first.res.RequeueAfter, "it requeues to check again")

		// The existing backoff timeout is the only grace period: no new timer was introduced. SetStatusCondition stamps
		// the wall clock, so pin the transition to the test clock to probe both sides of the boundary exactly.
		c.LastTransitionTime = metav1.NewTime(now)
		before := runStatus(t, ms, now.Add(timeCfg.FailingObjectsBackoffTimeout-5*time.Second), failedObjs...)
		require.NoError(t, before.err, "just before the backoff timeout the instance is still in backoff")
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonObjectsFailedWithinBackoffTimeout,
			cond(before.ms, v1alpha1.MiniServiceConditionObjectsHealthy).Reason)
		assert.Equal(t, timeCfg.FailingObjectsBackoffRequeueInterval, before.res.RequeueAfter)

		later := runStatus(t, ms, now.Add(timeCfg.FailingObjectsBackoffTimeout+5*time.Second), failedObjs...)
		require.Error(t, later.err, "just after the backoff timeout the instance fails")
		assert.True(t, isTerminalErr(later.err))
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonObjectsFailed, cond(later.ms, v1alpha1.MiniServiceConditionObjectsHealthy).Reason)
	})
}

func TestHAStatusReplicasStillStartingIsNotAFailure(t *testing.T) {
	// Whole seconds: the fake client keeps timestamps at second precision, and the exact requeue waits depend on them.
	now := time.Now().Truncate(time.Second)
	t.Run("deployment exists with no pods yet", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, ownedUtilsDeployment()...)
		assert.NoError(t, run.err)
		assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
		assertHAWaiting(t, run.ms, true)
		assert.Positive(t, run.res.RequeueAfter, "no pod event may follow")
	})
	t.Run("both replicas starting", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), startingReplica("utils-h1-a", now), startingReplica("utils-h1-b", now))
		for _, byWorker := range []bool{true, false} {
			run := runStatus(t, statusMS(byWorker, "2"), now, objs...)
			require.NoError(t, run.err, "byWorkerReadiness=%v", byWorker)
			assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
			assertHAWaiting(t, run.ms, byWorker)
		}
	})
	t.Run("an unscheduled replacement without container statuses is checked at its scheduling deadline", func(t *testing.T) {
		unscheduled := replicaPod("utils-h1-b", now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}
		})
		run := runStatus(t, statusMS(true, "2"), now, append(ownedUtilsDeployment(), unscheduled)...)
		require.NoError(t, run.err)
		assert.Nil(t, cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy), "no worker status yet")
		schedTimeout := (&nvcak8sutil.TimeConfig{}).Complete().PodScheduledThreshold
		assert.Equal(t, schedTimeout-30*time.Second+podSchedulingRequeueSlack, run.res.RequeueAfter,
			"no pod event may follow, so the deadline is checked by a requeue")
	})
	t.Run("a scheduling deadline that passes while the replicas are read is still checked", func(t *testing.T) {
		unscheduled := replicaPod("utils-h1-b", now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}
		})
		ms := statusMS(true, "2")
		r, ctx, icmsReq := statusReconciler(t, ms, now, nil, append(ownedUtilsDeployment(), unscheduled)...)
		clock := now
		r.now = func() time.Time { return clock }
		// The deadline passes while the replicas are read: the object status collection lists ReplicaSets first, the
		// replica view second.
		rsLists, fired := 0, false
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*appsv1.ReplicaSetList); ok {
					if rsLists++; rsLists == 2 {
						clock = now.Add(getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig))
						fired = true
					}
				}
				return c.List(ctx, list, opts...)
			},
		})
		res, err := r.doStatus(ctx, ms, icmsReq)
		require.NoError(t, err)
		require.True(t, fired, "the clock must move during the replica view read")
		assert.Equal(t, podSchedulingRequeueSlack, res.RequeueAfter,
			"the deadline was ahead when the replicas were read and is overdue now, so it is checked at once")
	})
	t.Run("time spent reading the replicas is taken off the requeue", func(t *testing.T) {
		unscheduled := replicaPod("utils-h1-b", now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}
		})
		ms := statusMS(true, "2")
		r, ctx, icmsReq := statusReconciler(t, ms, now, nil, append(ownedUtilsDeployment(), unscheduled)...)
		clock := now
		r.now = func() time.Time { return clock }
		const readTime = 10 * time.Second
		rsLists := 0
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*appsv1.ReplicaSetList); ok {
					if rsLists++; rsLists == 2 {
						clock = now.Add(readTime)
					}
				}
				return c.List(ctx, list, opts...)
			},
		})
		res, err := r.doStatus(ctx, ms, icmsReq)
		require.NoError(t, err)
		require.GreaterOrEqual(t, rsLists, 2, "the clock must move during the replica view read")
		assert.Equal(t,
			getPodSchedulingTimeout(ctx, icmsReq, r.K8sTimeConfig)-30*time.Second+podSchedulingRequeueSlack-readTime,
			res.RequeueAfter)
	})
	t.Run("a scheduled replica still in init without container statuses is checked at its init deadline", func(t *testing.T) {
		initializing := replicaPod("utils-h1-b", now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Spec.InitContainers = []corev1.Container{{Name: "init"}}
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, StartTime: ptr.To(metav1.NewTime(now.Add(-30 * time.Second))),
				Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-30 * time.Second))}}}
		})
		run := runStatus(t, statusMS(true, "2"), now, append(ownedUtilsDeployment(), initializing)...)
		require.NoError(t, run.err)
		assert.Nil(t, cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy), "no worker status yet")
		// The image pull deadline is the earliest init deadline.
		pullThreshold := (&nvcak8sutil.TimeConfig{}).Complete().MaxImagePullErrorThreshold
		assert.Equal(t, pullThreshold-30*time.Second+podSchedulingRequeueSlack, run.res.RequeueAfter,
			"a stalled init may produce no pod event, so its deadline is checked by a requeue")
	})
	t.Run("one serving while the other is starting: running", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), startingReplica("utils-h1-b", now))
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
	})
}

// TestHAStatusAfterAnNVCARestart checks that status is derived from the cluster, not from memory: a fresh Reconciler
// reaches the same answer, with the HA record and without it (NVCA stopped between creating the Deployment and recording).
// TestHAStatusWorkerScheduledMessage pins the worker-readiness message and phase while the utils replicas wait,
// matching the bare utils pod: only scheduled replicas move the instance to Starting.
func TestHAStatusWorkerScheduledMessage(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	t.Run("no replica scheduled yet: not scheduled, not Starting", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, ownedUtilsDeployment()...)
		require.NoError(t, run.err)
		assert.NotEqual(t, v1alpha1.MiniServiceStarting, run.ms.Status.Phase)
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c)
		assert.Contains(t, c.Message, "Worker pod is not scheduled")
	})
	t.Run("both replicas scheduled and starting: scheduled, Starting", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), startingReplica("utils-h1-a", now), startingReplica("utils-h1-b", now))
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		assert.Equal(t, v1alpha1.MiniServiceStarting, run.ms.Status.Phase)
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c)
		assert.Contains(t, c.Message, "Worker pod is scheduled, waiting on readiness")
	})
}

func TestHAStatusAfterAnNVCARestart(t *testing.T) {
	now := time.Now()
	objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now))

	for name, recorded := range map[string]string{"recorded": "2", "not recorded yet": ""} {
		t.Run(name, func(t *testing.T) {
			run := runStatus(t, statusMS(true, recorded), now, objs...)
			require.NoError(t, run.err)
			c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
			require.NotNil(t, c)
			assert.Equal(t, metav1.ConditionTrue, c.Status)
		})
	}

	t.Run("a recorded HA instance whose Deployment is gone is not found, as for a missing utils pod", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now)
		require.Error(t, run.err)
		assert.True(t, isTerminalErr(run.err))
		assert.Equal(t, "WorkerNotFound", cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy).Reason)
	})
	t.Run("a chart Deployment named utils is not the utils Deployment", func(t *testing.T) {
		chart := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: statusHANS, UID: "chart-dep"}}
		run := runStatus(t, statusMS(true, ""), now, chart, servingReplica("utils-h1-a", now))
		require.Error(t, run.err, "no bare utils pod and no owned Deployment")
		assert.Equal(t, "WorkerNotFound", cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy).Reason)
	})
	t.Run("a pod outside the ownership chain that looks healthy is not a replica", func(t *testing.T) {
		forged := servingReplica("forged", now)
		forged.OwnerReferences = nil
		run := runStatus(t, statusMS(true, "2"), now, append(ownedUtilsDeployment(), forged,
			failingReplica("utils-h1-b", now), failingReplica("utils-h1-c", now))...)
		require.Error(t, run.err, "both real replicas are failing, the forged pod must not keep the instance alive")
		assert.True(t, isTerminalErr(run.err))
	})
}

// assertHAWaiting checks that a status pass evaluated the replicas and is waiting for one to serve: the worker condition
// in worker-readiness mode, the objects condition in the aggressive mode.
func assertHAWaiting(t *testing.T, ms *v1alpha1.MiniService, byWorker bool) {
	t.Helper()
	condType := v1alpha1.MiniServiceConditionObjectsHealthy
	if byWorker {
		condType = v1alpha1.MiniServiceConditionWorkersHealthy
	}
	c := cond(ms, condType)
	require.NotNil(t, c, "byWorkerReadiness=%v: %s must be evaluated", byWorker, condType)
	assert.Equal(t, metav1.ConditionFalse, c.Status, "byWorkerReadiness=%v", byWorker)
	assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason, "byWorkerReadiness=%v", byWorker)
}

// terminating marks a pod as being deleted. The fake client requires a finalizer on an object with a deletion timestamp.
func terminating(p *corev1.Pod) *corev1.Pod {
	now := metav1.NewTime(time.Now())
	p.DeletionTimestamp = &now
	p.Finalizers = []string{"test/terminating"}
	return p
}

// TestTerminatingReplicasNeverCountAsServing is the regression for a ready worker container on a pod that is being
// deleted: it must not keep the instance reported healthy while its replacement is still pending.
func TestTerminatingReplicasNeverCountAsServing(t *testing.T) {
	now := time.Now()
	tc := (&nvcak8sutil.TimeConfig{}).Complete()
	statusesOf := func(pods ...*corev1.Pod) []ObjectStatus {
		out := make([]ObjectStatus, len(pods))
		for i, p := range pods {
			out[i] = getPodStatus(p, tc, time.Hour)
		}
		return out
	}

	t.Run("the only ready replica is terminating and its replacement is pending", func(t *testing.T) {
		old := terminating(servingReplica("utils-h1-a", now))
		replacement := startingReplica("utils-h1-b", now)
		s := summarizeUtilsReplicas(1, []*corev1.Pod{old, replacement}, statusesOf(old, replacement))
		assert.EqualValues(t, 0, s.Serving, "a terminating pod is not serving, whatever its Ready flag says")
		assert.EqualValues(t, 1, s.Terminating)
		assert.EqualValues(t, 1, s.Starting)
		assert.True(t, s.Status.Pending)
		assert.False(t, s.Status.TerminalBad, "a replacement is coming")
		assert.NotEqual(t, statusRunning, s.Status.Status)
		assert.Contains(t, s.Status.Reason, "1 terminating")
	})
	t.Run("through status: the instance is not running until the replacement serves", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), terminating(servingReplica("utils-h1-a", now)), startingReplica("utils-h1-b", now))
		for _, byWorker := range []bool{true, false} {
			run := runStatus(t, statusMS(byWorker, "2"), now, objs...)
			require.NoError(t, run.err, "byWorkerReadiness=%v", byWorker)
			assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase, "byWorkerReadiness=%v", byWorker)
			// Workers must not be healthy on a terminating replica.
			assertHAWaiting(t, run.ms, byWorker)
		}

		// Once the replacement serves, the instance is healthy again and the terminating pod is only reported.
		objs = append(ownedUtilsDeployment(), terminating(servingReplica("utils-h1-a", now)), servingReplica("utils-h1-b", now))
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionTrue, c.Status)
		assert.Contains(t, c.Message, "1 of 1 utils replicas serving, 1 terminating")
	})
	t.Run("a terminating replica next to a failing one: the failing one is the only active replica", func(t *testing.T) {
		old := terminating(servingReplica("utils-h1-a", now))
		bad := failingReplica("utils-h1-b", now)
		s := summarizeUtilsReplicas(1, []*corev1.Pod{old, bad}, statusesOf(old, bad))
		assert.True(t, s.Status.TerminalBad, "no active replica can serve")
		assert.Contains(t, s.Status.Reason, "all 1 utils replicas failed")
	})
	t.Run("every replica terminating with no replacement yet is pending, not a failure", func(t *testing.T) {
		a, b := terminating(servingReplica("utils-h1-a", now)), terminating(servingReplica("utils-h1-b", now))
		s := summarizeUtilsReplicas(2, []*corev1.Pod{a, b}, statusesOf(a, b))
		assert.EqualValues(t, 0, s.Serving)
		assert.True(t, s.Status.Pending)
		assert.False(t, s.Status.TerminalBad)
		assert.True(t, s.Status.Scheduling, "waiting for new replicas to be created and scheduled")
	})
	t.Run("a terminating replica with a ready worker does not let the install proceed", func(t *testing.T) {
		ms, icms := statusMS(false, "2"), &nvcav2beta1.ICMSRequest{}
		old := initCompletePod("utils-h1-a", now)
		old.OwnerReferences = servingReplica("x", now).OwnerReferences
		terminating(old)
		objs := append(ownedUtilsDeployment(), old)
		proceed, res, err := pathsReconciler(t, objs...).haUtilsInitState(context.Background(), ms, icms, objs[0].(*appsv1.Deployment))
		assert.False(t, proceed)
		require.NoError(t, err)
		assert.Positive(t, res.RequeueAfter, "the replacement is waited for from the deletion, bounded")

		// Control: the same replica, not terminating, lets the install proceed.
		live := initCompletePod("utils-h1-a", now)
		live.OwnerReferences = old.OwnerReferences
		objs = append(ownedUtilsDeployment(), live)
		proceed, _, err = pathsReconciler(t, objs...).haUtilsInitState(context.Background(), ms, icms, objs[0].(*appsv1.Deployment))
		require.NoError(t, err)
		assert.True(t, proceed)
	})
}

// ownedByNewReplicaSet moves a replica pod to a second ReplicaSet of the same Deployment, as in a rolling update.
func ownedByNewReplicaSet(p *corev1.Pod) *corev1.Pod {
	p.OwnerReferences = []metav1.OwnerReference{ctrlRef("ReplicaSet", "utils-h2", "status-rs2-uid")}
	return p
}

// TestHAStatusDuringARollingUpdate walks the maxSurge 0, maxUnavailable 1 sequence for two replicas. Pods of the old
// and the new ReplicaSet are both replicas of the instance, and at least one serves at every step.
func TestHAStatusDuringARollingUpdate(t *testing.T) {
	now := time.Now()
	newRS := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h2", Namespace: statusHANS, UID: "status-rs2-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", UtilsDeploymentName, "status-dep-uid")}}}
	base := append(ownedUtilsDeployment(), newRS)

	steps := []struct {
		name        string
		pods        []client.Object
		wantRunning bool
	}{
		{"one old replica is replaced: the other old one serves, the new one starts", []client.Object{
			servingReplica("utils-h1-a", now), terminating(servingReplica("utils-h1-b", now)), ownedByNewReplicaSet(startingReplica("utils-h2-c", now)),
		}, true},
		{"the new replica serves, the second old one is next", []client.Object{
			servingReplica("utils-h1-a", now), ownedByNewReplicaSet(servingReplica("utils-h2-c", now)),
		}, true},
		{"the second old replica terminates while its replacement starts: the new one serves", []client.Object{
			terminating(servingReplica("utils-h1-a", now)), ownedByNewReplicaSet(servingReplica("utils-h2-c", now)), ownedByNewReplicaSet(startingReplica("utils-h2-d", now)),
		}, true},
		{"done: both replicas are new and serve", []client.Object{
			ownedByNewReplicaSet(servingReplica("utils-h2-c", now)), ownedByNewReplicaSet(servingReplica("utils-h2-d", now)),
		}, true},
		{"a stalled update that leaves only terminating and starting pods is not running", []client.Object{
			terminating(servingReplica("utils-h1-a", now)), ownedByNewReplicaSet(startingReplica("utils-h2-c", now)),
		}, false},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			for _, byWorker := range []bool{true, false} {
				run := runStatus(t, statusMS(byWorker, "2"), now, append(append([]client.Object{}, base...), step.pods...)...)
				require.NoError(t, run.err, "byWorkerReadiness=%v", byWorker)
				if step.wantRunning {
					assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase, "byWorkerReadiness=%v", byWorker)
					continue
				}
				assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase, "byWorkerReadiness=%v", byWorker)
				// Evidence that NVCA evaluated the replicas and found none serving, not a phase it never set.
				if byWorker {
					c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
					require.NotNil(t, c)
					assert.Equal(t, metav1.ConditionFalse, c.Status)
				} else {
					c := cond(run.ms, v1alpha1.MiniServiceConditionObjectsHealthy)
					require.NotNil(t, c)
					assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason)
				}
			}
		})
	}
}

// staleReady marks a pod as on an unreachable node: the kubelet's last container status still says ready, and the node
// controller has set the pod Ready condition to false.
func staleReady(p *corev1.Pod, now time.Time) *corev1.Pod {
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == corev1.PodReady {
			p.Status.Conditions[i].Status = corev1.ConditionFalse
			p.Status.Conditions[i].LastTransitionTime = metav1.Time{Time: now.Add(-time.Minute)}
		}
	}
	return p
}

// TestReplicaOnAnUnreachableNodeDoesNotServe is the regression for a live node-loss test: the lost replica kept a ready
// container status for minutes and NVCA counted it as serving.
func TestReplicaOnAnUnreachableNodeDoesNotServe(t *testing.T) {
	now := time.Now()
	tc := (&nvcak8sutil.TimeConfig{}).Complete()
	statusesOf := func(pods ...*corev1.Pod) []ObjectStatus {
		out := make([]ObjectStatus, len(pods))
		for i, p := range pods {
			out[i] = getPodStatus(p, tc, time.Hour)
		}
		return out
	}
	t.Run("the lost replica does not count, the survivor serves", func(t *testing.T) {
		lost, alive := staleReady(servingReplica("utils-h1-a", now), now), servingReplica("utils-h1-b", now)
		s := summarizeUtilsReplicas(2, []*corev1.Pod{lost, alive}, statusesOf(lost, alive))
		assert.EqualValues(t, 1, s.Serving)
		assert.EqualValues(t, 1, s.Starting)
		assert.False(t, s.Status.TerminalBad)
	})
	t.Run("when every replica is on a lost node nothing is serving", func(t *testing.T) {
		a, b := staleReady(servingReplica("utils-h1-a", now), now), staleReady(servingReplica("utils-h1-b", now), now)
		s := summarizeUtilsReplicas(2, []*corev1.Pod{a, b}, statusesOf(a, b))
		assert.EqualValues(t, 0, s.Serving)
		assert.NotEqual(t, statusRunning, s.Status.Status)
	})
	t.Run("through status the instance is not running on a lost replica alone", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), staleReady(servingReplica("utils-h1-a", now), now), staleReady(servingReplica("utils-h1-b", now), now))
		run := runStatus(t, statusMS(false, "2"), now, objs...)
		require.NoError(t, run.err)
		assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
		c := cond(run.ms, v1alpha1.MiniServiceConditionObjectsHealthy)
		require.NotNil(t, c, "status evaluated the replicas")
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason)
	})
	t.Run("unknown or missing Ready condition with a stale ready container is not serving", func(t *testing.T) {
		unknown := servingReplica("utils-h1-a", now)
		for i := range unknown.Status.Conditions {
			if unknown.Status.Conditions[i].Type == corev1.PodReady {
				unknown.Status.Conditions[i].Status = corev1.ConditionUnknown
			}
		}
		missing := servingReplica("utils-h1-b", now)
		kept := missing.Status.Conditions[:0]
		for _, c := range missing.Status.Conditions {
			if c.Type != corev1.PodReady {
				kept = append(kept, c)
			}
		}
		missing.Status.Conditions = kept
		s := summarizeUtilsReplicas(2, []*corev1.Pod{unknown, missing}, statusesOf(unknown, missing))
		assert.EqualValues(t, 0, s.Serving)
		assert.False(t, nvcak8sutil.IsPodReady(unknown.Status))
		assert.False(t, nvcak8sutil.IsPodReady(missing.Status))
	})
	t.Run("a pod with the Ready condition true and a ready container serves", func(t *testing.T) {
		p := servingReplica("utils-h1-a", now)
		s := summarizeUtilsReplicas(2, []*corev1.Pod{p}, statusesOf(p))
		assert.EqualValues(t, 1, s.Serving)
	})
	t.Run("a not-ready sidecar keeps a ready worker serving in worker-readiness mode only", func(t *testing.T) {
		p := servingReplica("utils-h1-a", now)
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "byoo-otel-collector"})
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: "byoo-otel-collector"})
		for i := range p.Status.Conditions {
			if p.Status.Conditions[i].Type == corev1.PodReady || p.Status.Conditions[i].Type == corev1.ContainersReady {
				p.Status.Conditions[i].Status, p.Status.Conditions[i].Reason = corev1.ConditionFalse, "ContainersNotReady"
			}
		}
		assert.EqualValues(t, 1, summarizeUtilsReplicasFor(2, []*corev1.Pod{p}, statusesOf(p), true).Serving)
		assert.EqualValues(t, 0, summarizeUtilsReplicasFor(2, []*corev1.Pod{p}, statusesOf(p), false).Serving,
			"the aggressive mode needs every container ready, as for the bare utils pod")

		lost := staleReady(servingReplica("utils-h1-b", now), now)
		assert.EqualValues(t, 0, summarizeUtilsReplicasFor(2, []*corev1.Pod{lost}, statusesOf(lost), true).Serving,
			"a pod the node controller marked not ready does not serve in worker-readiness mode either")
	})
}

// unschedulableReplica is a replica pod that no node can take, created age ago.
func unschedulableReplica(name string, now time.Time, age time.Duration) *corev1.Pod {
	return replicaPod(name, now, func(p *corev1.Pod) {
		p.CreationTimestamp = metav1.NewTime(now.Add(-age))
		p.Status = corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
				LastTransitionTime: metav1.NewTime(now.Add(-age))}},
		}
	})
}

// TestAllReplicasUnschedulableFollowsTheLegacyTimeout pins the intended recovery rule for an instance with no replica
// that can run. A pod that cannot be scheduled is terminal only after the pod scheduling threshold (10 minutes by
// default, measured from the pod creation time), exactly as for the bare utils pod. After that every replica is terminal,
// the instance takes the existing failure path, and the existing 90 second backoff applies to terminal statuses. Before
// it the instance is waiting, not failing. A live run held both replicas unschedulable for 3 minutes without failure,
// which is this rule, not a missed 90 second policy.
func TestAllReplicasUnschedulableFollowsTheLegacyTimeout(t *testing.T) {
	now := time.Now()
	tc := (&nvcak8sutil.TimeConfig{}).Complete()
	threshold := tc.PodScheduledThreshold
	require.Equal(t, 10*time.Minute, threshold, "the documented default")

	for _, tt := range []struct {
		name         string
		age          time.Duration
		wantTerminal bool
	}{
		{"3 minutes, as in the live run", 3 * time.Minute, false},
		{"just under the threshold", threshold - time.Minute, false},
		{"past the threshold", threshold + time.Minute, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bare := unschedulableReplica("utils", now, tt.age)
			legacy := getPodStatus(bare, tc, threshold)
			assert.Equal(t, tt.wantTerminal, legacy.TerminalBad, "the bare utils pod")

			a, b := unschedulableReplica("utils-h1-a", now, tt.age), unschedulableReplica("utils-h1-b", now, tt.age)
			sts := []ObjectStatus{getPodStatus(a, tc, threshold), getPodStatus(b, tc, threshold)}
			s := summarizeUtilsReplicas(2, []*corev1.Pod{a, b}, sts)
			assert.Equal(t, tt.wantTerminal, s.Status.TerminalBad, "all replicas unschedulable must match the bare pod")
			assert.NotEqual(t, statusRunning, s.Status.Status)
			if !tt.wantTerminal {
				assert.True(t, s.Status.Scheduling)
			}
		})
	}
}

// A lost replica that is never replaced (for example a replacement that cannot authenticate) must be visible in the
// MiniService status, while the instance stays healthy on the survivor.
func TestHAStatusReportsMissingReplicas(t *testing.T) {
	now := time.Now()

	t.Run("one of two serving, replacement failing: degraded, still healthy", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now))
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		c := cond(run.ms, ConditionUtilsReplicasDegraded)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionTrue, c.Status)
		assert.Equal(t, "ReplicasMissing", c.Reason)
		assert.Contains(t, c.Message, "1 of 2 desired utils replicas serving")
		assert.Contains(t, c.Message, "failed 1")
		assert.Equal(t, metav1.ConditionTrue, cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy).Status)
		assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
	})

	t.Run("replacement pod never created: counted against desired, not against pods found", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now))
		run := runStatus(t, statusMS(false, "2"), now, objs...)
		require.NoError(t, run.err)
		c := cond(run.ms, ConditionUtilsReplicasDegraded)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionTrue, c.Status)
		assert.Contains(t, c.Message, "1 of 2 desired utils replicas serving")
	})

	t.Run("all desired serving and never degraded: no condition added", func(t *testing.T) {
		objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), servingReplica("utils-h1-b", now))
		run := runStatus(t, statusMS(true, "2"), now, objs...)
		require.NoError(t, run.err)
		assert.Nil(t, cond(run.ms, ConditionUtilsReplicasDegraded))
	})

	t.Run("recovered: condition set False", func(t *testing.T) {
		ms := statusMS(true, "2")
		meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
			Type: ConditionUtilsReplicasDegraded, Status: metav1.ConditionTrue, Reason: "ReplicasMissing",
		})
		objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), servingReplica("utils-h1-b", now))
		run := runStatus(t, ms, now, objs...)
		require.NoError(t, run.err)
		c := cond(run.ms, ConditionUtilsReplicasDegraded)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionFalse, c.Status)
		assert.Equal(t, "ReplicasServing", c.Reason)
	})
}

func TestUtilsDegradedTracker(t *testing.T) {
	var tr utilsDegradedTracker
	a := types.NamespacedName{Name: "a"}
	b := types.NamespacedName{Name: "b"}
	assert.Equal(t, 0, tr.forget(a, nil), "forgetting an unknown instance on the zero value is safe")

	prev, cur, n := tr.observe(a, utilsServingNone, false, nil)
	assert.Equal(t, [2]utilsReplicaHealth{utilsReplicasNotYetServing, utilsReplicasNotYetServing}, [2]utilsReplicaHealth{prev, cur})
	assert.Equal(t, 1, n, "a starting instance counts as degraded, as before")
	_, cur, _ = tr.observe(a, utilsServingSome, false, nil)
	assert.Equal(t, utilsReplicasStarting, cur, "one replica serving while the other starts is not a loss")
	_, cur, n = tr.observe(a, utilsServingAll, false, nil)
	assert.Equal(t, utilsReplicasAllServing, cur)
	assert.Equal(t, 0, n)
	prev, cur, n = tr.observe(a, utilsServingSome, false, nil)
	assert.Equal(t, [2]utilsReplicaHealth{utilsReplicasAllServing, utilsReplicasSomeLost}, [2]utilsReplicaHealth{prev, cur})
	assert.Equal(t, 1, n)
	_, cur, n = tr.observe(b, utilsServingNone, true, nil)
	assert.Equal(t, utilsReplicasAllLost, cur, "an instance that existed before NVCA started and serves nothing is lost")
	assert.Equal(t, 2, n)
	assert.Equal(t, 1, tr.forget(b, nil))
	assert.Equal(t, 0, tr.forget(a, nil))

	// The count is published while the lock is held, so the gauge gets the counts in the order they were computed.
	var published []int
	publish := func(n int) {
		if tr.mu.TryLock() {
			// Unlock first, so a failure here does not leave the tracker locked for the next call.
			tr.mu.Unlock()
			assert.Fail(t, "published outside the tracker lock")
		}
		published = append(published, n)
	}
	tr.observe(a, utilsServingNone, false, publish)
	tr.observe(b, utilsServingNone, false, publish)
	tr.forget(a, publish)
	assert.Equal(t, []int{1, 2, 1}, published)
}

func TestNextUtilsReplicaHealth(t *testing.T) {
	const (
		notYet   = utilsReplicasNotYetServing
		starting = utilsReplicasStarting
		all      = utilsReplicasAllServing
		some     = utilsReplicasSomeLost
		none     = utilsReplicasAllLost
	)
	for _, tt := range []struct {
		from     utilsReplicaHealth
		seen     utilsReplicaServing
		existing bool
		want     utilsReplicaHealth
	}{
		{notYet, utilsServingNone, false, notYet},
		{notYet, utilsServingSome, false, starting},
		{notYet, utilsServingAll, false, all},
		{starting, utilsServingSome, false, starting},
		{starting, utilsServingNone, false, none}, // 0 -> 1 -> 0: the one serving replica was lost
		{starting, utilsServingAll, false, all},
		{all, utilsServingSome, false, some},
		{all, utilsServingNone, false, none},
		{some, utilsServingNone, false, none},
		{none, utilsServingSome, false, some},
		{some, utilsServingAll, false, all},
		{notYet, utilsServingSome, true, some}, // NVCA restarted, existing instance with one serving replica
		{notYet, utilsServingNone, true, none},
		{notYet, utilsServingAll, true, all},
	} {
		assert.Equal(t, tt.want, nextUtilsReplicaHealth(tt.from, tt.seen, tt.existing), "%v seen %v existing %v", tt.from, tt.seen, tt.existing)
	}
}

func replicaEventReconciler() (*Reconciler, *v1alpha1.MiniService) {
	m := metrics.NewDefaultMetrics("test-nca-id", "test-cluster", "test-group", "test-version",
		metrics.WithRegisterer(prometheus.NewRegistry()))
	ms := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{Name: "ms", Namespace: "ns", Labels: map[string]string{
		nvcatypes.FunctionIDKey: "fn-1", nvcatypes.NCAIDKey: nvcatypes.MakeNCAIDLabelValue("nca-1"), nvcatypes.ICMSRequestIDKey: "req-1",
	}}, Spec: v1alpha1.MiniServiceSpec{Namespace: "sr-1"}}
	return &Reconciler{ControllerOptions: ControllerOptions{Metrics: m, ClusterID: "cluster-1"}}, ms
}

type replicaEventStep struct {
	serving int32
	level   logrus.Level
	msg     string
}

func runReplicaEventSteps(t *testing.T, existing bool, steps []replicaEventStep) {
	t.Helper()
	// A plain context, as the manager gives Reconcile: no logrus entry in it. The logger comes from the reconciler.
	logCtx, hook := core.WithTestingLogger(context.Background())
	ctx := context.Background()
	r, ms := replicaEventReconciler()
	r.replicaEventLog = core.GetLogger(logCtx)
	for i, st := range steps {
		hook.Reset()
		r.recordUtilsReplicaHealth(ctx, ms, utilsReplicasSummary{Desired: 2, Serving: st.serving}, existing)
		if st.msg == "" {
			assert.Empty(t, hook.AllEntries(), "step %d", i)
			continue
		}
		require.Len(t, hook.AllEntries(), 1, "step %d", i)
		e := hook.LastEntry()
		assert.Equal(t, st.level, e.Level, "step %d", i)
		assert.Contains(t, e.Message, st.msg, "step %d", i)
		assert.Equal(t, "fn-1", e.Data["function_id"])
		assert.Equal(t, "nca-1", e.Data["nca_id"])
		assert.Equal(t, "req-1", e.Data["request_id"])
		assert.Equal(t, "sr-1", e.Data["instance_namespace"])
		assert.Equal(t, "cluster-1", e.Data["cluster_id"])
	}
}

// Replica events are logged once per change, one lost at warn, all lost at error, recovered at info.
func TestUtilsReplicaEventLogs(t *testing.T) {
	t.Run("new instance: start, losses and recovery", func(t *testing.T) {
		runReplicaEventSteps(t, false, []replicaEventStep{
			{0, 0, ""}, // starting
			{1, 0, ""}, // starting
			{2, 0, ""}, // first time all serving: nothing to report
			{2, 0, ""},
			{1, logrus.WarnLevel, "Utils replica lost"},
			{1, 0, ""}, // no repeat on the next pass
			{0, logrus.ErrorLevel, "All utils replicas lost"},
			{0, 0, ""},
			{1, logrus.WarnLevel, "Utils replica serving again"}, // a recovery step, not a loss
			{2, logrus.InfoLevel, "All utils replicas serving again"},
			{2, 0, ""},
		})
	})
	t.Run("new instance 0 -> 1 -> 0: the only serving replica is lost before the other started", func(t *testing.T) {
		runReplicaEventSteps(t, false, []replicaEventStep{
			{0, 0, ""},
			{1, 0, ""},
			{0, logrus.ErrorLevel, "All utils replicas lost"},
			{0, 0, ""},
			{2, logrus.InfoLevel, "All utils replicas serving again"},
		})
	})
	t.Run("NVCA restart, existing instance with one serving replica", func(t *testing.T) {
		runReplicaEventSteps(t, true, []replicaEventStep{
			{1, logrus.WarnLevel, "Utils replica lost"},
			{1, 0, ""},
			{0, logrus.ErrorLevel, "All utils replicas lost"},
			{2, logrus.InfoLevel, "All utils replicas serving again"},
		})
	})
	t.Run("NVCA restart, existing instance with all replicas serving", func(t *testing.T) {
		runReplicaEventSteps(t, true, []replicaEventStep{
			{2, 0, ""},
			{1, logrus.WarnLevel, "Utils replica lost"},
		})
	})
}

// Without the agent logger the events still reach the controller-runtime logger of the reconcile context.
func TestUtilsReplicaEventLogsFallBackToTheContextLogger(t *testing.T) {
	var lines []string
	ctx := logf.IntoContext(context.Background(), funcr.New(func(prefix, args string) {
		lines = append(lines, args)
	}, funcr.Options{}))
	r, ms := replicaEventReconciler()
	for _, serving := range []int32{2, 2, 1, 0, 2} {
		r.recordUtilsReplicaHealth(ctx, ms, utilsReplicasSummary{Desired: 2, Serving: serving}, false)
	}
	require.Len(t, lines, 3)
	assert.Contains(t, lines[0], `"msg"="Utils replica lost`)
	assert.Contains(t, lines[0], `"severity"="warning"`)
	assert.Contains(t, lines[1], `"msg"="All utils replicas lost`)
	assert.Contains(t, lines[1], `"error"=null`)
	assert.Contains(t, lines[2], `"msg"="All utils replicas serving again"`)
	assert.Contains(t, lines[2], `"instance_namespace"="sr-1"`)
}

func TestServedBeforeNVCAStart(t *testing.T) {
	prev := nvcaProcessStart
	t.Cleanup(func() { nvcaProcessStart = prev })
	nvcaProcessStart = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	dep := func(created time.Time) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: created}}}
	}
	running := &v1alpha1.MiniService{Status: v1alpha1.MiniServiceStatus{Phase: v1alpha1.MiniServiceRunning}}
	starting := &v1alpha1.MiniService{Status: v1alpha1.MiniServiceStatus{Phase: v1alpha1.MiniServiceStarting}}
	assert.True(t, servedBeforeNVCAStart(running, dep(nvcaProcessStart.Add(-time.Hour))))
	assert.False(t, servedBeforeNVCAStart(starting, dep(nvcaProcessStart.Add(-time.Hour))),
		"an instance that never served stays quiet after an NVCA restart")
	assert.False(t, servedBeforeNVCAStart(running, dep(nvcaProcessStart.Add(time.Second))))
	assert.False(t, servedBeforeNVCAStart(running, nil))
}

// A recorded HA instance whose Deployment is gone must not keep a stale healthy degraded signal, in both status modes.
func TestHAStatusDeploymentMissing(t *testing.T) {
	now := time.Now()
	for _, byWorkerReadiness := range []bool{true, false} {
		t.Run(fmt.Sprintf("worker readiness mode %v", byWorkerReadiness), func(t *testing.T) {
			ms := statusMS(byWorkerReadiness, "2")
			meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{
				Type: ConditionUtilsReplicasDegraded, Status: metav1.ConditionFalse, Reason: "ReplicasServing",
			})
			run := runStatus(t, ms, now)
			c := cond(run.ms, ConditionUtilsReplicasDegraded)
			require.NotNil(t, c)
			assert.Equal(t, metav1.ConditionTrue, c.Status)
			assert.Equal(t, "DeploymentMissing", c.Reason)
			assert.Contains(t, c.Message, "0 of 2 desired utils replicas serving")
		})
		t.Run(fmt.Sprintf("a ready chart pod named utils does not stand in, worker readiness mode %v", byWorkerReadiness), func(t *testing.T) {
			chartPod := servingReplica(common.UtilsPodName, now)
			chartPod.OwnerReferences = nil
			run := runStatus(t, statusMS(byWorkerReadiness, "2"), now, chartPod)
			require.Error(t, run.err)
			assert.True(t, isTerminalErr(run.err), "the recorded HA instance has no utils infrastructure")
			if byWorkerReadiness {
				assert.Equal(t, "WorkerNotFound", cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy).Reason)
			} else {
				c := cond(run.ms, v1alpha1.MiniServiceConditionObjectsHealthy)
				assert.Equal(t, metav1.ConditionFalse, c.Status)
				assert.Equal(t, v1alpha1.MiniServiceStatusReasonObjectsFailed, c.Reason)
			}
			assert.Equal(t, "DeploymentMissing", cond(run.ms, ConditionUtilsReplicasDegraded).Reason)
		})
	}
}

// The degraded-instances gauge counts a recorded HA instance whose Deployment is missing, and drops it once the
// MiniService is deleted (Reconcile sees NotFound).
// TestHADeploymentMissingAfterAnNVCARestartLogsTheLoss checks that a fresh NVCA process reports a recorded HA instance
// whose utils Deployment is gone as a loss when the instance served before, and stays quiet when it never did.
func TestHADeploymentMissingAfterAnNVCARestartLogsTheLoss(t *testing.T) {
	for phase, want := range map[v1alpha1.MiniServicePhase]string{
		v1alpha1.MiniServiceRunning:  "All utils replicas lost",
		v1alpha1.MiniServiceStarting: "",
	} {
		t.Run(string(phase), func(t *testing.T) {
			logCtx, hook := core.WithTestingLogger(context.Background())
			ms := statusMS(true, "2")
			ms.Status.Phase = phase
			r, ctx, icmsReq := statusReconciler(t, ms, time.Now(), nil)
			r.replicaEventLog = core.GetLogger(logCtx)
			_, _ = r.doStatus(ctx, ms, icmsReq)
			degraded := cond(ms, ConditionUtilsReplicasDegraded)
			require.NotNil(t, degraded, "the replica health path ran")
			assert.Equal(t, "DeploymentMissing", degraded.Reason)
			if want == "" {
				assert.Empty(t, hook.AllEntries(), "an instance that never served stays quiet")
				return
			}
			require.Len(t, hook.AllEntries(), 1)
			assert.Equal(t, logrus.ErrorLevel, hook.LastEntry().Level)
			assert.Contains(t, hook.LastEntry().Message, want)
		})
	}
}

func TestHADeploymentMissingGauge(t *testing.T) {
	now := time.Now()
	reg := prometheus.NewRegistry()
	m := metrics.NewDefaultMetrics("test-nca-id", "test-cluster", "test-group", "test-version",
		metrics.WithRegisterer(reg))
	// Gather reads the series without creating it, as WithLabelValues would.
	gathered := func() []*promdto.Metric {
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() == metrics.UtilsReplicasDegradedInstancesMetricName {
				return f.GetMetric()
			}
		}
		return nil
	}
	wantLabels := map[string]string{
		metrics.NCAIDLabel:        "test-nca-id",
		metrics.ClusterNameLabel:  "test-cluster",
		metrics.ClusterGroupLabel: "test-group",
		metrics.VersionLabel:      "test-version",
	}
	labelsOf := func(series *promdto.Metric) map[string]string {
		out := map[string]string{}
		for _, l := range series.GetLabel() {
			out[l.GetName()] = l.GetValue()
		}
		return out
	}
	initial := gathered()
	require.Len(t, initial, 1, "the series exists before any instance is counted")
	require.Equal(t, wantLabels, labelsOf(initial[0]), "the default label set")
	require.Equal(t, 0.0, initial[0].GetGauge().GetValue(), "initialized to zero")
	gauge := func() float64 {
		series := gathered()
		require.Len(t, series, 1, "the series stays registered")
		require.Equal(t, wantLabels, labelsOf(series[0]), "the default label set")
		return series[0].GetGauge().GetValue()
	}

	ms := statusMS(true, "2")
	r, ctx, icmsReq := statusReconciler(t, ms, now, m)
	_, _ = r.doStatus(ctx, ms, icmsReq)
	assert.Equal(t, 1.0, gauge(), "missing Deployment counts as degraded")
	_, _ = r.doStatus(ctx, ms, icmsReq)
	assert.Equal(t, 1.0, gauge(), "the same instance counts once")

	// The MiniService is not in the fake client, so Reconcile takes the deleted path and forgets the instance.
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(ms)})
	require.NoError(t, err)
	assert.Equal(t, 0.0, gauge(), "deleted MiniService no longer counted")
}

func TestUtilsReplicaLogFieldsUseTheRawNCAID(t *testing.T) {
	ms := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{
		Labels:      map[string]string{nvcatypes.NCAIDKey: nvcatypes.MakeNCAIDLabelValue("abc")},
		Annotations: map[string]string{nvcatypes.NCAIDKey: "abc"},
	}}
	assert.Equal(t, "abc", utilsReplicaLogFields(ms, utilsReplicasSummary{}, "")["nca_id"])

	ms.Annotations = nil
	assert.Equal(t, "abc", utilsReplicaLogFields(ms, utilsReplicasSummary{}, "")["nca_id"], "label fallback drops the label wrapper")
}

func TestHAStatusRunningInstanceThatLostEveryReplica(t *testing.T) {
	now := time.Now()
	running := func() *v1alpha1.MiniService {
		ms := statusMS(true, "2")
		ms.Status.Phase = v1alpha1.MiniServiceRunning
		ms.Status.Conditions = append(ms.Status.Conditions, metav1.Condition{
			Type: v1alpha1.MiniServiceConditionWorkersHealthy, Status: metav1.ConditionTrue, Reason: "WorkersReady",
			LastTransitionTime: metav1.NewTime(now.Add(-time.Hour)),
		})
		return ms
	}
	unscheduled := func(name string) *corev1.Pod {
		return replicaPod(name, now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}
		})
	}
	for name, objs := range map[string][]client.Object{
		"no pods":                 ownedUtilsDeployment(),
		"unscheduled replacement": append(ownedUtilsDeployment(), unscheduled("utils-h1-c"), unscheduled("utils-h1-d")),
	} {
		t.Run(name, func(t *testing.T) {
			run := runStatus(t, running(), now, objs...)
			require.NoError(t, run.err)
			c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
			require.NotNil(t, c)
			assert.Equal(t, metav1.ConditionFalse, c.Status, "no replica serves")
			assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason)
			assert.Positive(t, run.res.RequeueAfter, "the next pass must run without a pod event")
			// runStatus mutates the same MiniService in place, so keep a value copy of the first transition time.
			firstLTT := c.LastTransitionTime.Time

			// Second pass: WorkersHealthy is False now; the instance keeps requeueing.
			secondPass := time.Minute
			second := runStatus(t, run.ms, now.Add(secondPass), objs...)
			require.NoError(t, second.err)
			assert.Positive(t, second.res.RequeueAfter, "still waiting for a replica")
			c = cond(second.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
			assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason)
			assert.True(t, c.LastTransitionTime.Time.Equal(firstLTT), "the second pass must not restart the timeout")

			// After MaxRunningTimeout from the first transition without a serving replica the instance fails. A reset on
			// the second pass is caught by the equality check above: the condition is stamped with the wall clock, so a
			// reset would not move the deadline far enough for this probe to tell.
			late := firstLTT.Add((&nvcak8sutil.TimeConfig{}).Complete().MaxRunningTimeout + secondPass/2)
			timedOut := runStatus(t, second.ms, late, objs...)
			require.Error(t, timedOut.err)
			assert.True(t, errors.Is(timedOut.err, reconcile.TerminalError(nil)), "terminal after the timeout")
			assert.Equal(t, v1alpha1.MiniServiceStatusReasonPendingTimeout,
				cond(timedOut.ms, v1alpha1.MiniServiceConditionWorkersHealthy).Reason)
		})
	}
	t.Run("a fresh install with a replica without container statuses keeps waiting for pod events", func(t *testing.T) {
		noStatuses := replicaPod("utils-h1-a", now, func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending })
		run := runStatus(t, statusMS(true, "2"), now, append(ownedUtilsDeployment(), noStatuses)...)
		require.NoError(t, run.err)
		assert.Nil(t, cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy), "as for a bare utils pod without container statuses")
		assert.Equal(t, reconcile.Result{}, run.res, "the next pass runs on a pod event, not a requeue")
	})
	t.Run("a fresh install that lost every replica requeues", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, ownedUtilsDeployment()...)
		require.NoError(t, run.err)
		c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
		require.NotNil(t, c, "no pod event may follow")
		assert.Equal(t, v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness, c.Reason)
		assert.Positive(t, run.res.RequeueAfter)
	})
}

// TestHAStatusLeaderWriteErrorStillWritesShares checks that a failed metering grant write on the MiniService does not
// hold back the replicas' concurrency shares, and that the grant error still surfaces.
func TestHAStatusLeaderWriteErrorStillWritesShares(t *testing.T) {
	now := time.Now()
	objs := ownedUtilsDeployment()
	objs[0].SetAnnotations(map[string]string{utilsTotalConcurrencyAnnotation: "4"})
	ms := statusMS(true, "2")
	r, ctx, icmsReq := statusReconciler(t, ms, now, nil,
		append(objs, ms, servingReplica("utils-h1-a", now), servingReplica("utils-h1-b", now))...)
	ms.ResourceVersion = storedMS(t, r.Client, ms).ResourceVersion // the grant write is checked against it
	grantWrites := 0
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*v1alpha1.MiniService); ok {
				grantWrites++
				return apierrors.NewForbidden(schema.GroupResource{Resource: "miniservices"}, obj.GetName(), nil)
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	_, err := r.doStatus(ctx, ms, icmsReq)
	require.Positive(t, grantWrites, "the grant write was attempted")
	require.Error(t, err)
	assert.True(t, apierrors.IsForbidden(err))
	for _, name := range []string{"utils-h1-a", "utils-h1-b"} {
		p := &corev1.Pod{}
		require.NoError(t, r.Client.Get(ctx, client.ObjectKey{Namespace: statusHANS, Name: name}, p))
		assert.Equal(t, "2", p.Annotations[UtilsConcurrencyShareAnnotation], "pod %s gets its share", name)
	}
}

// TestUtilsHAWriteError checks which error utilsHAWriteError reports for the leader and share writes: none when both
// succeed, the failed one when one fails, the non-transient one when the other is transient, and both otherwise.
func TestUtilsHAWriteError(t *testing.T) {
	transient := apierrors.NewServiceUnavailable("try again")
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "p", nil)
	other := errors.New("bad share")
	for name, tc := range map[string]struct {
		leaderErr, shareErr error
		want                []error
	}{
		"both writes succeed":                   {},
		"leader write fails":                    {leaderErr: forbidden, want: []error{forbidden}},
		"share write fails":                     {shareErr: forbidden, want: []error{forbidden}},
		"transient leader, non-transient share": {leaderErr: transient, shareErr: forbidden, want: []error{forbidden}},
		"non-transient leader, transient share": {leaderErr: forbidden, shareErr: transient, want: []error{forbidden}},
		"both non-transient":                    {leaderErr: forbidden, shareErr: other, want: []error{forbidden, other}},
	} {
		t.Run(name, func(t *testing.T) {
			err := utilsHAWriteError(tc.leaderErr, tc.shareErr)
			switch len(tc.want) {
			case 0:
				assert.NoError(t, err)
			case 1:
				assert.Same(t, tc.want[0], err)
			default:
				for _, w := range tc.want {
					assert.ErrorIs(t, err, w)
				}
			}
		})
	}
}

// TestHAStatusMarkWriteErrors checks that a failed copy of the metering grant to the pod is classified like any other
// API error: a transient failure requeues silently, a non-transient one surfaces.
func TestHAStatusMarkWriteErrors(t *testing.T) {
	now := time.Now()
	for name, tc := range map[string]struct {
		err         error
		wantErr     bool
		wantRequeue bool
	}{
		"service unavailable": {err: apierrors.NewServiceUnavailable("try again"), wantRequeue: true},
		"forbidden":           {err: apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "utils-h1-a", nil), wantErr: true},
	} {
		for _, byWorker := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, byWorkerReadiness=%v", name, byWorker), func(t *testing.T) {
				ms := statusMS(byWorker, "2")
				r, ctx, icmsReq := statusReconciler(t, ms, now, nil,
					append(ownedUtilsDeployment(), ms, servingReplica("utils-h1-a", now))...)
				ms.ResourceVersion = storedMS(t, r.Client, ms).ResourceVersion // the grant is recorded first
				podWrites := 0
				r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
						opts ...client.PatchOption) error {
						if _, ok := obj.(*corev1.Pod); ok {
							podWrites++
							return tc.err
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
				})
				res, err := r.doStatus(ctx, ms, icmsReq)
				require.Positive(t, podWrites, "the mark write was attempted")
				degraded := cond(ms, ConditionUtilsReplicasDegraded)
				if assert.NotNil(t, degraded, "the observed health is published although the mark write failed") {
					assert.Equal(t, metav1.ConditionTrue, degraded.Status, "1 of 2 serving")
				}
				if byWorker {
					if healthy := cond(ms, v1alpha1.MiniServiceConditionWorkersHealthy); assert.NotNil(t, healthy,
						"worker health is published although the mark write failed") {
						assert.Equal(t, metav1.ConditionTrue, healthy.Status, "a replica serves")
					}
				} else if objects := cond(ms, v1alpha1.MiniServiceConditionObjectsHealthy); assert.NotNil(t, objects,
					"object health is published although the mark write failed") {
					assert.Equal(t, metav1.ConditionTrue, objects.Status, "a replica serves")
				}
				if tc.wantErr {
					require.Error(t, err)
					assert.True(t, apierrors.IsForbidden(err))
					return
				}
				require.NoError(t, err, "a transient write is retried without an error")
				assert.True(t, res.Requeue)
			})
		}
	}
}
