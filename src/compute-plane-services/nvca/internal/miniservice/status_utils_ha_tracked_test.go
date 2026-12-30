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
	"fmt"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	nvcak8sutil "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
)

// TestHAStatusShareWriteErrorKeepsTheReplicaOutcome checks that a failing concurrency share write does not skip the
// status outcome of the replica summary when no replica serves: all failed stays terminal, all starting stays waiting
// with the worker health updated, and the write error still surfaces.
func TestHAStatusShareWriteErrorKeepsTheReplicaOutcome(t *testing.T) {
	now := time.Now()
	for _, byWorker := range []bool{true, false} {
		for name, pods := range map[string][]client.Object{
			"all failed":   {failingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now)},
			"all starting": {startingReplica("utils-h1-a", now), startingReplica("utils-h1-b", now)},
		} {
			t.Run(fmt.Sprintf("%s, byWorkerReadiness=%v", name, byWorker), func(t *testing.T) {
				objs := ownedUtilsDeployment()
				objs[0].SetAnnotations(map[string]string{utilsTotalConcurrencyAnnotation: "4"})
				ms := statusMS(byWorker, "2")
				r, ctx, icmsReq := statusReconciler(t, ms, now, nil, append(objs, pods...)...)
				podWrites := 0
				r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
						opts ...client.PatchOption) error {
						if _, ok := obj.(*corev1.Pod); ok {
							podWrites++
							return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), nil)
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
				})
				_, err := r.doStatus(ctx, ms, icmsReq)
				require.Positive(t, podWrites, "the share write was attempted")
				require.Error(t, err)
				if name == "all failed" {
					assert.True(t, isTerminalErr(err), "the terminal outcome of the summary wins over the write error")
					if byWorker {
						assert.Equal(t, "WorkerTerminalBadState",
							cond(ms, v1alpha1.MiniServiceConditionWorkersHealthy).Reason)
					} else {
						assert.Equal(t, v1alpha1.MiniServiceStatusReasonDegradedWorker,
							cond(ms, v1alpha1.MiniServiceConditionObjectsHealthy).Reason)
					}
					return
				}
				assert.True(t, apierrors.IsForbidden(err), "the write error surfaces")
				assertHAWaiting(t, ms, byWorker)
			})
		}
	}
}

// sidecarNotReadyOn is a serving replica on node whose sidecar is not ready: the kubelet set Ready False with reason
// ContainersNotReady, then the node may have become unreachable.
func sidecarNotReadyOn(name, node string, now time.Time) *corev1.Pod {
	p := servingReplica(name, now)
	p.Spec.NodeName = node
	p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "byoo-otel-collector"})
	p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: "byoo-otel-collector"})
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == corev1.PodReady || p.Status.Conditions[i].Type == corev1.ContainersReady {
			p.Status.Conditions[i].Status, p.Status.Conditions[i].Reason = corev1.ConditionFalse, "ContainersNotReady"
		}
	}
	return p
}

func nodeWithReady(name string, ready corev1.ConditionStatus) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}}}
}

// TestSidecarNotReadyBeforeNodeLossDoesNotServe: the sidecar of a replica was not ready before its node became
// unreachable, so the pod keeps the kubelet reason ContainersNotReady and a stale ready worker. The node decides.
func TestSidecarNotReadyBeforeNodeLossDoesNotServe(t *testing.T) {
	now := time.Now()
	for name, tc := range map[string]struct {
		node        client.Object
		wantServing bool
	}{
		"node unreachable (Ready Unknown)": {node: nodeWithReady("node-a", corev1.ConditionUnknown)},
		"node not ready":                   {node: nodeWithReady("node-a", corev1.ConditionFalse)},
		"node gone":                        {},
		"node reachable":                   {node: nodeWithReady("node-a", corev1.ConditionTrue), wantServing: true},
	} {
		t.Run(name, func(t *testing.T) {
			objs := append(ownedUtilsDeployment(), sidecarNotReadyOn("utils-h1-a", "node-a", now))
			if tc.node != nil {
				objs = append(objs, tc.node)
			}
			ms := statusMS(true, "2")
			ms.Status.Phase = v1alpha1.MiniServiceStarting
			run := runStatus(t, ms, now, objs...)
			require.NoError(t, run.err)
			c := cond(run.ms, v1alpha1.MiniServiceConditionWorkersHealthy)
			require.NotNil(t, c)
			if tc.wantServing {
				assert.Equal(t, metav1.ConditionTrue, c.Status, "a reachable replica with a ready worker serves")
				assert.Equal(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
				return
			}
			assert.Equal(t, metav1.ConditionFalse, c.Status, "the stale worker status on a lost node does not serve")
			assert.NotEqual(t, v1alpha1.MiniServiceRunning, run.ms.Status.Phase)
		})
	}
	t.Run("the listed pod is not changed in place", func(t *testing.T) {
		p := sidecarNotReadyOn("utils-h1-a", "node-a", now)
		r, ctx, _ := statusReconciler(t, statusMS(true, "2"), now, nil,
			nodeWithReady("node-a", corev1.ConditionUnknown))
		out, err := r.withoutUnreachableSidecarException(ctx, []*corev1.Pod{p})
		require.NoError(t, err)
		assert.False(t, replicaServes(out[0], true))
		assert.True(t, replicaServes(p, true), "the input pod keeps its conditions")
	})
	t.Run("a node read error is returned", func(t *testing.T) {
		ms := statusMS(true, "2")
		r, ctx, icmsReq := statusReconciler(t, ms, now, nil,
			append(ownedUtilsDeployment(), sidecarNotReadyOn("utils-h1-a", "node-a", now))...)
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Node); ok {
					return apierrors.NewServiceUnavailable("try again")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		res, err := r.doStatus(ctx, ms, icmsReq)
		require.NoError(t, err, "a transient read requeues silently")
		assert.True(t, res.Requeue)
	})
}

// TestUtilsReplicaLossAfterAnNVCARestartDuringAnUpdate: a workload update moves a running instance to Installing and
// then Installed. An NVCA restart in either phase still logs a replica loss, while an instance that never served stays
// quiet during its startup.
func TestUtilsReplicaLossAfterAnNVCARestartDuringAnUpdate(t *testing.T) {
	now := time.Now()
	prev := nvcaProcessStart
	t.Cleanup(func() { nvcaProcessStart = prev })
	nvcaProcessStart = now.Add(time.Hour)

	// pass runs one health pass on a fresh Reconciler (a restarted NVCA) and returns the replica event log entries and
	// the error of the status pass (nil while Installing).
	pass := func(t *testing.T, ms *v1alpha1.MiniService, objs ...client.Object) ([]*logrus.Entry, error) {
		t.Helper()
		logCtx, hook := core.WithTestingLogger(context.Background())
		r, ctx, icmsReq := statusReconciler(t, ms, now, nil, objs...)
		r.replicaEventLog = core.GetLogger(logCtx)
		var err error
		if ms.Status.Phase == v1alpha1.MiniServiceInstalling {
			// The status path does not run while Installing; a rejected update refreshes the replica health.
			_, verr := r.haUtilsView(ctx, ms, icmsReq, true)
			require.NoError(t, verr)
		} else {
			_, err = r.doStatus(ctx, ms, icmsReq)
		}
		return hook.AllEntries(), err
	}
	lost := append(ownedUtilsDeployment(), startingReplica("utils-h1-a", now), startingReplica("utils-h1-b", now))

	for _, phase := range []v1alpha1.MiniServicePhase{v1alpha1.MiniServiceInstalling, v1alpha1.MiniServiceInstalled} {
		t.Run(string(phase)+", served before the update", func(t *testing.T) {
			ms := statusMS(true, "2")
			ms.Status.Phase = v1alpha1.MiniServiceStarting
			served := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now),
				servingReplica("utils-h1-b", now))
			entries, err := pass(t, ms, served...)
			require.NoError(t, err)
			require.Empty(t, entries, "the first serving is not an event")
			require.NotNil(t, cond(ms, ConditionUtilsReplicasServed), "the serving is recorded")

			ms.Status.Phase = phase // the workload update
			entries, err = pass(t, ms, lost...)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			assert.Equal(t, logrus.ErrorLevel, entries[0].Level)
			assert.Contains(t, entries[0].Message, "All utils replicas lost")
		})
		t.Run(string(phase)+", never served", func(t *testing.T) {
			ms := statusMS(true, "2")
			ms.Status.Phase = phase
			entries, err := pass(t, ms, lost...)
			require.NoError(t, err, "a startup pass of an instance that never served is not an error")
			assert.Empty(t, entries, "an instance that never served stays quiet after an NVCA restart")
			assert.Nil(t, cond(ms, ConditionUtilsReplicasServed))
		})
	}
	t.Run("a saved Running phase still counts as served", func(t *testing.T) {
		ms := statusMS(true, "2")
		ms.Status.Phase = v1alpha1.MiniServiceRunning
		entries, err := pass(t, ms, lost...)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		assert.Contains(t, entries[0].Message, "All utils replicas lost")
		assert.NotNil(t, cond(ms, ConditionUtilsReplicasServed), "the evidence is kept for a later update")
	})
}

// TestFailedReplicaBelowDesiredIsNotTerminal: replica A failed and replica B was removed; the replacement is not in the
// cache yet. The set waits for it instead of failing the instance, bounded by MaxRunningTimeout.
func TestFailedReplicaBelowDesiredIsNotTerminal(t *testing.T) {
	now := time.Now()
	tc := (&nvcak8sutil.TimeConfig{}).Complete()
	t.Run("summary", func(t *testing.T) {
		a := failingReplica("a", now)
		for _, byWorker := range []bool{true, false} {
			s := summarizeUtilsReplicasFor(2, []*corev1.Pod{a}, []ObjectStatus{getPodStatus(a, tc, time.Hour)},
				byWorker)
			assert.False(t, s.Status.TerminalBad, "byWorkerReadiness=%v: a replacement may still come up", byWorker)
			assert.True(t, s.Status.Pending, "byWorkerReadiness=%v", byWorker)
			assert.EqualValues(t, 1, s.Failed)
		}
		b := failingReplica("b", now)
		s := summarizeUtilsReplicas(2, []*corev1.Pod{a, b},
			[]ObjectStatus{getPodStatus(a, tc, time.Hour), getPodStatus(b, tc, time.Hour)})
		assert.True(t, s.Status.TerminalBad, "every desired replica failed")
	})
	for _, byWorker := range []bool{true, false} {
		t.Run(fmt.Sprintf("status, byWorkerReadiness=%v", byWorker), func(t *testing.T) {
			objs := append(ownedUtilsDeployment(), failingReplica("utils-h1-a", now))
			run := runStatus(t, statusMS(byWorker, "2"), now, objs...)
			require.NoError(t, run.err)
			assertHAWaiting(t, run.ms, byWorker)

			condType := v1alpha1.MiniServiceConditionObjectsHealthy
			if byWorker {
				condType = v1alpha1.MiniServiceConditionWorkersHealthy
			}
			cond(run.ms, condType).LastTransitionTime = metav1.NewTime(now)
			later := runStatus(t, run.ms, now.Add(tc.MaxRunningTimeout+time.Second), objs...)
			require.Error(t, later.err, "the wait is bounded")
			assert.True(t, isTerminalErr(later.err))
			assert.Equal(t, v1alpha1.MiniServiceStatusReasonPendingTimeout, cond(later.ms, condType).Reason)
		})
	}
}

// TestNextInitDeadlineCoversAScheduledPendingPodWithInitComplete: getPodStatus fails a scheduled Pending pod at its
// launch deadlines also after its init containers completed, so the requeue must cover it.
func TestNextInitDeadlineCoversAScheduledPendingPodWithInitComplete(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	cfg := (&nvcak8sutil.TimeConfig{}).Complete()
	initDonePending := func(name string) *corev1.Pod {
		return replicaPod(name, now, func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status = corev1.PodStatus{Phase: corev1.PodPending,
				StartTime: ptr.To(metav1.NewTime(now.Add(-30 * time.Second))),
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
					{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				}}
		})
	}
	t.Run("deadline", func(t *testing.T) {
		wait, ok := nextInitDeadline([]*corev1.Pod{initDonePending("a")}, cfg, now)
		require.True(t, ok)
		assert.Equal(t, cfg.MaxImagePullErrorThreshold-30*time.Second+podSchedulingRequeueSlack, wait)
	})
	t.Run("a running pod has no launch deadline", func(t *testing.T) {
		p := initDonePending("a")
		p.Status.Phase = corev1.PodRunning
		_, ok := nextInitDeadline([]*corev1.Pod{p}, cfg, now)
		assert.False(t, ok)
	})
	t.Run("status requeues at the deadline without a pod event", func(t *testing.T) {
		run := runStatus(t, statusMS(true, "2"), now, append(ownedUtilsDeployment(), initDonePending("utils-h1-a"))...)
		require.NoError(t, run.err)
		assert.Equal(t, cfg.MaxImagePullErrorThreshold-30*time.Second+podSchedulingRequeueSlack, run.res.RequeueAfter)
	})
	t.Run("status requeues at the deadline also when worker health was reported before", func(t *testing.T) {
		// The condition makes the status count as present, so the not-ready path decides the requeue.
		ms := statusMS(true, "2")
		meta.SetStatusCondition(&ms.Status.Conditions, metav1.Condition{Type: v1alpha1.MiniServiceConditionWorkersHealthy,
			Status: metav1.ConditionFalse, Reason: v1alpha1.MiniServiceStatusReasonWaitingObjectReadiness})
		run := runStatus(t, ms, now, append(ownedUtilsDeployment(), initDonePending("utils-h1-a"))...)
		require.NoError(t, run.err)
		assert.Equal(t, cfg.MaxImagePullErrorThreshold-30*time.Second+podSchedulingRequeueSlack, run.res.RequeueAfter)
	})
}
