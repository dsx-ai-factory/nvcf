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
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
)

// trackedGate holds the fixtures of the init gate tests in this file: an HA instance, its owned utils Deployment and
// ReplicaSet, and a fixed clock at whole seconds (the fake client keeps timestamps at second precision).
type trackedGate struct {
	ms      *v1alpha1.MiniService
	rs      *appsv1.ReplicaSet
	now     time.Time
	timeout time.Duration
}

func newTrackedGate() trackedGate {
	cfg := (&k8sutil.TimeConfig{}).Complete()
	ms := haMS()
	return trackedGate{
		ms: ms,
		rs: &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: haNS, UID: "rs-uid",
			OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", UtilsDeploymentName, "dep-uid")}}},
		now:     time.Now().Truncate(time.Second),
		timeout: getPodSchedulingTimeout(context.Background(), &nvcav2beta1.ICMSRequest{}, cfg),
	}
}

// deployment is the instance's two-replica utils Deployment, created at created.
func (g trackedGate) deployment(created time.Time) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
			CreationTimestamp: metav1.NewTime(created),
			OwnerReferences:   []metav1.OwnerReference{ctrlRef("MiniService", g.ms.Name, g.ms.UID)}},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))},
	}
}

// withStoredDeadline stores a replacement deadline on d as an earlier pass would.
func withStoredDeadline(d *appsv1.Deployment, until time.Time) *appsv1.Deployment {
	d.Annotations = map[string]string{replicaWaitUntilAnnotation: until.UTC().Format(time.RFC3339Nano)}
	return d
}

func (g trackedGate) replica(name string, mutate func(p *corev1.Pod)) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: haNS, UID: k8stypes.UID("uid-" + name),
			OwnerReferences: []metav1.OwnerReference{ctrlRef("ReplicaSet", g.rs.Name, g.rs.UID)}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "init"}}},
	}
	mutate(p)
	return p
}

// failedBeforeInitAt is a replica that failed at the given time without completing init (for example rejected or
// evicted while its init ran).
func failedBeforeInitAt(at time.Time) func(p *corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodFailed
		p.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodInitialized, Status: corev1.ConditionFalse,
				LastTransitionTime: metav1.NewTime(at.Add(-time.Second))},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at)},
		}
	}
}

func trackedInitDone(p *corev1.Pod) {
	p.Status.Phase = corev1.PodRunning
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodInitialized, Status: corev1.ConditionTrue}}
	p.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "init",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}
}

// reconciler returns a gate reconciler on c with the clock at *clock, and api as the uncached reader (nil: c).
func (g trackedGate) reconciler(c client.Client, api client.Reader, clock *time.Time) *Reconciler {
	return &Reconciler{Client: c, apiReader: api, now: func() time.Time { return *clock },
		ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()}}
}

func (g trackedGate) run(t *testing.T, r *Reconciler, c client.Client) (bool, reconcile.Result, error) {
	t.Helper()
	dep := &appsv1.Deployment{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, dep))
	return r.haUtilsInitState(context.Background(), g.ms, &nvcav2beta1.ICMSRequest{}, dep)
}

func storedDeadline(t *testing.T, c client.Client) string {
	t.Helper()
	dep := &appsv1.Deployment{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, dep))
	return dep.Annotations[replicaWaitUntilAnnotation]
}

// TestHAInitGateRechecksABoundReplicaTheKubeletHasNotStarted checks the gate requeues when every waiting replica is
// bound to a node but has no start time: no scheduling or init deadline covers it, and no pod event may follow.
func TestHAInitGateRechecksABoundReplicaTheKubeletHasNotStarted(t *testing.T) {
	g := newTrackedGate()
	boundAt := func(at time.Time) func(p *corev1.Pod) {
		return func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(at.Add(-10 * time.Second))
			p.Spec.NodeName = "node-1"
			p.Status.Phase = corev1.PodPending
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(at)}}
		}
	}
	for name, tc := range map[string]struct {
		bound time.Time
		want  time.Duration
	}{
		"bound recently: check at one scheduling timeout after binding": {bound: g.now.Add(-2 * time.Minute),
			want: g.timeout - 2*time.Minute - time.Second + podSchedulingRequeueSlack},
		"bound longer ago than the timeout: check again every timeout": {bound: g.now.Add(-2 * g.timeout),
			want: g.timeout + podSchedulingRequeueSlack},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := g.replica("a", boundAt(tc.bound)), g.replica("b", boundAt(tc.bound.Add(-time.Second)))
			require.False(t, getPodStatus(a, (&k8sutil.TimeConfig{}).Complete(), g.timeout).TerminalBad)
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).
				WithObjects(g.deployment(g.now.Add(-3*g.timeout)), g.rs.DeepCopy(), a, b).Build()
			clock := g.now
			proceed, res, err := g.run(t, g.reconciler(c, nil, &clock), c)
			require.NoError(t, err)
			assert.False(t, proceed)
			assert.Equal(t, tc.want, res.RequeueAfter, "the earlier bound replica sets the check")
		})
	}
	t.Run("a started replica keeps the init deadlines", func(t *testing.T) {
		started := func(p *corev1.Pod) {
			boundAt(g.now.Add(-2 * time.Minute))(p)
			p.Status.StartTime = ptr.To(metav1.NewTime(g.now.Add(-30 * time.Second)))
		}
		wait, ok := nextPreStartCheck([]*corev1.Pod{g.replica("a", started)}, g.timeout, g.now)
		assert.False(t, ok, "got %v", wait)
	})
}

// TestReplacementWaitIsCappedPerShortage checks that replacements failing before their init completes do not extend the
// stored replacement deadline, and that an initialized replacement still lets the install proceed at once.
func TestReplacementWaitIsCappedPerShortage(t *testing.T) {
	g := newTrackedGate()
	until := g.now.Add(time.Minute)
	dep := withStoredDeadline(g.deployment(g.now.Add(-3*g.timeout)), until)
	// The shortage started at until - timeout; both replacements failed after that, before init.
	c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy(),
		g.replica("a", failedBeforeInitAt(g.now.Add(-5*time.Second))),
		g.replica("b", failedBeforeInitAt(g.now.Add(-4*time.Second)))).Build()
	clock := g.now
	r := g.reconciler(c, nil, &clock)

	proceed, res, err := g.run(t, r, c)
	require.NoError(t, err)
	assert.False(t, proceed)
	assert.Equal(t, time.Minute+podSchedulingRequeueSlack, res.RequeueAfter,
		"the stored deadline holds, the later failures do not move it")
	assert.Equal(t, until.UTC().Format(time.RFC3339Nano), storedDeadline(t, c))

	// Another replacement fails just before the deadline; past the deadline the install fails.
	require.NoError(t, c.Create(context.Background(), g.replica("c", failedBeforeInitAt(until.Add(-time.Second)))))
	clock = until.Add(time.Second)
	_, res, err = g.run(t, r, c)
	assert.True(t, isTerminal(err), "res=%v err=%v", res, err)
	assert.Equal(t, until.UTC().Format(time.RFC3339Nano), storedDeadline(t, c))

	t.Run("an initialized replacement unblocks at once", func(t *testing.T) {
		require.NoError(t, c.Create(context.Background(), g.replica("d", trackedInitDone)))
		proceed, _, err := g.run(t, r, c)
		require.NoError(t, err)
		assert.True(t, proceed)
	})
}

// TestLaterReplicaLossGetsItsOwnWindow checks that the stored deadline is scoped to one shortage: once a replica
// recovered, a later loss gets a full window even when the earlier deadline has expired.
func TestLaterReplicaLossGetsItsOwnWindow(t *testing.T) {
	g := newTrackedGate()
	t.Run("a loss without a trace after the Deployment became available again", func(t *testing.T) {
		// The earlier shortage ended (Available turned True after it started); the only replica is now removed at once.
		// The status still counts it, and the list shows nothing.
		dep := withStoredDeadline(g.deployment(g.now.Add(-4*g.timeout)), g.now.Add(-g.timeout))
		dep.Status.Replicas = 1
		dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable,
			Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(g.now.Add(-g.timeout - time.Minute))}}
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy()).
			WithStatusSubresource(&appsv1.Deployment{}).Build()
		clock := g.now
		r := g.reconciler(c, nil, &clock)
		_, res, err := g.run(t, r, c)
		require.NoError(t, err, "a new loss is not judged by the expired deadline of the earlier one")
		assert.Equal(t, g.timeout+podSchedulingRequeueSlack, res.RequeueAfter)
		assert.Equal(t, g.now.Add(g.timeout).UTC().Format(time.RFC3339Nano), storedDeadline(t, c))

		// The same shortage is not renewed: past its window, with the status still counting the replica, it fails.
		clock = g.now.Add(g.timeout + time.Second)
		_, res, err = g.run(t, r, c)
		assert.True(t, isTerminal(err), "res=%v err=%v", res, err)
	})
	t.Run("a missing replica next to a listed terminal sibling", func(t *testing.T) {
		// Replica a failed long ago and is still listed; replica b was removed at once and the status still counts it.
		dep := g.deployment(g.now.Add(-4 * g.timeout))
		dep.Status.Replicas = 1
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy(),
			g.replica("a", failedBeforeInitAt(g.now.Add(-2*g.timeout)))).Build()
		clock := g.now
		_, res, err := g.run(t, g.reconciler(c, nil, &clock), c)
		require.NoError(t, err, "the missing replica's replacement gets its window")
		assert.Equal(t, g.timeout+podSchedulingRequeueSlack, res.RequeueAfter)
	})
	t.Run("the uncached list shows a replica that recovered and was lost again", func(t *testing.T) {
		until := g.now.Add(-time.Minute)
		dep := withStoredDeadline(g.deployment(g.now.Add(-4*g.timeout)), until)
		a := g.replica("a", failedBeforeInitAt(g.now.Add(-2*g.timeout)))
		b := g.replica("b", failedBeforeInitAt(g.now.Add(-2*g.timeout)))
		cached := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy(), a, b).Build()
		// The API server already holds replica c: it completed init after the stored shortage started and is now being
		// deleted. The cache has not delivered it.
		lost := g.replica("c", func(p *corev1.Pod) {
			trackedInitDone(p)
			p.Status.Conditions[0].LastTransitionTime = metav1.NewTime(g.now.Add(-30 * time.Second))
			p.Finalizers = []string{"test/hold"}
			p.DeletionTimestamp = ptr.To(metav1.NewTime(g.now.Add(20 * time.Second)))
			p.DeletionGracePeriodSeconds = ptr.To(int64(30))
		})
		server := clientfake.NewClientBuilder().WithScheme(haScheme(t)).
			WithObjects(dep.DeepCopy(), g.rs.DeepCopy(), a.DeepCopy(), b.DeepCopy(), lost).Build()
		clock := g.now
		proceed, res, err := g.run(t, g.reconciler(cached, server, &clock), cached)
		require.NoError(t, err, "the fresh loss gets its window")
		assert.False(t, proceed)
		assert.True(t, res.Requeue)

		_, res, err = g.run(t, g.reconciler(cached, nil, &clock), cached)
		assert.True(t, isTerminal(err), "without the fresh loss the expired shortage fails, res=%v", res)
	})
}

// TestUtilsHARecordKeepsTheLiveReplicaCount checks that the record of an existing or replacement Deployment carries the
// Deployment's replica count, not the count this pass planned.
func TestUtilsHARecordKeepsTheLiveReplicaCount(t *testing.T) {
	ms := haMS()
	withReplicas := func(n *int32) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			UID: "live-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}},
			Spec: appsv1.DeploymentSpec{Replicas: n}}
	}
	for name, tc := range map[string]struct {
		live *int32
		want int32
	}{
		"the live count wins":                   {live: ptr.To(int32(3)), want: 3},
		"a live count below two is not HA":      {live: ptr.To(int32(1)), want: 2},
		"a Deployment without a count":          {want: 2},
		"the live count equals the planned one": {live: ptr.To(int32(2)), want: 2},
	} {
		t.Run(name, func(t *testing.T) {
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(withReplicas(tc.live)).Build()
			m := ms.DeepCopy()
			requeue, err := (&Reconciler{Client: c}).recordOwnedUtilsHA(context.Background(), m, 2)
			require.NoError(t, err)
			require.False(t, requeue)
			rec, ok := recordedUtilsHA(m)
			require.True(t, ok)
			assert.Equal(t, tc.want, rec.Replicas)
			assert.EqualValues(t, "live-uid", rec.DeploymentUID)
		})
	}
	t.Run("a stale record is rewritten with the confirmed Deployment's count", func(t *testing.T) {
		m := ms.DeepCopy()
		recordUtilsHA(m, utilsHARecord{Replicas: 2, DeploymentUID: "old-uid"})
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(withReplicas(ptr.To(int32(3)))).Build()
		r := &Reconciler{Client: c, now: time.Now,
			ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()}}
		_, _, err := r.utilsInitState(context.Background(), m, &nvcav2beta1.ICMSRequest{}, logr.Discard(), true)
		require.NoError(t, err)
		rec, ok := recordedUtilsHA(m)
		require.True(t, ok)
		assert.EqualValues(t, "live-uid", rec.DeploymentUID)
		assert.Equal(t, int32(3), rec.Replicas)
	})
}

// TestCurrentBuildBareInstallKeepsItsFormWhenHAIsSwitchedOn checks the upgrade path for an instance this build
// installed while HA was not allowed: the bare form is recorded when the pod is applied, so after the pod is lost and
// HA is on, the install recreates the bare pod and adds no Deployment.
func TestCurrentBuildBareInstallKeepsItsFormWhenHAIsSwitchedOn(t *testing.T) {
	ctx := context.Background()
	ms := haMS()
	c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).Build()

	off := &Reconciler{Client: c, ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModeNone}}
	first, err := off.utilsInfraObject(ctx, logr.Discard(), ms, preparedUtilsPod("6"))
	require.NoError(t, err)
	pod, isPod := first.Apply.(*corev1.Pod)
	require.True(t, isPod, "got %T", first.Apply)
	require.NoError(t, c.Create(ctx, pod.DeepCopy()))
	off.recordBareUtilsPodAfterApply(ctx, ms, first, nil)
	require.True(t, recordedBareUtilsPod(ms))

	// The pod is lost before the install completes, and the agent restarts with HA on.
	require.NoError(t, c.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: haNS,
		Name: common.UtilsPodName}}))
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: common.UtilsPodName},
		&corev1.Pod{})))
	on := &Reconciler{Client: c, ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModePreferred,
		WorkerIdentityEnabled: true}}
	next, err := on.utilsInfraObject(ctx, logr.Discard(), ms, preparedUtilsPod("6"))
	require.NoError(t, err)
	_, isPod = next.Apply.(*corev1.Pod)
	assert.True(t, isPod, "got %T", next.Apply)
	assert.Nil(t, next.Deployment)
}

// TestInstallStartedByAnOlderBuildKeepsTheBarePod covers an instance whose install an older build started: that build
// recorded no utils form, so after its bare pod is lost this build must not give it a Deployment. An instance whose
// first pass ran on this build carries the pending marker and still gets HA.
func TestInstallStartedByAnOlderBuildKeepsTheBarePod(t *testing.T) {
	ctx := context.Background()
	on := func(c client.Client) *Reconciler {
		return &Reconciler{Client: c, ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModePreferred,
			WorkerIdentityEnabled: true}}
	}

	t.Run("older build: reconciled, no form recorded, bare pod lost", func(t *testing.T) {
		ms := haMS()
		ms.Status.ObservedGeneration = 1
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).Build()
		got, err := on(c).utilsInfraObject(ctx, logr.Discard(), ms, preparedUtilsPod("6"))
		require.NoError(t, err)
		_, isPod := got.Apply.(*corev1.Pod)
		assert.True(t, isPod, "got %T", got.Apply)
		assert.Nil(t, got.Deployment)
	})

	t.Run("this build: first pass marks the form pending, a later pass gets HA", func(t *testing.T) {
		ms := haMS()
		ms.Status.ObservedGeneration = 0
		markUtilsFormPending(ms)
		c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
		require.NotNil(t, c)
		assert.Equal(t, metav1.ConditionUnknown, c.Status)
		assert.False(t, recordedBareUtilsPod(ms))
		assert.Zero(t, recordedUtilsHAReplicas(ms))

		ms.Status.ObservedGeneration = 1
		markUtilsFormPending(ms) // no-op after the first pass
		got, err := on(clientfake.NewClientBuilder().WithScheme(haScheme(t)).Build()).
			utilsInfraObject(ctx, logr.Discard(), ms, preparedUtilsPod("6"))
		require.NoError(t, err)
		assert.NotNil(t, got.Deployment, "got %T", got.Apply)
	})

	t.Run("a recorded form replaces the marker", func(t *testing.T) {
		ms := haMS()
		markUtilsFormPending(ms)
		recordBareUtilsPod(ms)
		assert.True(t, recordedBareUtilsPod(ms))
	})
}
