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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
)

// fixMeteringNow sets the grant clock to now for the test.
func fixMeteringNow(t *testing.T, now time.Time) {
	t.Helper()
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	meteringNow = func() time.Time { return now }
}

func rfc(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// grantFixture is an HA MiniService stored with grant g (none when g.Pod is empty) and the pods, read back so the
// MiniService carries its resourceVersion.
func grantFixture(t *testing.T, g meteringGrant, funcs *interceptor.Funcs,
	pods ...*corev1.Pod) (*Reconciler, client.Client, *v1alpha1.MiniService) {
	t.Helper()
	ms := haMS()
	if g.Pod != "" {
		setMeteringGrant(ms, g)
	}
	objs := []client.Object{ms}
	for _, p := range pods {
		objs = append(objs, p)
	}
	var c client.Client
	if funcs != nil {
		c, _ = newFakeClientWithInterceptors(mgrScheme, *funcs, objs...)
	} else {
		c, _ = newFakeClient(mgrScheme, objs...)
	}
	read := storedMS(t, c, ms)
	return &Reconciler{Client: c}, c, read
}

func podGrant(t *testing.T, c client.Client, name string) string {
	t.Helper()
	p := &corev1.Pod{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: name}, p))
	return p.Annotations[MeteringGrantAnnotation]
}

func TestMeteringGrantFormat(t *testing.T) {
	g := meteringGrant{Pod: "uid-a", From: time.Date(2026, 12, 3, 10, 0, 0, 123000000, time.UTC),
		To: time.Date(2026, 12, 3, 10, 0, 20, 0, time.UTC)}
	assert.Equal(t, "pod=uid-a;from=2026-12-03T10:00:00.123Z;to=2026-12-03T10:00:20Z", g.String())
	assert.Equal(t, "from=2026-12-03T10:00:00.123Z;to=2026-12-03T10:00:20Z", g.podValue())
	got, ok := parseMeteringGrant(g.String())
	require.True(t, ok)
	assert.True(t, got.equal(g))
	for _, bad := range []string{"", "pod=;from=2026-12-03T10:00:00Z;to=2026-12-03T10:00:20Z",
		"from=2026-12-03T10:00:00Z;to=2026-12-03T10:00:20Z", "pod=a;from=x;to=2026-12-03T10:00:20Z",
		"pod=a;to=2026-12-03T10:00:20Z;from=2026-12-03T10:00:00Z", "utils=init;since=2026-12-03T10:00:00Z"} {
		_, ok := parseMeteringGrant(bad)
		assert.False(t, ok, bad)
	}
}

// TestNextMeteringGrant covers renew against new grant and the from rule max(prev to, now-B).
func TestNextMeteringGrant(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	a, b := leaderTestPod("a", time.Hour, true), leaderTestPod("b", time.Hour, true)
	b.CreationTimestamp = metav1.NewTime(now.Add(-10 * time.Second))
	held := func(to time.Duration) meteringGrant {
		return meteringGrant{Pod: a.UID, From: now.Add(-time.Hour), To: now.Add(to)}
	}
	for name, tc := range map[string]struct {
		prev    meteringGrant
		granted bool
		leader  *corev1.Pod
		want    meteringGrant
	}{
		"renew: to less than L-R+slack ahead moves to now+L": {prev: held(11 * time.Second), granted: true, leader: a,
			want: held(meteringLease)},
		"renew: to far enough ahead is kept": {prev: held(13 * time.Second), granted: true, leader: a,
			want: held(13 * time.Second)},
		"expired holder: new grant from max(prev to, now-B)": {prev: held(-5 * time.Second), granted: true, leader: a,
			want: meteringGrant{Pod: a.UID, From: now.Add(-5 * time.Second), To: now.Add(meteringLease)}},
		"expired long ago: from is now-B": {prev: held(-time.Hour), granted: true, leader: a,
			want: meteringGrant{Pod: a.UID, From: now.Add(-meteringBackfill), To: now.Add(meteringLease)}},
		"live handoff: the successor starts at the holder's to": {prev: held(15 * time.Second), granted: true,
			leader: b, want: meteringGrant{Pod: b.UID, From: now.Add(15 * time.Second),
				To: now.Add(15*time.Second + meteringLease)}},
		"another replica's grant that has not started is kept": {prev: meteringGrant{Pod: b.UID,
			From: now.Add(time.Second), To: now.Add(time.Second + meteringLease)}, granted: true, leader: a,
			want: meteringGrant{Pod: b.UID, From: now.Add(time.Second), To: now.Add(time.Second + meteringLease)}},
		"another replica's grant that starts now is handed over at its to": {prev: meteringGrant{Pod: b.UID,
			From: now, To: now.Add(meteringLease)}, granted: true, leader: a,
			want: meteringGrant{Pod: a.UID, From: now.Add(meteringLease), To: now.Add(2 * meteringLease)}},
		"first grant: from is the leader's creation": {leader: b,
			want: meteringGrant{Pod: b.UID, From: now.Add(-10 * time.Second), To: now.Add(meteringLease)}},
		"first grant: no earlier than now-B": {leader: a,
			want: meteringGrant{Pod: a.UID, From: now.Add(-meteringBackfill), To: now.Add(meteringLease)}},
	} {
		t.Run(name, func(t *testing.T) {
			got := nextMeteringGrant(tc.prev, tc.granted, tc.leader, now)
			assert.True(t, got.equal(tc.want), "got %s, want %s", got, tc.want)
		})
	}
}

// TestGrantIsRecordedBeforeThePodWrite: the grant reaches the pod only after the checked status write, and the pass's
// own MiniService carries the recorded grant and version.
func TestGrantIsRecordedBeforeThePodWrite(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	var order []string
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption) error {
			order = append(order, "status")
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
			opts ...client.PatchOption) error {
			order = append(order, "pod")
			return c.Patch(ctx, obj, patch, opts...)
		},
	}
	r, c, ms := grantFixture(t, meteringGrant{}, &funcs, leaderTestPod("a", time.Hour, true))
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms,
		[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
	assert.Equal(t, []string{"status", "pod"}, order)
	stored, ok := meteringGrantOf(storedMS(t, c, ms))
	require.True(t, ok)
	inPass, ok := meteringGrantOf(ms)
	require.True(t, ok)
	assert.True(t, stored.equal(inPass), "the pass's own object carries the recorded grant")
	assert.Equal(t, storedMS(t, c, ms).ResourceVersion, ms.ResourceVersion)
	assert.Equal(t, stored.podValue(), podGrant(t, c, "a"))

	// A second pass at the same time writes nothing.
	order = nil
	pods := []*corev1.Pod{{}}
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: "a"}, pods[0]))
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, pods, make([]ObjectStatus, 1), false))
	assert.Empty(t, order)
}

// TestGrantWriteConflictWritesNoPod: a pass whose MiniService view is older than the stored one gets a conflict on the
// grant write and writes no pod. A transient failure is returned and writes no pod either.
func TestGrantWriteConflictWritesNoPod(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	held := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(5 * time.Second)}

	t.Run("stale view", func(t *testing.T) {
		r, c, ms := grantFixture(t, held, nil, leaderTestPod("a", time.Hour, false),
			leaderTestPod("b", time.Hour, true))
		// Another pass moved the grant since this view was read.
		moved := storedMS(t, c, ms)
		setMeteringGrant(moved, meteringGrant{Pod: "uid-a", From: held.From, To: now.Add(20 * time.Second)})
		require.NoError(t, c.Status().Update(context.Background(), moved))

		pods := []*corev1.Pod{leaderTestPod("a", time.Hour, false), leaderTestPod("b", time.Hour, true)}
		require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, pods, make([]ObjectStatus, 2), false))
		assert.Empty(t, podGrant(t, c, "b"), "no pod write after a failed grant write")
		got, _ := meteringGrantOf(storedMS(t, c, ms))
		assert.Equal(t, types.UID("uid-a"), got.Pod)
		assert.True(t, got.To.Equal(now.Add(20*time.Second)), "the stored grant is unchanged")
	})
	t.Run("transient", func(t *testing.T) {
		funcs := interceptor.Funcs{SubResourcePatch: func(context.Context, client.Client, string, client.Object,
			client.Patch, ...client.SubResourcePatchOption) error {
			return apierrors.NewServiceUnavailable("try again")
		}}
		r, c, ms := grantFixture(t, held, &funcs, leaderTestPod("a", time.Hour, false),
			leaderTestPod("b", time.Hour, true))
		pods := []*corev1.Pod{leaderTestPod("a", time.Hour, false), leaderTestPod("b", time.Hour, true)}
		err := r.ensureMeteringLeader(context.Background(), ms, pods, make([]ObjectStatus, 2), false)
		require.Error(t, err)
		assert.True(t, apierrors.IsServiceUnavailable(err), "the cause is wrapped: %v", err)
		assert.Empty(t, podGrant(t, c, "b"))
		g, _ := meteringGrantOf(ms)
		assert.True(t, g.equal(held), "the pass's object keeps the stored grant")
	})
}

// TestHandoffNeverWritesTheOldHolder: a holder that stops serving keeps its pod value; the successor's grant starts at
// the holder's recorded to.
func TestHandoffNeverWritesTheOldHolder(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	held := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(15 * time.Second)}
	a := leaderTestPod("a", time.Hour, false)
	a.Annotations = map[string]string{MeteringGrantAnnotation: held.podValue()}
	r, c, ms := grantFixture(t, held, nil, a, leaderTestPod("b", time.Minute, true))
	pods := []*corev1.Pod{a.DeepCopy(), leaderTestPod("b", time.Minute, true)}
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, pods, make([]ObjectStatus, 2), false))
	assert.Equal(t, held.podValue(), podGrant(t, c, "a"), "the old holder is not written")
	want := meteringGrant{Pod: "uid-b", From: held.To, To: held.To.Add(meteringLease)}
	assert.Equal(t, want.podValue(), podGrant(t, c, "b"))
}

// TestGrantSurvivesARebuiltDeployment: the grant lives on the MiniService, so a rebuilt utils Deployment whose old
// replica is gone still starts its first grant at the old holder's recorded to.
func TestGrantSurvivesARebuiltDeployment(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	held := meteringGrant{Pod: "uid-old", From: now.Add(-time.Hour), To: now.Add(18 * time.Second)}
	fresh := leaderTestPod("fresh", 0, false)
	fresh.CreationTimestamp = metav1.NewTime(now.Add(-5 * time.Second))
	r, c, ms := grantFixture(t, held, nil, fresh)
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, []*corev1.Pod{fresh.DeepCopy()},
		make([]ObjectStatus, 1), false))
	got, ok := meteringGrantOf(storedMS(t, c, ms))
	require.True(t, ok)
	assert.Equal(t, types.UID("uid-fresh"), got.Pod)
	assert.True(t, got.From.Equal(held.To), "not the pod's creation: the old holder may meter up to its to")
}

// TestFinalStatusPatchKeepsTheGrant: the reconcile saves the status at the end of the pass with a merge patch from the
// start-of-pass object, which replaces the conditions array whole. It keeps the grant written in the pass, and a pass
// that started from a stale view cannot put back an older grant.
func TestFinalStatusPatchKeepsTheGrant(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	held := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(5 * time.Second)}
	other := metav1.Condition{Type: "Other", Status: metav1.ConditionTrue, Reason: "Changed", Message: "pass"}

	t.Run("grant written in the pass", func(t *testing.T) {
		r, c, start := grantFixture(t, held, nil, leaderTestPod("a", time.Hour, true))
		msCopy := start.DeepCopy()
		require.NoError(t, r.ensureMeteringLeader(context.Background(), msCopy,
			[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
		renewed, _ := meteringGrantOf(msCopy)
		require.True(t, renewed.To.Equal(now.Add(meteringLease)), "the pass renewed the grant")
		setCond(msCopy, other)
		require.NoError(t, r.patchMiniService(context.Background(), start, msCopy))
		got, _ := meteringGrantOf(storedMS(t, c, start))
		assert.True(t, got.equal(renewed), "the final patch keeps the grant: %s", got)
		assert.NotNil(t, cond(storedMS(t, c, start), "Other"))
	})
	t.Run("stale start-of-pass view", func(t *testing.T) {
		r, c, stale := grantFixture(t, held, nil)
		newer := storedMS(t, c, stale)
		moved := meteringGrant{Pod: "uid-b", From: held.To, To: held.To.Add(meteringLease)}
		setMeteringGrant(newer, moved)
		require.NoError(t, c.Status().Update(context.Background(), newer))

		msCopy := stale.DeepCopy()
		setCond(msCopy, other)
		err := r.patchMiniService(context.Background(), stale, msCopy)
		assert.True(t, apierrors.IsConflict(err), "the stale pass conflicts: %v", err)
		got, _ := meteringGrantOf(storedMS(t, c, stale))
		assert.True(t, got.equal(moved), "the newer grant stays: %s", got)
	})
	t.Run("a pass that changes no condition needs no version", func(t *testing.T) {
		r, c, stale := grantFixture(t, held, nil)
		newer := storedMS(t, c, stale)
		setCond(newer, other)
		require.NoError(t, c.Status().Update(context.Background(), newer))
		msCopy := stale.DeepCopy()
		msCopy.Status.ObservedGeneration = 7
		require.NoError(t, r.patchMiniService(context.Background(), stale, msCopy))
		assert.Equal(t, int64(7), storedMS(t, c, stale).Status.ObservedGeneration)
	})
}

// TestFinalStatusPatchCheckScope: the final status patch is checked against the pass's resourceVersion only where a
// metering grant can exist: on an agent with worker identity (HA utils need it), or for an instance that shows a grant
// or its HA record. Elsewhere a stale pass writes its conditions with the plain merge patch, as before.
func TestFinalStatusPatchCheckScope(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	granted := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(15 * time.Second)}
	other := metav1.Condition{Type: "Other", Status: metav1.ConditionTrue, Reason: "Changed", Message: "pass"}
	for name, tc := range map[string]struct {
		workerIdentity, haRecord, wantConflict bool
	}{
		"no worker identity, no HA state: plain patch": {},
		"worker identity: checked":                     {workerIdentity: true, wantConflict: true},
		"no worker identity, HA record: checked":       {haRecord: true, wantConflict: true},
	} {
		t.Run(name, func(t *testing.T) {
			r, c, stale := grantFixture(t, meteringGrant{}, nil)
			r.WorkerIdentityEnabled = tc.workerIdentity
			if tc.haRecord {
				recordUtilsHA(stale, utilsHARecord{Replicas: 2})
				require.NoError(t, c.Status().Update(context.Background(), stale))
				stale = storedMS(t, c, stale)
			}
			// A later pass granted metering; this pass started before it and changes a condition.
			newer := storedMS(t, c, stale)
			setMeteringGrant(newer, granted)
			require.NoError(t, c.Status().Update(context.Background(), newer))
			msCopy := stale.DeepCopy()
			setCond(msCopy, other)

			err := r.patchMiniService(context.Background(), stale, msCopy)
			if !tc.wantConflict {
				require.NoError(t, err)
				return
			}
			assert.True(t, apierrors.IsConflict(err), "the stale pass conflicts: %v", err)
			got, ok := meteringGrantOf(storedMS(t, c, stale))
			assert.True(t, ok && got.equal(granted), "the later grant stays: %s", got)
		})
	}
}

func setCond(ms *v1alpha1.MiniService, c metav1.Condition) {
	meta.SetStatusCondition(&ms.Status.Conditions, c)
}

// TestUnversionedMiniServiceIsNotGranted: without a resourceVersion the grant write cannot be checked, so nothing is
// written.
func TestUnversionedMiniServiceIsNotGranted(t *testing.T) {
	fixMeteringNow(t, time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	c, _ := newFakeClient(mgrScheme, leaderTestPod("a", time.Hour, true))
	r := &Reconciler{Client: c}
	require.NoError(t, r.ensureMeteringLeader(context.Background(), haMS(),
		[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
	assert.Empty(t, podGrant(t, c, "a"))
}

// TestGoneLeaderPodIsGrantedAgainLater: a chosen pod that vanished after the grant was recorded is skipped; the
// next pass grants another replica from the recorded to.
func TestGoneLeaderPodIsGrantedAgainLater(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	r, c, ms := grantFixture(t, meteringGrant{}, nil, leaderTestPod("b", time.Minute, true))
	gone := leaderTestPod("a", time.Hour, true)
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, []*corev1.Pod{gone, leaderTestPod("b",
		time.Minute, true)}, make([]ObjectStatus, 2), false), "a pod that is gone is not an error")
	first, _ := meteringGrantOf(storedMS(t, c, ms))
	require.Equal(t, types.UID("uid-a"), first.Pod)

	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, []*corev1.Pod{leaderTestPod("b",
		time.Minute, true)}, make([]ObjectStatus, 1), false))
	next, _ := meteringGrantOf(storedMS(t, c, ms))
	assert.Equal(t, types.UID("uid-b"), next.Pod)
	assert.True(t, next.From.Equal(first.To))
}

// recordingQueue records the delayed adds of the controller work queue.
type recordingQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	mu    sync.Mutex
	added map[reconcile.Request]time.Duration
}

func (q *recordingQueue) AddAfter(item reconcile.Request, d time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.added == nil {
		q.added = map[reconcile.Request]time.Duration{}
	}
	if prev, ok := q.added[item]; !ok || d < prev { // the delaying queue keeps the earliest
		q.added[item] = d
	}
}

func (q *recordingQueue) after(ms *v1alpha1.MiniService) (time.Duration, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	d, ok := q.added[reconcile.Request{NamespacedName: client.ObjectKeyFromObject(ms)}]
	return d, ok
}

// startedRenewals gives r a started renewal queue and returns what it records.
func startedRenewals(t *testing.T, r *Reconciler) *recordingQueue {
	t.Helper()
	q := &recordingQueue{}
	r.leaseRenewals = &leaseRenewalQueue{}
	require.NoError(t, r.leaseRenewals.start(context.Background(), q))
	return q
}

func TestMeteringRenewalDue(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	at := func(to time.Duration) *v1alpha1.MiniService {
		ms := haMS()
		setMeteringGrant(ms, meteringGrant{Pod: "uid-a", From: now.Add(-time.Hour), To: now.Add(to)})
		return ms
	}
	assert.True(t, meteringRenewalDue(haMS(), now).IsZero(), "no grant, nothing to renew")
	assert.Equal(t, now.Add(meteringRenewEvery), meteringRenewalDue(at(meteringLease), now),
		"a fresh grant is renewed after R")
	assert.Equal(t, now, meteringRenewalDue(at(5*time.Second), now), "less than L-R ahead: due now")
	assert.Equal(t, now.Add(meteringRenewEvery), meteringRenewalDue(at(-time.Second), now),
		"an expired grant is looked at every R")
}

// TestGrantRenewalIsQueuedBeforeAnyRead: the renewal pass is queued from the recorded grant before the status view
// reads anything, so a failing read or write cannot leave the grant without a renewal pass.
func TestGrantRenewalIsQueuedBeforeAnyRead(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	ms := statusMS(true, "2")
	setMeteringGrant(ms, meteringGrant{Pod: "uid-a", From: now.Add(-time.Hour), To: now.Add(16 * time.Second)})
	r, ctx, icmsReq := statusReconciler(t, ms, now, nil, ownedUtilsDeployment()...)
	q := startedRenewals(t, r)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "deployments"}, "", nil)
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "deployments"}, "", nil)
		},
	})
	_, err := r.haUtilsView(ctx, ms, icmsReq, false)
	require.Error(t, err)
	wait, ok := q.after(ms)
	require.True(t, ok, "the renewal is queued before the failing read")
	assert.Equal(t, 6*time.Second, wait, "due when the to is L-R ahead")
}

// TestNewGrantQueuesItsRenewal: the first grant has no renewal queued before it; recording it queues one.
func TestNewGrantQueuesItsRenewal(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	r, _, ms := grantFixture(t, meteringGrant{}, nil, leaderTestPod("a", time.Hour, true))
	q := startedRenewals(t, r)
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms,
		[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
	wait, ok := q.after(ms)
	require.True(t, ok)
	assert.Equal(t, meteringRenewEvery, wait)
}

// withUID gives a test replica the UID the API server would.
func withUID(p *corev1.Pod) *corev1.Pod {
	p.UID = types.UID("uid-" + p.Name)
	return p
}

// failPodPatches makes every pod patch fail with Forbidden, a non-transient error that is retried with backoff.
func failPodPatches(r *Reconciler) {
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
			opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), nil)
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

// TestStatusPassQueuesTheGrantRenewal: a status pass records the grant and queues its renewal in both status modes,
// also when the pod write then fails. Such a pass returns an error, and controller-runtime retries it with a backoff
// that grows past the grant and ignores its RequeueAfter.
func TestStatusPassQueuesTheGrantRenewal(t *testing.T) {
	now := time.Now().UTC()
	fixMeteringNow(t, now)
	for _, failPods := range []bool{false, true} {
		for _, byWorker := range []bool{false, true} {
			ms := statusMS(byWorker, "2")
			r, ctx, icmsReq := statusReconciler(t, ms, now, nil, append(ownedUtilsDeployment(), ms,
				withUID(servingReplica("utils-h1-a", now)), withUID(servingReplica("utils-h1-b", now)))...)
			ms.ResourceVersion = storedMS(t, r.Client, ms).ResourceVersion // keeps the render statusReconciler saved
			q := startedRenewals(t, r)
			if failPods {
				failPodPatches(r)
			}

			_, err := r.doStatus(ctx, ms, icmsReq)
			assert.Equal(t, failPods, err != nil, "failPods=%v byWorkerReadiness=%v: %v", failPods, byWorker, err)
			_, granted := meteringGrantOf(storedMS(t, r.Client, ms))
			require.True(t, granted, "failPods=%v byWorkerReadiness=%v: the grant is recorded", failPods, byWorker)
			wait, ok := q.after(ms)
			require.True(t, ok, "failPods=%v byWorkerReadiness=%v: the renewal is queued", failPods, byWorker)
			assert.Equal(t, meteringRenewEvery, wait, "failPods=%v byWorkerReadiness=%v", failPods, byWorker)
		}
	}
}

// TestWaitingUpdateKeepsTheGrantCurrent: a workload update that waits for the utils init gate keeps the instance in
// Installing, where the status path does not run. That exit too refreshes the replica health and the metering grant
// and queues the grant's renewal.
func TestWaitingUpdateKeepsTheGrantCurrent(t *testing.T) {
	now := time.Now().UTC()
	fixMeteringNow(t, now)
	for _, byWorker := range []bool{false, true} {
		ms := statusMS(byWorker, `{"replicas":2,"deploymentUID":"status-dep-uid"}`)
		ms.Status.Phase, ms.Status.Revision = v1alpha1.MiniServiceInstalling, 2
		setUtilsReplicasDegraded(ms, utilsReplicasSummary{Desired: 2, Serving: 1, Failed: 1}, "")
		r, ctx, icmsReq := statusReconciler(t, ms, now, nil, append(ownedUtilsDeployment(), ms,
			withUID(servingReplica("utils-h1-a", now)), withUID(servingReplica("utils-h1-b", now)))...)
		require.NoError(t, r.Client.Get(ctx, client.ObjectKeyFromObject(ms), ms))
		r.ReValClient = &fixedReValClient{out: newUpdateRenderedData(t, "updated-workload-cm", "v2")}
		r.failedWorkloadUpdateRevisionCache = map[string]error{}
		ms.Status.RenderDetails = nil
		trackedFunctionRequest(icmsReq)
		q := startedRenewals(t, r)
		// The init gate confirms the replica on the API server; a transient read makes it wait.
		r.apiReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					return apierrors.NewServiceUnavailable("try again")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})

		res, err := r.doUpdateWorkload(ctx, ms, icmsReq)
		require.NoError(t, err, "byWorkerReadiness=%v", byWorker)
		require.True(t, res.Requeue, "byWorkerReadiness=%v: the update waits", byWorker)
		require.Equal(t, v1alpha1.MiniServiceInstalling, ms.Status.Phase)
		assert.Equal(t, metav1.ConditionFalse, cond(ms, ConditionUtilsReplicasDegraded).Status,
			"byWorkerReadiness=%v: the replica health is refreshed", byWorker)
		_, granted := meteringGrantOf(ms)
		assert.True(t, granted, "byWorkerReadiness=%v: the pass's MiniService carries the grant", byWorker)
		wait, ok := q.after(ms)
		require.True(t, ok, "byWorkerReadiness=%v: the grant's renewal is queued", byWorker)
		assert.Equal(t, meteringRenewEvery, wait, "byWorkerReadiness=%v", byWorker)
	}
}

// renderHook is a ReVal client that runs before at each render.
type renderHook struct {
	out    []byte
	before func()
}

func (c *renderHook) Render(context.Context, HelmReValRenderInput) (HelmReValRenderOutput, error) {
	c.before()
	return HelmReValRenderOutput{Valid: ptr.To(true), Output: c.out}, nil
}

// TestUpdateRenewsTheGrantBeforeItRenders: the render of a workload update can take long, and the renewal pass cannot
// run until the update pass returns. A grant due for renewal is renewed before the render starts.
func TestUpdateRenewsTheGrantBeforeItRenders(t *testing.T) {
	now := time.Now().UTC()
	fixMeteringNow(t, now)
	ms := statusMS(true, `{"replicas":2,"deploymentUID":"status-dep-uid"}`)
	ms.Status.Phase, ms.Status.Revision = v1alpha1.MiniServiceInstalling, 2
	leader := servingReplica("utils-h1-a", now)
	leader.UID = "uid-utils-h1-a"
	setMeteringGrant(ms, meteringGrant{Pod: leader.UID, From: now.Add(-time.Hour), To: now.Add(5 * time.Second)})
	r, ctx, icmsReq := statusReconciler(t, ms, now, nil,
		append(ownedUtilsDeployment(), ms, leader, servingReplica("utils-h1-b", now))...)
	require.NoError(t, r.Client.Get(ctx, client.ObjectKeyFromObject(ms), ms))
	var atRender string
	r.ReValClient = &renderHook{out: newUpdateRenderedData(t, "updated-workload-cm", "v2"), before: func() {
		p := &corev1.Pod{}
		require.NoError(t, r.Client.Get(ctx, client.ObjectKey{Namespace: statusHANS, Name: "utils-h1-a"}, p))
		atRender = p.Annotations[MeteringGrantAnnotation]
	}}
	r.failedWorkloadUpdateRevisionCache = map[string]error{}
	ms.Status.RenderDetails = nil
	trackedFunctionRequest(icmsReq)
	// The update then waits at the init gate (a transient API read), so it stops before the apply.
	r.apiReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				return apierrors.NewServiceUnavailable("try again")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	_, err := r.doUpdateWorkload(ctx, ms, icmsReq)
	require.NoError(t, err)
	want := meteringGrant{Pod: leader.UID, From: now.Add(-time.Hour), To: now.Add(meteringLease)}
	assert.Equal(t, want.podValue(), atRender, "the grant was renewed before the render")
}

// TestUpdateRetriesAFailedGrantRefreshBeforeItRenders: a transient failure of the refresh before the render retries the
// update before it renders. Any other failure recurs on every retry and does not hold the update: the render runs.
func TestUpdateRetriesAFailedGrantRefreshBeforeItRenders(t *testing.T) {
	for name, tc := range map[string]struct {
		failure  error
		rendered bool
	}{
		"transient": {failure: apierrors.NewServiceUnavailable("try again")},
		"non-transient": {failure: apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", nil),
			rendered: true},
	} {
		t.Run(name, func(t *testing.T) {
			now := time.Now().UTC()
			fixMeteringNow(t, now)
			ms := statusMS(true, `{"replicas":2,"deploymentUID":"status-dep-uid"}`)
			ms.Status.Phase, ms.Status.Revision = v1alpha1.MiniServiceInstalling, 2
			r, ctx, icmsReq := statusReconciler(t, ms, now, nil,
				append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), servingReplica("utils-h1-b", now))...)
			rendered := false
			r.ReValClient = &renderHook{out: newUpdateRenderedData(t, "updated-workload-cm", "v2"),
				before: func() { rendered = true }}
			r.failedWorkloadUpdateRevisionCache = map[string]error{}
			ms.Status.RenderDetails = nil
			trackedFunctionRequest(icmsReq)
			failList := true
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList,
					opts ...client.ListOption) error {
					if _, ok := list.(*corev1.PodList); ok && failList {
						failList = false
						return tc.failure
					}
					return c.List(ctx, list, opts...)
				},
			})
			r.apiReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
					opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Pod); ok {
						return apierrors.NewServiceUnavailable("try again")
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			res, err := r.doUpdateWorkload(ctx, ms, icmsReq)
			require.NoError(t, err)
			assert.Equal(t, tc.rendered, rendered, "render ran")
			if !tc.rendered {
				assert.True(t, res.Requeue, "the update is retried")
			}
		})
	}
}

// TestGrantConditionEmitsNoEvents: the grant records state, not health.
func TestGrantConditionEmitsNoEvents(t *testing.T) {
	_, _, ok := conditionPolarity(ConditionUtilsMeteringGrant)
	assert.False(t, ok)
}

// setMeteringClock runs the grant clock from start for the test and returns it, so the test can move it.
func setMeteringClock(t *testing.T, start time.Time) *time.Time {
	t.Helper()
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })
	clock := start
	meteringNow = func() time.Time { return clock }
	return &clock
}

// TestHandoffsWaitForTheGrantToStart: the serving replica changes on every pass. A handoff records a grant that starts
// at the holder's to. Until it starts it stays with its replica: the next handoffs write nothing, so they cannot stack
// further leases, and the recorded grant is copied to its own replica's pod, not to the chosen one. Once it has
// started, the renewal pass hands it over again.
func TestHandoffsWaitForTheGrantToStart(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	clock := setMeteringClock(t, t0)
	held := meteringGrant{Pod: "uid-a", From: t0.Add(-time.Minute), To: t0.Add(meteringLease)}
	statusWrites, failCopyTo := 0, ""
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption) error {
			statusWrites++
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
			opts ...client.PatchOption) error {
			if obj.GetName() == failCopyTo {
				return apierrors.NewServiceUnavailable("try again")
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}
	a := leaderTestPod("a", time.Hour, true)
	a.Annotations = map[string]string{MeteringGrantAnnotation: held.podValue()}
	r, c, ms := grantFixture(t, held, &funcs, a, leaderTestPod("b", time.Hour, true))
	// pass runs the grant step at t0+at with the named replicas serving and the pods as stored.
	pass := func(at time.Duration, serving string, listed ...string) error {
		*clock = t0.Add(at)
		var pods []*corev1.Pod
		for _, name := range listed {
			p := leaderTestPod(name, time.Hour, name == serving)
			p.Annotations = map[string]string{MeteringGrantAnnotation: podGrant(t, c, name)}
			pods = append(pods, p)
		}
		return r.ensureMeteringLeader(context.Background(), ms, pods, make([]ObjectStatus, len(pods)), false)
	}
	recorded := func() meteringGrant {
		g, ok := meteringGrantOf(storedMS(t, c, ms))
		require.True(t, ok)
		return g
	}
	toB := meteringGrant{Pod: "uid-b", From: held.To, To: held.To.Add(meteringLease)}

	// t0+1s: only b serves. The grant moves to b from a's to; the copy to b fails.
	failCopyTo = "b"
	require.Error(t, pass(time.Second, "b", "a", "b"))
	require.True(t, recorded().equal(toB), "got %s", recorded())
	require.Equal(t, 1, statusWrites)
	failCopyTo = ""

	// t0+2s: only a serves, b's grant has not started: kept, and copied to b, not to a.
	require.NoError(t, pass(2*time.Second, "a", "a", "b"))
	assert.True(t, recorded().equal(toB), "no handoff before the grant starts: %s", recorded())
	assert.Equal(t, 1, statusWrites, "nothing recorded")
	assert.Equal(t, toB.podValue(), podGrant(t, c, "b"), "the kept grant reaches its own pod")
	assert.Equal(t, held.podValue(), podGrant(t, c, "a"), "the chosen replica is not written")

	// t0+3s: only b serves (b holds the grant, no renewal due); t0+4s: only a serves, and b is not listed.
	require.NoError(t, pass(3*time.Second, "b", "a", "b"))
	require.NoError(t, pass(4*time.Second, "a", "a"))
	assert.True(t, recorded().equal(toB), "got %s", recorded())
	assert.Equal(t, 1, statusWrites)
	assert.Equal(t, held.podValue(), podGrant(t, c, "a"))

	// The renewal pass after b's grant started: only a serves, so the grant moves to a from b's to.
	require.NoError(t, pass(toB.To.Sub(t0)-(meteringLease-meteringRenewEvery), "a", "a", "b"))
	toA := meteringGrant{Pod: "uid-a", From: toB.To, To: toB.To.Add(meteringLease)}
	assert.True(t, recorded().equal(toA), "got %s", recorded())
	assert.Equal(t, toA.podValue(), podGrant(t, c, "a"))
}

// TestGrantRenewalIsTimedAfterTheWrite: the renewal pass of a new grant is queued with the clock read after the grant
// write. A slow write must not push the renewal pass past the grant's to.
func TestGrantRenewalIsTimedAfterTheWrite(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	clock := setMeteringClock(t, now)
	funcs := interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, sub string,
		obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		*clock = clock.Add(15 * time.Second) // the status write takes 15 s
		return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
	}}
	r, c, ms := grantFixture(t, meteringGrant{}, &funcs, leaderTestPod("a", time.Hour, true))
	q := startedRenewals(t, r)
	require.NoError(t, r.ensureMeteringLeader(context.Background(), ms,
		[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
	g, ok := meteringGrantOf(storedMS(t, c, ms))
	require.True(t, ok)
	require.True(t, g.To.Equal(now.Add(meteringLease)), "the grant was made before the write: %s", g)
	wait, ok := q.after(ms)
	require.True(t, ok)
	assert.True(t, clock.Add(wait).Before(g.To), "renewal due at %s, after the grant's to %s", clock.Add(wait), g.To)
	assert.Equal(t, podSchedulingRequeueSlack, wait, "the renewal is due at once")
}

// uidChangeRejected is the API server's answer to a patch whose metadata.uid differs from the stored object's: the uid
// is immutable, so the patch is invalid.
func uidChangeRejected(gk schema.GroupKind, name string, uid types.UID) error {
	return apierrors.NewInvalid(gk, name,
		field.ErrorList{field.Invalid(field.NewPath("metadata", "uid"), uid, "field is immutable")})
}

// patchUID returns the metadata.uid a patch of obj carries, empty when it carries none.
func patchUID(t *testing.T, obj client.Object, p client.Patch) types.UID {
	t.Helper()
	data, err := p.Data(obj)
	require.NoError(t, err)
	var body struct {
		Metadata struct {
			UID types.UID `json:"uid"`
		} `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(data, &body))
	return body.Metadata.UID
}

// TestGrantCopyNamesTheChosenPod: the grant is copied with the chosen pod's UID as a precondition. When that pod was
// deleted and replaced under the same name before the copy, the replacement does not get the grant, and the pass treats
// the pod as gone. The API server's check is emulated: it rejects a patch whose uid differs from the stored pod's as an
// invalid change of an immutable field. A conflict is handled the same way. The same pod takes the copy also when other
// fields of it changed after it was listed.
func TestGrantCopyNamesTheChosenPod(t *testing.T) {
	fixMeteringNow(t, time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	for name, tc := range map[string]struct {
		storedUID types.UID
		reject    func(name string, uid types.UID) error
		copied    bool
	}{
		"replaced: the API server's answer": {storedUID: "uid-a-replacement",
			reject: func(name string, uid types.UID) error {
				return uidChangeRejected(schema.GroupKind{Kind: "Pod"}, name, uid)
			}},
		"replaced: a conflict": {storedUID: "uid-a-replacement", reject: func(name string, _ types.UID) error {
			return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, name, errors.New("uid mismatch"))
		}},
		"the same pod, changed after the list": {storedUID: "uid-a", copied: true},
	} {
		t.Run(name, func(t *testing.T) {
			var sent types.UID
			funcs := interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object,
				patch client.Patch, opts ...client.PatchOption) error {
				sent = patchUID(t, obj, patch)
				stored := &corev1.Pod{}
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), stored))
				if sent != "" && sent != stored.UID {
					return tc.reject(obj.GetName(), sent)
				}
				return c.Patch(ctx, obj, patch, opts...)
			}}
			stored := leaderTestPod("a", time.Minute, true)
			stored.UID = tc.storedUID
			stored.Labels = map[string]string{"changed": "after the list"}
			r, c, ms := grantFixture(t, meteringGrant{}, &funcs, stored)
			chosen := leaderTestPod("a", time.Hour, true) // the pass's view of the pod
			require.NoError(t, r.ensureMeteringLeader(context.Background(), ms, []*corev1.Pod{chosen},
				make([]ObjectStatus, 1), false))
			g, ok := meteringGrantOf(storedMS(t, c, ms))
			require.True(t, ok)
			assert.Equal(t, chosen.UID, g.Pod, "the grant is recorded for the chosen pod")
			assert.Equal(t, chosen.UID, sent, "the copy names the chosen pod")
			if tc.copied {
				assert.Equal(t, g.podValue(), podGrant(t, c, "a"))
			} else {
				assert.Empty(t, podGrant(t, c, "a"), "the replacement does not get the grant")
			}
		})
	}
}

// applyMovesVersion is a Patch interceptor that gives a server-side apply of a MiniService a new resourceVersion, as
// the API server does; the fake client keeps the old one.
func applyMovesVersion(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
	opts ...client.PatchOption) error {
	if err := c.Patch(ctx, obj, patch, opts...); err != nil || patch.Type() != types.ApplyPatchType ||
		obj.GetObjectKind().GroupVersionKind().Kind != miniServiceKind {
		return err
	}
	stored := &v1alpha1.MiniService{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
		return err
	}
	if err := c.Update(ctx, stored); err != nil {
		return err
	}
	obj.SetResourceVersion(stored.ResourceVersion)
	return nil
}

// moveByWorkloadConfig runs the workload config apply of a pass on ms (saveWorkloadConfig): a spec write that moves
// ms's resourceVersion to a new stored version without refreshing its status. The client needs applyMovesVersion.
func moveByWorkloadConfig(ctx context.Context, t *testing.T, r *Reconciler, ms *v1alpha1.MiniService, flag string) {
	t.Helper()
	before := ms.ResourceVersion
	require.NoError(t, r.saveWorkloadConfig(ctx, ms, &v1alpha1.WorkloadConfig{
		FeatureFlags: map[string]bool{flag: true}}))
	require.NotEqual(t, before, ms.ResourceVersion)
}

// TestGrantWriteChecksTheStatusBase: a pass whose view lacks a newer grant writes against the version its view of the
// status is current at (the status base), not against the version the workload config apply moved it to. A check
// against the moved version would let the stale pass hand the old grant over and overlap the newer one. The pass grants
// nothing and queues a prompt pass. A pass with a current view grants as usual, also twice in one pass.
func TestGrantWriteChecksTheStatusBase(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	old := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(5 * time.Second)}
	podsServing := func(serving string) []*corev1.Pod {
		return []*corev1.Pod{leaderTestPod("a", time.Hour, serving == "a"),
			leaderTestPod("b", time.Hour, serving == "b")}
	}

	apply := &interceptor.Funcs{Patch: applyMovesVersion}

	t.Run("stale view, version moved by the workload config apply", func(t *testing.T) {
		r, c, stale := grantFixture(t, old, apply, podsServing("b")...)
		q := startedRenewals(t, r)
		// An earlier pass renewed a's grant; this pass read the MiniService before that.
		renewed := meteringGrant{Pod: "uid-a", From: old.From, To: now.Add(meteringLease)}
		newer := storedMS(t, c, stale)
		setMeteringGrant(newer, renewed)
		require.NoError(t, c.Status().Update(context.Background(), newer))

		ctx := withMeteringStatusBase(context.Background(), stale)
		msCopy := stale.DeepCopy()
		moveByWorkloadConfig(ctx, t, r, msCopy, "first")
		require.NoError(t, r.ensureMeteringLeader(ctx, msCopy, podsServing("b"), make([]ObjectStatus, 2), false))
		got, _ := meteringGrantOf(storedMS(t, c, stale))
		assert.True(t, got.equal(renewed), "the newer grant stays: %s", got)
		assert.Empty(t, podGrant(t, c, "b"), "no handoff from the stale view")
		wait, ok := q.after(stale)
		require.True(t, ok, "a prompt pass reads the newer version")
		assert.Equal(t, podSchedulingRequeueSlack, wait)
	})
	t.Run("current view: two grant writes in one pass", func(t *testing.T) {
		r, c, start := grantFixture(t, old, apply, podsServing("a")...)
		ctx := withMeteringStatusBase(context.Background(), start)
		msCopy := start.DeepCopy()
		// a's grant is due for renewal; later in the pass b is the only serving replica.
		require.NoError(t, r.ensureMeteringLeader(ctx, msCopy, podsServing("a"), make([]ObjectStatus, 2), false))
		require.NoError(t, r.ensureMeteringLeader(ctx, msCopy, podsServing("b"), make([]ObjectStatus, 2), false))
		want := meteringGrant{Pod: "uid-b", From: now.Add(meteringLease), To: now.Add(2 * meteringLease)}
		got, _ := meteringGrantOf(storedMS(t, c, start))
		assert.True(t, got.equal(want), "got %s, want %s", got, want)
		assert.Equal(t, want.podValue(), podGrant(t, c, "b"))
		setCond(msCopy, metav1.Condition{Type: "Other", Status: metav1.ConditionTrue, Reason: "Changed"})
		require.NoError(t, r.patchMiniService(ctx, start, msCopy), "the pass's final write keeps its grants")
	})
}

// TestFinalStatusPatchChecksTheStatusBase: the final status write of a pass that changes a condition is checked
// against the version its view of the status is current at. When the workload config apply moved the pass's
// resourceVersion, the MiniService is read again: the write lands at that version only when it holds the pass's grant.
// A stale pass conflicts instead of putting back the grant it read.
func TestFinalStatusPatchChecksTheStatusBase(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fixMeteringNow(t, now)
	old := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(5 * time.Second)}
	newer := meteringGrant{Pod: "uid-b", From: old.To, To: old.To.Add(meteringLease)}
	other := metav1.Condition{Type: "Other", Status: metav1.ConditionTrue, Reason: "Changed", Message: "pass"}
	apply := &interceptor.Funcs{Patch: applyMovesVersion}

	for name, tc := range map[string]struct {
		newerStored  bool // a later pass recorded newer after this pass read the MiniService
		ownGrant     bool // this pass renews a's grant
		applyFirst   bool // the workload config apply runs before the grant step
		applyAfter   bool // the workload config apply runs after the grant step
		wantConflict bool
	}{
		"stale view, version moved by the apply":   {newerStored: true, applyAfter: true, wantConflict: true},
		"stale view, nothing else moved":           {newerStored: true, wantConflict: true},
		"current view, version moved by the apply": {applyAfter: true},
		"the pass's own grant, nothing else moved": {ownGrant: true},
		"the pass's own grant, then the apply":     {ownGrant: true, applyAfter: true},
		"the apply, then the pass's grant":         {ownGrant: true, applyFirst: true},
	} {
		t.Run(name, func(t *testing.T) {
			r, c, start := grantFixture(t, old, apply, leaderTestPod("a", time.Hour, true))
			if tc.newerStored {
				stored := storedMS(t, c, start)
				setMeteringGrant(stored, newer)
				require.NoError(t, c.Status().Update(context.Background(), stored))
			}
			ctx := withMeteringStatusBase(context.Background(), start)
			msCopy := start.DeepCopy()
			if tc.applyFirst {
				moveByWorkloadConfig(ctx, t, r, msCopy, "first")
			}
			if tc.ownGrant {
				require.NoError(t, r.ensureMeteringLeader(ctx, msCopy,
					[]*corev1.Pod{leaderTestPod("a", time.Hour, true)}, make([]ObjectStatus, 1), false))
			}
			if tc.applyAfter {
				moveByWorkloadConfig(ctx, t, r, msCopy, "after")
			}
			setCond(msCopy, other)

			err := r.patchMiniService(ctx, start, msCopy)
			got := storedMS(t, c, start)
			g, _ := meteringGrantOf(got)
			if tc.wantConflict {
				assert.True(t, apierrors.IsConflict(err), "the stale pass conflicts: %v", err)
				assert.True(t, g.equal(newer), "the newer grant stays: %s", g)
				return
			}
			require.NoError(t, err)
			want, _ := meteringGrantOf(msCopy)
			assert.True(t, g.equal(want), "the pass's grant is stored: %s, want %s", g, want)
			assert.NotNil(t, cond(got, "Other"), "the pass's conditions are stored")
			if tc.applyFirst {
				// The apply moved the stored version past the status base: the grant write conflicts and waits for
				// the prompt pass.
				assert.True(t, g.equal(old), "the grant waits for the next pass: %s", g)
			}
		})
	}
	t.Run("a failed read is returned", func(t *testing.T) {
		r, _, start := grantFixture(t, old, apply)
		r.apiReader = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return apierrors.NewServiceUnavailable("try again")
			},
		})
		ctx := withMeteringStatusBase(context.Background(), start)
		msCopy := start.DeepCopy()
		moveByWorkloadConfig(ctx, t, r, msCopy, "after")
		setCond(msCopy, other)
		err := r.patchMiniService(ctx, start, msCopy)
		assert.True(t, apierrors.IsServiceUnavailable(err), "the cause is wrapped: %v", err)
	})
}
