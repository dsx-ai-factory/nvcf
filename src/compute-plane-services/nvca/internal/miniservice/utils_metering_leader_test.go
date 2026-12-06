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
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/miniservice"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

func leaderTestPod(name string, age time.Duration, serving, leader bool) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: haNS, UID: types.UID("uid-" + name),
			CreationTimestamp: metav1.NewTime(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC).Add(-age))},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: common.UtilsContainerName}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: common.UtilsContainerName, Ready: serving}}},
	}
	cond := corev1.ConditionFalse
	if serving {
		cond = corev1.ConditionTrue
	}
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: cond}}
	if leader {
		p.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{
			Leader: true, Since: p.CreationTimestamp.UTC()}.String()}
	}
	return p
}

func TestPickMeteringLeader(t *testing.T) {
	ok := func(n int) []ObjectStatus { return make([]ObjectStatus, n) }
	name := func(p *corev1.Pod) string {
		if p == nil {
			return ""
		}
		return p.Name
	}

	t.Run("oldest serving replica", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, true, false), leaderTestPod("old", time.Hour, true, false)}
		assert.Equal(t, "old", name(pickMeteringLeader(pods, ok(2), false)))
	})
	t.Run("a current leader that still serves keeps the mark", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, true, true), leaderTestPod("old", time.Hour, true, false)}
		assert.Equal(t, "young", name(pickMeteringLeader(pods, ok(2), false)))
	})
	t.Run("a leader that stops serving loses the mark to a serving replica", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("old", time.Hour, false, true), leaderTestPod("young", time.Minute, true, false)}
		assert.Equal(t, "young", name(pickMeteringLeader(pods, ok(2), false)))
	})
	t.Run("none serving: the oldest live replica, so initialization is metered", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, false, false), leaderTestPod("old", time.Hour, false, false)}
		assert.Equal(t, "old", name(pickMeteringLeader(pods, ok(2), false)))
	})
	t.Run("none serving: a replica with running utils before an older Pending one", func(t *testing.T) {
		pending := leaderTestPod("pending", time.Hour, false, true)
		pending.Status.Phase = corev1.PodPending
		pending.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		running := leaderTestPod("running", time.Minute, false, false)
		running.Status.ContainerStatuses[0].State = corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC))}}
		assert.Equal(t, "running", name(pickMeteringLeader([]*corev1.Pod{pending, running}, ok(2), false)),
			"the mark moves from the Pending replica to the one whose utils runs")
	})
	t.Run("terminating, finished and terminally failed replicas never lead", func(t *testing.T) {
		term := leaderTestPod("terminating", 3*time.Hour, true, true)
		term.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		done := leaderTestPod("done", 2*time.Hour, false, false)
		done.Status.Phase = corev1.PodSucceeded
		bad := leaderTestPod("bad", time.Hour, false, false)
		live := leaderTestPod("live", time.Minute, false, false)
		got := pickMeteringLeader([]*corev1.Pod{term, done, bad, live},
			[]ObjectStatus{{}, {}, {TerminalBad: true}, {}}, false)
		assert.Equal(t, "live", name(got))
	})
	t.Run("no qualifying replica: no leader", func(t *testing.T) {
		bad := leaderTestPod("bad", time.Hour, false, false)
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{bad}, []ObjectStatus{{TerminalBad: true}}, false))
	})
	t.Run("worker-readiness mode keeps a serving replica with a failed sidecar", func(t *testing.T) {
		// The worker is ready; the sidecar exceeded the degradation timeout, so the pod is terminally bad.
		sidecarDown := leaderTestPod("sidecar", time.Hour, true, true)
		sidecarDown.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"}}
		statuses := []ObjectStatus{{TerminalBad: true}}
		assert.Equal(t, "sidecar", name(pickMeteringLeader([]*corev1.Pod{sidecarDown}, statuses, true)),
			"the replica serves under the health summary, so it keeps metering")
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{sidecarDown}, statuses, false),
			"the aggressive mode needs every container ready")

		unreachable := sidecarDown.DeepCopy()
		unreachable.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{unreachable}, statuses, true),
			"a pod the node controller marked not ready does not serve")
	})
}

func TestEnsureMeteringLeaderMovesTheMark(t *testing.T) {
	old := leaderTestPod("old", time.Hour, false, true)
	young := leaderTestPod("young", time.Minute, true, false)
	c, _ := newFakeClient(mgrScheme, old, young)
	r := &Reconciler{Client: c}
	pods := []*corev1.Pod{old.DeepCopy(), young.DeepCopy()}
	require.NoError(t, r.ensureMeteringLeader(context.Background(), nil, pods, make([]ObjectStatus, 2), false))

	got := func(n string) *corev1.Pod {
		p := &corev1.Pod{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: n}, p))
		return p
	}
	assert.False(t, isMeteringLeader(got("old")), "the replica that stopped serving loses the mark")
	assert.True(t, isMeteringLeader(got("young")), "the serving replica gets the mark")

	// A second pass changes nothing.
	pods = []*corev1.Pod{got("old"), got("young")}
	require.NoError(t, r.ensureMeteringLeader(context.Background(), nil, pods, make([]ObjectStatus, 2), false))
	assert.True(t, isMeteringLeader(got("young")))
}

func TestMeteringLeaderMarkFormat(t *testing.T) {
	since := time.Date(2026, 12, 3, 10, 0, 0, 123000000, time.UTC)
	started := time.Date(2026, 12, 3, 10, 0, 41, 0, time.UTC)
	m := meteringLeaderMark{Leader: true, UtilsStarted: started, Since: since}
	assert.Equal(t, "utils=2026-12-03T10:00:41Z;since=2026-12-03T10:00:00.123Z", m.String())
	got, ok := parseMeteringLeaderMark(m.String())
	require.True(t, ok)
	assert.Equal(t, m, got)

	initMark := meteringLeaderMark{Leader: true, Since: since}
	assert.Equal(t, "utils=init;since=2026-12-03T10:00:00.123Z", initMark.String())
	got, ok = parseMeteringLeaderMark(initMark.String())
	require.True(t, ok)
	assert.Equal(t, initMark, got)

	until := meteringLeaderMark{Until: since}
	got, ok = parseMeteringLeaderMark(until.String())
	require.True(t, ok)
	assert.False(t, got.Leader)
	assert.True(t, got.Until.Equal(since))

	for _, bad := range []string{"", "true", "utils=x;since=2026-12-03T10:00:00Z", "utils=1", "since=2026-12-03T10:00:00Z",
		"utils=1;since=2026-12-03T10:00:00Z;x=1", "until=yesterday",
		"utils=1;since=2026-12-03T10:00:00Z"} { // the earlier restart-count form is not a leader mark any more
		_, ok := parseMeteringLeaderMark(bad)
		assert.False(t, ok, bad)
	}
}

// TestEnsureMeteringLeaderMarks covers the mark values: the first leader's interval starts at the pod's creation, a
// later one at the designation, a restarted leader is confirmed again with a new since, and a demoted one gets until=.
func TestEnsureMeteringLeaderMarks(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	prev := meteringNow
	meteringNow = func() time.Time { return now }
	t.Cleanup(func() { meteringNow = prev })
	ctx := context.Background()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS}}

	setup := func(objs ...client.Object) (*Reconciler, func(string) *corev1.Pod, func() *appsv1.Deployment) {
		c, _ := newFakeClient(mgrScheme, objs...)
		get := func(n string) *corev1.Pod {
			p := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: n}, p))
			return p
		}
		getDep := func() *appsv1.Deployment {
			d := &appsv1.Deployment{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, d))
			return d
		}
		return &Reconciler{Client: c}, get, getDep
	}
	mark := func(p *corev1.Pod) meteringLeaderMark {
		m, ok := parseMeteringLeaderMark(p.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok, "mark %q", p.Annotations[MeteringLeaderAnnotation])
		return m
	}

	t.Run("first designation starts at the pod's creation and is recorded on the Deployment", func(t *testing.T) {
		a := leaderTestPod("a", time.Hour, false, false)
		r, get, getDep := setup(a, dep.DeepCopy())
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("a")}, make([]ObjectStatus, 1), false))
		m := mark(get("a"))
		assert.True(t, m.Leader)
		assert.True(t, m.Since.Equal(a.CreationTimestamp.Time), "since %s", m.Since)
		assert.Equal(t, "uid-a", getDep().Annotations[meteringLeaderAssignedAnnotation], "the record names the first leader")
	})
	t.Run("the record is written before the mark: a failed record leaves no mark", func(t *testing.T) {
		a := leaderTestPod("a", time.Hour, false, false)
		c, _ := newFakeClient(mgrScheme, a, dep.DeepCopy())
		failing := interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					return errors.New("unavailable")
				}
				return c.Patch(ctx, obj, patch, opts...)
			}})
		d := &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), d))
		p := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), p))
		require.Error(t, (&Reconciler{Client: failing}).ensureMeteringLeader(ctx, d, []*corev1.Pod{p}, make([]ObjectStatus, 1), false))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), p))
		assert.NotContains(t, p.Annotations, MeteringLeaderAnnotation, "no replica meters before the record exists")
	})
	t.Run("a recorded first leader whose mark was never written is still the first designation", func(t *testing.T) {
		a := leaderTestPod("a", time.Hour, false, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "uid-a"}
		r, get, getDep := setup(a, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("a")}, make([]ObjectStatus, 1), false))
		assert.True(t, mark(get("a")).Since.Equal(a.CreationTimestamp.Time), "backdated to the pod's creation")
	})
	t.Run("the recorded first leader returning after another replica held the grant is not backdated", func(t *testing.T) {
		// a's first mark was never written; b took the grant, metered and is gone.
		a := leaderTestPod("a", time.Hour, false, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-b"}
		r, get, getDep := setup(a, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("a")}, make([]ObjectStatus, 1), false))
		m := mark(get("a"))
		assert.True(t, m.Leader)
		assert.True(t, m.Since.After(now), "b may have metered: a starts after the vanished-leader margin, since %s", m.Since)
		assert.Equal(t, "uid-a", getDep().Annotations[meteringLeaderHolderAnnotation])
	})
	t.Run("a record for another pod is an earlier designation", func(t *testing.T) {
		b := leaderTestPod("b", time.Hour, false, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "uid-a"}
		r, get, getDep := setup(b, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("b")}, make([]ObjectStatus, 1), false))
		assert.False(t, mark(get("b")).Since.Equal(b.CreationTimestamp.Time), "never backdated into time already metered")
	})
	t.Run("a later designation starts now and the old leader gets until=now", func(t *testing.T) {
		old := leaderTestPod("old", time.Hour, false, true)
		young := leaderTestPod("young", time.Minute, true, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true"}
		r, get, getDep := setup(old, young, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("old"), get("young")}, make([]ObjectStatus, 2), false))
		assert.True(t, mark(get("young")).Since.Equal(now))
		om := mark(get("old"))
		assert.False(t, om.Leader)
		assert.True(t, om.Until.Equal(now))
	})
	t.Run("a mark on any replica counts as an earlier designation", func(t *testing.T) {
		gone := leaderTestPod("gone", 2*time.Hour, false, false)
		gone.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: now}.String()}
		gone.Status.Phase = corev1.PodSucceeded
		b := leaderTestPod("b", time.Minute, true, false)
		r, get, getDep := setup(gone, b, dep.DeepCopy())
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("gone"), get("b")}, make([]ObjectStatus, 2), false))
		// Not backdated to creation; no replica holds a leader value any more, so the vanished-leader margin applies.
		assert.True(t, mark(get("b")).Since.Equal(now.Add(vanishedLeaderMargin)), "not backdated to creation")
	})
	t.Run("a restart before the grant's start keeps the vanished-leader margin", func(t *testing.T) {
		granted := now.Add(vanishedLeaderMargin / 2)
		l := leaderTestPod("l", time.Hour, true, false)
		l.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{
			Leader: true, UtilsStarted: now.Add(-time.Hour), Since: granted}.String()}
		restarted := now.Add(-time.Second).Truncate(time.Second)
		l.Status.ContainerStatuses[0].RestartCount = 1
		l.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restarted)}
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true",
			meteringLeaderHolderAnnotation:      "uid-l",
			meteringLeaderHolderSinceAnnotation: granted.Format(time.RFC3339Nano)}
		r, get, getDep := setup(l, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("l")}, make([]ObjectStatus, 1), false))
		m := mark(get("l"))
		assert.True(t, m.UtilsStarted.Equal(restarted), "names the restarted container")
		assert.True(t, m.Since.Equal(granted), "the grant's start is kept, not moved back to now")
	})
	t.Run("a restarted leader is not the leader until confirmed again", func(t *testing.T) {
		first := now.Add(-time.Hour)
		l := leaderTestPod("l", time.Hour, true, false)
		l.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{
			Leader: true, UtilsStarted: first, Since: first}.String()}
		restarted := now.Add(-time.Minute).Truncate(time.Second)
		l.Status.ContainerStatuses[0].RestartCount = 1
		l.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restarted)}
		assert.False(t, isMeteringLeader(l), "mark for the previous utils process")
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true"}
		r, get, getDep := setup(l, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("l")}, make([]ObjectStatus, 1), false))
		m := mark(get("l"))
		assert.True(t, m.Leader)
		assert.True(t, m.UtilsStarted.Equal(restarted), "names the restarted container")
		assert.True(t, m.Since.Equal(now))
		assert.True(t, isMeteringLeader(get("l")))
	})
	t.Run("worker-init led; when utils starts the mark names it and keeps since", func(t *testing.T) {
		l := leaderTestPod("l", time.Hour, true, true) // utils=init, since = creation
		created := l.CreationTimestamp.UTC()
		started := now.Add(-30 * time.Second).Truncate(time.Second)
		l.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}
		assert.False(t, isMeteringLeader(l), "an init mark does not name a running utils container")
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true"}
		r, get, getDep := setup(l, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("l")}, make([]ObjectStatus, 1), false))
		m := mark(get("l"))
		assert.True(t, m.UtilsStarted.Equal(started))
		assert.True(t, m.Since.Equal(created), "the interval worker-init started continues")
		assert.True(t, isMeteringLeader(get("l")))
	})
	t.Run("the previous leader's pod is gone: the new interval starts after a margin", func(t *testing.T) {
		b := leaderTestPod("b", time.Minute, true, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true"}
		r, get, getDep := setup(b, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("b")}, make([]ObjectStatus, 1), false))
		assert.True(t, mark(get("b")).Since.Equal(now.Add(vanishedLeaderMargin)))
	})
	t.Run("the previous leader's pod is terminating: the new interval starts after a margin", func(t *testing.T) {
		old := leaderTestPod("old", time.Hour, true, true)
		old.DeletionTimestamp = &metav1.Time{Time: now}
		old.Finalizers = []string{"test/keep"} // a fake client needs a finalizer to keep a deleted object
		young := leaderTestPod("young", time.Minute, true, false)
		d := dep.DeepCopy()
		d.Annotations = map[string]string{meteringLeaderAssignedAnnotation: "true"}
		r, get, getDep := setup(old, young, d)
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("old"), get("young")}, make([]ObjectStatus, 2), false))
		assert.True(t, mark(get("young")).Since.Equal(now.Add(vanishedLeaderMargin)))
		assert.False(t, mark(get("old")).Leader)
	})
	t.Run("an earlier true value is replaced by until=", func(t *testing.T) {
		x := leaderTestPod("x", time.Hour, false, false)
		x.Annotations = map[string]string{MeteringLeaderAnnotation: "true"}
		y := leaderTestPod("y", time.Minute, true, false)
		r, get, getDep := setup(x, y, dep.DeepCopy())
		require.NoError(t, r.ensureMeteringLeader(ctx, getDep(), []*corev1.Pod{get("x"), get("y")}, make([]ObjectStatus, 2), false))
		assert.False(t, mark(get("x")).Leader)
		assert.True(t, mark(get("y")).Since.Equal(now), "an earlier mark existed, so no backdating")
	})
}

func TestMeteringLeaderTemplateSupport(t *testing.T) {
	dep, _, err := buildUtilsDeployment(haMS(), preparedUtilsPod("6"), 2)
	require.NoError(t, err)
	require.NotNil(t, dep)
	spec := dep.Spec.Template.Spec

	envOf := func(c corev1.Container, name string) *corev1.EnvVar {
		for i := range c.Env {
			if c.Env[i].Name == name {
				return &c.Env[i]
			}
		}
		return nil
	}
	check := func(c corev1.Container) {
		t.Helper()
		e := envOf(c, utilsHAReplicaEnv)
		require.NotNil(t, e, "%s: %s missing", c.Name, utilsHAReplicaEnv)
		assert.Equal(t, "true", e.Value)
		mounted := false
		for _, m := range c.VolumeMounts {
			mounted = mounted || (m.Name == utilsPodInfoVolume && m.MountPath == utilsPodInfoMountPath && m.ReadOnly)
		}
		assert.True(t, mounted, "%s: pod info not mounted", c.Name)
		assert.Nil(t, envOf(c, "POD_NAME"), "no Kubernetes API access is set up")
	}
	for _, c := range spec.Containers {
		if c.Name == common.UtilsContainerName {
			check(c)
		}
	}
	for _, c := range spec.InitContainers {
		if c.Name == common.InitContainerName {
			check(c)
		}
	}
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == utilsPodInfoVolume {
			vol = &spec.Volumes[i]
		}
		assert.Nil(t, spec.Volumes[i].Projected, "no projected API token volume")
	}
	require.NotNil(t, vol)
	require.NotNil(t, vol.DownwardAPI)
	assert.Equal(t, []corev1.DownwardAPIVolumeFile{{Path: utilsPodInfoAnnotationsFile,
		FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations"}}}, vol.DownwardAPI.Items,
		"only the pod's annotations")

	// The bare utils pod the planner returns is never changed: it meters as today, without waiting for a leader mark.
	c, _ := newFakeClient(mgrScheme)
	ui, err := (&Reconciler{ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModeNone}, Client: c}).
		utilsInfraObject(context.Background(), logr.Discard(), haMS(), preparedUtilsPod("6"))
	require.NoError(t, err)
	bare, ok := ui.Apply.(*corev1.Pod)
	require.True(t, ok, "expected the bare utils pod, got %T", ui.Apply)
	for _, c := range append(append([]corev1.Container{}, bare.Spec.InitContainers...), bare.Spec.Containers...) {
		assert.Nil(t, envOf(c, utilsHAReplicaEnv), "container %s", c.Name)
		for _, m := range c.VolumeMounts {
			assert.NotEqual(t, utilsPodInfoVolume, m.Name, "container %s", c.Name)
		}
	}
	for _, v := range bare.Spec.Volumes {
		assert.NotEqual(t, utilsPodInfoVolume, v.Name)
	}
}

// With delegated worker tokens the prepared utils pod runs as the worker ServiceAccount, and the HA Deployment keeps it.
func TestUtilsDeploymentKeepsTheWorkerServiceAccount(t *testing.T) {
	pod := preparedUtilsPod("6")
	injectWorkerTokenVolume(pod, "cluster-1")
	dep, _, err := buildUtilsDeployment(haMS(), pod, 2)
	require.NoError(t, err)
	require.NotNil(t, dep)
	assert.Equal(t, miniservice.WorkerServiceAccountName, dep.Spec.Template.Spec.ServiceAccountName)
}

// TestMarkFirstMeteringLeaderDuringInit runs the install gate while it still waits for init containers: it marks a
// replica, so worker-init of the first leader can meter the startup from the pod's creation.
func TestMarkFirstMeteringLeaderDuringInit(t *testing.T) {
	ctx := context.Background()
	ms := haMS()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: haNS, UID: "rs-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", UtilsDeploymentName, "dep-uid")}}}
	p := leaderTestPod("utils-a", time.Minute, false, false)
	p.OwnerReferences = []metav1.OwnerReference{ctrlRef("ReplicaSet", "utils-h1", "rs-uid")}
	p.Spec.InitContainers = []corev1.Container{{Name: "init"}}
	p.Status.Phase = corev1.PodPending
	// A pending pod older than the scheduling timeout counts as failed, so its age must be relative to the real clock.
	p.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second))
	c, _ := newFakeClient(mgrScheme, dep, rs, p)
	r := &Reconciler{Client: c, now: time.Now,
		ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()}}
	stored := &appsv1.Deployment{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), stored))
	proceed, _, err := r.haUtilsInitState(ctx, ms, &nvcav2beta1.ICMSRequest{}, stored)
	require.NoError(t, err)
	assert.False(t, proceed, "the install still waits for init containers")

	got := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "utils-a"}, got))
	m, ok := parseMeteringLeaderMark(got.Annotations[MeteringLeaderAnnotation])
	require.True(t, ok)
	assert.True(t, m.Leader)
	assert.True(t, m.Since.Equal(p.CreationTimestamp.Time), "first leader: since is the pod's creation")
}

// TestEnsureMeteringLeaderConvergesFromTheEarlierFormat checks that an instance whose mark is in the earlier
// restart-count format is rewritten once, and that the next reconciliations write nothing.
func TestEnsureMeteringLeaderConvergesFromTheEarlierFormat(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	prev := meteringNow
	t.Cleanup(func() { meteringNow = prev })

	started := metav1.NewTime(time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC))
	a := leaderTestPod("a", time.Hour, true, false)
	a.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: started}
	a.Annotations = map[string]string{MeteringLeaderAnnotation: "utils=0;since=2026-12-03T11:00:00Z"}
	b := leaderTestPod("b", time.Minute, true, false)
	b.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: started}
	b.Annotations = map[string]string{MeteringLeaderAnnotation: "until=2026-12-03T11:30:00Z"}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
		Annotations: map[string]string{meteringLeaderAssignedAnnotation: "true"}}}
	c, _ := newFakeClient(mgrScheme, a, b, dep)
	r := &Reconciler{Client: c}
	list := func() []*corev1.Pod {
		var out []*corev1.Pod
		for _, n := range []string{"a", "b"} {
			p := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: n}, p))
			out = append(out, p)
		}
		return out
	}
	versions := func() []string {
		var v []string
		for _, p := range list() {
			v = append(v, p.ResourceVersion)
		}
		return v
	}
	d := &appsv1.Deployment{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, d))

	meteringNow = func() time.Time { return now }
	require.NoError(t, r.ensureMeteringLeader(ctx, d, list(), make([]ObjectStatus, 2), false))
	assert.True(t, isMeteringLeader(list()[0]), "the earlier format is rewritten to the current one")
	after := versions()
	for i := 1; i <= 3; i++ {
		meteringNow = func() time.Time { return now.Add(time.Duration(i) * time.Second) }
		require.NoError(t, r.ensureMeteringLeader(ctx, d, list(), make([]ObjectStatus, 2), false))
		assert.Equal(t, after, versions(), "reconciliation %d must not write again", i)
	}
}

// TestEnsureMeteringLeaderSkipsAStaleView checks that a mark is never written from a pod view older than the API
// server's (a lagging cache): the patch carries the read resource version and the conflict ends the pass without error.
func TestEnsureMeteringLeaderSkipsAStaleView(t *testing.T) {
	ctx := context.Background()
	a := leaderTestPod("a", time.Hour, true, false)
	a.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC))}
	c, _ := newFakeClient(mgrScheme, a)
	stale := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), stale))
	fresh := stale.DeepCopy()
	fresh.Labels = map[string]string{"changed": "true"}
	require.NoError(t, c.Update(ctx, fresh))

	require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, nil, []*corev1.Pod{stale}, make([]ObjectStatus, 1), false))
	got := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), got))
	assert.NotContains(t, got.Annotations, MeteringLeaderAnnotation, "no mark is written from a stale view")

	require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, nil, []*corev1.Pod{got}, make([]ObjectStatus, 1), false))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), got))
	assert.True(t, isMeteringLeader(got), "the next pass with a current view marks the leader")
}

// TestEnsureMeteringLeaderFencesStaleViews is the two-leader race: pass 1 marked A, and pass 2 reads A from a cache that
// still shows it unmarked while B serves. The Deployment's holder record makes pass 2 demote A with A's version first,
// so the stale view conflicts and B is not marked; with current views the mark moves.
func TestEnsureMeteringLeaderFencesStaleViews(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	prev := meteringNow
	meteringNow = func() time.Time { return now }
	t.Cleanup(func() { meteringNow = prev })

	type world struct {
		r              *Reconciler
		staleA, freshA *corev1.Pod
		staleDep       *appsv1.Deployment
		get            func(string) *corev1.Pod
		getDep         func() *appsv1.Deployment
	}
	setup := func(t *testing.T) world {
		t.Helper()
		a := leaderTestPod("a", time.Hour, false, false)
		b := leaderTestPod("b", time.Minute, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a"}}}
		c, _ := newFakeClient(mgrScheme, a, b, dep)
		w := world{r: &Reconciler{Client: c}}
		w.get = func(n string) *corev1.Pod {
			p := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: n}, p))
			return p
		}
		w.getDep = func() *appsv1.Deployment {
			d := &appsv1.Deployment{}
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, d))
			return d
		}
		w.staleA, w.staleDep = w.get("a"), w.getDep()
		// Pass 1 (as the API server has it now): holder A on the Deployment, then A's leader mark.
		d := w.getDep()
		d.Annotations[meteringLeaderHolderAnnotation] = "uid-a"
		require.NoError(t, c.Update(ctx, d))
		w.freshA = w.get("a")
		w.freshA.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{
			Leader: true, Since: now.Add(-time.Hour)}.String()}
		require.NoError(t, c.Update(ctx, w.freshA))
		return w
	}

	t.Run("stale view of the holder", func(t *testing.T) {
		w := setup(t)
		require.NoError(t, w.r.ensureMeteringLeader(ctx, w.getDep(), []*corev1.Pod{w.staleA, w.get("b")}, make([]ObjectStatus, 2), false))
		assert.True(t, carriesLeaderValue(w.get("a")), "A keeps its mark until it is demoted with its current version")
		assert.False(t, carriesLeaderValue(w.get("b")), "B is not marked while A may still lead")
	})
	t.Run("stale view of the Deployment", func(t *testing.T) {
		w := setup(t)
		require.NoError(t, w.r.ensureMeteringLeader(ctx, w.staleDep, []*corev1.Pod{w.staleA, w.get("b")}, make([]ObjectStatus, 2), false))
		assert.False(t, carriesLeaderValue(w.get("b")), "the holder record is written with the Deployment's version")
		assert.Equal(t, "uid-a", w.getDep().Annotations[meteringLeaderHolderAnnotation])
	})
	t.Run("current views move the mark", func(t *testing.T) {
		w := setup(t)
		require.NoError(t, w.r.ensureMeteringLeader(ctx, w.getDep(), []*corev1.Pod{w.get("a"), w.get("b")}, make([]ObjectStatus, 2), false))
		assert.False(t, carriesLeaderValue(w.get("a")))
		assert.True(t, isMeteringLeader(w.get("b")))
		assert.Equal(t, "uid-b", w.getDep().Annotations[meteringLeaderHolderAnnotation])
		assert.Equal(t, "uid-a", w.getDep().Annotations[meteringLeaderAssignedAnnotation], "the first-leader record stays")
	})
}

// TestEnsureMeteringLeaderRetriesAFailedHandoffWithoutAGap covers a handoff whose second write failed: the retry starts
// the new interval at the demoted leader's until=, not later, wherever the earlier pass stopped.
func TestEnsureMeteringLeaderRetriesAFailedHandoffWithoutAGap(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	prev := meteringNow
	meteringNow = func() time.Time { return now }
	t.Cleanup(func() { meteringNow = prev })
	cutoff := now.Add(-time.Minute)

	run := func(t *testing.T, holder string, holderSince time.Time) meteringLeaderMark {
		t.Helper()
		a := leaderTestPod("a", time.Hour, false, false)
		a.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: cutoff}.String()}
		b := leaderTestPod("b", time.Minute, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: holder}}}
		if !holderSince.IsZero() {
			dep.Annotations[meteringLeaderHolderSinceAnnotation] = holderSince.Format(time.RFC3339Nano)
		}
		c, _ := newFakeClient(mgrScheme, a, b, dep)
		get := func(obj client.Object, name string) {
			require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: name}, obj))
		}
		ga, gb, gd := &corev1.Pod{}, &corev1.Pod{}, &appsv1.Deployment{}
		get(ga, "a")
		get(gb, "b")
		get(gd, UtilsDeploymentName)
		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, gd, []*corev1.Pod{ga, gb}, make([]ObjectStatus, 2), false))
		get(gb, "b")
		m, ok := parseMeteringLeaderMark(gb.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok)
		require.True(t, m.Leader)
		return m
	}

	t.Run("the Deployment write failed: A is still the holder", func(t *testing.T) {
		m := run(t, "uid-a", time.Time{})
		assert.True(t, m.Since.Equal(cutoff), "since %s, want the demotion time %s", m.Since, cutoff)
	})
	t.Run("the pod mark failed: B is the holder with a recorded since", func(t *testing.T) {
		m := run(t, "uid-b", cutoff)
		assert.True(t, m.Since.Equal(cutoff), "since %s, want the recorded since %s", m.Since, cutoff)
	})
	t.Run("A to B to A: the holder's older until= does not override its newer grant", func(t *testing.T) {
		// A led and was demoted at cutoff; B led and was demoted at later; the grant moved back to A (holder A,
		// since later) but A's mark kept its old until=. The retry starts at later, not at the older cutoff.
		later := now.Add(-10 * time.Second)
		a := leaderTestPod("a", time.Hour, true, false)
		a.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: cutoff}.String()}
		b := leaderTestPod("b", time.Minute, false, false)
		b.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: later}.String()}
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-a",
				meteringLeaderHolderSinceAnnotation: later.Format(time.RFC3339Nano)}}}
		got, ok := pendingGrantSince(dep, []*corev1.Pod{a, b}, a)
		require.True(t, ok)
		assert.True(t, got.Equal(later), "since %s, want the current grant %s", got, later)
	})
	t.Run("an until= of a replica that is not the holder is not reused", func(t *testing.T) {
		m := run(t, "uid-gone", time.Time{})
		assert.True(t, m.Since.Equal(now.Add(vanishedLeaderMargin)), "since %s", m.Since)
	})
	t.Run("a holder whose grant never reached its pod gets no cutoff", func(t *testing.T) {
		// A stopped at cutoff and B holds the grant since cutoff, but B's pod mark was never written. A is preferred
		// again: B must not get an until= that a later retry would take as the end of an interval.
		a := leaderTestPod("a", time.Hour, true, false)
		a.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: cutoff}.String()}
		b := leaderTestPod("b", time.Minute, false, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-b",
				meteringLeaderHolderSinceAnnotation: cutoff.Format(time.RFC3339Nano)}}}
		c, _ := newFakeClient(mgrScheme, a, b, dep)
		ga, gb, gd := &corev1.Pod{}, &corev1.Pod{}, &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, gd))
		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, gd, []*corev1.Pod{ga, gb}, make([]ObjectStatus, 2), false))

		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		_, marked := gb.Annotations[MeteringLeaderAnnotation]
		assert.False(t, marked, "no cutoff on a holder that never metered")
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		m, ok := parseMeteringLeaderMark(ga.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok)
		require.True(t, m.Leader)
		assert.True(t, m.Since.Equal(cutoff), "since %s, want the recorded since %s", m.Since, cutoff)
	})
	t.Run("a leader that vanished before its demotion was stored: the successor waits the margin", func(t *testing.T) {
		gone := leaderTestPod("a", time.Hour, false, true)
		gone.ResourceVersion = "7" // the version it was listed at, so the checked patch can be built
		b := leaderTestPod("b", time.Minute, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-a",
				meteringLeaderHolderSinceAnnotation: gone.CreationTimestamp.UTC().Format(time.RFC3339Nano)}}}
		// The listed pod a is no longer in the API server: its demotion patch returns NotFound.
		base, _ := newFakeClient(mgrScheme, b, dep)
		notFound := 0
		c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				err := cl.Patch(ctx, obj, patch, opts...)
				if obj.GetName() == "a" && apierrors.IsNotFound(err) {
					notFound++
				}
				return err
			}})
		gb, gd := &corev1.Pod{}, &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, gd))
		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, gd, []*corev1.Pod{gone, gb}, make([]ObjectStatus, 2), false))
		assert.Positive(t, notFound, "the demotion reached the API server and found the pod gone")

		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		m, ok := parseMeteringLeaderMark(gb.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok)
		require.True(t, m.Leader)
		assert.True(t, m.Since.Equal(now.Add(vanishedLeaderMargin)), "since %s, want the margin after now", m.Since)
	})
	t.Run("a holder that vanished during fencing: the recorded cutoff is not reused", func(t *testing.T) {
		// A holds a newer grant since grantedAt, but the cached pod still shows an older until=. A may have received the
		// grant, metered and vanished before the cache saw it, so B starts after the margin, not at grantedAt.
		grantedAt := now.Add(-30 * time.Second)
		gone := leaderTestPod("a", time.Hour, false, false)
		gone.ResourceVersion = "7"
		gone.Annotations = map[string]string{MeteringLeaderAnnotation: meteringLeaderMark{Until: cutoff}.String()}
		b := leaderTestPod("b", time.Minute, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-a",
				meteringLeaderHolderSinceAnnotation: grantedAt.Format(time.RFC3339Nano)}}}
		c, _ := newFakeClient(mgrScheme, b, dep)
		gb, gd := &corev1.Pod{}, &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, gd))
		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, gd, []*corev1.Pod{gone, gb}, make([]ObjectStatus, 2), false))

		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "b"}, gb))
		m, ok := parseMeteringLeaderMark(gb.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok)
		require.True(t, m.Leader)
		assert.True(t, m.Since.Equal(now.Add(vanishedLeaderMargin)), "since %s, want the margin after now", m.Since)
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, gd))
		assert.Equal(t, now.Add(vanishedLeaderMargin).Format(time.RFC3339Nano),
			gd.Annotations[meteringLeaderHolderSinceAnnotation], "the recorded grant start is the one B uses")
	})
	t.Run("a stale view that still names this pod as holder does not mark it", func(t *testing.T) {
		// The cache names A as holder; the API server already moved the grant to B. A's renewal must not proceed.
		a := leaderTestPod("a", time.Hour, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-a",
				meteringLeaderHolderSinceAnnotation: a.CreationTimestamp.UTC().Format(time.RFC3339Nano)}}}
		c, _ := newFakeClient(mgrScheme, a, dep)
		ga, stale := &corev1.Pod{}, &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, stale))
		moved := stale.DeepCopy()
		moved.Annotations[meteringLeaderHolderAnnotation] = "uid-b"
		require.NoError(t, c.Update(ctx, moved))

		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, stale, []*corev1.Pod{ga}, make([]ObjectStatus, 1), false))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		assert.NotContains(t, ga.Annotations, MeteringLeaderAnnotation, "the stale view ends the pass before the mark")
	})
	t.Run("the original leader holding a later grant again is not backdated", func(t *testing.T) {
		// A's first mark failed, B took over and vanished, A got a new grant at regrant and that mark failed too. The
		// retry reuses the recorded start; only the original grant starts at A's creation.
		regrant := now.Add(-20 * time.Second)
		a := leaderTestPod("a", time.Hour, true, false)
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS,
			Annotations: map[string]string{meteringLeaderAssignedAnnotation: "uid-a", meteringLeaderHolderAnnotation: "uid-a",
				meteringLeaderHolderSinceAnnotation: regrant.Format(time.RFC3339Nano)}}}
		c, _ := newFakeClient(mgrScheme, a, dep)
		ga, gd := &corev1.Pod{}, &appsv1.Deployment{}
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, gd))
		require.NoError(t, (&Reconciler{Client: c}).ensureMeteringLeader(ctx, gd, []*corev1.Pod{ga}, make([]ObjectStatus, 1), false))

		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "a"}, ga))
		m, ok := parseMeteringLeaderMark(ga.Annotations[MeteringLeaderAnnotation])
		require.True(t, ok)
		require.True(t, m.Leader)
		assert.True(t, m.Since.Equal(regrant), "since %s, want the recorded start %s", m.Since, regrant)
	})
}
