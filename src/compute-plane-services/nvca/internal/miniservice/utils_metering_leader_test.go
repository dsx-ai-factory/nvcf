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
	"path"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/miniservice"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
)

// storedMS returns the MiniService as stored.
func storedMS(t *testing.T, c client.Client, ms *v1alpha1.MiniService) *v1alpha1.MiniService {
	t.Helper()
	got := &v1alpha1.MiniService{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(ms), got))
	return got
}

// leaderTestPod is a running utils replica created age before 2026-12-03, serving or not.
func leaderTestPod(name string, age time.Duration, serving bool) *corev1.Pod {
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
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, true), leaderTestPod("old", time.Hour, true)}
		assert.Equal(t, "old", name(pickMeteringLeader(pods, ok(2), false, "")))
	})
	t.Run("the holder that still serves keeps the grant", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, true), leaderTestPod("old", time.Hour, true)}
		assert.Equal(t, "young", name(pickMeteringLeader(pods, ok(2), false, "uid-young")))
	})
	t.Run("a holder that stops serving loses the grant to a serving replica", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("old", time.Hour, false), leaderTestPod("young", time.Minute, true)}
		assert.Equal(t, "young", name(pickMeteringLeader(pods, ok(2), false, "uid-old")))
	})
	t.Run("none serving: the oldest live replica, so initialization is metered", func(t *testing.T) {
		pods := []*corev1.Pod{leaderTestPod("young", time.Minute, false), leaderTestPod("old", time.Hour, false)}
		assert.Equal(t, "old", name(pickMeteringLeader(pods, ok(2), false, "")))
	})
	t.Run("none serving: a replica with running utils before an older Pending one", func(t *testing.T) {
		pending := leaderTestPod("pending", time.Hour, false)
		pending.Status.Phase = corev1.PodPending
		pending.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		running := leaderTestPod("running", time.Minute, false)
		running.Status.ContainerStatuses[0].State = corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC))}}
		assert.Equal(t, "running",
			name(pickMeteringLeader([]*corev1.Pod{pending, running}, ok(2), false, "uid-pending")),
			"the grant moves from the Pending replica to the one whose utils runs")
	})
	t.Run("none serving: a replica running worker-init before an older one that has not started", func(t *testing.T) {
		notStarted := leaderTestPod("not-started", time.Hour, false)
		notStarted.Status.Phase = corev1.PodPending
		notStarted.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		initializing := leaderTestPod("initializing", time.Minute, false)
		initializing.Status.Phase = corev1.PodPending
		initializing.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		initializing.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: common.InitContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		assert.Equal(t, "initializing",
			name(pickMeteringLeader([]*corev1.Pod{notStarted, initializing}, ok(2), false, "uid-not-started")),
			"the grant moves from the replica that has not started to the one running worker-init")
		running := leaderTestPod("running", time.Second, false)
		running.Status.ContainerStatuses[0].State = corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC))}}
		assert.Equal(t, "running",
			name(pickMeteringLeader([]*corev1.Pod{notStarted, initializing, running}, ok(3), false, "uid-initializing")),
			"a replica whose utils runs still comes before one running worker-init")
	})
	t.Run("terminating, finished and terminally failed replicas never lead", func(t *testing.T) {
		term := leaderTestPod("terminating", 3*time.Hour, true)
		term.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		done := leaderTestPod("done", 2*time.Hour, false)
		done.Status.Phase = corev1.PodSucceeded
		bad := leaderTestPod("bad", time.Hour, false)
		live := leaderTestPod("live", time.Minute, false)
		got := pickMeteringLeader([]*corev1.Pod{term, done, bad, live},
			[]ObjectStatus{{}, {}, {TerminalBad: true}, {}}, false, "uid-terminating")
		assert.Equal(t, "live", name(got))
	})
	t.Run("no qualifying replica: no leader", func(t *testing.T) {
		bad := leaderTestPod("bad", time.Hour, false)
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{bad}, []ObjectStatus{{TerminalBad: true}}, false, ""))
	})
	t.Run("worker-readiness mode keeps a serving replica with a failed sidecar", func(t *testing.T) {
		// The worker is ready; the sidecar exceeded the degradation timeout, so the pod is terminally bad.
		sidecarDown := leaderTestPod("sidecar", time.Hour, true)
		sidecarDown.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"}}
		statuses := []ObjectStatus{{TerminalBad: true}}
		assert.Equal(t, "sidecar", name(pickMeteringLeader([]*corev1.Pod{sidecarDown}, statuses, true, "")),
			"the replica serves under the health summary, so it keeps metering")
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{sidecarDown}, statuses, false, ""),
			"the aggressive mode needs every container ready")

		unreachable := sidecarDown.DeepCopy()
		unreachable.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		assert.Nil(t, pickMeteringLeader([]*corev1.Pod{unreachable}, statuses, true, ""),
			"a pod the node controller marked not ready does not serve")
	})
}

func TestMeteringLeaderTemplateSupport(t *testing.T) {
	dep, _, err := buildUtilsDeployment(haMS(), preparedUtilsPod("6"), 2)
	require.NoError(t, err)
	require.NotNil(t, dep)
	spec := dep.Spec.Template.Spec

	// The worker's side of the contract, as literals: src/libraries/go/worker/metering/leader.go reads these names, and
	// NVCA cannot import them. A rename on the NVCA side alone must fail here.
	const (
		workerHAReplicaEnv      = "NVCF_UTILS_HA_REPLICA"
		workerGrantAnnotation   = "nvca.nvcf.nvidia.io/metering-grant"
		workerPodInfoAnnotation = "/var/run/nvcf/pod-info/annotations"
	)
	assert.Equal(t, workerGrantAnnotation, MeteringGrantAnnotation)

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
		e := envOf(c, workerHAReplicaEnv)
		require.NotNil(t, e, "%s: %s missing", c.Name, workerHAReplicaEnv)
		assert.Equal(t, "true", e.Value)
		mounted := false
		for _, m := range c.VolumeMounts {
			mounted = mounted || (m.Name == utilsPodInfoVolume && m.ReadOnly &&
				path.Join(m.MountPath, utilsPodInfoAnnotationsFile) == workerPodInfoAnnotation)
		}
		assert.True(t, mounted, "%s: %s not mounted read-only", c.Name, workerPodInfoAnnotation)
		assert.Nil(t, envOf(c, "POD_NAME"), "no Kubernetes API access is set up")
	}
	foundUtils, foundInit := false, false
	for _, c := range spec.Containers {
		if c.Name == common.UtilsContainerName {
			foundUtils = true
			check(c)
		}
	}
	for _, c := range spec.InitContainers {
		if c.Name == common.InitContainerName {
			foundInit = true
			check(c)
		}
	}
	require.True(t, foundUtils, "template has no %s container", common.UtilsContainerName)
	require.True(t, foundInit, "template has no %s init container", common.InitContainerName)
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == utilsPodInfoVolume {
			vol = &spec.Volumes[i]
		}
		if spec.Volumes[i].Name != miniserviceWorkerTokenVolumeName {
			assert.Nil(t, spec.Volumes[i].Projected, "no projected API token volume")
		}
	}
	require.NotNil(t, vol)
	require.NotNil(t, vol.DownwardAPI)
	assert.Equal(t, []corev1.DownwardAPIVolumeFile{{Path: utilsPodInfoAnnotationsFile,
		FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations"}}}, vol.DownwardAPI.Items,
		"only the pod's annotations")

	// The bare utils pod the planner returns is never changed: it meters as today, without waiting for a grant.
	c, _ := newFakeClient(mgrScheme)
	ui, err := (&Reconciler{ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModeNone}, Client: c}).
		utilsInfraObject(context.Background(), logr.Discard(), haMS(), preparedUtilsPod("6"))
	require.NoError(t, err)
	bare, ok := ui.Apply.(*corev1.Pod)
	require.True(t, ok, "expected the bare utils pod, got %T", ui.Apply)
	bareContainers := append(append([]corev1.Container{}, bare.Spec.InitContainers...), bare.Spec.Containers...)
	require.NotEmpty(t, bareContainers)
	bareNames := map[string]bool{}
	for _, c := range bareContainers {
		bareNames[c.Name] = true
		assert.Nil(t, envOf(c, utilsHAReplicaEnv), "container %s", c.Name)
		for _, m := range c.VolumeMounts {
			assert.NotEqual(t, utilsPodInfoVolume, m.Name, "container %s", c.Name)
		}
	}
	require.True(t, bareNames[common.UtilsContainerName], "bare pod has no %s container", common.UtilsContainerName)
	require.True(t, bareNames[common.InitContainerName], "bare pod has no %s init container", common.InitContainerName)
	for _, v := range bare.Spec.Volumes {
		assert.NotEqual(t, utilsPodInfoVolume, v.Name)
	}
}

// With delegated worker tokens the prepared utils pod runs as the worker ServiceAccount, and the HA Deployment keeps it.
func TestUtilsDeploymentKeepsTheWorkerServiceAccount(t *testing.T) {
	pod := preparedUtilsPod("6")
	dep, _, err := buildUtilsDeployment(haMS(), pod, 2)
	require.NoError(t, err)
	require.NotNil(t, dep)
	assert.Equal(t, miniservice.WorkerServiceAccountName, dep.Spec.Template.Spec.ServiceAccountName)
}

// TestMarkFirstMeteringLeaderDuringInit runs the install gate while it still waits for init containers: it grants a
// replica metering from its creation, so worker-init of the first leader can meter the startup.
func TestMarkFirstMeteringLeaderDuringInit(t *testing.T) {
	ctx := context.Background()
	ms := haMS()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "utils-h1", Namespace: haNS, UID: "rs-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", UtilsDeploymentName, "dep-uid")}}}
	p := leaderTestPod("utils-a", time.Minute, false)
	p.OwnerReferences = []metav1.OwnerReference{ctrlRef("ReplicaSet", "utils-h1", "rs-uid")}
	p.Spec.InitContainers = []corev1.Container{{Name: "init"}}
	p.Status.Phase = corev1.PodPending
	// A pending pod older than the scheduling timeout counts as failed, so its age must be relative to the real clock.
	p.CreationTimestamp = metav1.NewTime(time.Now().Add(-10 * time.Second).Truncate(time.Second))
	c, _ := newFakeClient(mgrScheme, ms, dep, rs, p)
	r := &Reconciler{Client: c, now: time.Now,
		ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()}}
	stored := &appsv1.Deployment{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), stored))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ms), ms))
	proceed, _, err := r.haUtilsInitState(ctx, ms, &nvcav2beta1.ICMSRequest{}, stored)
	require.NoError(t, err)
	assert.False(t, proceed, "the install still waits for init containers")

	g, ok := meteringGrantOf(storedMS(t, c, ms))
	require.True(t, ok, "the grant is recorded")
	assert.Equal(t, p.UID, g.Pod)
	assert.True(t, g.From.Equal(p.CreationTimestamp.Time), "first grant: from is the pod's creation")
	got := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: haNS, Name: "utils-a"}, got))
	assert.Equal(t, g.podValue(), got.Annotations[MeteringGrantAnnotation])
}

// TestMarkFirstMeteringLeaderUsesTheStatusMode checks that the init gate of an update, which runs while replicas
// already serve, picks the leader as the status path does: in its status mode and with its replica statuses.
func TestMarkFirstMeteringLeaderUsesTheStatusMode(t *testing.T) {
	ctx := context.Background()
	tc := (&k8sutil.TimeConfig{}).Complete()
	leaderAfter := func(t *testing.T, ms *v1alpha1.MiniService, holder types.UID, pods []*corev1.Pod,
		objs ...client.Object) types.UID {
		t.Helper()
		if holder != "" {
			now := time.Now().UTC()
			setMeteringGrant(ms, meteringGrant{Pod: holder, From: now.Add(-time.Minute), To: now.Add(15 * time.Second)})
		}
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid"}}
		all := append([]client.Object{ms, dep}, objs...)
		for _, p := range pods {
			all = append(all, p)
		}
		c, _ := newFakeClient(mgrScheme, all...)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ms), ms))
		r := &Reconciler{Client: c, now: time.Now, ControllerOptions: ControllerOptions{K8sTimeConfig: tc}}
		r.markFirstMeteringLeader(ctx, ms, &nvcav2beta1.ICMSRequest{}, dep, pods)
		g, ok := meteringGrantOf(storedMS(t, c, ms))
		require.True(t, ok, "a grant is recorded")
		return g.Pod
	}
	byWorkerReadiness := func() *v1alpha1.MiniService {
		ms := haMS()
		ms.Spec.WorkloadConfig = &v1alpha1.WorkloadConfig{
			FeatureFlags: map[string]bool{featureflag.StatusByWorkerReadiness: true}}
		return ms
	}

	t.Run("a serving replica with a degraded sidecar keeps the grant in worker-readiness mode", func(t *testing.T) {
		sidecarDegraded := func(t *testing.T) *corev1.Pod {
			t.Helper()
			p := leaderTestPod("utils-old", time.Hour, true)
			p.Spec.NodeName = "node-old" // a reachable node: the sidecar exception holds only there
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "byoo-otel-collector"})
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses,
				corev1.ContainerStatus{Name: "byoo-otel-collector"})
			since := metav1.NewTime(time.Now().Add(-2 * time.Hour))
			p.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady",
					LastTransitionTime: since},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady",
					LastTransitionTime: since},
			}
			require.True(t, getPodStatus(p, tc, time.Minute).TerminalBad, "the sidecar exceeded its degradation timeout")
			return p
		}
		young := func() *corev1.Pod { return leaderTestPod("utils-young", time.Minute, true) }
		assert.Equal(t, types.UID("uid-utils-old"), leaderAfter(t, byWorkerReadiness(), "uid-utils-old",
			[]*corev1.Pod{sidecarDegraded(t), young()}, nodeWithReady("node-old", corev1.ConditionTrue)),
			"the worker serves, so the replica keeps metering")
		assert.Equal(t, types.UID("uid-utils-young"), leaderAfter(t, haMS(), "uid-utils-old",
			[]*corev1.Pod{sidecarDegraded(t), young()}), "the aggressive mode needs every container ready")
	})
	t.Run("a replica the status path fails on an error event loses the grant", func(t *testing.T) {
		old := leaderTestPod("utils-old", time.Hour, true)
		current := leaderTestPod("utils-current", time.Minute, true)
		event := &corev1.Event{ObjectMeta: metav1.ObjectMeta{Name: "utils-current.failed", Namespace: haNS},
			Type: corev1.EventTypeWarning, Reason: "FailedCreate", Message: "Error creating: forbidden",
			InvolvedObject: corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Name: current.Name, Namespace: haNS}}
		assert.Equal(t, types.UID("uid-utils-old"), leaderAfter(t, haMS(), "uid-utils-current",
			[]*corev1.Pod{old, current}, event))
	})
	t.Run("a sidecar exception on an unreachable node loses the grant", func(t *testing.T) {
		old := leaderTestPod("utils-old", time.Hour, true)
		old.Spec.NodeName = "node-lost"
		old.Spec.Containers = append(old.Spec.Containers, corev1.Container{Name: "byoo-otel-collector"})
		old.Status.ContainerStatuses = append(old.Status.ContainerStatuses,
			corev1.ContainerStatus{Name: "byoo-otel-collector"})
		old.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
			{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"},
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"},
		}
		assert.Equal(t, types.UID("uid-utils-young"), leaderAfter(t, byWorkerReadiness(), "uid-utils-old",
			[]*corev1.Pod{old, leaderTestPod("utils-young", time.Minute, true)},
			nodeWithReady("node-lost", corev1.ConditionUnknown)), "the replica on the reachable node serves")
	})
}
