/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package clusterdump

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestGPUPodAccountingSkipsTerminalPodsAndReportsAPIErrors(t *testing.T) {
	request := corev1.ResourceRequirements{Requests: corev1.ResourceList{gpuResourceName: resource.MustParse("2")}}
	var objects []runtime.Object
	for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed, corev1.PodRunning} {
		objects = append(objects, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: string(phase), Namespace: "fixture"}, Spec: corev1.PodSpec{NodeName: "fixture-node", Containers: []corev1.Container{{Name: "worker", Resources: request}}}, Status: corev1.PodStatus{Phase: phase}})
	}
	kube := k8sfake.NewSimpleClientset(objects...)
	pc := &PlaneCollector{Kube: kube}
	var warnings []string
	byNode, unscheduled := pc.gpuRequestsByNode(context.Background(), &warnings)
	assert.Equal(t, map[string]int64{"fixture-node": 2}, byNode)
	assert.Zero(t, unscheduled)
	assert.Empty(t, warnings)
	cause := errors.New("fixture pod listing denied")
	kube.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, cause })
	byNode, unscheduled = pc.gpuRequestsByNode(context.Background(), &warnings)
	assert.Empty(t, byNode)
	assert.Zero(t, unscheduled)
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], cause.Error())
}

func TestGPUBackendTotalsIgnoreMalformedEntriesAndDecodeJSONNumbers(t *testing.T) {
	obj := map[string]interface{}{"status": map[string]interface{}{"gpuUsage": map[string]interface{}{
		"fixture":   map[string]interface{}{"capacity": float64(8), "allocated": float64(2), "available": float64(6)},
		"malformed": "not-an-object",
	}}}
	capacity, allocated, available := backendGPUTotals(obj)
	assert.Equal(t, int64(8), capacity)
	assert.Equal(t, int64(2), allocated)
	assert.Equal(t, int64(6), available)
	assert.Equal(t, int64(8), backendGPUCapacity(obj))
	capacity, allocated, available = backendGPUTotals(map[string]interface{}{})
	assert.Zero(t, capacity)
	assert.Zero(t, allocated)
	assert.Zero(t, available)
}

func TestNodeDiagnosticsReportDiskPressureWithoutInventingReadiness(t *testing.T) {
	node := &corev1.Node{Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
		{Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue},
		{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
	}}}
	assert.Equal(t, []string{"DiskPressure"}, nodePressures(node))
	assert.False(t, nodeReady(node))
}

func TestCollectorDefaultClockUsesUTC(t *testing.T) {
	got := (&PlaneCollector{}).now()
	assert.False(t, got.IsZero())
	assert.Equal(t, time.UTC, got.Location())
}

func TestCollectedPodsSortByNamespaceBeforeName(t *testing.T) {
	kube := k8sfake.NewSimpleClientset(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "z-namespace", Name: "a-pod"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "a-namespace", Name: "z-pod"}},
	)
	pc := &PlaneCollector{Kube: kube, Namespaces: []string{"z-namespace", "a-namespace"}, NowFunc: nowFunc}
	rows, err := pc.collectPods(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, "a-namespace", rows[0].Namespace)
	assert.Equal(t, "z-namespace", rows[1].Namespace)
}

var fixedNow = time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

func nowFunc() time.Time { return fixedNow }

// fakeHelm is a test double for HelmRunner.
type fakeHelm struct {
	releases []HelmRelease
	err      error
}

func (f *fakeHelm) ListReleases(_ context.Context, _ string) ([]HelmRelease, error) {
	return f.releases, f.err
}

func newDynamicFake(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	// Register every GVR the compute-plane collector may LIST (the always-on
	// ICMS/GPU summaries list icmsrequests; the fake panics on an unregistered
	// resource, whereas the real client returns a handled NotFound).
	gvrToListKind := map[schema.GroupVersionResource]string{
		nvcfBackendGVR: "NVCFBackendList",
		icmsRequestGVR: "ICMSRequestList",
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, gvrToListKind, objs...)
}

func readyNode(name string, gpu int64) *corev1.Node {
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	if gpu > 0 {
		n.Status.Capacity = corev1.ResourceList{
			gpuResourceName: *resource.NewQuantity(gpu, resource.DecimalSI),
		}
	}
	return n
}

func runningPod(ns, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         ns,
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-2 * time.Hour)),
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Ready: true}}},
	}
}

func crashingPod(ns, name string, restarts int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         ns,
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-10 * time.Minute)),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Ready:        false,
				RestartCount: restarts,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
				},
			}},
		},
	}
}

func warningEvent(ns, name, reason, msg string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: name + "-evt", Namespace: ns},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: name},
		Type:           corev1.EventTypeWarning,
		Reason:         reason,
		Message:        msg,
		LastTimestamp:  metav1.NewTime(fixedNow.Add(-1 * time.Minute)),
	}
}

func nvcfBackend(name, agentStatus, version string, gpuCapacity int64) *unstructured.Unstructured {
	status := map[string]interface{}{"agentStatus": agentStatus}
	if gpuCapacity > 0 {
		status["gpuUsage"] = map[string]interface{}{
			"H100": map[string]interface{}{"capacity": gpuCapacity},
		}
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "nvcf.nvidia.io/v1",
		"kind":       "NVCFBackend",
		"metadata": map[string]interface{}{
			"name":              name,
			"namespace":         "nvca-operator",
			"creationTimestamp": fixedNow.Add(-48 * time.Hour).Format(time.RFC3339),
		},
		"spec":   map[string]interface{}{"version": version},
		"status": status,
	}}
}

func TestPlaneCollector_ControlPlane(t *testing.T) {
	kube := k8sfake.NewSimpleClientset(
		readyNode("cp-node-1", 0),
		runningPod("nvcf", "nvcf-api-aaa"),
		crashingPod("nvcf", "reval-bbb", 5),
		warningEvent("nvcf", "reval-bbb", "BackOff", "Back-off restarting failed container"),
	)
	pc := &PlaneCollector{
		Role:       RoleControlPlane,
		Context:    "k3d-ncp-local-cp",
		Kube:       kube,
		Helm:       &fakeHelm{releases: []HelmRelease{{Name: "nats", Namespace: "nats-system", Chart: "nats-1.2.3", AppVersion: "1.2.3", Status: "deployed"}}},
		Namespaces: ControlPlaneNamespaces(),
		NowFunc:    nowFunc,
	}

	snap := pc.collect(context.Background())

	assert.Equal(t, RoleControlPlane, snap.Role)
	assert.Equal(t, 1, snap.Nodes.Ready)
	assert.Equal(t, 1, snap.Nodes.Total)
	assert.Equal(t, int64(0), snap.Nodes.GPUCount)
	assert.Len(t, snap.HelmReleases, 1)
	assert.Len(t, snap.Pods, 2, "both pods collected regardless of health")
	assert.Len(t, snap.Events, 1)
	assert.Empty(t, snap.NVCFBackends, "no NVCFBackend on control plane")
	assert.Empty(t, snap.Warnings)
}

func TestPlaneCollector_HelmNotInstalled(t *testing.T) {
	kube := k8sfake.NewSimpleClientset(readyNode("cp-node-1", 0))
	pc := &PlaneCollector{
		Role:       RoleControlPlane,
		Context:    "k3d-ncp-local-cp",
		Kube:       kube,
		Helm:       &fakeHelm{err: errors.New("helm not found in PATH")},
		Namespaces: ControlPlaneNamespaces(),
		NowFunc:    nowFunc,
	}

	snap := pc.collect(context.Background())

	assert.Empty(t, snap.HelmReleases)
	require.NotEmpty(t, snap.Warnings)
	assert.Contains(t, strings.Join(snap.Warnings, "\n"), "helm: helm not found in PATH")
}

func TestPlaneCollector_ComputePlane(t *testing.T) {
	kube := k8sfake.NewSimpleClientset(readyNode("gpu-node-1", 8))
	dyn := newDynamicFake(nvcfBackend("ncp-local-compute-1", "Healthy", "2.1.0", 8))
	pc := &PlaneCollector{
		Role:       RoleComputePlane,
		Context:    "k3d-ncp-local-compute-1",
		Kube:       kube,
		Dynamic:    dyn,
		Helm:       &fakeHelm{releases: []HelmRelease{{Name: "nvca-operator", Namespace: "nvca-operator", Status: "deployed"}}},
		Namespaces: ComputePlaneNamespaces(),
		NowFunc:    nowFunc,
	}

	snap := pc.collect(context.Background())

	assert.Equal(t, int64(8), snap.Nodes.GPUCount)
	require.Len(t, snap.NVCFBackends, 1)
	b := snap.NVCFBackends[0]
	assert.Equal(t, "ncp-local-compute-1", b.Name)
	assert.Equal(t, "Healthy", b.AgentStatus)
	assert.Equal(t, "2.1.0", b.NVCAVersion)
	assert.Equal(t, int64(8), b.GPUCapacity)
	assert.Equal(t, "2d", b.Age.String())
	assert.Empty(t, snap.Warnings)
}

func TestCollector_SplitCluster(t *testing.T) {
	control := PlaneCollector{
		Role: RoleControlPlane, Context: "cp", Kube: k8sfake.NewSimpleClientset(readyNode("cp", 0)),
		Helm: &fakeHelm{}, Namespaces: ControlPlaneNamespaces(), NowFunc: nowFunc,
	}
	compute := &PlaneCollector{
		Role: RoleComputePlane, Context: "compute", Kube: k8sfake.NewSimpleClientset(readyNode("gpu", 4)),
		Dynamic: newDynamicFake(), Helm: &fakeHelm{}, Namespaces: ComputePlaneNamespaces(), NowFunc: nowFunc,
	}
	c := &Collector{Control: &control, Compute: compute}

	d, err := c.Collect(context.Background())
	require.NoError(t, err)

	assert.Equal(t, fixedNow, d.CollectedAt)
	require.NotNil(t, d.ControlPlane)
	require.NotNil(t, d.ComputePlane)
	assert.Equal(t, RoleComputePlane, d.ComputePlane.Role)
	assert.Equal(t, int64(4), d.ComputePlane.Nodes.GPUCount)
}

func TestCollector_SingleCluster(t *testing.T) {
	control := PlaneCollector{
		Role: RoleControlPlane, Context: "cp", Kube: k8sfake.NewSimpleClientset(readyNode("cp", 0)),
		Helm: &fakeHelm{}, Namespaces: ControlPlaneNamespaces(), NowFunc: nowFunc,
	}
	c := &Collector{Control: &control}

	d, err := c.Collect(context.Background())
	require.NoError(t, err)
	require.NotNil(t, d.ControlPlane)
	assert.Nil(t, d.ComputePlane, "compute plane omitted in single-cluster mode")
}

func TestCollector_ComputeOnly(t *testing.T) {
	compute := &PlaneCollector{
		Role: RoleComputePlane, Context: "compute", Kube: k8sfake.NewSimpleClientset(readyNode("gpu", 4)),
		Dynamic: newDynamicFake(), Helm: &fakeHelm{}, Namespaces: ComputePlaneNamespaces(), NowFunc: nowFunc,
	}
	c := &Collector{Compute: compute}

	d, err := c.Collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, fixedNow, d.CollectedAt)
	assert.Nil(t, d.ControlPlane, "control plane omitted in compute-only mode")
	require.NotNil(t, d.ComputePlane)
	assert.Equal(t, RoleComputePlane, d.ComputePlane.Role)
}

func TestRenderText_ShowsAllPods(t *testing.T) {
	d := Dump{
		CollectedAt: fixedNow,
		ControlPlane: &PlaneSnapshot{
			Role:    RoleControlPlane,
			Context: "k3d-ncp-local-cp",
			Pods: []PodRow{
				{Namespace: "nvcf", Name: "nvcf-api-aaa", Ready: "1/1", Status: "Running", Age: HumanDuration(2 * time.Hour)},
				{Namespace: "nvcf", Name: "reval-bbb", Ready: "0/1", Status: "CrashLoopBackOff", Restarts: 5, Age: HumanDuration(10 * time.Minute)},
			},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, RenderText(&buf, d))
	out := buf.String()

	assert.Contains(t, out, "Pods  2 total, 1 unhealthy")
	assert.Contains(t, out, "reval-bbb", "unhealthy pod shown")
	assert.Contains(t, out, "CrashLoopBackOff")
	assert.Contains(t, out, "nvcf-api-aaa", "all pods shown, including healthy")
}

func TestRenderText_NoPods(t *testing.T) {
	d := Dump{
		CollectedAt:  fixedNow,
		ControlPlane: &PlaneSnapshot{Role: RoleControlPlane},
	}

	var buf bytes.Buffer
	require.NoError(t, RenderText(&buf, d))
	out := buf.String()

	idx := strings.Index(out, "Pods  0 total, 0 unhealthy")
	require.GreaterOrEqual(t, idx, 0)
	assert.Contains(t, out[idx:], "(none)")
}

func TestRenderJSON_IncludesAllPods(t *testing.T) {
	d := Dump{
		CollectedAt: fixedNow,
		ControlPlane: &PlaneSnapshot{
			Role: RoleControlPlane,
			Pods: []PodRow{
				{Namespace: "nvcf", Name: "healthy", Ready: "1/1", Status: "Running", Age: HumanDuration(time.Hour)},
				{Namespace: "nvcf", Name: "broken", Ready: "0/1", Status: "CrashLoopBackOff", Age: HumanDuration(time.Minute)},
			},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, RenderJSON(&buf, d))
	out := buf.String()

	assert.Contains(t, out, "\"healthy\"", "JSON carries all pods including healthy ones")
	assert.Contains(t, out, "\"broken\"")
	assert.Contains(t, out, "\"age\": \"1h\"", "duration renders as human string in JSON")
}

func TestHumanizeDuration(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{45 * time.Second, "45s"},
		{10 * time.Minute, "10m"},
		{3 * time.Hour, "3h"},
		{50 * time.Hour, "2d"},
		{-5 * time.Second, "0s"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, humanizeDuration(tc.d))
	}
}

func TestPodReason(t *testing.T) {
	row := podRow(crashingPod("nvcf", "x", 3), fixedNow)
	assert.Equal(t, "CrashLoopBackOff", row.Status)
	assert.Equal(t, int32(3), row.Restarts)
	assert.Equal(t, "0/1", row.Ready)
}

func TestCollectNodesDetails(t *testing.T) {
	old := func(name string) *corev1.Node {
		n := readyNode(name, 0)
		n.CreationTimestamp = metav1.NewTime(fixedNow.Add(-time.Hour))
		n.Status.NodeInfo.KubeletVersion = "v1.30.1"
		return n
	}
	worker := old("worker-b")
	worker.Labels = map[string]string{"node-role.kubernetes.io/worker": "", "node-role.kubernetes.io/control-plane": ""}
	worker.Spec.Unschedulable = true
	worker.Status.Capacity = corev1.ResourceList{gpuResourceName: *resource.NewQuantity(4, resource.DecimalSI)}
	worker.Status.Conditions = append(worker.Status.Conditions,
		corev1.NodeCondition{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionTrue},
		corev1.NodeCondition{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
		corev1.NodeCondition{Type: corev1.NodePIDPressure, Status: corev1.ConditionTrue},
		corev1.NodeCondition{Type: corev1.NodeNetworkUnavailable, Status: corev1.ConditionTrue})
	notReady := old("worker-a")
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	pc := &PlaneCollector{Kube: k8sfake.NewSimpleClientset(worker, notReady), NowFunc: nowFunc}

	summary, rows, err := pc.collectNodes(context.Background())
	require.NoError(t, err)
	assert.Equal(t, NodeSummary{Ready: 1, Total: 2, GPUCount: 4}, summary)
	require.Len(t, rows, 2)
	assert.Equal(t, "worker-a", rows[0].Name)
	assert.False(t, rows[0].Ready)
	assert.Equal(t, "<none>", rows[0].Roles)
	assert.Equal(t, "worker-b", rows[1].Name)
	assert.True(t, rows[1].Ready)
	assert.False(t, rows[1].Schedulable)
	assert.Equal(t, "control-plane,worker", rows[1].Roles)
	assert.Equal(t, int64(4), rows[1].GPU)
	assert.Equal(t, "v1.30.1", rows[1].KubeletVersion)
	assert.Equal(t, []string{"MemoryPressure", "PIDPressure", "NetworkUnavailable"}, rows[1].Pressures)
	assert.Equal(t, HumanDuration(time.Hour), rows[1].Age)
}

func TestPodReasonPrecedence(t *testing.T) {
	cases := []struct {
		name   string
		status corev1.PodStatus
		want   string
	}{
		{name: "pod reason wins", status: corev1.PodStatus{Reason: "Evicted", ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "Pending"}}}}}, want: "Evicted"},
		{name: "waiting reason", status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}}, want: "ImagePullBackOff"},
		{name: "terminated reason", status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Error"}}}}}, want: "Error"},
		{name: "empty", status: corev1.PodStatus{}, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, podReason(&corev1.Pod{Status: tc.status}))
		})
	}
}

func TestEventTimeSelection(t *testing.T) {
	last, event, first := fixedNow.Add(-time.Minute), fixedNow.Add(-2*time.Minute), fixedNow.Add(-3*time.Minute)
	cases := []struct {
		name  string
		event corev1.Event
		want  time.Time
	}{
		{name: "last timestamp", event: corev1.Event{LastTimestamp: metav1.NewTime(last), EventTime: metav1.NewMicroTime(event), FirstTimestamp: metav1.NewTime(first)}, want: last},
		{name: "event time", event: corev1.Event{EventTime: metav1.NewMicroTime(event), FirstTimestamp: metav1.NewTime(first)}, want: event},
		{name: "first timestamp", event: corev1.Event{FirstTimestamp: metav1.NewTime(first)}, want: first},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.want, eventTime(&tc.event)) })
	}
}

func TestCollectNVCFBackendsSortedAndUnknownFallback(t *testing.T) {
	missing := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "nvcf.nvidia.io/v1", "kind": "NVCFBackend",
		"metadata": map[string]interface{}{"name": "backend-a", "namespace": "nvca-operator", "creationTimestamp": fixedNow.Add(-time.Hour).Format(time.RFC3339)},
	}}
	pc := &PlaneCollector{Dynamic: newDynamicFake(nvcfBackend("backend-z", "Healthy", "2.0", 3), missing), NowFunc: nowFunc}
	rows, err := pc.collectNVCFBackends(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, "backend-a", rows[0].Name)
	assert.Equal(t, "Unknown", rows[0].AgentStatus)
	assert.Empty(t, rows[0].NVCAVersion)
	assert.Equal(t, HumanDuration(time.Hour), rows[0].Age)
	assert.Equal(t, "backend-z", rows[1].Name)
	assert.Equal(t, "Healthy", rows[1].AgentStatus)
	assert.Equal(t, "2.0", rows[1].NVCAVersion)
	assert.Equal(t, int64(3), rows[1].GPUCapacity)
}

func TestCollectorTextHelperBoundaries(t *testing.T) {
	t.Run("pod health", func(t *testing.T) {
		cases := []struct {
			name string
			row  PodRow
			want bool
		}{
			{name: "succeeded", row: PodRow{Status: "Succeeded"}, want: true},
			{name: "completed", row: PodRow{Status: "Completed"}, want: true},
			{name: "running and ready", row: PodRow{Status: "Running", Ready: "2/2"}, want: true},
			{name: "running with no containers", row: PodRow{Status: "Running", Ready: "0/0"}},
			{name: "running but unready", row: PodRow{Status: "Running", Ready: "1/2"}},
			{name: "malformed readiness", row: PodRow{Status: "Running", Ready: "ready"}},
			{name: "other status", row: PodRow{Status: "Pending", Ready: "1/1"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				assert.Equal(t, tc.want, podRowHealthy(tc.row))
			})
		}
	})

	t.Run("readiness parsing", func(t *testing.T) {
		cases := []struct {
			input        string
			ready, total int
			ok           bool
		}{
			{input: "3/4", ready: 3, total: 4, ok: true},
			{input: "3", ready: 0, total: 0},
			{input: "x/4", ready: 0, total: 0},
			{input: "/4", ready: 0, total: 0},
		}
		for _, tc := range cases {
			ready, total, ok := parseReady(tc.input)
			assert.Equal(t, tc.ready, ready, tc.input)
			assert.Equal(t, tc.total, total, tc.input)
			assert.Equal(t, tc.ok, ok, tc.input)
		}
	})

	t.Run("truncation", func(t *testing.T) {
		assert.Equal(t, "short text", truncate("short\ntext", 20))
		assert.Equal(t, "abc", truncate("abcdef", 3))
		assert.Equal(t, "abc...", truncate("abcdefgh", 6))
	})
}

func TestCollectEventsRetainsSortedRowsWhenNamespaceFails(t *testing.T) {
	const goodNamespace = "events-good"
	const badNamespace = "events-bad"
	sentinel := errors.New("event list failed")

	var events []runtime.Object
	for i := 0; i < maxEventsPerNamespace+3; i++ {
		name := fmt.Sprintf("event-%02d", (i*7)%(maxEventsPerNamespace+3))
		event := warningEvent(goodNamespace, name, "BackOff", "warning")
		// Deliberately insert oldest first and vary names independently from time.
		event.LastTimestamp = metav1.NewTime(fixedNow.Add(time.Duration(i-(maxEventsPerNamespace+3)) * time.Minute))
		events = append(events, event)
	}
	kube := k8sfake.NewSimpleClientset(events...)
	kube.PrependReactor("list", "events", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == badNamespace {
			return true, nil, sentinel
		}
		return false, nil, nil
	})

	pc := &PlaneCollector{Kube: kube, Namespaces: []string{goodNamespace, badNamespace}}
	rows, err := pc.collectEvents(context.Background())

	require.ErrorIs(t, err, sentinel)
	require.Len(t, rows, maxEventsPerNamespace)
	for i, row := range rows {
		assert.Equal(t, goodNamespace, row.Namespace)
		newestEventIndex := maxEventsPerNamespace + 2 - i
		name := fmt.Sprintf("event-%02d", (newestEventIndex*7)%(maxEventsPerNamespace+3))
		assert.Equal(t, "pod/"+name, row.Object, "rows should be sorted most recent first")
	}
}

func TestPlaneCollector_ProbeFailuresReturnPartialSnapshot(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	nodeErr := errors.New("node list failed")
	podErr := errors.New("pod list failed")
	eventErr := errors.New("event list failed")
	versionErr := errors.New("version probe failed")
	kube.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nodeErr
	})
	kube.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, podErr
	})
	kube.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, eventErr
	})
	kube.PrependReactor("get", "version", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, versionErr
	})
	release := HelmRelease{Name: "nats", Namespace: "nats-system", Status: "deployed"}
	pc := &PlaneCollector{
		Role: RoleControlPlane, Context: "cp", Kube: kube,
		Helm:       &fakeHelm{releases: []HelmRelease{release}},
		Namespaces: []string{"nvcf"}, NowFunc: nowFunc,
	}

	snap := pc.collect(context.Background())

	assert.Equal(t, RoleControlPlane, snap.Role)
	require.Len(t, snap.HelmReleases, 1)
	assert.Equal(t, release, snap.HelmReleases[0])
	assert.Empty(t, snap.KubernetesVersion)
	warnings := strings.Join(snap.Warnings, "\n")
	assert.Contains(t, warnings, "nodes: node list failed")
	assert.Contains(t, warnings, "pods: pod list failed")
	assert.Contains(t, warnings, "events: event list failed")
	assert.Contains(t, warnings, "kubernetes version: version probe failed")
}

func TestDeepPlaneCollectorPreservesProbeFailureEvidence(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	sentinel := errors.New("fixture probe denied")
	kube.PrependReactor("*", "*", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, sentinel })
	kinds := allCoreListKinds()
	for _, gvr := range nvcaStackGVRs {
		kinds[gvr] = gvr.Resource + "List"
	}
	kinds[nvcfBackendGVR], kinds[icmsRequestGVR] = "NVCFBackendList", "ICMSRequestList"
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds)
	dc.PrependReactor("*", "*", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, sentinel })
	pc := &PlaneCollector{Role: RoleComputePlane, Context: "fixture", Kube: kube, Dynamic: dc, Helm: &localCoverageHelmDetails{fakeHelm: fakeHelm{err: sentinel}}, Namespaces: []string{"fixture"}, Options: DumpOptions{Sections: map[string]bool{SectionAll: true}}, NowFunc: nowFunc}
	snapshot := pc.collect(context.Background())
	assert.Equal(t, "fixture", snapshot.Context)
	warnings := strings.Join(snapshot.Warnings, "\n")
	for _, section := range []string{"nodes", "pods", "events", "helm", "kubernetes version", "nvcfbackend", "deployments in fixture", "list pods in fixture"} {
		assert.Contains(t, warnings, section)
	}
	assert.Contains(t, warnings, "fixture probe denied")
	assert.NotEmpty(t, snapshot.Warnings)
}
