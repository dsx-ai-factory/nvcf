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

package nodefeatures

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

const storageTestNamespace = "kube-system"

type testPodOption func(*v1.Pod)

// newTestPod returns a running pod bound to nodeName, changed by opts.
func newTestPod(name, nodeName string, opts ...testPodOption) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: storageTestNamespace},
		Spec:       v1.PodSpec{NodeName: nodeName},
		Status:     v1.PodStatus{Phase: v1.PodRunning},
	}
	for _, opt := range opts {
		opt(pod)
	}
	return pod
}

// newDaemonSetPod returns a running apps/v1 DaemonSet pod bound to nodeName
// with one container per storage request.
func newDaemonSetPod(name, nodeName string, storage ...string) *v1.Pod {
	return newTestPod(name, nodeName, controlledBy("apps/v1", "DaemonSet"), withContainers(storage...))
}

func controlledBy(apiVersion, kind string) testPodOption {
	return func(pod *v1.Pod) {
		isController := true
		pod.OwnerReferences = append(pod.OwnerReferences, metav1.OwnerReference{
			APIVersion: apiVersion,
			Kind:       kind,
			Name:       "owner",
			UID:        "owner-uid",
			Controller: &isController,
		})
	}
}

func ownedBy(apiVersion, kind string) testPodOption {
	return func(pod *v1.Pod) {
		pod.OwnerReferences = append(pod.OwnerReferences, metav1.OwnerReference{
			APIVersion: apiVersion,
			Kind:       kind,
			Name:       "owner",
			UID:        "owner-uid",
		})
	}
}

// storageContainer returns a container that requests storage, or nothing when storage is empty.
func storageContainer(name, storage string) v1.Container {
	c := v1.Container{Name: name}
	if storage != "" {
		c.Resources.Requests = v1.ResourceList{v1.ResourceEphemeralStorage: resource.MustParse(storage)}
	}
	return c
}

func withContainers(storage ...string) testPodOption {
	return func(pod *v1.Pod) {
		for i, s := range storage {
			pod.Spec.Containers = append(pod.Spec.Containers, storageContainer("c"+string(rune('0'+i)), s))
		}
	}
}

func withInitContainer(storage string, sidecar bool) testPodOption {
	return func(pod *v1.Pod) {
		c := storageContainer("init"+string(rune('0'+len(pod.Spec.InitContainers))), storage)
		if sidecar {
			always := v1.ContainerRestartPolicyAlways
			c.RestartPolicy = &always
		}
		pod.Spec.InitContainers = append(pod.Spec.InitContainers, c)
	}
}

func withOverhead(storage string) testPodOption {
	return func(pod *v1.Pod) {
		pod.Spec.Overhead = v1.ResourceList{v1.ResourceEphemeralStorage: resource.MustParse(storage)}
	}
}

func withPhase(phase v1.PodPhase) testPodOption {
	return func(pod *v1.Pod) {
		pod.Status.Phase = phase
	}
}

func terminating() testPodOption {
	return func(pod *v1.Pod) {
		now := metav1.Now()
		pod.DeletionTimestamp = &now
	}
}

// newStorageTestNode returns a ready V100 node labeled with instanceName that has
// gpuCount GPUs and storage of allocatable ephemeral storage.
func newStorageTestNode(name, instanceName string, gpuCount int64, storage string) *v1.Node {
	resources := v1.ResourceList{
		v1.ResourceCPU:              resource.MustParse("64"),
		v1.ResourceMemory:           resource.MustParse("512Gi"),
		GPUResourceKey:              *resource.NewQuantity(gpuCount, resource.DecimalSI),
		v1.ResourceEphemeralStorage: resource.MustParse(storage),
	}
	return &v1.Node{
		ObjectMeta: newObjectMeta(name, "", map[string]string{
			UniformInstanceTypeLabelKey: instanceName,
			gpuPresentLabelKey:          "true",
			gpuFamilyLabelKey:           "volta",
			gpuMachineLabelKey:          "Google-Compute-Engine",
			gpuMemoryLabelKey:           "32768",
			gpuProductLabelKey:          "V100-SXM2-32GB",
			gpuDriverMajorLabelKey:      "535",
			gpuDriverMinorLabelKey:      "135",
			gpuDriverRevisionLabelKey:   "05",
			osLabelKey:                  "linux",
			cpuArchLabelKey:             "amd64",
		}),
		Status: v1.NodeStatus{
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Capacity:    resources,
			Allocatable: resources.DeepCopy(),
		},
	}
}

// newDynamicClientWithPods returns a dynamic client over nodes. When withPodLister is set,
// the client lists pods from an informer without the node label selector, like the agent's
// cluster-wide pod informer.
func newDynamicClientWithPods(t *testing.T,
	ctx context.Context,
	withPodLister bool,
	nodes []*v1.Node,
	pods []*v1.Pod,
) (Client, kubernetes.Interface) {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	t.Cleanup(cancel)

	opts := DynamicClientOptions{UniformInstanceLabels: true}
	k8sclient := fakek8sclient.NewSimpleClientset()
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(k8sclient, 3*time.Second,
		NewNodeInformerOptions(opts.AttributeFetcher)...)
	podFactory := informers.NewSharedInformerFactory(k8sclient, 3*time.Second)
	ni := nodeFactory.Core().V1().Nodes()
	pi := podFactory.Core().V1().Pods()
	// Register the pod informer before the factory starts, with or without a lister.
	_ = pi.Informer()
	if withPodLister {
		opts.PodLister = pi.Lister()
	}

	dc := NewDynamicClient(&mockGPUAllocationGetter{}, sortingNodeLister{ni.Lister()}, "ON-PREM", opts)

	for _, node := range nodes {
		_, err := k8sclient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	for _, pod := range pods {
		_, err := k8sclient.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
		require.NoError(t, err)
	}

	nodeFactory.Start(ctx.Done())
	podFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), ni.Informer().HasSynced, pi.Informer().HasSynced)

	err := wait.PollUntilContextCancel(ctx, 10*time.Millisecond, true, func(context.Context) (bool, error) {
		return len(ni.Informer().GetStore().List()) == len(nodes) &&
			len(pi.Informer().GetStore().List()) == len(pods), nil
	})
	require.NoError(t, err)

	return dc, k8sclient
}

// instanceTypeStorage returns the storage of every discovered instance type by name.
func instanceTypeStorage(backendGPUs []types.BackendGPU) map[types.InstanceName]resource.Quantity {
	storage := map[types.InstanceName]resource.Quantity{}
	for _, gpu := range backendGPUs {
		for _, it := range gpu.InstanceTypes {
			storage[it.Name] = it.Storage
		}
	}
	return storage
}

// assertQuantities checks that got holds exactly the keys of want, each with an equal quantity.
func assertQuantities[K comparable](t assert.TestingT, want map[K]string, got map[K]resource.Quantity) {
	gotKeys := make([]K, 0, len(got))
	for k := range got {
		gotKeys = append(gotKeys, k)
	}
	wantKeys := make([]K, 0, len(want))
	for k := range want {
		wantKeys = append(wantKeys, k)
	}
	assert.ElementsMatch(t, wantKeys, gotKeys)
	for k, w := range want {
		g, ok := got[k]
		if !ok {
			continue
		}
		wq := resource.MustParse(w)
		assert.Zerof(t, wq.Cmp(g), "%v: want %s, got %s", k, wq.String(), g.String())
	}
}

func TestDaemonSetStorageByNode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		pods []*v1.Pod
		want map[string]string
	}{
		{
			name: "no pods",
			want: map[string]string{},
		},
		{
			name: "one DaemonSet pod",
			pods: []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "10Gi")},
			want: map[string]string{"node-1": "10Gi"},
		},
		{
			name: "DaemonSet pods are summed per node",
			pods: []*v1.Pod{
				newDaemonSetPod("ds-a", "node-1", "10Gi"),
				newDaemonSetPod("ds-b", "node-1", "4Gi", "1Gi"),
				newDaemonSetPod("ds-a-2", "node-2", "10Gi"),
			},
			want: map[string]string{"node-1": "15Gi", "node-2": "10Gi"},
		},
		{
			name: "pods not controlled by an apps DaemonSet are skipped",
			pods: []*v1.Pod{
				newTestPod("rs", "node-1", controlledBy("apps/v1", "ReplicaSet"), withContainers("10Gi")),
				newTestPod("bare", "node-1", withContainers("10Gi")),
				newTestPod("not-controller", "node-1", ownedBy("apps/v1", "DaemonSet"), withContainers("10Gi")),
				newTestPod("other-group", "node-1", controlledBy("example.com/v1", "DaemonSet"), withContainers("10Gi")),
			},
			want: map[string]string{},
		},
		{
			name: "unbound and terminal pods are skipped",
			pods: []*v1.Pod{
				newDaemonSetPod("unbound", "", "10Gi"),
				newTestPod("succeeded", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withContainers("10Gi"), withPhase(v1.PodSucceeded)),
				newTestPod("failed", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withContainers("10Gi"), withPhase(v1.PodFailed)),
			},
			want: map[string]string{},
		},
		{
			name: "pending and terminating bound pods still count",
			pods: []*v1.Pod{
				newTestPod("pending", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withContainers("2Gi"), withPhase(v1.PodPending)),
				newTestPod("terminating", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withContainers("3Gi"), terminating()),
			},
			want: map[string]string{"node-1": "5Gi"},
		},
		{
			name: "pods without a storage request add nothing",
			pods: []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "")},
			want: map[string]string{},
		},
		{
			name: "an init container larger than the containers sets the request",
			pods: []*v1.Pod{
				newTestPod("ds-init", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withInitContainer("6Gi", false), withContainers("1Gi", "1Gi")),
			},
			want: map[string]string{"node-1": "6Gi"},
		},
		{
			name: "sidecar init containers add to the containers",
			pods: []*v1.Pod{
				newTestPod("ds-sidecar", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withInitContainer("1Gi", true), withContainers("2Gi")),
			},
			want: map[string]string{"node-1": "3Gi"},
		},
		{
			name: "pod overhead is added",
			pods: []*v1.Pod{
				newTestPod("ds-overhead", "node-1", controlledBy("apps/v1", "DaemonSet"),
					withContainers("2Gi"), withOverhead("1Gi")),
			},
			want: map[string]string{"node-1": "3Gi"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assertQuantities(t, tt.want, daemonSetStorageByNode(tt.pods))
		})
	}
}

func TestSubDaemonSetStorage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		storage       string
		daemonSet     string
		want          string
		wantExhausted bool
	}{
		{name: "no DaemonSet storage", storage: "100Gi", daemonSet: "0", want: "100Gi"},
		{name: "DaemonSet storage is subtracted", storage: "100Gi", daemonSet: "10Gi", want: "90Gi"},
		{name: "DaemonSet storage equal to allocatable", storage: "100Gi", daemonSet: "100Gi", want: "0",
			wantExhausted: true},
		{name: "DaemonSet storage above allocatable clamps at zero", storage: "100Gi", daemonSet: "150Gi", want: "0",
			wantExhausted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			storage := resource.MustParse(tt.storage)
			got, exhausted := subDaemonSetStorage(storage, resource.MustParse(tt.daemonSet))

			want := resource.MustParse(tt.want)
			assert.Zerof(t, want.Cmp(got), "want %s, got %s", want.String(), got.String())
			assert.Equal(t, tt.wantExhausted, exhausted)
			assert.Zero(t, storage.Cmp(resource.MustParse(tt.storage)), "the input storage must not change")
		})
	}
}

func TestDynamicClient_DaemonSetStorage(t *testing.T) {
	t.Parallel()

	const (
		instA types.InstanceName = "ON-PREM.GPU.V100_A"
		instB types.InstanceName = "ON-PREM.GPU.V100_B"
	)

	tests := []struct {
		name          string
		withPodLister bool
		nodes         []*v1.Node
		pods          []*v1.Pod
		want          map[types.InstanceName]string
	}{
		{
			// 100Gi allocatable, one 10Gi DaemonSet pod, no configured overhead.
			name:          "minimal scenario",
			withPodLister: true,
			nodes:         []*v1.Node{newStorageTestNode("node-1", string(instA), 8, "100Gi")},
			pods:          []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "10Gi")},
			want:          map[types.InstanceName]string{instA: "90Gi"},
		},
		{
			name:          "without a pod lister the allocatable storage is used",
			withPodLister: false,
			nodes:         []*v1.Node{newStorageTestNode("node-1", string(instA), 8, "100Gi")},
			pods:          []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "10Gi")},
			want:          map[types.InstanceName]string{instA: "100Gi"},
		},
		{
			name:          "multiple DaemonSets, other pods ignored",
			withPodLister: true,
			nodes:         []*v1.Node{newStorageTestNode("node-1", string(instA), 8, "100Gi")},
			pods: []*v1.Pod{
				newDaemonSetPod("ds-a", "node-1", "10Gi"),
				newDaemonSetPod("ds-b", "node-1", "5Gi"),
				newDaemonSetPod("ds-no-request", "node-1", ""),
				newTestPod("workload", "node-1", controlledBy("apps/v1", "ReplicaSet"), withContainers("50Gi")),
			},
			want: map[types.InstanceName]string{instA: "85Gi"},
		},
		{
			name:          "heterogeneous nodes subtract their own DaemonSet pods",
			withPodLister: true,
			nodes: []*v1.Node{
				newStorageTestNode("node-1", string(instA), 8, "100Gi"),
				newStorageTestNode("node-2", string(instB), 4, "200Gi"),
			},
			pods: []*v1.Pod{
				newDaemonSetPod("ds-a-1", "node-1", "10Gi"),
				newDaemonSetPod("ds-a-2", "node-2", "10Gi"),
				newDaemonSetPod("ds-b-2", "node-2", "20Gi"),
			},
			want: map[types.InstanceName]string{instA: "90Gi", instB: "170Gi"},
		},
		{
			// A DaemonSet with a node selector, a node that just became ready, or a pod
			// being replaced leaves a node of the type without its DaemonSet pod.
			name:          "nodes of one instance type with DaemonSet pods on only one of them",
			withPodLister: true,
			nodes: []*v1.Node{
				newStorageTestNode("node-1", string(instA), 8, "100Gi"),
				newStorageTestNode("node-2", string(instA), 8, "100Gi"),
			},
			pods: []*v1.Pod{newDaemonSetPod("ds-a-1", "node-1", "10Gi")},
			want: map[types.InstanceName]string{instA: "90Gi"},
		},
		{
			name:          "nodes of one instance type are charged their largest DaemonSet storage",
			withPodLister: true,
			nodes: []*v1.Node{
				newStorageTestNode("node-1", string(instA), 8, "100Gi"),
				newStorageTestNode("node-2", string(instA), 8, "100Gi"),
				newStorageTestNode("node-3", string(instA), 8, "100Gi"),
			},
			pods: []*v1.Pod{
				newDaemonSetPod("ds-a-1", "node-1", "10Gi"),
				newDaemonSetPod("ds-a-2", "node-2", "15Gi"),
				newDaemonSetPod("ds-a-3", "node-3", "5Gi"),
			},
			want: map[types.InstanceName]string{instA: "85Gi"},
		},
		{
			// The largest allocatable storage of the type's nodes is kept, as without a
			// pod lister, and the DaemonSet storage is subtracted from it.
			name:          "nodes of one instance type keep their largest allocatable storage",
			withPodLister: true,
			nodes: []*v1.Node{
				newStorageTestNode("node-1", string(instA), 8, "100Gi"),
				newStorageTestNode("node-2", string(instA), 8, "120Gi"),
			},
			pods: []*v1.Pod{
				newDaemonSetPod("ds-a-1", "node-1", "10Gi"),
				newDaemonSetPod("ds-a-2", "node-2", "10Gi"),
			},
			want: map[types.InstanceName]string{instA: "110Gi"},
		},
		{
			name:          "nodes of one instance type without DaemonSet storage are unchanged",
			withPodLister: true,
			nodes: []*v1.Node{
				newStorageTestNode("node-1", string(instA), 8, "100Gi"),
				newStorageTestNode("node-2", string(instA), 8, "120Gi"),
			},
			want: map[types.InstanceName]string{instA: "120Gi"},
		},
		{
			name:          "exhausted capacity clamps at zero",
			withPodLister: true,
			nodes:         []*v1.Node{newStorageTestNode("node-1", string(instA), 8, "100Gi")},
			pods:          []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "150Gi")},
			want:          map[types.InstanceName]string{instA: "0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := newTestContext()
			dc, _ := newDynamicClientWithPods(t, ctx, tt.withPodLister, tt.nodes, tt.pods)

			backendGPUs, err := dc.GetAllBackendGPUs(ctx)
			require.NoError(t, err)
			assertQuantities(t, tt.want, instanceTypeStorage(backendGPUs))
		})
	}
}

func TestDynamicClient_DaemonSetStorageFollowsUpdates(t *testing.T) {
	t.Parallel()

	const inst types.InstanceName = "ON-PREM.GPU.V100_A"
	ctx := newTestContext()
	dc, k8sclient := newDynamicClientWithPods(t, ctx, true,
		[]*v1.Node{newStorageTestNode("node-1", string(inst), 8, "100Gi")},
		[]*v1.Pod{newDaemonSetPod("ds-a-old", "node-1", "10Gi")})

	backendGPUs, err := dc.GetAllBackendGPUs(ctx)
	require.NoError(t, err)
	assertQuantities(t, map[types.InstanceName]string{inst: "90Gi"}, instanceTypeStorage(backendGPUs))

	// A DaemonSet update replaces the pod with one that requests more storage.
	pods := k8sclient.CoreV1().Pods(storageTestNamespace)
	require.NoError(t, pods.Delete(ctx, "ds-a-old", metav1.DeleteOptions{}))
	_, err = pods.Create(ctx, newDaemonSetPod("ds-a-new", "node-1", "20Gi"), metav1.CreateOptions{})
	require.NoError(t, err)

	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		backendGPUs, err := dc.GetAllBackendGPUs(ctx)
		assert.NoError(ct, err)
		assertQuantities(ct, map[types.InstanceName]string{inst: "80Gi"}, instanceTypeStorage(backendGPUs))
	}, 3*time.Second, 50*time.Millisecond)
}

// During a DaemonSet rollout a node of the type is left without its pod for a moment;
// the pods still bound to the other nodes of the type keep charging it.
func TestDynamicClient_DaemonSetStorageRollout(t *testing.T) {
	t.Parallel()

	const inst types.InstanceName = "ON-PREM.GPU.V100_A"
	ctx := newTestContext()
	dc, k8sclient := newDynamicClientWithPods(t, ctx, true,
		[]*v1.Node{
			newStorageTestNode("node-1", string(inst), 8, "100Gi"),
			newStorageTestNode("node-2", string(inst), 8, "100Gi"),
		},
		[]*v1.Pod{
			newDaemonSetPod("ds-a-1-old", "node-1", "10Gi"),
			newDaemonSetPod("ds-a-2-old", "node-2", "10Gi"),
		})

	backendGPUs, err := dc.GetAllBackendGPUs(ctx)
	require.NoError(t, err)
	assertQuantities(t, map[types.InstanceName]string{inst: "90Gi"}, instanceTypeStorage(backendGPUs))

	// The rollout reaches node-1 first: its pod is replaced by one that requests more.
	pods := k8sclient.CoreV1().Pods(storageTestNamespace)
	require.NoError(t, pods.Delete(ctx, "ds-a-1-old", metav1.DeleteOptions{}))
	_, err = pods.Create(ctx, newDaemonSetPod("ds-a-1-new", "node-1", "20Gi"), metav1.CreateOptions{})
	require.NoError(t, err)

	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		backendGPUs, err := dc.GetAllBackendGPUs(ctx)
		assert.NoError(ct, err)
		assertQuantities(ct, map[types.InstanceName]string{inst: "80Gi"}, instanceTypeStorage(backendGPUs))
	}, 3*time.Second, 50*time.Millisecond)

	// node-1 has no DaemonSet pod for a moment; node-2's pod still charges the type.
	require.NoError(t, pods.Delete(ctx, "ds-a-1-new", metav1.DeleteOptions{}))

	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		backendGPUs, err := dc.GetAllBackendGPUs(ctx)
		assert.NoError(ct, err)
		assertQuantities(ct, map[types.InstanceName]string{inst: "90Gi"}, instanceTypeStorage(backendGPUs))
	}, 3*time.Second, 50*time.Millisecond)
}

// The DaemonSet storage is subtracted once per instance type, before the instance
// type is carved, so a carved instance type carries only its share of it.
func TestDynamicClient_DaemonSetStorageCarving(t *testing.T) {
	t.Parallel()

	const inst types.InstanceName = "ON-PREM.GPU.V100_A"
	overhead := v1.ResourceList{v1.ResourceEphemeralStorage: resource.MustParse("1Gi")}
	ctx := newTestContext()

	register := func(nodeStorage string, pods []*v1.Pod) []types.RegistrationGPU {
		dc, _ := newDynamicClientWithPods(t, ctx, true,
			[]*v1.Node{newStorageTestNode("node-1", string(inst), 8, nodeStorage)}, pods)
		backendGPUs, err := dc.GetAllBackendGPUs(ctx)
		require.NoError(t, err)
		return types.BackendGPUs(backendGPUs).ToRegistration(false, overhead)
	}

	withDaemonSet := register("100Gi", []*v1.Pod{newDaemonSetPod("ds-a", "node-1", "10Gi")})
	smallerNode := register("90Gi", nil)
	fullNode := register("100Gi", nil)

	require.Len(t, withDaemonSet, 1)
	require.NotEmpty(t, withDaemonSet[0].InstanceTypes)
	assert.Equal(t, smallerNode, withDaemonSet)
	assert.NotEqual(t, fullNode, withDaemonSet)
}
