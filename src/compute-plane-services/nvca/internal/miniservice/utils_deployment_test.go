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
	"reflect"
	"strconv"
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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

const haNS = "sr-ha"

func haMS() *v1alpha1.MiniService {
	return &v1alpha1.MiniService{
		ObjectMeta: metav1.ObjectMeta{Name: "sr-ha-miniservice", UID: "ms-uid", Generation: 2},
		Spec:       v1alpha1.MiniServiceSpec{Namespace: haNS},
	}
}

// preparedUtilsPod looks like the utils pod NVCA has prepared before creating it: an init container, the utils container
// with the concurrency env, an ESS-free volume set including the shared storage claims, resources, and a node name.
func preparedUtilsPod(concurrency string) *corev1.Pod {
	env := []corev1.EnvVar{{Name: "INSTANCE_ID", Value: "sr-ha-miniservice"}, {Name: "FUNCTION_ID", Value: "f1"}}
	if concurrency != "" {
		env = append(env, corev1.EnvVar{Name: maxRequestConcurrencyEnv, Value: concurrency})
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: common.UtilsPodName, Namespace: haNS,
			Labels:      map[string]string{"function-id": "f1", "icms-request-id": "req"},
			Annotations: map[string]string{"nvca.nvcf.nvidia.io/storage-sharedstorage-secrets-rw-pvc-name": "nvcf-secrets-data-rw"},
		},
		Spec: corev1.PodSpec{
			NodeName:      "node-7",
			RestartPolicy: corev1.RestartPolicyAlways,
			InitContainers: []corev1.Container{{
				Name: "init", Image: "init:1",
				VolumeMounts: []corev1.VolumeMount{{Name: "model-data", MountPath: "/config/models"}},
			}},
			Containers: []corev1.Container{
				{Name: common.UtilsContainerName, Image: "utils:1", Env: env,
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}}},
				{Name: "sidecar", Image: "side:1", Env: []corev1.EnvVar{{Name: maxRequestConcurrencyEnv, Value: "99"}}},
			},
			Volumes: []corev1.Volume{
				{Name: "model-data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "secrets-data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "nvcf-secrets-data-rw"}}},
			},
			Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
					{Key: "node.type", Operator: corev1.NodeSelectorOpIn, Values: []string{"gpu"}}}}}}}},
		},
	}
}

func TestSplitUtilsConcurrency(t *testing.T) {
	for name, tt := range map[string]struct {
		total, requested int32
		replicas, per    int32
		reason           string
	}{
		"even split":                {4, 2, 2, 2, ""},
		"odd total":                 {5, 2, 2, 2, "1 replica(s) get 3 and the others 2"},
		"three replicas":            {7, 3, 3, 2, "1 replica(s) get 3 and the others 2"},
		"total equals replicas":     {3, 3, 3, 1, ""},
		"total below the request":   {1, 2, 1, 1, "below the requested 2"},
		"two slots, five requested": {2, 5, 2, 1, "below the requested 5"},
		"large even":                {1024, 4, 4, 256, ""},
		"one replica":               {4, 1, 1, 4, ""},
	} {
		t.Run(name, func(t *testing.T) {
			r, per, reason := splitUtilsConcurrency(tt.total, tt.requested)
			assert.Equal(t, tt.replicas, r)
			assert.Equal(t, tt.per, per)
			assert.LessOrEqual(t, r*per, tt.total, "the template share never exceeds the total")
			assert.GreaterOrEqual(t, per, int32(1), "no replica runs with a limit of zero")
			if tt.reason == "" {
				assert.Empty(t, reason)
			} else {
				assert.Contains(t, reason, tt.reason)
			}
		})
	}
}

func TestBuildUtilsDeployment(t *testing.T) {
	ms, pod := haMS(), preparedUtilsPod("4")
	orig := pod.DeepCopy()

	dep, plan, err := buildUtilsDeployment(ms, pod, 2)
	require.NoError(t, err)
	require.NotNil(t, dep)
	assert.Equal(t, utilsHAPlan{Replicas: 2, PerReplica: 2}, plan)
	assert.Equal(t, orig, pod, "the source pod must not be modified")

	assert.Equal(t, "utils", dep.Name)
	assert.Equal(t, haNS, dep.Namespace)
	assert.EqualValues(t, 2, *dep.Spec.Replicas)

	t.Run("selector and labels carry the reserved role label", func(t *testing.T) {
		want := map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils, nvcatypes.MiniserviceNameLabel: "sr-ha-miniservice"}
		assert.Equal(t, want, dep.Spec.Selector.MatchLabels)
		for k, v := range want {
			assert.Equal(t, v, dep.Spec.Template.Labels[k], "template label %s", k)
			assert.Equal(t, v, dep.Labels[k], "object label %s", k)
		}
		assert.Equal(t, "f1", dep.Spec.Template.Labels["function-id"], "the pod's own labels are kept")
	})

	t.Run("owned by the MiniService", func(t *testing.T) {
		require.Len(t, dep.OwnerReferences, 1)
		o := dep.OwnerReferences[0]
		assert.Equal(t, "MiniService", o.Kind)
		assert.Equal(t, v1alpha1.SchemeGroupVersion.String(), o.APIVersion)
		assert.Equal(t, types.UID("ms-uid"), o.UID)
		assert.True(t, *o.Controller)
	})

	t.Run("rolling update never surges", func(t *testing.T) {
		ru := dep.Spec.Strategy.RollingUpdate
		require.NotNil(t, ru)
		assert.EqualValues(t, 0, ru.MaxSurge.IntValue())
		assert.EqualValues(t, 1, ru.MaxUnavailable.IntValue())
	})

	t.Run("the template is the prepared pod, not a re-translation", func(t *testing.T) {
		spec := dep.Spec.Template.Spec
		// The only additions are the metering leader support (env and the downward API volume with the annotations).
		want := orig.Spec.DeepCopy()
		addMeteringLeaderSupport(want)
		again := want.DeepCopy()
		addMeteringLeaderSupport(again)
		assert.Equal(t, want, again, "preparing a prepared spec again changes nothing")
		assert.Equal(t, want.InitContainers, spec.InitContainers, "init containers are kept")
		assert.Equal(t, want.Volumes, spec.Volumes, "volumes, including the shared storage claims, are kept")
		assert.Equal(t, orig.Spec.RestartPolicy, spec.RestartPolicy)
		assert.Equal(t, orig.Annotations, dep.Spec.Template.Annotations)
		assert.Empty(t, spec.NodeName, "no node pinning from the source pod")
		assert.Equal(t, orig.Spec.Affinity.NodeAffinity, spec.Affinity.NodeAffinity, "existing node affinity is kept")
	})

	t.Run("concurrency is split on the utils container only", func(t *testing.T) {
		spec := dep.Spec.Template.Spec
		got := map[string]string{}
		for _, e := range spec.Containers[0].Env {
			got[e.Name] = e.Value
		}
		assert.Equal(t, "2", got[maxRequestConcurrencyEnv])
		assert.Equal(t, "sr-ha-miniservice", got["INSTANCE_ID"], "the instance id is shared by all replicas")
		assert.Equal(t, "99", spec.Containers[1].Env[0].Value, "another container's env is untouched")
		assert.Equal(t, orig.Spec.Containers[0].Resources, spec.Containers[0].Resources)
	})

	t.Run("soft spread across nodes", func(t *testing.T) {
		pa := dep.Spec.Template.Spec.Affinity.PodAntiAffinity
		require.NotNil(t, pa)
		assert.Empty(t, pa.RequiredDuringSchedulingIgnoredDuringExecution, "the build writes a preference; enforced is applied after")
		require.Len(t, pa.PreferredDuringSchedulingIgnoredDuringExecution, 1)
		term := pa.PreferredDuringSchedulingIgnoredDuringExecution[0]
		assert.EqualValues(t, 100, term.Weight)
		assert.Equal(t, corev1.LabelHostname, term.PodAffinityTerm.TopologyKey)
		assert.Equal(t, dep.Spec.Selector.MatchLabels, term.PodAffinityTerm.LabelSelector.MatchLabels)
	})
}

func TestUtilsReplicaSpreading(t *testing.T) {
	ms := haMS()
	other := corev1.WeightedPodAffinityTerm{Weight: 10, PodAffinityTerm: corev1.PodAffinityTerm{
		TopologyKey: "topology.kubernetes.io/zone", LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}}}
	build := func(t *testing.T, spreading string) *corev1.PodAntiAffinity {
		t.Helper()
		pod := preparedUtilsPod("4")
		pod.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{other}}}
		dep, _, err := buildUtilsDeployment(ms, pod, 2)
		require.NoError(t, err)
		require.NotNil(t, dep)
		applyUtilsReplicaSpreading(dep, spreading)
		return dep.Spec.Template.Spec.Affinity.PodAntiAffinity
	}
	for _, v := range []string{"", "none", "preferred", "Preferred", "unknown"} {
		t.Run("preferred for "+strconv.Quote(v), func(t *testing.T) {
			pa := build(t, v)
			assert.Empty(t, pa.RequiredDuringSchedulingIgnoredDuringExecution)
			require.Len(t, pa.PreferredDuringSchedulingIgnoredDuringExecution, 2)
			assert.Equal(t, other, pa.PreferredDuringSchedulingIgnoredDuringExecution[0], "the prepared pod's own term is kept")
			assert.Equal(t, corev1.LabelHostname, pa.PreferredDuringSchedulingIgnoredDuringExecution[1].PodAffinityTerm.TopologyKey)
		})
	}
	t.Run("enforced turns the replica term into a requirement", func(t *testing.T) {
		pa := build(t, "enforced")
		require.Len(t, pa.RequiredDuringSchedulingIgnoredDuringExecution, 1)
		req := pa.RequiredDuringSchedulingIgnoredDuringExecution[0]
		assert.Equal(t, corev1.LabelHostname, req.TopologyKey)
		assert.Equal(t, utilsSelectorLabels(ms), req.LabelSelector.MatchLabels)
		assert.Equal(t, []corev1.WeightedPodAffinityTerm{other}, pa.PreferredDuringSchedulingIgnoredDuringExecution,
			"only the replica term moves; the prepared pod's own preference stays")
	})
	t.Run("a source hostname term with the replica labels and an extra expression stays a preference", func(t *testing.T) {
		source := corev1.WeightedPodAffinityTerm{Weight: 100, PodAffinityTerm: corev1.PodAffinityTerm{
			TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{
				MatchLabels:      utilsSelectorLabels(ms),
				MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier", Operator: metav1.LabelSelectorOpExists}},
			}}}
		pod := preparedUtilsPod("4")
		pod.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{source}}}
		dep, _, err := buildUtilsDeployment(ms, pod, 2)
		require.NoError(t, err)
		applyUtilsReplicaSpreading(dep, "enforced")
		pa := dep.Spec.Template.Spec.Affinity.PodAntiAffinity
		require.Len(t, pa.RequiredDuringSchedulingIgnoredDuringExecution, 1)
		assert.Empty(t, pa.RequiredDuringSchedulingIgnoredDuringExecution[0].LabelSelector.MatchExpressions, "the generated term moved")
		assert.Equal(t, []corev1.WeightedPodAffinityTerm{source}, pa.PreferredDuringSchedulingIgnoredDuringExecution)
	})
}

func TestNormalizeUtilsHAMode(t *testing.T) {
	for in, want := range map[string]struct {
		mode string
		ok   bool
	}{
		"": {UtilsHAModeNone, true}, "none": {UtilsHAModeNone, true}, "preferred": {UtilsHAModePreferred, true},
		" ENFORCED ": {UtilsHAModeEnforced, true}, "enforce": {UtilsHAModeNone, false},
		"true": {UtilsHAModeNone, false},
	} {
		mode, ok := NormalizeUtilsHAMode(in)
		assert.Equal(t, want.mode, mode, in)
		assert.Equal(t, want.ok, ok, in)
	}
}

func TestBuildUtilsDeploymentConcurrencyCases(t *testing.T) {
	ms := haMS()
	t.Run("five over two replicas: the template has the smaller share, the Deployment the total", func(t *testing.T) {
		dep, plan, err := buildUtilsDeployment(ms, preparedUtilsPod("5"), 2)
		require.NoError(t, err)
		assert.EqualValues(t, 2, plan.PerReplica)
		assert.Contains(t, plan.Reason, "get 3 and the others 2")
		assert.Equal(t, "5", dep.Annotations[utilsTotalConcurrencyAnnotation])
		assert.NotContains(t, dep.Spec.Template.Annotations, utilsTotalConcurrencyAnnotation)
		assert.EqualValues(t, 2, *dep.Spec.Replicas)
	})
	t.Run("a total of one cannot be split: no Deployment, the bare pod stays", func(t *testing.T) {
		dep, plan, err := buildUtilsDeployment(ms, preparedUtilsPod("1"), 2)
		require.NoError(t, err)
		assert.Nil(t, dep)
		assert.EqualValues(t, 1, plan.Replicas)
		assert.Contains(t, plan.Reason, "below the requested")
	})
	t.Run("replicas are reduced to the total", func(t *testing.T) {
		dep, plan, err := buildUtilsDeployment(ms, preparedUtilsPod("3"), 5)
		require.NoError(t, err)
		assert.EqualValues(t, 3, plan.Replicas)
		assert.EqualValues(t, 3, *dep.Spec.Replicas)
	})
	for name, pod := range map[string]*corev1.Pod{
		"no concurrency env": preparedUtilsPod(""),
		"invalid":            preparedUtilsPod("many"),
		"zero":               preparedUtilsPod("0"),
	} {
		t.Run("refused: "+name, func(t *testing.T) {
			dep, _, err := buildUtilsDeployment(ms, pod, 2)
			assert.ErrorIs(t, err, ErrUtilsHAConcurrency)
			assert.Nil(t, dep)
		})
	}
	t.Run("refused: no utils container", func(t *testing.T) {
		pod := preparedUtilsPod("4")
		pod.Spec.Containers = pod.Spec.Containers[1:]
		_, _, err := buildUtilsDeployment(ms, pod, 2)
		assert.ErrorIs(t, err, ErrUtilsHAConcurrency)
	})
}

func haScheme(t *testing.T) *runtime.Scheme {
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, appsv1.AddToScheme(s))
	require.NoError(t, v1alpha1.AddToScheme(s))
	return s
}

func ctrlRef(kind, name string, uid types.UID) metav1.OwnerReference {
	return metav1.OwnerReference{Kind: kind, Name: name, UID: uid, Controller: ptr.To(true)}
}

func TestListHAUtilsPodsFollowsTheOwnershipChain(t *testing.T) {
	ms := haMS()
	genuineDep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "utils-h1", Namespace: haNS, UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", "utils", "dep-uid")}}}
	otherRS := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "web-h1", Namespace: haNS, UID: "web-rs-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", "web", "web-uid")}}}
	pod := func(name string, owner metav1.OwnerReference, labeled bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: haNS, OwnerReferences: []metav1.OwnerReference{owner}}}
		if labeled {
			p.Labels = map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils}
		}
		return p
	}
	list := func(objs ...client.Object) []string {
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(objs...).Build()
		pods, err := listHAUtilsPods(context.Background(), c, ms)
		require.NoError(t, err)
		var names []string
		for _, p := range pods {
			names = append(names, p.Name)
		}
		return names
	}

	t.Run("genuine pods are found, forged ones are not", func(t *testing.T) {
		got := list(genuineDep, rs, otherRS,
			pod("utils-h1-a", ctrlRef("ReplicaSet", "utils-h1", "rs-uid"), true),
			pod("utils-h1-b", ctrlRef("ReplicaSet", "utils-h1", "rs-uid"), true),
			pod("forged-label", metav1.OwnerReference{}, true),
			pod("chart-pod", ctrlRef("ReplicaSet", "web-h1", "web-rs-uid"), false),
			pod("wrong-uid", ctrlRef("ReplicaSet", "utils-h1", "stolen-uid"), true),
			pod("not-controller", metav1.OwnerReference{Kind: "ReplicaSet", Name: "utils-h1", UID: "rs-uid"}, true),
		)
		assert.ElementsMatch(t, []string{"utils-h1-a", "utils-h1-b"}, got)
	})
	t.Run("a Deployment not owned by this MiniService yields nothing", func(t *testing.T) {
		foreign := genuineDep.DeepCopy()
		foreign.OwnerReferences = []metav1.OwnerReference{ctrlRef("MiniService", "other", "other-uid")}
		assert.Empty(t, list(foreign, rs, pod("utils-h1-a", ctrlRef("ReplicaSet", "utils-h1", "rs-uid"), true)))
	})
	t.Run("a chart Deployment named utils with no owner yields nothing", func(t *testing.T) {
		chart := genuineDep.DeepCopy()
		chart.OwnerReferences = nil
		assert.Empty(t, list(chart, rs, pod("utils-h1-a", ctrlRef("ReplicaSet", "utils-h1", "rs-uid"), true)))
	})
	t.Run("no Deployment is not an error", func(t *testing.T) {
		assert.Empty(t, list(pod("p", metav1.OwnerReference{}, false)))
	})
}

func TestUtilsInfraObjectIsTheBarePodUnlessEverythingAllowsHA(t *testing.T) {
	ms, log := haMS(), logr.Discard()

	prev := utilsHAImplemented
	t.Cleanup(func() { utilsHAImplemented = prev })

	build := func(opts ControllerOptions, concurrency string) (client.Object, utilsHAPlan) {
		c, _ := newFakeClient(mgrScheme)
		ui, err := (&Reconciler{ControllerOptions: opts, Client: c}).utilsInfraObject(context.Background(), log, ms, preparedUtilsPod(concurrency))
		require.NoError(t, err)
		return ui.Apply, ui.Plan
	}
	asPod := func(t *testing.T, o client.Object) {
		t.Helper()
		_, ok := o.(*corev1.Pod)
		assert.True(t, ok, "expected the bare utils pod, got %T", o)
	}

	t.Run("disabled by default: the path is not implemented", func(t *testing.T) {
		require.False(t, prev, "the release gate is off by default")
		utilsHAImplemented = false
		o, plan := build(ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}, "6")
		asPod(t, o)
		assert.EqualValues(t, 1, plan.Replicas)
	})

	utilsHAImplemented = true
	for _, mode := range []string{"", UtilsHAModeNone, "unknown"} {
		t.Run("HA mode "+strconv.Quote(mode)+" keeps the bare pod", func(t *testing.T) {
			o, _ := build(ControllerOptions{UtilsHAMode: mode}, "6")
			asPod(t, o)
		})
	}
	t.Run("HA mode preferred: a Deployment with two replicas and a soft anti-affinity", func(t *testing.T) {
		o, plan := build(ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}, "7")
		dep, ok := o.(*appsv1.Deployment)
		require.True(t, ok, "got %T", o)
		assert.EqualValues(t, 2, *dep.Spec.Replicas)
		assert.EqualValues(t, 2, plan.Replicas)
		assert.EqualValues(t, 3, plan.PerReplica, "floor(7 / 2)")
		assert.Empty(t, dep.Spec.Template.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
	})
	t.Run("HA mode enforced gives a required anti-affinity", func(t *testing.T) {
		o, _ := build(ControllerOptions{UtilsHAMode: UtilsHAModeEnforced, WorkerIdentityEnabled: true}, "6")
		dep, ok := o.(*appsv1.Deployment)
		require.True(t, ok, "got %T", o)
		require.Len(t, dep.Spec.Template.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution, 1)
	})
	t.Run("D3: delegated worker tokens off, a new instance keeps the bare pod", func(t *testing.T) {
		o, plan := build(ControllerOptions{UtilsHAMode: UtilsHAModePreferred}, "6")
		asPod(t, o)
		assert.EqualValues(t, 1, plan.Replicas)
	})
	t.Run("a pod without a concurrency limit falls back", func(t *testing.T) {
		o, plan := build(ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}, "")
		asPod(t, o)
		assert.EqualValues(t, 1, plan.Replicas)
	})
	t.Run("a total of one falls back", func(t *testing.T) {
		o, plan := build(ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}, "1")
		asPod(t, o)
		assert.EqualValues(t, 1, plan.Replicas)
	})
	t.Run("a Helm task always gets the bare utils pod", func(t *testing.T) {
		task := haMS()
		task.Labels = map[string]string{nvcatypes.TaskIDKey: "t1"}
		c, _ := newFakeClient(mgrScheme)
		ui, err := (&Reconciler{ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}, Client: c}).
			utilsInfraObject(context.Background(), log, task, preparedUtilsPod("6"))
		require.NoError(t, err)
		asPod(t, ui.Apply)
		assert.EqualValues(t, 1, ui.Plan.Replicas)
	})
}

func TestHAUtilsInitState(t *testing.T) {
	ms := haMS()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "utils-h1", Namespace: haNS, UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{ctrlRef("Deployment", "utils", "dep-uid")}}}

	newPod := func(name string, mutate func(p *corev1.Pod)) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: haNS, OwnerReferences: []metav1.OwnerReference{ctrlRef("ReplicaSet", "utils-h1", "rs-uid")}},
			Spec:       corev1.PodSpec{InitContainers: []corev1.Container{{Name: "init"}}},
		}
		mutate(p)
		return p
	}
	initDone := func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodInitialized, Status: corev1.ConditionTrue}}
		p.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "init", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}
	}
	initRunning := func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodInitialized, Status: corev1.ConditionFalse}}
	}
	failed := func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }

	now := time.Now()
	runWith := func(d *appsv1.Deployment, objs ...client.Object) (bool, reconcile.Result, error) {
		r := &Reconciler{
			Client:            clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(append(objs, d)...).Build(),
			ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()},
			now:               func() time.Time { return now },
		}
		return r.haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, d)
	}
	run := func(objs ...client.Object) (bool, reconcile.Result, error) {
		var d *appsv1.Deployment
		rest := objs[:0:0]
		for _, o := range objs {
			if od, ok := o.(*appsv1.Deployment); ok {
				d = od
				continue
			}
			rest = append(rest, o)
		}
		return runWith(d, rest...)
	}
	twoReplicas := func(created time.Time) *appsv1.Deployment {
		d := dep.DeepCopy()
		d.Spec.Replicas = ptr.To(int32(2))
		d.CreationTimestamp = metav1.NewTime(created)
		return d
	}
	timeout := getPodSchedulingTimeout(context.Background(), &nvcav2beta1.ICMSRequest{}, (&k8sutil.TimeConfig{}).Complete())

	t.Run("no replicas yet: wait", func(t *testing.T) {
		proceed, res, err := run(dep, rs)
		assert.False(t, proceed)
		assert.True(t, res.Requeue)
		assert.NoError(t, err)
	})
	t.Run("init is still running everywhere: wait without error", func(t *testing.T) {
		proceed, res, err := run(dep, rs, newPod("a", initRunning), newPod("b", initRunning))
		assert.False(t, proceed)
		assert.False(t, res.Requeue, "pod events trigger the next reconcile")
		assert.NoError(t, err)
	})
	t.Run("the first replica with init complete lets the install proceed", func(t *testing.T) {
		proceed, _, err := run(dep, rs, newPod("a", initRunning), newPod("b", initDone))
		assert.True(t, proceed)
		assert.NoError(t, err)
	})
	t.Run("a terminally bad replica does not block a healthy one", func(t *testing.T) {
		proceed, _, err := run(dep, rs, newPod("a", failed), newPod("b", initDone))
		assert.True(t, proceed)
		assert.NoError(t, err)
	})
	t.Run("every replica terminally bad is terminal", func(t *testing.T) {
		proceed, _, err := run(dep, rs, newPod("a", failed), newPod("b", failed))
		assert.False(t, proceed)
		assert.True(t, isTerminal(err))
	})
	t.Run("one failed replica while the second does not exist yet: wait, bounded", func(t *testing.T) {
		proceed, res, err := runWith(twoReplicas(now.Add(-time.Minute)), rs, newPod("a", failed))
		assert.False(t, proceed)
		require.NoError(t, err, "the second replica may still complete init")
		assert.Positive(t, res.RequeueAfter)
		assert.LessOrEqual(t, res.RequeueAfter, timeout)

		_, _, err = runWith(twoReplicas(now.Add(-2*timeout)), rs, newPod("a", failed))
		assert.True(t, isTerminal(err), "past the scheduling timeout the missing replica no longer counts")
	})
	t.Run("no replica created within the scheduling timeout is terminal", func(t *testing.T) {
		proceed, res, err := runWith(twoReplicas(now.Add(-time.Minute)), rs)
		assert.False(t, proceed)
		require.NoError(t, err)
		assert.Positive(t, res.RequeueAfter, "still inside the timeout")
		assert.LessOrEqual(t, res.RequeueAfter, timeout)

		_, _, err = runWith(twoReplicas(now.Add(-2*timeout)), rs)
		assert.True(t, isTerminal(err))
	})
	t.Run("a replica created after the first list is checked before the expired deadline fails the install", func(t *testing.T) {
		d := twoReplicas(now.Add(-2 * timeout))
		base := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(d, rs).Build()
		// The replica appears while the gate confirms the expired deadline, after its first list.
		c := interceptor.NewClient(base, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					if err := cl.Create(ctx, newPod("late", initRunning)); err != nil && !apierrors.IsAlreadyExists(err) {
						return err
					}
				}
				return cl.Patch(ctx, obj, patch, opts...)
			}})
		r := &Reconciler{Client: c, ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()},
			now: func() time.Time { return now }}
		stored := &appsv1.Deployment{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(d), stored))
		proceed, res, err := r.haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, stored)
		require.NoError(t, err, "the new replica gets its check")
		assert.False(t, proceed)
		assert.True(t, res.Requeue)
	})
	t.Run("every replica failed: a replacement only the API server shows is checked before the install fails", func(t *testing.T) {
		d := twoReplicas(now.Add(-2 * timeout))
		a, b := newPod("a", failed), newPod("b", failed)
		cached := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(d, rs, a, b).Build()
		// The cache has not delivered the replacement yet; the API server has it.
		server := clientfake.NewClientBuilder().WithScheme(haScheme(t)).
			WithObjects(d.DeepCopy(), rs.DeepCopy(), a.DeepCopy(), b.DeepCopy(), newPod("c", initRunning)).Build()
		newReconciler := func(reader client.Reader) *Reconciler {
			return &Reconciler{Client: cached, apiReader: reader, now: func() time.Time { return now },
				ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()}}
		}
		proceed, res, err := newReconciler(server).haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, d)
		require.NoError(t, err, "the replacement gets its check")
		assert.False(t, proceed)
		assert.True(t, res.Requeue)

		_, _, err = newReconciler(nil).haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, d)
		assert.True(t, isTerminal(err), "without a live replica anywhere the install fails")
	})
	t.Run("every listed replica terminating: wait from the deletion, bounded", func(t *testing.T) {
		terminating := func(deleted time.Time) func(p *corev1.Pod) {
			return func(p *corev1.Pod) {
				initDone(p)
				p.Finalizers = []string{"test/hold"}
				p.DeletionTimestamp = ptr.To(metav1.NewTime(deleted.Add(30 * time.Second)))
				p.DeletionGracePeriodSeconds = ptr.To(int64(30))
			}
		}
		old := twoReplicas(now.Add(-2 * timeout))
		proceed, res, err := runWith(old, rs, newPod("a", terminating(now.Add(-time.Minute))),
			newPod("b", terminating(now.Add(-time.Minute))))
		assert.False(t, proceed, "a terminating replica must not let the operation proceed")
		require.NoError(t, err, "replacements get a full scheduling window from the deletion")
		assert.Positive(t, res.RequeueAfter, "no pod event may follow: check again")
		assert.LessOrEqual(t, res.RequeueAfter, timeout)

		_, _, err = runWith(twoReplicas(now.Add(-2*timeout)), rs, newPod("a", terminating(now.Add(-2*timeout))),
			newPod("b", terminating(now.Add(-2*timeout))))
		assert.True(t, isTerminal(err), "no replacement within the scheduling timeout")

		// The terminating pods are gone before the next check: the Deployment's Available condition keeps the start.
		unavailable := func(since time.Time) *appsv1.Deployment {
			d := twoReplicas(now.Add(-2 * timeout))
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable,
				Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(since)}}
			return d
		}
		proceed, res, err = runWith(unavailable(now.Add(-time.Minute)), rs)
		assert.False(t, proceed)
		require.NoError(t, err, "replacements still get their window after the old pods disappeared")
		assert.Positive(t, res.RequeueAfter)
		_, _, err = runWith(unavailable(now.Add(-2*timeout)), rs)
		assert.True(t, isTerminal(err))
	})
	t.Run("a deadline granted earlier holds after the terminating pod is gone", func(t *testing.T) {
		// Available became False long ago; a replacement was deleted just now. Pass 1 grants a window from the
		// deletion. Pass 2 no longer sees the pod and must not end the wait earlier.
		d := twoReplicas(now.Add(-3 * timeout))
		d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable,
			Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(now.Add(-2 * timeout))}}
		deleted := func(p *corev1.Pod) {
			initDone(p)
			p.Finalizers = []string{"test/hold"}
			p.DeletionTimestamp = ptr.To(metav1.NewTime(now.Add(5 * time.Second)))
			p.DeletionGracePeriodSeconds = ptr.To(int64(15))
		}
		// One client for both passes, so the second pass sees only what the first one persisted.
		pod := newPod("a", deleted)
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(rs, pod, d).Build()
		r := &Reconciler{Client: c, ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()},
			now: func() time.Time { return now }}
		_, res, err := r.haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, d.DeepCopy())
		require.NoError(t, err)
		require.Positive(t, res.RequeueAfter)

		stored := &appsv1.Deployment{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(d), stored))
		require.NotEmpty(t, stored.Annotations[replicaWaitUntilAnnotation], "the granted deadline is stored")
		// Releasing the finalizer of a pod being deleted removes it.
		pod.Finalizers = nil
		require.NoError(t, c.Update(context.Background(), pod))
		require.True(t, apierrors.IsNotFound(c.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{})))

		_, res, err = r.haUtilsInitState(context.Background(), ms, &nvcav2beta1.ICMSRequest{}, stored)
		require.NoError(t, err, "the window granted in pass 1 still holds")
		assert.Positive(t, res.RequeueAfter)
	})
	t.Run("a terminal replica next to a terminating one: the replacement gets its window", func(t *testing.T) {
		terminating := func(p *corev1.Pod) {
			initDone(p)
			p.Finalizers = []string{"test/hold"}
			p.DeletionTimestamp = ptr.To(metav1.NewTime(now.Add(20 * time.Second)))
			p.DeletionGracePeriodSeconds = ptr.To(int64(30))
		}
		proceed, res, err := runWith(twoReplicas(now.Add(-2*timeout)), rs, newPod("a", failed), newPod("b", terminating))
		assert.False(t, proceed)
		require.NoError(t, err, "measured from the deletion, not from the old Deployment's creation")
		assert.Positive(t, res.RequeueAfter)

		_, _, err = runWith(twoReplicas(now.Add(-2*timeout)), rs, newPod("a", failed), newPod("b", failed))
		assert.True(t, isTerminal(err), "every desired replica present and terminal")
	})
	t.Run("an unscheduled replica: check again at its scheduling deadline", func(t *testing.T) {
		unscheduled := func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
			p.Status.Phase = corev1.PodPending
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable}}
		}
		proceed, res, err := run(dep, rs, newPod("a", unscheduled), newPod("b", initRunning))
		assert.False(t, proceed)
		require.NoError(t, err)
		assert.Positive(t, res.RequeueAfter)
		assert.LessOrEqual(t, res.RequeueAfter, timeout)
	})
	t.Run("scheduled replicas stuck in init: check again at the next init deadline", func(t *testing.T) {
		stalled := func(p *corev1.Pod) {
			initRunning(p)
			p.Status.Phase = corev1.PodPending
			p.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
			p.Status.StartTime = ptr.To(metav1.NewTime(now.Add(-30 * time.Second)))
			p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled,
				Status: corev1.ConditionTrue})
		}
		proceed, res, err := run(dep, rs, newPod("a", stalled), newPod("b", stalled))
		assert.False(t, proceed)
		require.NoError(t, err)
		cfg := (&k8sutil.TimeConfig{}).Complete()
		assert.Positive(t, res.RequeueAfter, "a stalled pull may produce no pod event")
		assert.LessOrEqual(t, res.RequeueAfter, cfg.MaxImagePullErrorThreshold+podSchedulingRequeueSlack)
	})
	t.Run("past the image pull deadline the next check is the failed-restarts deadline", func(t *testing.T) {
		cfg := (&k8sutil.TimeConfig{}).Complete()
		p := newPod("a", initRunning)
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled,
			Status: corev1.ConditionTrue})
		p.Status.StartTime = ptr.To(metav1.NewTime(now.Add(-2 * time.Minute)))
		wait, ok := nextInitDeadline([]*corev1.Pod{p}, cfg, now)
		require.True(t, ok)
		assert.Equal(t, cfg.PodLaunchThresholdSecondsOnFailedRestarts-2*time.Minute+podSchedulingRequeueSlack, wait,
			"an init restart loop fails at that deadline, not after the init failure threshold")
	})
	t.Run("replicas of another Deployment are not counted", func(t *testing.T) {
		other := dep.DeepCopy()
		other.UID = "replacement-dep-uid"
		proceed, res, err := runWith(other, rs, newPod("a", initDone))
		assert.False(t, proceed, "the pods belong to the Deployment that was replaced")
		assert.True(t, res.Requeue)
		assert.NoError(t, err)
	})
	t.Run("a forged pod with init complete is not counted", func(t *testing.T) {
		forged := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "forged", Namespace: haNS,
			Labels: map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils}},
			Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "init"}}}}
		initDone(forged)
		proceed, _, err := run(dep, rs, newPod("a", initRunning), forged)
		assert.False(t, proceed, "only pods in the ownership chain count as replicas")
		assert.NoError(t, err)
	})
}

// TestUtilsInfraObjectNeverAddsABarePodToAnHAInstance checks that an install reconciliation after the HA Deployment was
// created never returns the bare pod, whatever the configuration says now: a bare pod next to the replicas would exceed
// the instance concurrency and duplicate metering.
func TestUtilsInfraObjectNeverAddsABarePodToAnHAInstance(t *testing.T) {
	log := logr.Discard()
	prev := utilsHAImplemented
	utilsHAImplemented = true
	t.Cleanup(func() { utilsHAImplemented = prev })

	ownedDeployment := func(ms *v1alpha1.MiniService, replicas int32) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
			OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}},
			Spec: appsv1.DeploymentSpec{Replicas: &replicas}}
	}
	run := func(t *testing.T, ms *v1alpha1.MiniService, opts ControllerOptions, objs ...client.Object) utilsInfra {
		t.Helper()
		c, _ := newFakeClient(mgrScheme, objs...)
		ui, err := (&Reconciler{ControllerOptions: opts, Client: c}).utilsInfraObject(context.Background(), log, ms, preparedUtilsPod("6"))
		require.NoError(t, err)
		return ui
	}
	enabled := func() ControllerOptions {
		return ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}
	}
	recorded := func() *v1alpha1.MiniService {
		ms := haMS()
		recordUtilsHA(ms, utilsHARecord{Replicas: 2, DeploymentUID: "dep-uid"})
		return ms
	}
	noBarePod := func(t *testing.T, ui utilsInfra) {
		t.Helper()
		_, bare := ui.Apply.(*corev1.Pod)
		assert.False(t, bare, "a bare utils pod must never be created next to HA replicas")
	}

	t.Run("the configuration changes between Deployment creation and init completion", func(t *testing.T) {
		ms := haMS()
		// Reconciliation 1: HA is on, the Deployment is built.
		first := run(t, ms, enabled())
		dep, ok := first.Apply.(*appsv1.Deployment)
		require.True(t, ok, "got %T", first.Apply)
		recordUtilsHA(ms, newUtilsHARecord(first.Plan.Replicas, dep))
		created := dep.DeepCopy()
		created.UID = "dep-uid"
		created.OwnerReferences = []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}
		// Reconciliation 2: the init containers are not done, and the configuration may have changed.
		for name, opts := range map[string]ControllerOptions{
			"unchanged":    enabled(),
			"switched off": {UtilsHAMode: UtilsHAModeNone},
			"mode changed": {UtilsHAMode: UtilsHAModeEnforced},
		} {
			second := run(t, ms, opts, created)
			noBarePod(t, second)
			assert.Nil(t, second.Apply, name)
			assert.NotNil(t, second.Deployment, name)
			assert.EqualValues(t, 2, second.Plan.Replicas, name)
		}
	})
	t.Run("an existing Deployment is left as it is", func(t *testing.T) {
		ms := recorded()
		ui := run(t, ms, enabled(), ownedDeployment(ms, 2))
		assert.Nil(t, ui.Apply, "no template change for an existing instance")
		assert.NotNil(t, ui.Deployment)
	})
	t.Run("NVCA restarted before the HA record was saved: the Deployment is found and recorded", func(t *testing.T) {
		ms := haMS()
		ui := run(t, ms, enabled(), ownedDeployment(ms, 2))
		noBarePod(t, ui)
		require.NotNil(t, ui.Deployment)
		assert.EqualValues(t, 2, ui.Plan.Replicas)
	})
	t.Run("a rollback with the switch off does not add a bare pod either", func(t *testing.T) {
		ms := recorded()
		ui := run(t, ms, ControllerOptions{UtilsHAMode: UtilsHAModeNone}, ownedDeployment(ms, 2))
		noBarePod(t, ui)
		assert.NotNil(t, ui.Deployment)
	})
	t.Run("a recorded Deployment that vanished: nothing is created while switched off", func(t *testing.T) {
		ms := recorded()
		ui := run(t, ms, ControllerOptions{UtilsHAMode: UtilsHAModeNone})
		assert.Nil(t, ui.Apply)
		assert.EqualValues(t, 2, ui.Plan.Replicas)
		assert.Contains(t, ui.Unrecoverable, "switched off", "the install stops with a reason instead of waiting forever")
	})
	t.Run("a recorded Deployment that vanished is rebuilt while the path is allowed", func(t *testing.T) {
		ms := recorded()
		ui := run(t, ms, enabled())
		_, ok := ui.Apply.(*appsv1.Deployment)
		assert.True(t, ok, "got %T", ui.Apply)
		assert.Empty(t, ui.Unrecoverable)
	})
	t.Run("a recorded HA instance whose concurrency now leaves room for one replica gets no bare pod", func(t *testing.T) {
		ms := recorded()
		c, _ := newFakeClient(mgrScheme)
		ui, err := (&Reconciler{ControllerOptions: enabled(), Client: c}).utilsInfraObject(context.Background(), log, ms, preparedUtilsPod("1"))
		require.NoError(t, err)
		assert.Nil(t, ui.Apply)
		assert.EqualValues(t, 2, ui.Plan.Replicas)
		assert.NotEmpty(t, ui.Unrecoverable)
	})
	t.Run("the reverse transition: the bare pod exists and HA is switched on, no Deployment is added", func(t *testing.T) {
		ms := haMS()
		bare := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS}}
		// Reconciliation 1 had HA off and created the bare pod. Reconciliation 2 has HA on.
		ui := run(t, ms, enabled(), bare)
		_, isPod := ui.Apply.(*corev1.Pod)
		assert.True(t, isPod, "got %T", ui.Apply)
		assert.Nil(t, ui.Deployment)
		assert.EqualValues(t, 1, ui.Plan.Replicas)
		// And with HA mode enforced, still the bare form.
		ui = run(t, ms, ControllerOptions{UtilsHAMode: UtilsHAModeEnforced, WorkerIdentityEnabled: true}, bare)
		_, isPod = ui.Apply.(*corev1.Pod)
		assert.True(t, isPod)
	})
	t.Run("a recorded bare pod instance that lost its pod gets the bare pod again", func(t *testing.T) {
		ms := haMS()
		// Reconciliation 1 created the bare pod and recorded the form. The pod is gone and HA is on now.
		require.True(t, recordBareUtilsPod(ms))
		ui := run(t, ms, enabled())
		_, isPod := ui.Apply.(*corev1.Pod)
		assert.True(t, isPod, "got %T", ui.Apply)
		assert.Nil(t, ui.Deployment)
		assert.Zero(t, recordedUtilsHAReplicas(ms), "the bare record is not an HA record")

		withHA := recorded()
		assert.False(t, recordBareUtilsPod(withHA), "an HA record is never replaced")
		assert.False(t, recordedBareUtilsPod(withHA))
	})
	t.Run("the bare form is recorded only once the bare pod exists", func(t *testing.T) {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: common.UtilsPodName, Namespace: haNS}}
		bare := utilsInfra{Apply: pod.DeepCopy()}
		applyFailed := errors.New("a later object failed")
		for name, tc := range map[string]struct {
			podCreated bool
			applyErr   error
			want       bool
		}{
			"the apply failed before the pod was created": {applyErr: applyFailed},
			"the apply failed after the pod was created":  {podCreated: true, applyErr: applyFailed, want: true},
			"the apply succeeded":                         {podCreated: true, want: true},
		} {
			t.Run(name, func(t *testing.T) {
				b := clientfake.NewClientBuilder().WithScheme(haScheme(t))
				if tc.podCreated {
					b = b.WithObjects(pod.DeepCopy())
				}
				ms := haMS()
				(&Reconciler{Client: b.Build()}).recordBareUtilsPodAfterApply(context.Background(), ms, bare, tc.applyErr)
				c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
				if !tc.want {
					assert.Nil(t, c, "no record without the bare pod")
					return
				}
				require.NotNil(t, c)
				assert.Equal(t, metav1.ConditionFalse, c.Status)
				assert.Equal(t, bareUtilsPodReason, c.Reason)
			})
		}
		t.Run("an HA install or a task gets no bare record", func(t *testing.T) {
			r := &Reconciler{Client: clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(pod.DeepCopy()).Build()}
			ms := haMS()
			r.recordBareUtilsPodAfterApply(context.Background(), ms, utilsInfra{Apply: &appsv1.Deployment{},
				Deployment: &appsv1.Deployment{}}, nil)
			assert.Nil(t, meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA))

			task := haMS()
			task.Labels = map[string]string{nvcatypes.TaskIDKey: "task-id"}
			r.recordBareUtilsPodAfterApply(context.Background(), task, utilsInfra{Apply: pod.DeepCopy()}, nil)
			assert.Nil(t, meta.FindStatusCondition(task.Status.Conditions, ConditionUtilsHA), "a task needs no record")
		})
	})
	t.Run("an instance that never had HA keeps the bare pod behavior", func(t *testing.T) {
		ui := run(t, haMS(), ControllerOptions{UtilsHAMode: UtilsHAModeNone})
		_, bare := ui.Apply.(*corev1.Pod)
		assert.True(t, bare)
		assert.EqualValues(t, 1, ui.Plan.Replicas)
	})
}

func TestUtilsInfraObjectRequeuesOnTransientReads(t *testing.T) {
	ms := haMS()
	for name, kind := range map[string]client.Object{"Deployment": &appsv1.Deployment{}, "bare pod": &corev1.Pod{}} {
		t.Run(name, func(t *testing.T) {
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if reflect.TypeOf(obj) == reflect.TypeOf(kind) {
						return apierrors.NewServiceUnavailable("try again")
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()
			ui, err := (&Reconciler{Client: c}).utilsInfraObject(context.Background(), logr.Discard(), ms, preparedUtilsPod("6"))
			require.NoError(t, err, "a transient read is retried without an error")
			assert.True(t, ui.Requeue)
			assert.Nil(t, ui.Apply, "nothing is applied before the read succeeds")
		})
	}
	t.Run("a non-transient error is returned", func(t *testing.T) {
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "deployments"}, "utils", nil)
			},
		}).Build()
		_, err := (&Reconciler{Client: c}).utilsInfraObject(context.Background(), logr.Discard(), ms, preparedUtilsPod("6"))
		assert.Error(t, err)
	})
}

func TestChartObjectHoldsUtilsDeploymentKey(t *testing.T) {
	scheme := haScheme(t)
	chartDep := &appsv1.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName}}
	otherKind := &corev1.Service{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName}}
	otherName := &appsv1.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "model"}}

	assert.Same(t, chartDep, chartObjectHoldsUtilsDeploymentKey(context.Background(), scheme,
		[]client.Object{otherKind, otherName, chartDep}))
	assert.Nil(t, chartObjectHoldsUtilsDeploymentKey(context.Background(), scheme, []client.Object{otherKind, otherName}),
		"another kind or another name does not collide")
}

// TestRecordOwnedUtilsHA checks that only a utils Deployment this MiniService controls is recorded: a Deployment someone
// else created under the reserved name must never make its pods count as utils replicas.
func TestRecordOwnedUtilsHA(t *testing.T) {
	ctx := context.Background()
	run := func(t *testing.T, objs ...client.Object) (*v1alpha1.MiniService, bool, error) {
		t.Helper()
		ms := haMS()
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(objs...).Build()
		requeue, err := (&Reconciler{Client: c}).recordOwnedUtilsHA(ctx, ms, 2)
		return ms, requeue, err
	}
	ms := haMS()
	owned := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "owned-uid",
		OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}}}
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "foreign-uid"}}

	t.Run("owned Deployment is recorded", func(t *testing.T) {
		got, requeue, err := run(t, owned.DeepCopy())
		require.NoError(t, err)
		assert.False(t, requeue)
		rec, ok := recordedUtilsHA(got)
		require.True(t, ok)
		assert.EqualValues(t, "owned-uid", rec.DeploymentUID)
	})
	t.Run("a Deployment this instance does not own is not recorded", func(t *testing.T) {
		got, _, err := run(t, foreign.DeepCopy())
		assert.True(t, isTerminal(err), "the reserved key is occupied")
		assert.Zero(t, recordedUtilsHAReplicas(got))
	})
	t.Run("a Deployment the cache has not seen yet requeues", func(t *testing.T) {
		got, requeue, err := run(t)
		require.NoError(t, err, "a just created Deployment missing from the cache is not a foreign Deployment")
		assert.True(t, requeue)
		assert.Zero(t, recordedUtilsHAReplicas(got))
	})
	t.Run("a transient read requeues", func(t *testing.T) {
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return apierrors.NewServiceUnavailable("try again")
			},
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return apierrors.NewServiceUnavailable("try again")
			},
		}).Build()
		m := haMS()
		requeue, err := (&Reconciler{Client: c}).recordOwnedUtilsHA(ctx, m, 2)
		require.NoError(t, err)
		assert.True(t, requeue)
		assert.Zero(t, recordedUtilsHAReplicas(m))
	})
}

// TestReplacementWaitNeedsADurableDeadline checks that the init gate does not rely on a replacement deadline it could not
// store: a transient write failure requeues silently, any other failure surfaces.
func TestReplacementWaitNeedsADurableDeadline(t *testing.T) {
	ms := haMS()
	now := time.Now()
	timeout := getPodSchedulingTimeout(context.Background(), &nvcav2beta1.ICMSRequest{}, (&k8sutil.TimeConfig{}).Complete())
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
		CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
		OwnerReferences:   []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))}}
	for name, tc := range map[string]struct {
		err         error
		wantRequeue bool
	}{
		"transient":     {err: apierrors.NewServiceUnavailable("try again"), wantRequeue: true},
		"non-transient": {err: apierrors.NewForbidden(schema.GroupResource{Resource: "deployments"}, "utils", nil)},
	} {
		t.Run(name, func(t *testing.T) {
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep.DeepCopy()).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
						return tc.err
					},
				}).Build()
			r := &Reconciler{Client: c, ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()},
				now: func() time.Time { return now }}
			d := dep.DeepCopy()
			res, done, err := r.replacementWait(context.Background(), d, nil, timeout, now)
			assert.False(t, done)
			if tc.wantRequeue {
				require.NoError(t, err)
				assert.True(t, res.Requeue)
				return
			}
			assert.True(t, apierrors.IsForbidden(err), "got %v", err)
		})
	}
}

// TestReplacementWaitChecksTheDeploymentVersion checks that the deadline is written to and confirmed on the Deployment
// version the pass read: a stale view does not end a wait a later pass granted, and a Deployment replaced under the
// same name does not take the deadline.
func TestReplacementWaitChecksTheDeploymentVersion(t *testing.T) {
	ms := haMS()
	now := time.Now()
	timeout := getPodSchedulingTimeout(context.Background(), &nvcav2beta1.ICMSRequest{}, (&k8sutil.TimeConfig{}).Complete())
	newDep := func(created time.Time) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS, UID: "dep-uid",
			CreationTimestamp: metav1.NewTime(created),
			OwnerReferences:   []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}},
			Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))}}
	}
	setup := func(t *testing.T, created time.Time) (*Reconciler, client.Client, *appsv1.Deployment) {
		c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(newDep(created)).Build()
		stale := &appsv1.Deployment{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, stale))
		r := &Reconciler{Client: c, ControllerOptions: ControllerOptions{K8sTimeConfig: (&k8sutil.TimeConfig{}).Complete()},
			now: func() time.Time { return now }}
		return r, c, stale
	}
	stored := func(t *testing.T, c client.Client) string {
		got := &appsv1.Deployment{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, got))
		return got.Annotations[replicaWaitUntilAnnotation]
	}

	t.Run("a stale view does not end a wait a later pass granted", func(t *testing.T) {
		r, c, stale := setup(t, now.Add(-2*timeout))
		granted := now.Add(time.Minute).UTC().Format(time.RFC3339Nano)
		cur := stale.DeepCopy()
		cur.Annotations = map[string]string{replicaWaitUntilAnnotation: granted}
		require.NoError(t, c.Update(context.Background(), cur))

		res, done, err := r.replacementWait(context.Background(), stale, nil, timeout, now)
		require.NoError(t, err)
		assert.False(t, done, "the expired deadline of the stale view must not end the wait")
		assert.True(t, res.Requeue)
		assert.Equal(t, granted, stored(t, c))
	})
	t.Run("an expired deadline on the current version ends the wait", func(t *testing.T) {
		r, _, cur := setup(t, now.Add(-2*timeout))
		_, done, err := r.replacementWait(context.Background(), cur, nil, timeout, now)
		require.NoError(t, err)
		assert.True(t, done)
	})
	t.Run("a Deployment replaced under the same name does not take the deadline", func(t *testing.T) {
		r, c, old := setup(t, now)
		require.NoError(t, c.Delete(context.Background(), old.DeepCopy()))
		replacement := newDep(now)
		replacement.UID = "other-uid"
		require.NoError(t, c.Create(context.Background(), replacement))

		res, done, err := r.replacementWait(context.Background(), old, nil, timeout, now)
		require.NoError(t, err)
		assert.False(t, done)
		assert.True(t, res.Requeue)
		assert.Empty(t, stored(t, c), "the replacement must not get the old Deployment's deadline")
	})
}

func TestOwnedHAUtilsPods(t *testing.T) {
	ctrl := func(kind string, uid types.UID) []metav1.OwnerReference {
		return []metav1.OwnerReference{{Kind: kind, Name: "x", UID: uid, Controller: ptr.To(true)}}
	}
	ms := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{Name: "ms", UID: "ms-uid"},
		Spec: v1alpha1.MiniServiceSpec{Namespace: "sr-1"}}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: "sr-1", UID: "dep-uid",
		OwnerReferences: ctrl("MiniService", "ms-uid")}}
	rss := []appsv1.ReplicaSet{
		{ObjectMeta: metav1.ObjectMeta{Name: "utils-a", UID: "rs-uid", OwnerReferences: ctrl("Deployment", "dep-uid")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "chart-rs", UID: "chart-rs-uid", OwnerReferences: ctrl("Deployment", "chart-dep")}},
	}
	replica := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "utils-a-1", UID: "p1", OwnerReferences: ctrl("ReplicaSet", "rs-uid")}}
	chartPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "chart-1", UID: "p2", OwnerReferences: ctrl("ReplicaSet", "chart-rs-uid")}}
	labelOnly := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fake", UID: "p3",
		Labels: map[string]string{nvcatypes.PodRoleLabelKey: nvcatypes.PodRoleValueUtils}}}
	pods := []*corev1.Pod{replica, chartPod, labelOnly}

	t.Run("owned Deployment", func(t *testing.T) {
		assert.Equal(t, []*corev1.Pod{replica}, OwnedHAUtilsPods(ms, dep, rss, pods))
	})
	t.Run("Deployment gone, recorded UID still identifies the replicas", func(t *testing.T) {
		recorded := ms.DeepCopy()
		require.True(t, recordUtilsHA(recorded, newUtilsHARecord(2, dep)))
		assert.Equal(t, []*corev1.Pod{replica}, OwnedHAUtilsPods(recorded, nil, rss, pods))
	})
	t.Run("Deployment gone and nothing recorded", func(t *testing.T) {
		assert.Nil(t, OwnedHAUtilsPods(ms, nil, rss, pods))
	})
	t.Run("utils Deployment not owned by the MiniService", func(t *testing.T) {
		chartDep := dep.DeepCopy()
		chartDep.OwnerReferences = ctrl("MiniService", "other-ms")
		assert.Nil(t, OwnedHAUtilsPods(ms, chartDep, rss, pods))
	})
}
