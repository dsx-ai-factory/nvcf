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

package nvca

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"

	mscontroller "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/utilsprovenance/rollout"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestUtilsProvenanceEnforcingFollowsTheOperatorEnv(t *testing.T) {
	for value, want := range map[string]bool{"": false, "audit": false, "enforce": true, "Enforce": true, "block": false} {
		t.Setenv(types.UtilsProvenanceModeEnv, value)
		assert.Equal(t, want, utilsProvenanceEnforcing(), "value %q", value)
	}
}

func TestUtilsReplicasFromEnv(t *testing.T) {
	log := logrus.New()
	t.Run("HA disabled defaults to one", func(t *testing.T) {
		for value, want := range map[string]int32{"": 1, "1": 1, "2": 2, "3": 3, "0": 1, "-2": 1, "abc": 1, "2.5": 1} {
			t.Setenv(types.UtilsReplicasEnv, value)
			assert.Equal(t, want, utilsReplicasFromEnv(log, false), "value %q", value)
		}
	})
	t.Run("HA enabled defaults to two", func(t *testing.T) {
		for value, want := range map[string]int32{"": 2, "1": 1, "2": 2, "3": 3, "0": 2, "-2": 2, "abc": 2, "2.5": 2} {
			t.Setenv(types.UtilsReplicasEnv, value)
			assert.Equal(t, want, utilsReplicasFromEnv(log, true), "value %q", value)
		}
	})
}

func TestMiniServiceTrustReadsTheRecordedDigestsOfAnInstanceNamespace(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	withRecord := func(name, ns, message string) *v1alpha1.MiniService {
		ms := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1alpha1.MiniServiceSpec{Namespace: ns}}
		ms.Status.Conditions = []metav1.Condition{{Type: mscontroller.ConditionUtilsHA, Status: metav1.ConditionTrue, Reason: "r",
			Message: message, LastTransitionTime: metav1.Now()}}
		return ms
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		withRecord("a", "sr-a", `{"replicas":2,"podSpecDigest":"pd","containersDigest":"cd","deploymentSpecDigest":"dd","deploymentUID":"dep-uid"}`),
		withRecord("b", "sr-b", `{"replicas":2}`),
		withRecord("c", "sr-c", `2`),
	).Build()
	trust := miniServiceTrust{reader: c}

	d, ok, err := trust.UtilsTrust(context.Background(), "sr-a")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, rollout.TrustedDigests{PodSpec: "pd", Containers: "cd", DeploymentSpec: "dd", Replicas: 2, DeploymentUID: "dep-uid"}, d)

	for _, ns := range []string{"sr-b", "sr-c", "sr-unknown"} {
		_, ok, err := trust.UtilsTrust(context.Background(), ns)
		require.NoError(t, err)
		assert.False(t, ok, "%s has no recorded digests", ns)
	}
}

// A clean first scan differs from the initial state, so "inventory cleared" is logged once; an unchanged result is not
// logged again.
func TestInventoryLogState(t *testing.T) {
	var initial string
	assert.NotEqual(t, initial, inventoryLogState(nil, true))
	assert.NotEqual(t, inventoryLogState(nil, false), inventoryLogState(nil, true))
	assert.NotEqual(t, inventoryLogState([]string{"a"}, false), inventoryLogState(nil, true))
	assert.Equal(t, inventoryLogState([]string{"a", "b"}, false), inventoryLogState([]string{"a", "b"}, false))
}

// healChain builds a MiniService-owned utils Deployment, its ReplicaSet with ready replicas, and the given pods.
func healChain(ns string, ready int32, msOwned bool, pods ...*corev1.Pod) []runtime.Object {
	ctrl := true
	depOwner := []metav1.OwnerReference{{Kind: "MiniService", Name: ns + "-miniservice", UID: "ms-uid", Controller: &ctrl}}
	if !msOwned {
		depOwner = nil
	}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: mscontroller.UtilsDeploymentName, Namespace: ns, UID: "dep-uid", OwnerReferences: depOwner}}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "utils-abc", Namespace: ns, UID: "rs-uid",
			OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: mscontroller.UtilsDeploymentName, UID: "dep-uid", Controller: &ctrl}}},
		Status: appsv1.ReplicaSetStatus{ReadyReplicas: ready},
	}
	objs := []runtime.Object{dep, rs}
	for _, p := range pods {
		objs = append(objs, p)
	}
	return objs
}

func healPod(ns, name string, ready bool, owner string) *corev1.Pod {
	ctrl := true
	st := corev1.ConditionFalse
	if ready {
		st = corev1.ConditionTrue
	}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: st}}}}
	if owner != "" {
		p.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: owner, UID: "rs-uid", Controller: &ctrl}}
	}
	return p
}

// Option 3 of the rollout tracker decision: a flagged utils replica with a trusted ReplicaSet and Deployment is deleted
// so its ReplicaSet recreates it while enforcement is verified; everything else is left for an operator.
func TestSuspectReplicaHealer(t *testing.T) {
	ctx := context.Background()
	suspect := func(kind, ns, name string) rollout.Object {
		return rollout.Object{Kind: kind, Namespace: ns, Name: name}
	}
	exists := func(c *k8sfake.Clientset, ns, name string) bool {
		_, err := c.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		return err == nil
	}
	heal := func(objs []runtime.Object, s ...rollout.Object) (*k8sfake.Clientset, []string) {
		c := k8sfake.NewSimpleClientset(objs...)
		return c, suspectReplicaHealer{Client: c, Log: logrus.New()}.Heal(ctx, s)
	}

	t.Run("a flagged replica with a trusted chain and another ready replica is recreated", func(t *testing.T) {
		c, deleted := heal(healChain("ns1", 2, true, healPod("ns1", "utils-abc-1", true, "utils-abc"), healPod("ns1", "utils-abc-2", true, "utils-abc")),
			suspect("Pod", "ns1", "utils-abc-1"))
		assert.Equal(t, []string{"ns1/utils-abc-1"}, deleted)
		assert.False(t, exists(c, "ns1", "utils-abc-1"))
	})
	t.Run("a flagged replica that is not ready is recreated even as the only one", func(t *testing.T) {
		_, deleted := heal(healChain("ns1", 0, true, healPod("ns1", "utils-abc-1", false, "utils-abc")), suspect("Pod", "ns1", "utils-abc-1"))
		assert.Equal(t, []string{"ns1/utils-abc-1"}, deleted)
	})
	t.Run("the only ready replica is kept", func(t *testing.T) {
		c, deleted := heal(healChain("ns1", 1, true, healPod("ns1", "utils-abc-1", true, "utils-abc")), suspect("Pod", "ns1", "utils-abc-1"))
		assert.Empty(t, deleted)
		assert.True(t, exists(c, "ns1", "utils-abc-1"))
	})
	t.Run("one replica per instance per scan", func(t *testing.T) {
		_, deleted := heal(healChain("ns1", 2, true, healPod("ns1", "utils-abc-1", false, "utils-abc"), healPod("ns1", "utils-abc-2", false, "utils-abc")),
			suspect("Pod", "ns1", "utils-abc-1"), suspect("Pod", "ns1", "utils-abc-2"))
		assert.Len(t, deleted, 1)
	})
	t.Run("a flagged ReplicaSet or Deployment leaves its pods alone", func(t *testing.T) {
		for _, owner := range []rollout.Object{suspect("ReplicaSet", "ns1", "utils-abc"), suspect("Deployment", "ns1", mscontroller.UtilsDeploymentName)} {
			_, deleted := heal(healChain("ns1", 2, true, healPod("ns1", "utils-abc-1", true, "utils-abc"), healPod("ns1", "utils-abc-2", true, "utils-abc")),
				suspect("Pod", "ns1", "utils-abc-1"), owner)
			assert.Empty(t, deleted, "owner %s flagged", owner.Kind)
		}
	})
	t.Run("a Deployment not owned by a MiniService, or a pod without a ReplicaSet, is left alone", func(t *testing.T) {
		_, deleted := heal(healChain("ns1", 2, false, healPod("ns1", "utils-abc-1", true, "utils-abc"), healPod("ns1", "utils-abc-2", true, "utils-abc")),
			suspect("Pod", "ns1", "utils-abc-1"))
		assert.Empty(t, deleted)
		_, deleted = heal(healChain("ns1", 2, true, healPod("ns1", "utils", true, "")), suspect("Pod", "ns1", "utils"))
		assert.Empty(t, deleted)
	})
}
