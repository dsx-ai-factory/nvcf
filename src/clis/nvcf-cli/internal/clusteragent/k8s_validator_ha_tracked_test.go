// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusteragent

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const (
	haTestMSNamespace = "ms-inst-a-ns"
	haTestMSUID       = types.UID("ms-uid-1")
	haTestDepUID      = types.UID("dep-uid-1")
	haTestRSUID       = types.UID("rs-uid-1")
)

func haControllerRef(apiVersion, kind, name string, uid types.UID) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid, Controller: &controller}
}

// haUtilsObjects builds the utils Deployment owned by the MiniService and a
// ReplicaSet owned by that Deployment, as NVCA creates them for HA.
func haUtilsObjects() []runtime.Object {
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: utilsPodName, Namespace: haTestMSNamespace, UID: haTestDepUID,
		OwnerReferences: []metav1.OwnerReference{
			haControllerRef("nvca.nvcf.nvidia.io/v1alpha1", "MiniService", "inst-a", haTestMSUID),
		},
	}, Spec: appsv1.DeploymentSpec{Replicas: ptrInt32(2)}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Name: "utils-abc", Namespace: haTestMSNamespace, UID: haTestRSUID,
		OwnerReferences: []metav1.OwnerReference{haControllerRef("apps/v1", "Deployment", utilsPodName, haTestDepUID)},
	}}
	return []runtime.Object{dep, rs}
}

// haUtilsReplica builds a utils replica Pod with NVCA's labels, owned by rsUID.
func haUtilsReplica(name string, ready corev1.ConditionStatus, rsUID types.UID) *corev1.Pod {
	p := fakePod(haTestMSNamespace, name, ready)
	p.Labels = map[string]string{utilsPodRoleLabelKey: utilsPodRoleValueUtils, utilsMiniServiceNameLabel: "inst-a"}
	p.OwnerReferences = []metav1.OwnerReference{haControllerRef("apps/v1", "ReplicaSet", "utils-abc", rsUID)}
	return p
}

// haRejectedReplica builds a utils replica the kubelet rejected at admission: phase Failed and no container status.
func haRejectedReplica(name string) *corev1.Pod {
	p := haUtilsReplica(name, corev1.ConditionFalse, haTestRSUID)
	p.Status.Phase = corev1.PodFailed
	p.Status.Reason = "UnexpectedAdmissionError"
	return p
}

func runHAPodReadiness(t *testing.T, k8sObjs []runtime.Object) CheckResult {
	t.Helper()
	req, ms := icmsWithMiniServiceInstance(testRequestsNS, "r1", "fn-1", "v1", statusCompleted, "inst-a", "Active", haTestMSNamespace)
	ms.SetUID(haTestMSUID)
	v := newFakeValidator(nil,
		[]runtime.Object{validatorBackend(testSystemNS, agentStatusHealthy, 8, 5), req, ms},
		k8sObjs,
	)
	out, err := v.ValidateDeployment(context.Background(), "fn-1", "v1", ValidateOptions{BackendNS: testBackendNS})
	if err != nil {
		t.Fatalf("ValidateDeployment returned error: %v", err)
	}
	return checkByName(t, out.Checks, "pod-readiness")
}

// TestValidateDeploymentPodReadinessHAUtilsReplicas covers an HA MiniService
// instance, which has utils replicas instead of the bare utils Pod: it is
// ready while at least one replica is ready, as NVCA judges it.
func TestValidateDeploymentPodReadinessHAUtilsReplicas(t *testing.T) {
	tests := []struct {
		name string
		objs []runtime.Object
		want CheckStatus
	}{
		{
			name: "one of two replicas ready",
			objs: append(haUtilsObjects(),
				haUtilsReplica("utils-abc-1", corev1.ConditionFalse, haTestRSUID),
				haUtilsReplica("utils-abc-2", corev1.ConditionTrue, haTestRSUID)),
			want: CheckPassed,
		},
		{
			name: "no replica ready, still starting",
			objs: append(haUtilsObjects(),
				haUtilsReplica("utils-abc-1", corev1.ConditionFalse, haTestRSUID),
				haUtilsReplica("utils-abc-2", corev1.ConditionFalse, haTestRSUID)),
			want: CheckWarning,
		},
		{
			name: "every replica crashed",
			objs: func() []runtime.Object {
				a := fakeTerminatedPod(haTestMSNamespace, "utils-abc-1", "utils", 1, "Error")
				b := fakeTerminatedPod(haTestMSNamespace, "utils-abc-2", "utils", 1, "Error")
				for _, p := range []*corev1.Pod{a, b} {
					r := haUtilsReplica(p.Name, corev1.ConditionFalse, haTestRSUID)
					p.Labels, p.OwnerReferences = r.Labels, r.OwnerReferences
				}
				return append(haUtilsObjects(), a, b)
			}(),
			want: CheckFailed,
		},
		{
			name: "ready pod not owned through the chain is not a replica",
			objs: append(haUtilsObjects(),
				haUtilsReplica("utils-abc-1", corev1.ConditionFalse, haTestRSUID),
				haUtilsReplica("forged", corev1.ConditionTrue, types.UID("other-rs"))),
			want: CheckWarning,
		},
		{
			name: "terminating ready replica does not count",
			objs: func() []runtime.Object {
				old := haUtilsReplica("utils-abc-1", corev1.ConditionTrue, haTestRSUID)
				now := metav1.Now()
				old.DeletionTimestamp = &now
				old.Finalizers = []string{"test"}
				return append(haUtilsObjects(), old,
					haUtilsReplica("utils-abc-2", corev1.ConditionFalse, haTestRSUID))
			}(),
			want: CheckWarning,
		},
		{
			name: "bare utils pod still works",
			objs: []runtime.Object{fakePod(haTestMSNamespace, utilsPodName, corev1.ConditionTrue)},
			want: CheckPassed,
		},
		{
			name: "a ready chart pod named utils does not hide failed HA replicas",
			objs: func() []runtime.Object {
				a := fakeTerminatedPod(haTestMSNamespace, "utils-abc-1", "utils", 1, "Error")
				b := fakeTerminatedPod(haTestMSNamespace, "utils-abc-2", "utils", 1, "Error")
				for _, p := range []*corev1.Pod{a, b} {
					r := haUtilsReplica(p.Name, corev1.ConditionFalse, haTestRSUID)
					p.Labels, p.OwnerReferences = r.Labels, r.OwnerReferences
				}
				return append(haUtilsObjects(), a, b, fakePod(haTestMSNamespace, utilsPodName, corev1.ConditionTrue))
			}(),
			want: CheckFailed,
		},
		{
			name: "one failed replica and a missing replacement is still starting",
			objs: func() []runtime.Object {
				a := fakeTerminatedPod(haTestMSNamespace, "utils-abc-1", "utils", 1, "Error")
				r := haUtilsReplica(a.Name, corev1.ConditionFalse, haTestRSUID)
				a.Labels, a.OwnerReferences = r.Labels, r.OwnerReferences
				return append(haUtilsObjects(), a)
			}(),
			want: CheckWarning,
		},
		{
			name: "every replica rejected at admission, no container status",
			objs: append(haUtilsObjects(), haRejectedReplica("utils-abc-1"), haRejectedReplica("utils-abc-2")),
			want: CheckFailed,
		},
		{
			name: "a rejected replica and a pending one is still starting",
			objs: func() []runtime.Object {
				pending := haUtilsReplica("utils-abc-2", corev1.ConditionFalse, haTestRSUID)
				pending.Status.Phase = corev1.PodPending
				return append(haUtilsObjects(), haRejectedReplica("utils-abc-1"), pending)
			}(),
			want: CheckWarning,
		},
		{
			name: "a rejected replica does not hide a ready one",
			objs: append(haUtilsObjects(), haRejectedReplica("utils-abc-1"),
				haUtilsReplica("utils-abc-2", corev1.ConditionTrue, haTestRSUID)),
			want: CheckPassed,
		},
		{
			name: "no utils pod and no HA Deployment",
			objs: nil,
			want: CheckFailed,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := runHAPodReadiness(t, tc.objs)
			if got.Status != tc.want {
				t.Errorf("pod-readiness = %s, want %s (%s)", got.Status, tc.want, got.Message)
			}
		})
	}
}

// TestValidateDeploymentPodReadinessIgnoresUnownedUtilsDeployment checks that
// a chart Deployment named utils that the MiniService does not control is not
// taken as the HA utils Deployment.
func TestValidateDeploymentPodReadinessIgnoresUnownedUtilsDeployment(t *testing.T) {
	objs := haUtilsObjects()
	dep := objs[0].(*appsv1.Deployment)
	dep.OwnerReferences = []metav1.OwnerReference{
		haControllerRef("example.com/v1", "MiniService", "inst-a", haTestMSUID),
	}
	objs = append(objs, haUtilsReplica("utils-abc-1", corev1.ConditionTrue, haTestRSUID))
	if got := runHAPodReadiness(t, objs); got.Status != CheckFailed {
		t.Errorf("pod-readiness = %s, want FAIL (%s)", got.Status, got.Message)
	}
}

// TestValidateDeploymentPodReadinessRecordedHAWithoutDeployment checks that a
// Pod named utils does not stand in for the replicas of an instance NVCA
// recorded as HA once its utils Deployment is gone, as NVCA itself rules.
func TestValidateDeploymentPodReadinessRecordedHAWithoutDeployment(t *testing.T) {
	req, ms := icmsWithMiniServiceInstance(testRequestsNS, "r1", "fn-1", "v1", statusCompleted, "inst-a", "Active", haTestMSNamespace)
	ms.SetUID(haTestMSUID)
	if err := unstructured.SetNestedSlice(ms.Object, []interface{}{
		map[string]interface{}{"type": utilsHAConditionType, "status": "True", "reason": "UtilsDeploymentCreated"},
	}, "status", "conditions"); err != nil {
		t.Fatal(err)
	}
	v := newFakeValidator(nil,
		[]runtime.Object{validatorBackend(testSystemNS, agentStatusHealthy, 8, 5), req, ms},
		[]runtime.Object{fakePod(haTestMSNamespace, utilsPodName, corev1.ConditionTrue)},
	)
	out, err := v.ValidateDeployment(context.Background(), "fn-1", "v1", ValidateOptions{BackendNS: testBackendNS})
	if err != nil {
		t.Fatalf("ValidateDeployment returned error: %v", err)
	}
	if got := checkByName(t, out.Checks, "pod-readiness"); got.Status != CheckFailed {
		t.Errorf("pod-readiness = %s, want %s (%s)", got.Status, CheckFailed, got.Message)
	}
}

func ptrInt32(v int32) *int32 { return &v }
