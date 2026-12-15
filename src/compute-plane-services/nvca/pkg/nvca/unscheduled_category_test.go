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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func unscheduledPodWithClaim(name, claim string) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: RequestsNamespace,
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Spec: v1.PodSpec{},
		Status: v1.PodStatus{
			Phase:      v1.PodPending,
			Conditions: []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionFalse, Reason: v1.PodReasonUnschedulable}},
		},
	}
	if claim != "" {
		pod.Spec.Volumes = []v1.Volume{{
			Name:         "data",
			VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: claim}},
		}}
	}
	return pod
}

func unscheduledPass(t *testing.T, flag bool, claim string, pvc *v1.PersistentVolumeClaim) types.ICMSInstanceStatusUpdateRequest {
	t.Helper()
	req := instanceStatusRequest(nvcav2beta1.ICMSRequestStatusInstancesInProgress,
		instanceStatusInstance("0-sr", types.ICMSInstanceStarted, nil))
	icms := &imagePullCapturingClient{}
	loop := newInstanceStatusLoop(t, icms, req, unscheduledPodWithClaim("0-sr", claim))
	if flag {
		loop.ff.EnabledFFs = append(loop.ff.EnabledFFs, featureflag.UnscheduledStorageCategory)
	}
	if pvc != nil {
		_, err := loop.k8s.CoreV1().PersistentVolumeClaims(RequestsNamespace).Create(t.Context(), pvc, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	loop.pass(newTestContext(), t)
	require.Len(t, icms.payloads, 1)
	return icms.payloads[0]
}

func pendingClaim(name string, mode v1.PersistentVolumeAccessMode) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: RequestsNamespace,
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Spec:   v1.PersistentVolumeClaimSpec{AccessModes: []v1.PersistentVolumeAccessMode{mode}},
		Status: v1.PersistentVolumeClaimStatus{Phase: v1.ClaimPending},
	}
}

func TestUnscheduledPurge_FailureCategory(t *testing.T) {
	tests := []struct {
		name     string
		flag     bool
		claim    string
		pvc      *v1.PersistentVolumeClaim
		category string
	}{
		{"no claim is no capacity", true, "", nil, "no_capacity"},
		{"unbound shared claim", true, "shared", pendingClaim("shared", v1.ReadWriteMany), "shared_storage"},
		{"unbound private claim", true, "private", pendingClaim("private", v1.ReadWriteOnce), "persistent_storage"},
		{"claim that cannot be read", true, "missing", nil, "no_capacity"},
		{"flag disabled", false, "shared", pendingClaim("shared", v1.ReadWriteMany), "no_capacity"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := unscheduledPass(t, tc.flag, tc.claim, tc.pvc)
			// The reported state is the same whatever the category.
			assert.Equal(t, types.ICMSInstanceKilledNoCapacity, p.TerminationCause)
			assert.Equal(t, tc.category, p.FailureCategory)
		})
	}
}
