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
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
)

func msWithHA(replicas string) *v1alpha1.MiniService {
	ms := &v1alpha1.MiniService{ObjectMeta: metav1.ObjectMeta{Name: "ms", Generation: 3}}
	if replicas != "" {
		ms.Status.Conditions = []metav1.Condition{{
			Type: ConditionUtilsHA, Status: metav1.ConditionTrue, Reason: "UtilsDeploymentCreated", Message: replicas,
		}}
	}
	return ms
}

func TestPlanUtilsReplicas(t *testing.T) {
	for name, tt := range map[string]struct {
		requested, existing, want int32
	}{
		"default of one":                       {0, 0, 1},
		"one replica":                          {1, 0, 1},
		"two replicas":                         {2, 0, 2},
		"three replicas":                       {3, 0, 3},
		"HA exists: the count is kept":         {2, 3, 3},
		"HA exists: switching to one keeps it": {1, 2, 2},
		"HA exists: a larger request keeps it": {4, 2, 2},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tt.want, planUtilsReplicas(tt.requested, tt.existing))
		})
	}
}

func TestEffectiveUtilsReplicas(t *testing.T) {
	var logged []string
	log := funcr.New(func(prefix, args string) { logged = append(logged, args) }, funcr.Options{Verbosity: 1})

	r := &Reconciler{ControllerOptions: ControllerOptions{UtilsHAMode: UtilsHAModePreferred}}
	assert.EqualValues(t, 2, r.effectiveUtilsReplicas(log, msWithHA("")), "an HA instance has exactly two replicas")
	assert.EqualValues(t, 2, r.effectiveUtilsReplicas(log, msWithHA("2")))
	assert.Empty(t, logged)

	assert.EqualValues(t, 3, r.effectiveUtilsReplicas(log, msWithHA("3")), "an older instance keeps its recorded count")
	require.NotEmpty(t, logged)
	assert.Contains(t, logged[0], "existing HA instance")
}

func TestUtilsHARecordRoundTrip(t *testing.T) {
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{UID: "dep-uid"}, Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{TerminationGracePeriodSeconds: ptr.To(int64(45))}}}}
	ms := msWithHA("")
	recordUtilsHA(ms, newUtilsHARecord(2, dep))
	rec, ok := recordedUtilsHA(ms)
	require.True(t, ok)
	assert.Equal(t, utilsHARecord{Replicas: 2, DeploymentUID: "dep-uid", TerminationGracePeriodSeconds: ptr.To(int64(45))}, rec)

	t.Run("a record from an earlier build with template digests is still read", func(t *testing.T) {
		old := msWithHA(`{"replicas":3,"deploymentUID":"old-uid","podSpecDigest":"a","containersDigest":"b"}`)
		rec, ok := recordedUtilsHA(old)
		require.True(t, ok)
		assert.EqualValues(t, 3, rec.Replicas)
		assert.EqualValues(t, "old-uid", rec.DeploymentUID)
	})
	t.Run("a bare number from an earlier build is a replica count", func(t *testing.T) {
		assert.EqualValues(t, 2, recordedUtilsHAReplicas(msWithHA("2")))
	})
	t.Run("one replica or garbage is not an HA record", func(t *testing.T) {
		assert.Zero(t, recordedUtilsHAReplicas(msWithHA("1")))
		assert.Zero(t, recordedUtilsHAReplicas(msWithHA("x")))
		assert.Zero(t, recordedUtilsHAReplicas(nil))
	})
}
