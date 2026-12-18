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
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
)

// recoveryGate is a gate world with one initialized replica at g's clock. The Deployment writes that record a recovery
// at that clock go through write first.
func recoveryGate(t *testing.T, g trackedGate, dep *appsv1.Deployment, write func() error) (client.Client,
	func() (bool, reconcile.Result, error)) {
	t.Helper()
	c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy(),
		g.replica("a", trackedInitDone)).WithStatusSubresource(dep).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch,
			opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok && patchSetsRecovery(t, obj, p, rfc(g.now)) {
				if err := write(); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, p, opts...)
		},
	}).Build()
	clock := g.now
	r := g.reconciler(c, nil, &clock)
	return c, func() (bool, reconcile.Result, error) {
		cached := &appsv1.Deployment{}
		require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName},
			cached))
		return r.confirmedHAUtilsInitState(context.Background(), g.ms, &nvcav2beta1.ICMSRequest{}, logr.Discard(),
			cached)
	}
}

// patchSetsRecovery reports whether p writes the recovery annotation with the value at.
func patchSetsRecovery(t *testing.T, obj client.Object, p client.Patch, at string) bool {
	t.Helper()
	data, err := p.Data(obj)
	require.NoError(t, err)
	var body struct {
		Metadata struct {
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	return json.Unmarshal(data, &body) == nil && body.Metadata.Annotations[replicaRecoveredAtAnnotation] == at
}

// TestRecoveryIsNotRecordedOnAReplacementDeployment: the gate confirmed one utils Deployment, then a Deployment with
// the same name and another UID replaced it. The recovery patch carries the confirmed UID as a precondition, which the
// API server checks (emulated here), so the replacement is never marked recovered. The API server rejects the patch as
// an invalid change of the immutable uid; a conflict is handled the same way.
func TestRecoveryIsNotRecordedOnAReplacementDeployment(t *testing.T) {
	gk := schema.GroupKind{Group: "apps", Kind: "Deployment"}
	for name, reject := range map[string]func(name string, uid types.UID) error{
		"the API server's answer": func(name string, uid types.UID) error { return uidChangeRejected(gk, name, uid) },
		"a conflict": func(name string, _ types.UID) error {
			return apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "deployments"}, name,
				errors.New("the UID in the precondition does not match"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newTrackedGate()
			confirmed := g.deployment(g.now.Add(-time.Hour))
			replacement := confirmed.DeepCopy()
			replacement.UID = "replacement-uid"
			var sentUID types.UID
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(replacement).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch,
						opts ...client.PatchOption) error {
						sentUID = patchUID(t, obj, p)
						stored := &appsv1.Deployment{}
						require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), stored))
						if sentUID != "" && sentUID != stored.UID {
							return reject(obj.GetName(), sentUID)
						}
						return c.Patch(ctx, obj, p, opts...)
					},
				}).Build()
			clock := g.now
			r := g.reconciler(c, nil, &clock)
			recorded, err := r.recordReplicaRecovered(context.Background(), confirmed, time.Minute, g.now)
			require.NoError(t, err)
			assert.False(t, recorded)
			assert.Equal(t, confirmed.UID, sentUID, "the patch names the confirmed Deployment")
			assert.Empty(t, recordedRecovery(t, c), "the replacement is not marked recovered")
		})
	}
}

// TestUnavailableTransitionIsNotARecovery: a Deployment that became unavailable after a shortage started has not
// recovered from it.
func TestUnavailableTransitionIsNotARecovery(t *testing.T) {
	since := time.Now().Add(-time.Minute)
	dep := &appsv1.Deployment{Status: appsv1.DeploymentStatus{Conditions: []appsv1.DeploymentCondition{{
		Type: appsv1.DeploymentAvailable, Status: corev1.ConditionFalse,
		LastTransitionTime: metav1.NewTime(since.Add(time.Second)),
	}}}}
	assert.False(t, replicaRecoveredSince(dep, nil, since))
	dep.Status.Conditions[0].Status = corev1.ConditionTrue
	assert.True(t, replicaRecoveredSince(dep, nil, since))
}

func recordedRecovery(t *testing.T, c client.Client) string {
	t.Helper()
	dep := &appsv1.Deployment{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName}, dep))
	return dep.Annotations[replicaRecoveredAtAnnotation]
}

// TestGateApprovesOnlyWithTheRecoveryRecorded: a recovery write that conflicts or fails transiently does not approve
// the gate, which waits and records it on the next pass; any other failure is returned.
func TestGateApprovesOnlyWithTheRecoveryRecorded(t *testing.T) {
	gr := schema.GroupResource{Group: "apps", Resource: "deployments"}
	for name, failure := range map[string]error{
		"conflict":  apierrors.NewConflict(gr, UtilsDeploymentName, nil),
		"transient": apierrors.NewServiceUnavailable("unavailable"),
		"not found": apierrors.NewNotFound(gr, UtilsDeploymentName),
	} {
		t.Run(name, func(t *testing.T) {
			fail := true
			g := newTrackedGate()
			c, approve := recoveryGate(t, g, g.deployment(g.now.Add(-time.Hour)), func() error {
				if fail {
					fail = false
					return failure
				}
				return nil
			})
			proceed, res, err := approve()
			require.NoError(t, err)
			assert.False(t, proceed, "no approval without the recovery recorded")
			assert.True(t, res.Requeue)
			assert.Empty(t, recordedRecovery(t, c))

			proceed, _, err = approve()
			require.NoError(t, err)
			assert.True(t, proceed)
			assert.Equal(t, g.now.UTC().Format(time.RFC3339Nano), recordedRecovery(t, c))
		})
	}
	t.Run("a non-transient failure is returned", func(t *testing.T) {
		g := newTrackedGate()
		_, approve := recoveryGate(t, g, g.deployment(g.now.Add(-time.Hour)), func() error {
			return apierrors.NewForbidden(gr, UtilsDeploymentName, nil)
		})
		proceed, _, err := approve()
		assert.False(t, proceed)
		assert.True(t, apierrors.IsForbidden(err), "err %v", err)
	})
}

// TestGateApprovalWritesOnlyANewRecovery: an approval whose recovery is already recorded for the current shortage does
// not write the Deployment again (each write runs the reconcile again). A recovery from before a stored wait started
// is written anew, since that wait's shortage ended only now.
func TestGateApprovalWritesOnlyANewRecovery(t *testing.T) {
	g := newTrackedGate()
	for name, tc := range map[string]struct {
		annotations map[string]string
		writes      int
	}{
		"no record": {writes: 1},
		"a record and no wait": {annotations: map[string]string{
			replicaRecoveredAtAnnotation: rfc(g.now.Add(-time.Hour))}},
		"a record after the wait started": {annotations: map[string]string{
			replicaRecoveredAtAnnotation: rfc(g.now.Add(-time.Minute)),
			replicaWaitUntilAnnotation:   rfc(g.now.Add(g.timeout - 2*time.Minute))}},
		"a record before the wait started": {annotations: map[string]string{
			replicaRecoveredAtAnnotation: rfc(g.now.Add(-time.Hour)),
			replicaWaitUntilAnnotation:   rfc(g.now.Add(g.timeout - 2*time.Minute))}, writes: 1},
	} {
		t.Run(name, func(t *testing.T) {
			dep := g.deployment(g.now.Add(-2 * time.Hour))
			dep.Annotations = tc.annotations
			writes := 0
			c, approve := recoveryGate(t, g, dep, func() error {
				writes++
				return nil
			})
			proceed, _, err := approve()
			require.NoError(t, err)
			require.True(t, proceed)
			assert.Equal(t, tc.writes, writes, "Deployment writes")
			if tc.writes == 0 {
				assert.Equal(t, tc.annotations[replicaRecoveredAtAnnotation], recordedRecovery(t, c))
			} else {
				assert.Equal(t, g.now.UTC().Format(time.RFC3339Nano), recordedRecovery(t, c))
			}
		})
	}
}
