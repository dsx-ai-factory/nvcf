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
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
)

// TestLossAfterAPassedGateGetsAFullWindow: a replica passed the init gate (the install or update then failed and is
// retried), and it is then removed at once. Nothing the next list shows records the loss: the earlier stored deadline
// has expired, or the Deployment status shows Available False since its creation, or counts no replica. The recovery
// stored at the gate makes the loss a new shortage with a full window, which is then not renewed.
func TestLossAfterAPassedGateGetsAFullWindow(t *testing.T) {
	g := newTrackedGate()
	created := g.now.Add(-4 * g.timeout)
	for name, dep := range map[string]*appsv1.Deployment{
		"an expired deadline of an earlier shortage": func() *appsv1.Deployment {
			d := withStoredDeadline(g.deployment(created), g.now.Add(-time.Minute))
			d.Status.Replicas = 1
			return d
		}(),
		"Available False since creation": func() *appsv1.Deployment {
			d := g.deployment(created)
			d.Status.Replicas = 1
			d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable,
				Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(created)}}
			return d
		}(),
		"no replica counted": g.deployment(created),
	} {
		t.Run(name, func(t *testing.T) {
			c := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(dep, g.rs.DeepCopy(),
				g.replica("a", trackedInitDone)).WithStatusSubresource(dep).Build()
			clock := g.now
			r := g.reconciler(c, nil, &clock)

			cached := &appsv1.Deployment{}
			require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: UtilsDeploymentName},
				cached))
			proceed, _, err := r.confirmedHAUtilsInitState(context.Background(), g.ms, &nvcav2beta1.ICMSRequest{},
				logr.Discard(), cached)
			require.NoError(t, err)
			require.True(t, proceed, "the replica passes the gate, confirmed on the API server")

			gone := &corev1.Pod{}
			require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: haNS, Name: "a"}, gone))
			require.NoError(t, c.Delete(context.Background(), gone))
			clock = g.now.Add(time.Minute)
			proceed, res, err := g.run(t, r, c)
			require.NoError(t, err, "the new loss is not judged by an earlier window")
			assert.False(t, proceed)
			assert.Equal(t, g.timeout+podSchedulingRequeueSlack, res.RequeueAfter, "a full window")
			assert.Equal(t, clock.Add(g.timeout).UTC().Format(time.RFC3339Nano), storedDeadline(t, c))

			clock = clock.Add(g.timeout + time.Second)
			_, res, err = g.run(t, r, c)
			assert.True(t, isTerminal(err), "the new window is not renewed, res=%v err=%v", res, err)
		})
	}
}
