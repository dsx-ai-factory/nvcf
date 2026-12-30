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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// TestHAInitGateEndsForReplicasThatNeverStart: every replica is bound to a node that never starts it (no start time,
// init incomplete), and its PodScheduled condition is rewritten on every pass. getPodStatus has no launch time for it,
// so the gate gives up on its own bound: the replica's creation plus the scheduling and launch timeouts. Before that it
// requeues at that bound, and a replica that completed init still lets the install proceed.
func TestHAInitGateEndsForReplicasThatNeverStart(t *testing.T) {
	g := newTrackedGate()
	clock := g.now
	giveUp := g.timeout + g.reconciler(nil, nil, &clock).K8sTimeConfig.PodLaunchThresholdMinutesOnInitFailure
	createdAt := func(created time.Time) func(p *corev1.Pod) {
		return func(p *corev1.Pod) {
			p.CreationTimestamp = metav1.NewTime(created)
			p.Spec.NodeName = "node-1"
			p.Status.Phase = corev1.PodPending
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(g.now.Add(-time.Second))}}
		}
	}
	run := func(t *testing.T, pods ...*corev1.Pod) (bool, time.Duration, error) {
		t.Helper()
		b := clientfake.NewClientBuilder().WithScheme(haScheme(t)).WithObjects(g.deployment(g.now.Add(-2*giveUp)),
			g.rs.DeepCopy())
		for _, p := range pods {
			b = b.WithObjects(p)
		}
		c := b.Build()
		proceed, res, err := g.run(t, g.reconciler(c, nil, &clock), c)
		return proceed, res.RequeueAfter, err
	}

	t.Run("past the bound the gate fails", func(t *testing.T) {
		old := createdAt(g.now.Add(-giveUp - time.Second))
		_, wait, err := run(t, g.replica("a", old), g.replica("b", old))
		require.True(t, isTerminal(err), "wait %v err %v", wait, err)
		assert.Contains(t, err.Error(), podNeverStartedReason)
	})
	t.Run("before the bound the gate checks again at it", func(t *testing.T) {
		recent := createdAt(g.now.Add(-giveUp + 10*time.Second))
		proceed, wait, err := run(t, g.replica("a", recent), g.replica("b", recent))
		require.NoError(t, err)
		assert.False(t, proceed)
		assert.Equal(t, 10*time.Second+podSchedulingRequeueSlack, wait)
	})
	t.Run("an initialized replica still passes", func(t *testing.T) {
		proceed, _, err := run(t, g.replica("a", createdAt(g.now.Add(-giveUp-time.Second))),
			g.replica("b", trackedInitDone))
		require.NoError(t, err)
		assert.True(t, proceed)
	})
}
