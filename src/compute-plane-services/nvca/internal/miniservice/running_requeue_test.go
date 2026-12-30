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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
)

func TestWithRunningStatusRequeue(t *testing.T) {
	const interval = 5 * time.Minute
	for _, tc := range []struct {
		name  string
		res   reconcile.Result
		err   error
		phase v1alpha1.MiniServicePhase
		want  reconcile.Result
	}{
		{name: "running with no requeue gets the interval", phase: v1alpha1.MiniServiceRunning,
			want: reconcile.Result{RequeueAfter: interval}},
		{name: "running keeps a sooner requeue", phase: v1alpha1.MiniServiceRunning,
			res: reconcile.Result{RequeueAfter: 30 * time.Second}, want: reconcile.Result{RequeueAfter: 30 * time.Second}},
		{name: "running caps a later requeue", phase: v1alpha1.MiniServiceRunning,
			res: reconcile.Result{RequeueAfter: time.Hour}, want: reconcile.Result{RequeueAfter: interval}},
		{name: "running keeps an immediate requeue", phase: v1alpha1.MiniServiceRunning,
			res: reconcile.Result{Requeue: true}, want: reconcile.Result{Requeue: true}},
		{name: "error leaves the result to backoff", phase: v1alpha1.MiniServiceRunning,
			err: errors.New("boom"), want: reconcile.Result{}},
		{name: "starting is not changed", phase: v1alpha1.MiniServiceStarting, want: reconcile.Result{}},
		{name: "failed is not changed", phase: v1alpha1.MiniServiceFailed, want: reconcile.Result{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, withRunningStatusRequeue(tc.res, tc.err, tc.phase, interval))
		})
	}
}
