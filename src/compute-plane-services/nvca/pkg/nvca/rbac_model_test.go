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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	fakek8sclient "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// TestReportRBACModel checks that the agent marks its own pod as needing only
// per-namespace access, retrying a failed patch, and reports nothing when it
// does not know its pod.
func TestReportRBACModel(t *testing.T) {
	prev := rbacModelBackoff
	rbacModelBackoff = wait.Backoff{Duration: time.Millisecond, Factor: 1, Steps: 10}
	t.Cleanup(func() { rbacModelBackoff = prev })
	agentPod := func() *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "nvca-abc", Namespace: "nvca-system",
			Annotations: map[string]string{"keep": "me"}}}
	}

	t.Run("marks its pod after a failed attempt", func(t *testing.T) {
		t.Setenv(podNameEnv, "nvca-abc")
		t.Setenv(podNamespaceEnv, "nvca-system")
		client := fakek8sclient.NewSimpleClientset(agentPod())
		var attempts atomic.Int32
		client.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if attempts.Add(1) == 1 {
				return true, nil, k8serrors.NewServiceUnavailable("unavailable")
			}
			return false, nil, nil
		})
		reportRBACModel(context.Background(), client)
		pod, err := client.CoreV1().Pods("nvca-system").Get(context.Background(), "nvca-abc", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, nvcatypes.AgentRBACModelNamespaced, pod.Annotations[nvcatypes.AgentRBACModelAnnotationKey])
		assert.Equal(t, "me", pod.Annotations["keep"])
		assert.Equal(t, int32(2), attempts.Load())
	})

	t.Run("reports nothing without its pod name", func(t *testing.T) {
		t.Setenv(podNameEnv, "")
		t.Setenv(podNamespaceEnv, "nvca-system")
		client := fakek8sclient.NewSimpleClientset(agentPod())
		reportRBACModel(context.Background(), client)
		for _, a := range client.Actions() {
			assert.NotEqual(t, "patch", a.GetVerb(), "the agent patched a pod without knowing its own")
		}
	})
}
