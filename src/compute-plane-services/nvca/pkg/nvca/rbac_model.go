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
	"fmt"
	"os"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// Environment variables the operator sets on the agent container from the
// downward API.
const (
	podNameEnv      = "POD_NAME"
	podNamespaceEnv = "POD_NAMESPACE"
)

// rbacModelBackoff paces the retries of reportRBACModel; a variable so tests
// can shorten it.
var rbacModelBackoff = wait.Backoff{Duration: time.Second, Factor: 2, Cap: time.Minute, Steps: 1 << 30}

// reportRBACModel marks this agent's pod as needing only per-namespace access,
// so the operator knows it may remove the cluster-wide role of earlier
// releases. It retries until the patch succeeds or ctx ends. Without the pod's
// name and namespace it reports nothing, and the operator keeps that role.
func reportRBACModel(ctx context.Context, client kubernetes.Interface) {
	log := core.GetLogger(ctx)
	name, namespace := os.Getenv(podNameEnv), os.Getenv(podNamespaceEnv)
	if name == "" || namespace == "" {
		log.Infof("%s or %s is not set; not reporting the agent's RBAC model", podNameEnv, podNamespaceEnv)
		return
	}
	patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:%q}}}`,
		nvcatypes.AgentRBACModelAnnotationKey, nvcatypes.AgentRBACModelNamespaced)
	err := wait.ExponentialBackoffWithContext(ctx, rbacModelBackoff, func(ctx context.Context) (bool, error) {
		_, err := client.CoreV1().Pods(namespace).Patch(ctx, name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
		if err != nil {
			log.WithError(err).Warnf("Failed to report the agent's RBAC model on pod %s/%s, will retry", namespace, name)
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		log.WithError(err).Warn("Stopped reporting the agent's RBAC model")
	}
}
