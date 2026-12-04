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

package webhook

import (
	"context"
	"fmt"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// resolveTrustedInfraCreators returns the usernames that may create pods
// carrying the infra-object annotation. The webhook server runs in the agent
// pod with the agent's credentials, so its own identity is the identity that
// creates NVCA infra pods. The agent service account in the system namespace is
// always included as a fallback for clusters without SelfSubjectReview.
func resolveTrustedInfraCreators(ctx context.Context, k8sClient kubernetes.Interface, systemNamespace string) []string {
	log := core.GetLogger(ctx)

	var users []string
	if systemNamespace != "" {
		users = append(users, fmt.Sprintf("system:serviceaccount:%s:%s", systemNamespace, nvcaoptypes.NVCAModuleName))
	}

	if k8sClient != nil {
		review, err := k8sClient.AuthenticationV1().SelfSubjectReviews().Create(ctx,
			&authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
		switch {
		case err != nil:
			log.WithError(err).Warn("Could not resolve webhook identity; trusting only the agent service account for infra pods")
		case review.Status.UserInfo.Username != "":
			users = append(users, review.Status.UserInfo.Username)
		}
	}
	return users
}

// isTrustedInfraObject reports whether obj carries the infra-object annotation
// and the admission request shows that NVCA itself created it. Workload
// controllers can copy arbitrary annotations onto the pods they create, so the
// annotation alone does not prove that a pod is NVCA infrastructure. Pod specs
// are immutable after creation, so updates keep the decision made at create.
func (v *nvcaMutatingWebhook) isTrustedInfraObject(ctx context.Context, obj client.Object) bool {
	if !types.IsInfraOwnedObject(obj) {
		return false
	}
	req, err := admission.RequestFromContext(ctx)
	if err != nil {
		return false
	}
	if req.Operation == admissionv1.Update {
		return true
	}
	_, ok := v.trustedInfraCreators[req.UserInfo.Username]
	return ok
}
