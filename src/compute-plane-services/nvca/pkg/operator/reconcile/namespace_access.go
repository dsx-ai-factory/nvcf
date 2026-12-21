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

package operator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/reconcile/clustermgmt"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
)

const serviceAccountUsernamePrefix = "system:serviceaccount:"

// operatorSubject returns the RoleBinding subject for the ServiceAccount the
// operator runs as, learned from the API server rather than configuration.
func (bc *BackendK8sCache) operatorSubject(ctx context.Context) (rbacv1.Subject, error) {
	review, err := bc.clients.K8s.AuthenticationV1().SelfSubjectReviews().
		Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return rbacv1.Subject{}, fmt.Errorf("look up operator identity: %w", err)
	}
	username := review.Status.UserInfo.Username
	ns, name, ok := strings.Cut(strings.TrimPrefix(username, serviceAccountUsernamePrefix), ":")
	if !strings.HasPrefix(username, serviceAccountUsernamePrefix) || !ok || ns == "" || name == "" {
		return rbacv1.Subject{}, fmt.Errorf("operator identity %q is not a ServiceAccount", username)
	}
	return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: ns, Name: name}, nil
}

// ensureNamespaceAccess binds the operator and the agent to the
// nvca-namespaced ClusterRole in a namespace the operator manages.
func (bc *BackendK8sCache) ensureNamespaceAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend, namespace string) error {
	operator, err := bc.operatorSubject(ctx)
	if err != nil {
		return err
	}
	subjects := []rbacv1.Subject{k8sutil.AgentSubject(getSystemNamespace(nb)), operator}
	if err := k8sutil.EnsureNamespaceAccess(ctx, bc.clients.K8s, namespace, subjects); err != nil {
		return fmt.Errorf("grant access to namespace %s: %w", namespace, err)
	}
	return nil
}

// requestsNamespaceLabels returns the labels NVCA keeps on the requests
// namespace, and the label keys it owns but sets only conditionally. The
// GXCache label is one of those: it is removed once the feature is turned
// off, while labels owned by other controllers are left alone.
func (bc *BackendK8sCache) requestsNamespaceLabels() (map[string]string, namespaceOwnedKeys) {
	labels := map[string]string{
		// This namespace will be reconciled by the ICMSRequest controller in NVCA
		// so must be managed by it.
		ManagedbyLabelKey:                   nvcaoptypes.NVCAModuleName,
		nvcatypes.WorkloadInstanceTypeLabel: WorkloadInstanceTypeValuePodSpec,
	}
	if bc.enableGXCache {
		labels[clustermgmt.ShaderCacheLabelKey] = strconv.FormatBool(true)
	}
	return labels, namespaceOwnedKeys{labels: []string{clustermgmt.ShaderCacheLabelKey}}
}

// repairNamespaceMarkers restores the labels that mark the agent system and
// requests namespaces as NVCA's, if something removed or changed them.
// Rollout sets those labels, but a rollout runs only when the NVCFBackend or
// agent configuration changes, so this runs on every sync. It writes only
// NVCA's own label keys and nothing when they are already right. A namespace
// that does not exist yet is left for rollout to create.
func (bc *BackendK8sCache) repairNamespaceMarkers(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	systemNamespace := getSystemNamespace(nb)
	// The two namespaces are repaired independently: a failure on one is
	// returned with the other's, and does not stop the other's repair.
	var errs []error
	if err := bc.repairNamespaceLabels(ctx, systemNamespace, getAppLabels(), namespaceOwnedKeys{}); err != nil {
		errs = append(errs, err)
	}
	requestsNamespace, err := bc.getEffectiveRequestsNamespace(ctx, nb)
	switch {
	case err != nil:
		errs = append(errs, fmt.Errorf("resolve the requests namespace: %w", err))
	case requestsNamespace == "" || reservedRequestsNamespaces.Has(requestsNamespace):
	case requestsNamespace == systemNamespace:
		// One namespace cannot carry both label sets: their managed-by
		// values differ. Rollout labels it as it always has; repairing both
		// here would rewrite the label on every sync.
	default:
		labels, ownedKeys := bc.requestsNamespaceLabels()
		if err := bc.repairNamespaceLabels(ctx, requestsNamespace, labels, ownedKeys); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// repairNamespaceLabels writes labels, and removes the owned optional label
// keys labels omits, on an existing namespace that is not being deleted.
// Other labels, annotations, and everything else on the namespace are kept.
func (bc *BackendK8sCache) repairNamespaceLabels(ctx context.Context, name string, labels map[string]string,
	ownedKeys namespaceOwnedKeys) error {
	namespaces := bc.clients.K8s.CoreV1().Namespaces()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live, err := namespaces.Get(ctx, name, metav1.GetOptions{})
		if k8serrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if live.DeletionTimestamp != nil {
			return nil
		}
		updated := live.DeepCopy()
		merged, changed := mergeOwnedKeys(updated.Labels, labels, ownedKeys.labels)
		if !changed {
			return nil
		}
		updated.Labels = merged
		if _, err := namespaces.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			return err
		}
		core.GetLogger(ctx).Infof("Restored NVCA labels on namespace %s", name)
		return nil
	})
	if err != nil {
		return fmt.Errorf("restore NVCA labels on namespace %s: %w", name, err)
	}
	return nil
}
