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
	"os"
	"reflect"
	"slices"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

// NamespaceGuardEnvVar names the environment variable that carries the name
// of the ValidatingAdmissionPolicy, and its binding, that the operator chart
// installs to keep the operator and agent inside NVCA-owned namespaces.
const NamespaceGuardEnvVar = "NVCA_NAMESPACE_GUARD_NAME"

// DeploymentNameEnvVar carries the chart's full name, which names the agent's
// read Role in the operator namespace.
const DeploymentNameEnvVar = "DEPLOYMENT_NAME"

const serviceAccountUsernamePrefix = "system:serviceaccount:"

// errNamespaceGuardNotConfigured is returned when the operator was started
// without the name of the namespace guard policy.
var errNamespaceGuardNotConfigured = errors.New("namespace guard policy name is not configured (" +
	NamespaceGuardEnvVar + " is empty)")

// verifyNamespaceGuard confirms that the namespace guard policy and its
// binding exist and deny requests. The operator grants the agent cluster-wide
// create on namespaces and rolebindings, and bind on the nvca-namespaced
// ClusterRole, only while this holds. Any error, including a read the
// operator is not allowed to make, counts as the guard being absent.
func (bc *BackendK8sCache) verifyNamespaceGuard(ctx context.Context) error {
	name := bc.namespaceGuardName
	if name == "" {
		name = os.Getenv(NamespaceGuardEnvVar)
	}
	if name == "" {
		return errNamespaceGuardNotConfigured
	}
	admission := bc.clients.K8s.AdmissionregistrationV1()
	policy, err := admission.ValidatingAdmissionPolicies().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read ValidatingAdmissionPolicy %s: %w", name, err)
	}
	if fp := policy.Spec.FailurePolicy; fp != nil && *fp != admissionregistrationv1.Fail {
		return fmt.Errorf("ValidatingAdmissionPolicy %s has failurePolicy %s, expected Fail", name, *fp)
	}
	binding, err := admission.ValidatingAdmissionPolicyBindings().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read ValidatingAdmissionPolicyBinding %s: %w", name, err)
	}
	if binding.Spec.PolicyName != name {
		return fmt.Errorf("ValidatingAdmissionPolicyBinding %s binds policy %q, expected %q",
			name, binding.Spec.PolicyName, name)
	}
	if !slices.Contains(binding.Spec.ValidationActions, admissionregistrationv1.Deny) {
		return fmt.Errorf("ValidatingAdmissionPolicyBinding %s does not deny (validationActions %v)",
			name, binding.Spec.ValidationActions)
	}
	return bc.probeNamespaceGuard(ctx, name)
}

// guardProbeNamespace is the namespace the operator asks, as a server-side
// dry run, to create. The guard rejects it: the operator may create only the
// system, requests, and operator namespaces.
const guardProbeNamespace = "nvca-namespace-guard-probe"

// probeNamespaceGuard proves the guard is in force, not just installed: it
// submits a request only the guard rejects and accepts nothing but that
// guard's rejection. A request the API server allows, a rejection by anything
// else, or a policy expression that failed to evaluate all count as the guard
// not being enforced.
func (bc *BackendK8sCache) probeNamespaceGuard(ctx context.Context, name string) error {
	_, err := bc.clients.K8s.CoreV1().Namespaces().Create(ctx,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: guardProbeNamespace}},
		metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	switch {
	case err == nil:
		return fmt.Errorf("ValidatingAdmissionPolicy %s did not reject a namespace the operator may not create", name)
	case k8serrors.IsForbidden(err) && strings.Contains(err.Error(), name) &&
		!strings.Contains(err.Error(), "resulted in error"):
		return nil
	default:
		return fmt.Errorf("probe ValidatingAdmissionPolicy %s: %w", name, err)
	}
}

// ensureAgentOperatorNamespaceAccess keeps the agent's read access to the
// operator namespace, where it reads the Secrets it mirrors and the cluster
// validator's ConfigMaps. The chart binds that Role for the agent in
// nvca-system. For an agent in another system namespace, which the NVCFBackend
// may set, the operator adds a binding of the same Role, and removes it once
// the agent is back in nvca-system.
func (bc *BackendK8sCache) ensureAgentOperatorNamespaceAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	fullname := bc.chartFullname
	if fullname == "" {
		fullname = os.Getenv(DeploymentNameEnvVar)
	}
	systemNS := getSystemNamespace(nb)
	bindings := bc.clients.K8s.RbacV1().RoleBindings(bc.operatorNamespace)
	if fullname == "" {
		if systemNS == DefaultNVCASystemNamespace {
			return nil
		}
		return fmt.Errorf("grant the agent in %s read access to %s: %s is not set",
			systemNS, bc.operatorNamespace, DeploymentNameEnvVar)
	}
	name := fullname + "-agent-system"
	existing, err := bindings.Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		existing = nil
	case err != nil:
		return fmt.Errorf("get RoleBinding %s/%s: %w", bc.operatorNamespace, name, err)
	}
	if systemNS == DefaultNVCASystemNamespace {
		if existing == nil {
			return nil
		}
		if err := bindings.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			return fmt.Errorf("delete RoleBinding %s/%s: %w", bc.operatorNamespace, name, err)
		}
		return nil
	}
	subjects := []rbacv1.Subject{k8sutil.AgentSubject(systemNS)}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: fullname + "-agent"}
	if existing == nil {
		_, err := bindings.Create(ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: bc.operatorNamespace},
			RoleRef:    roleRef,
			Subjects:   subjects,
		}, metav1.CreateOptions{})
		if err != nil && !k8serrors.IsAlreadyExists(err) {
			return fmt.Errorf("create RoleBinding %s/%s: %w", bc.operatorNamespace, name, err)
		}
		return nil
	}
	if existing.RoleRef != roleRef {
		// The role reference cannot change; recreate the binding on the next sync.
		if err := bindings.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			return fmt.Errorf("delete RoleBinding %s/%s: %w", bc.operatorNamespace, name, err)
		}
		return fmt.Errorf("RoleBinding %s/%s referenced %s/%s; recreating it", bc.operatorNamespace, name,
			existing.RoleRef.Kind, existing.RoleRef.Name)
	}
	if !reflect.DeepEqual(existing.Subjects, subjects) {
		existing.Subjects = subjects
		if _, err := bindings.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("update RoleBinding %s/%s: %w", bc.operatorNamespace, name, err)
		}
	}
	return nil
}

// errReservedNamespace is returned for an NVCFBackend whose system or requests
// namespace is a Kubernetes namespace or the operator's own. The namespace guard
// refuses to let the operator adopt those, as adopting one would hand the agent
// that namespace's Secrets.
var errReservedNamespace = errors.New("namespace is reserved and cannot be an NVCA namespace")

// reservedNVCANamespaces are the namespaces the operator may never adopt.
var reservedNVCANamespaces = sets.New("kube-system", "kube-public", "kube-node-lease", "default")

// checkReservedNamespaces fails with a named error, before anything is
// written, when the NVCFBackend's system namespace or the effective requests
// namespace is reserved.
func (bc *BackendK8sCache) checkReservedNamespaces(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	requestsNS, err := bc.getEffectiveRequestsNamespace(ctx, nb)
	if err != nil {
		return fmt.Errorf("resolve the requests namespace: %w", err)
	}
	for role, ns := range map[string]string{"system": getSystemNamespace(nb), "requests": requestsNS} {
		if reservedNVCANamespaces.Has(ns) || ns == bc.operatorNamespace {
			return fmt.Errorf("%w: NVCFBackend %s/%s uses %q as its %s namespace",
				errReservedNamespace, nb.Namespace, nb.Name, ns, role)
		}
	}
	return nil
}

// namespaceProvisioningRules are the agent's cluster-wide rules that let it
// create namespaces and grant itself access to them. The namespace guard
// policy confines them to NVCA-owned namespaces, so they are granted only
// while verifyNamespaceGuard succeeds.
func namespaceProvisioningRules() []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		{
			APIGroups: []string{""},
			Resources: []string{"namespaces"},
			Verbs:     []string{"create", "update", "patch", "delete"},
		},
		{
			APIGroups: []string{rbacv1.GroupName},
			Resources: []string{"rolebindings"},
			Verbs:     []string{"create"},
		},
		{
			APIGroups:     []string{rbacv1.GroupName},
			Resources:     []string{"clusterroles"},
			ResourceNames: []string{k8sutil.NamespacedRoleName},
			Verbs:         []string{"bind"},
		},
	}
}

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
// nvca-namespaced ClusterRole in a namespace the operator manages, so both
// can write there without cluster-wide namespaced permissions.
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

// ensureExistingNamespaceAccess is ensureNamespaceAccess for a namespace that
// may not exist yet, in which case there is nothing to bind.
func (bc *BackendK8sCache) ensureExistingNamespaceAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend, namespace string) error {
	_, err := bc.clients.K8s.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get namespace %s: %w", namespace, err)
	}
	return bc.ensureNamespaceAccess(ctx, nb, namespace)
}

// reconcileNamespaceGuard brings the agent's RBAC to the guarded model and
// keeps its namespace provisioning in step with the namespace guard. It runs
// first on every sync, in an order that is safe to retry and to interrupt:
//
//  1. Create the system namespace if needed and bind the operator and agent
//     there, which is the operator's only route to the agent's ServiceAccount,
//     ConfigMaps, and Secrets. The NVCFBackend may name a system or requests
//     namespace other than the chart's; the guard follows the namespaces'
//     markers, and the agent keeps its read access to the operator namespace.
//  2. Replace an agent ClusterRole that still carries the old cluster-wide
//     grants, whether or not the guard is in place.
//  3. Grant namespace provisioning only while the guard is enforced, and
//     withdraw it when the guard goes missing.
//
// A guard that cannot be verified is an error, so the NVCFBackend reports it.
// A transient API error changes nothing and is retried.
func (bc *BackendK8sCache) reconcileNamespaceGuard(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	if !strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s) {
		return nil
	}
	if err := bc.checkReservedNamespaces(ctx, nb); err != nil {
		return err
	}
	if err := bc.setupSystemNamespace(ctx, nb); err != nil {
		return fmt.Errorf("bootstrap the system namespace: %w", err)
	}
	if err := bc.ensureAgentOperatorNamespaceAccess(ctx, nb); err != nil {
		return err
	}
	guardErr := bc.verifyNamespaceGuard(ctx)
	if guardErr != nil && k8sutil.IsTransientK8sError(guardErr) {
		return fmt.Errorf("verify namespace guard: %w", guardErr)
	}
	cr, err := bc.clients.K8s.RbacV1().ClusterRoles().Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		// First install: setupNVCARBAC creates the role during rollout.
		return guardErr
	}
	if err != nil {
		return fmt.Errorf("get agent ClusterRole: %w", err)
	}
	if hasLegacyAgentGrants(cr.Rules) || hasNamespaceProvisioning(cr.Rules) != (guardErr == nil) {
		if err := bc.setupNVCARBAC(ctx, nb); err != nil {
			return err
		}
	}
	if guardErr != nil {
		return fmt.Errorf("agent cannot create namespaces until the namespace guard is in place: %w", guardErr)
	}
	return nil
}

// hasLegacyAgentGrants reports whether an agent ClusterRole still carries a
// grant the guarded model removed: Secret or ConfigMap access, or
// impersonation, cluster-wide. Such a role comes from an earlier release.
func hasLegacyAgentGrants(rules []rbacv1.PolicyRule) bool {
	for _, r := range rules {
		for _, res := range r.Resources {
			if res == "secrets" || res == "configmaps" || res == "*" {
				return true
			}
		}
		for _, v := range r.Verbs {
			if v == "impersonate" || v == "*" {
				return true
			}
		}
	}
	return false
}

func hasNamespaceProvisioning(rules []rbacv1.PolicyRule) bool {
	for _, r := range rules {
		if slices.Contains(r.Verbs, "bind") && slices.Contains(r.ResourceNames, k8sutil.NamespacedRoleName) {
			return true
		}
	}
	return false
}
