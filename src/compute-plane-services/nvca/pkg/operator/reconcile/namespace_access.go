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
	"k8s.io/apimachinery/pkg/fields"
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

// errReservedMirrorNamespace is returned when Secrets are to be mirrored from
// kube-system, which the agent may not read.
var errReservedMirrorNamespace = errors.New("kube-system cannot be the Secret mirror source namespace")

// fullnameWithSuffix matches the chart's nvcaop.fullnameWithSuffix: the full
// name, shortened so the suffix fits in 63 characters.
func fullnameWithSuffix(fullname, suffix string) string {
	if keep := 62 - len(suffix); len(fullname) > keep {
		fullname = fullname[:keep]
	}
	return strings.TrimSuffix(fullname, "-") + "-" + suffix
}

// ensureAgentMirrorAccess gives the agent read access to the Secrets of the
// namespace it mirrors Secrets from, which the chart, the NVCFBackend, or the
// cluster configuration may name. The agent already reads the operator
// namespace and its own system namespace. Elsewhere the operator binds the
// chart's Secret-read ClusterRole for the agent there. When the source
// changes, the binding in the earlier source stays until every agent pod runs
// with the new one: the status records the source of the last Deployment
// update, and every update restarts the pods, so the earlier source is free
// once that update has rolled out. Only bindings this operator created are
// removed.
func (bc *BackendK8sCache) ensureAgentMirrorAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	cfg, err := bc.getEffectiveAgentConfig(ctx, nb)
	if err != nil {
		return fmt.Errorf("resolve the Secret mirror source: %w", err)
	}
	source := cfg.DeploymentConfig.SecretMirrorSourceNamespace
	enabled := source != "" && cfg.DeploymentConfig.SecretMirrorLabelSelector != ""
	if enabled && source == "kube-system" {
		return fmt.Errorf("%w: NVCFBackend %s/%s", errReservedMirrorNamespace, nb.Namespace, nb.Name)
	}
	systemNS := getSystemNamespace(nb)
	needsBinding := func(ns string) bool { return ns != "kube-system" && ns != bc.operatorNamespace && ns != systemNS }
	wanted := enabled && needsBinding(source)
	applied := nb.Status.AgentConfig.DeploymentConfig //nolint:staticcheck
	keep := sets.New[string]()
	if wanted {
		keep.Insert(source)
	}
	if applied.SecretMirrorSourceNamespace != "" && applied.SecretMirrorLabelSelector != "" &&
		needsBinding(applied.SecretMirrorSourceNamespace) {
		keep.Insert(applied.SecretMirrorSourceNamespace)
	}
	fullname := bc.chartFullname
	if fullname == "" {
		fullname = os.Getenv(DeploymentNameEnvVar)
	}
	if fullname == "" {
		if wanted {
			return fmt.Errorf("grant the agent read access to Secret mirror source %s: %s is not set",
				source, DeploymentNameEnvVar)
		}
		return nil
	}
	name := fullnameWithSuffix(fullname, "agent-mirror")
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: fullnameWithSuffix(fullname, "agent-mirror-read")}
	subjects := []rbacv1.Subject{k8sutil.AgentSubject(systemNS)}
	managed := func(rb *rbacv1.RoleBinding) bool {
		return rb.Labels[ManagedbyLabelKey] == NVCAOperatorName && rb.RoleRef == roleRef
	}

	all, err := bc.clients.K8s.RbacV1().RoleBindings("").List(ctx,
		metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String()})
	if err != nil {
		return fmt.Errorf("list Secret mirror RoleBindings: %w", err)
	}
	var existing *rbacv1.RoleBinding
	var stale []*rbacv1.RoleBinding
	for i := range all.Items {
		rb := &all.Items[i]
		switch {
		case rb.Name != name:
		case wanted && rb.Namespace == source:
			existing = rb
		case managed(rb) && !keep.Has(rb.Namespace):
			stale = append(stale, rb)
		}
	}
	// Grant the new source before removing any other, so a failure here
	// leaves the agent's current access in place.
	if wanted {
		bindings := bc.clients.K8s.RbacV1().RoleBindings(source)
		switch {
		case existing == nil:
			_, err := bindings.Create(ctx, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: source,
					Labels: map[string]string{ManagedbyLabelKey: NVCAOperatorName}},
				RoleRef:  roleRef,
				Subjects: subjects,
			}, metav1.CreateOptions{})
			if err != nil && !k8serrors.IsAlreadyExists(err) {
				return fmt.Errorf("create RoleBinding %s/%s: %w", source, name, err)
			}
		case !managed(existing):
			return fmt.Errorf("RoleBinding %s/%s exists and is not managed by %s; remove or rename it to mirror Secrets from %s",
				source, name, NVCAOperatorName, source)
		case !reflect.DeepEqual(existing.Subjects, subjects):
			existing.Subjects = subjects
			if _, err := bindings.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
				return fmt.Errorf("update RoleBinding %s/%s: %w", source, name, err)
			}
		}
	}
	if len(stale) == 0 {
		return nil
	}
	settled, err := bc.agentRolloutSettled(ctx, systemNS)
	if err != nil || !settled {
		// An agent pod may still read an earlier source: keep its binding.
		return err
	}
	for _, rb := range stale {
		err := bc.clients.K8s.RbacV1().RoleBindings(rb.Namespace).Delete(ctx, name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &rb.UID, ResourceVersion: &rb.ResourceVersion}})
		if err != nil && !k8serrors.IsNotFound(err) {
			return fmt.Errorf("delete RoleBinding %s/%s: %w", rb.Namespace, name, err)
		}
	}
	return nil
}

// agentRolloutSettled reports whether every agent pod runs the latest
// Deployment template, or no agent Deployment exists.
func (bc *BackendK8sCache) agentRolloutSettled(ctx context.Context, systemNS string) (bool, error) {
	d, err := bc.clients.K8s.AppsV1().Deployments(systemNS).Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("get agent Deployment %s/%s: %w", systemNS, nvcaoptypes.NVCAModuleName, err)
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	st := d.Status
	return st.ObservedGeneration >= d.Generation && st.UpdatedReplicas == want &&
		st.Replicas == st.UpdatedReplicas && st.AvailableReplicas == st.UpdatedReplicas, nil
}

// settleAbandonedRequestsAccess rolls back the access an unfinished setup
// recorded in a namespace that is no longer the requests namespace, so a
// grant there does not outlive a configuration that moved away before the
// setup could settle it.
func (bc *BackendK8sCache) settleAbandonedRequestsAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	requestsNS, err := bc.getEffectiveRequestsNamespace(ctx, nb)
	if err != nil {
		return fmt.Errorf("resolve the requests namespace: %w", err)
	}
	all, err := bc.clients.K8s.RbacV1().RoleBindings("").List(ctx,
		metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", k8sutil.NamespacedRoleBindingName).String()})
	if err != nil {
		return fmt.Errorf("list %s RoleBindings: %w", k8sutil.NamespacedRoleBindingName, err)
	}
	for _, rb := range all.Items {
		if _, pending := rb.Annotations[pendingRequestsAccessAnnotation]; !pending || rb.Namespace == requestsNS {
			continue
		}
		if err := bc.rollBackRequestsAccess(ctx, rb.Namespace); err != nil {
			return fmt.Errorf("roll back access to earlier requests namespace %s: %w", rb.Namespace, err)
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
	agent := k8sutil.AgentSubject(getSystemNamespace(nb))
	subjects := []rbacv1.Subject{agent, operator}
	if err := k8sutil.EnsureNamespaceAccessReplacing(ctx, bc.clients.K8s, namespace, subjects, staleAgentOf(agent)); err != nil {
		return fmt.Errorf("grant access to namespace %s: %w", namespace, err)
	}
	return nil
}

// staleAgentOf reports the agent of an earlier system namespace, which loses
// its access where the current agent is bound.
func staleAgentOf(agent rbacv1.Subject) func(rbacv1.Subject) bool {
	return func(s rbacv1.Subject) bool {
		return s.Kind == rbacv1.ServiceAccountKind && s.Name == agent.Name && s.Namespace != agent.Namespace
	}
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
	// Only Kubernetes backends get namespace provisioning, so only they need
	// the guard. Every backend type runs the agent in its system namespace and
	// gets the bootstrap below.
	k8sBackend := strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s)
	var guardErr error
	if k8sBackend {
		guardErr = bc.verifyNamespaceGuard(ctx)
		if guardErr != nil && k8sutil.IsTransientK8sError(guardErr) {
			return fmt.Errorf("verify namespace guard: %w", guardErr)
		}
		// A missing guard withdraws provisioning before anything else, so a
		// failing bootstrap below cannot leave the agent able to create
		// namespaces without the guard.
		if guardErr != nil {
			if err := bc.withdrawNamespaceProvisioning(ctx); err != nil {
				return err
			}
		}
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
	if err := bc.ensureAgentMirrorAccess(ctx, nb); err != nil {
		return err
	}
	if err := bc.settleAbandonedRequestsAccess(ctx, nb); err != nil {
		return err
	}
	if !k8sBackend {
		return nil
	}
	cr, err := bc.clients.K8s.RbacV1().ClusterRoles().Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		// First install: setupNVCARBAC creates the role during rollout.
		return guardErr
	}
	if err != nil {
		return fmt.Errorf("get agent ClusterRole: %w", err)
	}
	needsRepair := hasLegacyAgentGrants(cr.Rules)
	if guardErr == nil {
		needsRepair = needsRepair || !hasNamespaceProvisioning(cr.Rules)
	} else {
		needsRepair = needsRepair || hasAnyNamespaceProvisioning(cr.Rules)
	}
	if needsRepair {
		if err := bc.setupNVCARBAC(ctx, nb); err != nil {
			return err
		}
	}
	if guardErr != nil {
		return fmt.Errorf("agent cannot create namespaces until the namespace guard is in place: %w", guardErr)
	}
	return nil
}

// withdrawNamespaceProvisioning removes the namespace provisioning rules from
// the agent's ClusterRole, leaving its other rules as they are. It writes only
// the cluster-scoped role, so it works before the operator has any access in
// the system namespace.
func (bc *BackendK8sCache) withdrawNamespaceProvisioning(ctx context.Context) error {
	roles := bc.clients.K8s.RbacV1().ClusterRoles()
	cr, err := roles.Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get agent ClusterRole: %w", err)
	}
	if !hasAnyNamespaceProvisioning(cr.Rules) {
		return nil
	}
	cr.Rules = withoutNamespaceProvisioning(cr.Rules)
	if _, err := roles.Update(ctx, cr, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("withdraw namespace provisioning from the agent ClusterRole: %w", err)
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

// provisioningGrant is one of the permissions namespaceProvisioningRules
// grant: verbs on a resource, limited to one name where name is set.
type provisioningGrant struct {
	group, resource, name string
	verbs                 []string
}

var provisioningGrants = []provisioningGrant{
	{group: "", resource: "namespaces", verbs: []string{"create", "update", "patch", "delete"}},
	{group: rbacv1.GroupName, resource: "rolebindings", verbs: []string{"create"}},
	{group: rbacv1.GroupName, resource: "clusterroles", name: k8sutil.NamespacedRoleName, verbs: []string{"bind"}},
}

// provisioningVerbs returns the verbs of a provisioning grant that apply to a
// resource in a group, for a rule limited to names (nil: unlimited). Binding
// counts only for the nvca-namespaced ClusterRole by name, as a broader bind
// is not a provisioning grant.
func provisioningVerbs(group, resource string, names []string) []string {
	for _, g := range provisioningGrants {
		if g.group != group || g.resource != resource {
			continue
		}
		if g.name != "" && !slices.Equal(names, []string{g.name}) {
			return nil
		}
		return g.verbs
	}
	return nil
}

// splitProvisioning splits a rule into the part that grants namespace
// provisioning and the rest, which together grant what the rule did. A rule
// that grants no provisioning comes back whole in rest.
func splitProvisioning(r rbacv1.PolicyRule) (prov, rest []rbacv1.PolicyRule) {
	type part struct {
		group, resource string
		names           []string
	}
	var parts []part
	touches := false
	for _, g := range r.APIGroups {
		for _, res := range r.Resources {
			nameSets := [][]string{r.ResourceNames}
			if g == rbacv1.GroupName && res == "clusterroles" && len(r.ResourceNames) > 1 {
				nameSets = nil
				for _, n := range r.ResourceNames {
					nameSets = append(nameSets, []string{n})
				}
			}
			for _, names := range nameSets {
				parts = append(parts, part{g, res, names})
				if slices.ContainsFunc(r.Verbs, func(v string) bool { return slices.Contains(provisioningVerbs(g, res, names), v) }) {
					touches = true
				}
			}
		}
	}
	if !touches || len(r.NonResourceURLs) > 0 {
		return nil, []rbacv1.PolicyRule{r}
	}
	for _, p := range parts {
		pv := provisioningVerbs(p.group, p.resource, p.names)
		var provVerbs, restVerbs []string
		for _, v := range r.Verbs {
			if slices.Contains(pv, v) {
				provVerbs = append(provVerbs, v)
			} else {
				restVerbs = append(restVerbs, v)
			}
		}
		rule := func(verbs []string) rbacv1.PolicyRule {
			return rbacv1.PolicyRule{APIGroups: []string{p.group}, Resources: []string{p.resource},
				ResourceNames: slices.Clone(p.names), Verbs: verbs}
		}
		if len(provVerbs) > 0 {
			prov = append(prov, rule(provVerbs))
		}
		if len(restVerbs) > 0 {
			rest = append(rest, rule(restVerbs))
		}
	}
	return prov, rest
}

// provisioningRulesOf returns the provisioning parts of rules.
func provisioningRulesOf(rules []rbacv1.PolicyRule) []rbacv1.PolicyRule {
	var out []rbacv1.PolicyRule
	for _, r := range rules {
		prov, _ := splitProvisioning(r)
		out = append(out, prov...)
	}
	return out
}

// hasNamespaceProvisioning reports whether every provisioning grant is
// present in full, so a role missing any part of one is repaired.
func hasNamespaceProvisioning(rules []rbacv1.PolicyRule) bool {
	prov := provisioningRulesOf(rules)
	for _, g := range provisioningGrants {
		for _, v := range g.verbs {
			granted := slices.ContainsFunc(prov, func(r rbacv1.PolicyRule) bool {
				want := []string(nil)
				if g.name != "" {
					want = []string{g.name}
				}
				return r.APIGroups[0] == g.group && r.Resources[0] == g.resource &&
					slices.Equal(r.ResourceNames, want) && slices.Contains(r.Verbs, v)
			})
			if !granted {
				return false
			}
		}
	}
	return true
}

// hasAnyNamespaceProvisioning reports whether any provisioning permission is
// granted, even in part, so a role keeping any of it loses it while the guard
// is missing.
func hasAnyNamespaceProvisioning(rules []rbacv1.PolicyRule) bool {
	return len(provisioningRulesOf(rules)) > 0
}

// withoutNamespaceProvisioning removes the provisioning permissions from
// rules and keeps everything else they grant, splitting a rule that mixes
// both.
func withoutNamespaceProvisioning(rules []rbacv1.PolicyRule) []rbacv1.PolicyRule {
	var out []rbacv1.PolicyRule
	for _, r := range rules {
		_, rest := splitProvisioning(r)
		out = append(out, rest...)
	}
	return out
}
