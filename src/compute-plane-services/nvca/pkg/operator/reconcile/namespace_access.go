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
	"slices"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
)

// NamespaceGuardEnvVar names the environment variable that carries the name
// of the ValidatingAdmissionPolicy, and its binding, that the operator chart
// installs to keep the operator and agent inside NVCA-owned namespaces.
const NamespaceGuardEnvVar = "NVCA_NAMESPACE_GUARD_NAME"

// AgentRoleNameEnvVar names the environment variable that carries the name
// of the agent's core ClusterRole and ClusterRoleBinding, which the operator
// chart installs. The chart names the agent's other roles by appending a
// suffix to it.
const AgentRoleNameEnvVar = "NVCA_AGENT_ROLE_NAME"

// AgentRBACModelAnnotation marks an agent pod template whose agent gets its
// namespaced access from nvca-namespaced RoleBindings. The operator removes
// the agent ClusterRole of earlier releases only once every agent pod runs
// such a template.
const (
	AgentRBACModelAnnotation = "nvca.nvcf.nvidia.io/rbac-model"
	AgentRBACModelNamespaced = "namespaced"
)

// The agent's ClusterRoles, named by the suffix the chart appends to the
// core role name. agentRoleCore is the core role itself.
const (
	agentRoleCore         = ""
	agentRoleNodeLabels   = "node-labels"
	agentRoleK8s          = "k8s"
	agentRoleNVLink       = "nvlink"
	agentRoleProvisioning = "provisioning"
	agentRoleRead         = "read"
	agentRoleMirrorRead   = "mirror-read"
	agentRoleValidatorRst = "validator-reset"
)

// agentClusterRoleBindings are the agent ClusterRoleBindings whose subjects
// the operator sets.
var agentClusterRoleBindings = []string{
	agentRoleCore, agentRoleNodeLabels, agentRoleK8s, agentRoleNVLink, agentRoleProvisioning,
}

// nvlinkAttribute is the cluster attribute that turns on NVLink-optimized
// scheduling, which needs the agent's NVLink role.
var nvlinkAttribute = featureflag.AttrNVLinkOptimized.Key + "=true"

// legacyAgentRBACName is the ClusterRole and ClusterRoleBinding that earlier
// releases created for the agent at run time.
const legacyAgentRBACName = nvcaoptypes.NVCAModuleName

const serviceAccountUsernamePrefix = "system:serviceaccount:"

// errNamespaceGuardNotConfigured is returned when the operator was started
// without the name of the namespace guard policy.
var errNamespaceGuardNotConfigured = errors.New("namespace guard policy name is not configured (" +
	NamespaceGuardEnvVar + " is empty)")

// errAgentRoleNotConfigured is returned when the operator was started
// without the name of the agent's ClusterRole.
var errAgentRoleNotConfigured = errors.New("agent ClusterRole name is not configured (" +
	AgentRoleNameEnvVar + " is empty)")

// agentRoleName returns the name of the agent ClusterRole, and of its
// ClusterRoleBinding, with the given suffix.
func (bc *BackendK8sCache) agentRoleName(suffix string) (string, error) {
	base := bc.agentRoleBase
	if base == "" {
		base = os.Getenv(AgentRoleNameEnvVar)
	}
	if base == "" {
		return "", errAgentRoleNotConfigured
	}
	if suffix == "" {
		return base, nil
	}
	return base + "-" + suffix, nil
}

// verifyNamespaceGuard confirms that the namespace guard policy and its
// binding exist and deny requests. The operator binds the agent's
// provisioning role, which lets it create namespaces and RoleBindings, only
// while this holds. Any error, including a read the operator is not allowed
// to make, counts as the guard being absent.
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
	return nil
}

// wantedAgentRoles returns, for each agent ClusterRoleBinding, whether the
// NVCFBackend needs the agent bound to its role. Provisioning also needs the
// namespace guard, so guardErr withholds it.
func wantedAgentRoles(nb *nvidiaiov1.NVCFBackend, guardErr error) map[string]bool {
	k8s := strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s)
	return map[string]bool{
		agentRoleCore:         true,
		agentRoleNodeLabels:   nb.Spec.ClusterConfig.GPUDiscovery.Static == nil,
		agentRoleK8s:          k8s,
		agentRoleNVLink:       k8s && slices.Contains(nb.Spec.ClusterConfig.Attributes, nvlinkAttribute),
		agentRoleProvisioning: k8s && guardErr == nil,
	}
}

// setAgentRoleBindings sets the agent as the only subject of each agent
// ClusterRoleBinding the NVCFBackend needs, and clears the others. The chart
// creates the bindings; a missing one is an error.
func (bc *BackendK8sCache) setAgentRoleBindings(ctx context.Context, nb *nvidiaiov1.NVCFBackend, guardErr error) error {
	agent := k8sutil.AgentSubject(getSystemNamespace(nb))
	wanted := wantedAgentRoles(nb, guardErr)
	crbs := bc.clients.K8s.RbacV1().ClusterRoleBindings()
	for _, suffix := range agentClusterRoleBindings {
		name, err := bc.agentRoleName(suffix)
		if err != nil {
			return err
		}
		var subjects []rbacv1.Subject
		if wanted[suffix] {
			subjects = []rbacv1.Subject{agent}
		}
		crb, err := crbs.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get agent ClusterRoleBinding %s: %w", name, err)
		}
		if slices.Equal(crb.Subjects, subjects) {
			continue
		}
		crb.Subjects = subjects
		if _, err := crbs.Update(ctx, crb, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("set subjects of agent ClusterRoleBinding %s: %w", name, err)
		}
	}
	return nil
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

// ensureAgentRoleBinding makes the RoleBinding name in namespace bind roleRef
// to the agent alone.
func (bc *BackendK8sCache) ensureAgentRoleBinding(ctx context.Context, nb *nvidiaiov1.NVCFBackend,
	namespace, name string, roleRef rbacv1.RoleRef) error {
	subjects := []rbacv1.Subject{k8sutil.AgentSubject(getSystemNamespace(nb))}
	rbs := bc.clients.K8s.RbacV1().RoleBindings(namespace)
	existing, err := rbs.Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		rb := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: getAppLabels()},
			RoleRef:    roleRef,
			Subjects:   subjects,
		}
		if _, err := rbs.Create(ctx, rb, metav1.CreateOptions{}); err != nil && !k8serrors.IsAlreadyExists(err) {
			return fmt.Errorf("create RoleBinding %s/%s: %w", namespace, name, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("get RoleBinding %s/%s: %w", namespace, name, err)
	}
	if existing.RoleRef != roleRef {
		return fmt.Errorf("RoleBinding %s/%s refers to %s %q, expected %s %q",
			namespace, name, existing.RoleRef.Kind, existing.RoleRef.Name, roleRef.Kind, roleRef.Name)
	}
	if slices.Equal(existing.Subjects, subjects) {
		return nil
	}
	existing.Subjects = subjects
	if _, err := rbs.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update RoleBinding %s/%s: %w", namespace, name, err)
	}
	return nil
}

// ensureAgentReadAccess grants the agent what it reads outside the
// namespaces it owns: the operator namespace, where it reads the cluster
// validator's ConfigMaps and the Secrets it mirrors by default and deletes
// the validator's reset request, and a Secret mirror source namespace set in
// the configuration.
func (bc *BackendK8sCache) ensureAgentReadAccess(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	read, err := bc.agentRoleName(agentRoleRead)
	if err != nil {
		return err
	}
	reset, err := bc.agentRoleName(agentRoleValidatorRst)
	if err != nil {
		return err
	}
	mirrorRead, err := bc.agentRoleName(agentRoleMirrorRead)
	if err != nil {
		return err
	}
	opNS := bc.chartNamespace()
	if err := bc.ensureAgentRoleBinding(ctx, nb, opNS, read,
		rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: read}); err != nil {
		return err
	}
	if err := bc.ensureAgentRoleBinding(ctx, nb, opNS, reset,
		rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: reset}); err != nil {
		return err
	}
	cfg, err := bc.getEffectiveAgentConfig(ctx, nb)
	if err != nil {
		return fmt.Errorf("resolve the Secret mirror source: %w", err)
	}
	source := cfg.DeploymentConfig.SecretMirrorSourceNamespace
	if cfg.DeploymentConfig.SecretMirrorLabelSelector == "" || source == "" || source == opNS {
		return nil
	}
	return bc.ensureAgentRoleBinding(ctx, nb, source, mirrorRead,
		rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: mirrorRead})
}

// agentRolloutSettled reports whether an agent Deployment exists and every
// one of its pods runs its latest template, and that template is marked as
// using nvca-namespaced RoleBindings.
func (bc *BackendK8sCache) agentRolloutSettled(ctx context.Context, systemNS string) (bool, error) {
	d, err := bc.clients.K8s.AppsV1().Deployments(systemNS).Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get agent Deployment %s/%s: %w", systemNS, nvcaoptypes.NVCAModuleName, err)
	}
	if d.Spec.Template.Annotations[AgentRBACModelAnnotation] != AgentRBACModelNamespaced {
		return false, nil
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	st := d.Status
	return st.ObservedGeneration >= d.Generation && st.UpdatedReplicas == want &&
		st.Replicas == st.UpdatedReplicas && st.AvailableReplicas == st.UpdatedReplicas, nil
}

// removeLegacyAgentRBAC deletes the agent ClusterRole and ClusterRoleBinding
// that earlier releases created, which grant the agent Secrets, ConfigMaps,
// impersonation, and workload writes cluster-wide. It waits until every
// agent pod runs a template that uses nvca-namespaced, then binds the agent
// to nvca-namespaced in every namespace NVCA marked as a workload namespace,
// so no namespace loses access, and only then deletes. It reports whether
// the legacy objects are gone.
func (bc *BackendK8sCache) removeLegacyAgentRBAC(ctx context.Context, nb *nvidiaiov1.NVCFBackend) (bool, error) {
	rbac := bc.clients.K8s.RbacV1()
	_, crErr := rbac.ClusterRoles().Get(ctx, legacyAgentRBACName, metav1.GetOptions{})
	_, crbErr := rbac.ClusterRoleBindings().Get(ctx, legacyAgentRBACName, metav1.GetOptions{})
	for _, err := range []error{crErr, crbErr} {
		if err != nil && !k8serrors.IsNotFound(err) {
			return false, fmt.Errorf("get legacy agent RBAC %s: %w", legacyAgentRBACName, err)
		}
	}
	if k8serrors.IsNotFound(crErr) && k8serrors.IsNotFound(crbErr) {
		return true, nil
	}
	systemNS := getSystemNamespace(nb)
	settled, err := bc.agentRolloutSettled(ctx, systemNS)
	if err != nil || !settled {
		return false, err
	}
	namespaces, err := bc.clients.K8s.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: nvcatypes.WorkloadInstanceTypeLabel})
	if err != nil {
		return false, fmt.Errorf("list NVCA workload namespaces: %w", err)
	}
	agent := []rbacv1.Subject{k8sutil.AgentSubject(systemNS)}
	for i := range namespaces.Items {
		ns := &namespaces.Items[i]
		if ns.Status.Phase == corev1.NamespaceTerminating || ns.DeletionTimestamp != nil || ns.Name == bc.chartNamespace() {
			continue
		}
		if err := k8sutil.BindNamespacedRole(ctx, bc.clients.K8s, ns.Name, agent); err != nil {
			return false, fmt.Errorf("bind the agent in workload namespace %s: %w", ns.Name, err)
		}
	}
	if err := rbac.ClusterRoleBindings().Delete(ctx, legacyAgentRBACName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
		return false, fmt.Errorf("delete legacy agent ClusterRoleBinding %s: %w", legacyAgentRBACName, err)
	}
	if err := rbac.ClusterRoles().Delete(ctx, legacyAgentRBACName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
		return false, fmt.Errorf("delete legacy agent ClusterRole %s: %w", legacyAgentRBACName, err)
	}
	return true, nil
}

// reconcileNamespaceGuard keeps the agent's RBAC in step with the namespace
// guard. It runs first on every sync, in an order that is safe to retry and
// to interrupt:
//
//  1. Create the system namespace if needed and bind the operator and agent
//     there, which is the operator's only route to the agent's ServiceAccount,
//     ConfigMaps, and Secrets.
//  2. Bind the agent to the roles the NVCFBackend needs, and to the
//     provisioning role only while the guard is enforced.
//  3. Grant the agent its read access outside the namespaces it owns.
//  4. Remove the agent role of earlier releases once it is no longer needed.
//
// A guard that cannot be verified is an error, so the NVCFBackend reports it.
// A transient API error changes nothing and is retried. Removing the earlier
// role only logs a failure, because the agent keeps working until it is
// removed, and the next sync retries.
func (bc *BackendK8sCache) reconcileNamespaceGuard(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	if err := bc.setupSystemNamespace(ctx, nb); err != nil {
		return fmt.Errorf("bootstrap the system namespace: %w", err)
	}
	guardErr := bc.verifyNamespaceGuard(ctx)
	if guardErr != nil && k8sutil.IsTransientK8sError(guardErr) {
		return fmt.Errorf("verify namespace guard: %w", guardErr)
	}
	if err := bc.setAgentRoleBindings(ctx, nb, guardErr); err != nil {
		return err
	}
	if err := bc.ensureAgentReadAccess(ctx, nb); err != nil {
		return err
	}
	if done, err := bc.removeLegacyAgentRBAC(ctx, nb); err != nil {
		core.GetLogger(ctx).WithError(err).Error("Could not remove the agent ClusterRole of an earlier release; retrying on the next sync")
	} else if !done {
		core.GetLogger(ctx).Info("Keeping the agent ClusterRole of an earlier release until the agent rollout completes")
	}
	if guardErr != nil && strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s) {
		return fmt.Errorf("agent cannot create namespaces until the namespace guard is in place: %w", guardErr)
	}
	return nil
}
