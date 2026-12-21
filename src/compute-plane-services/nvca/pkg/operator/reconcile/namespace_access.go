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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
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
	if err := bc.repairNamespaceLabels(ctx, getSystemNamespace(nb), getAppLabels(), namespaceOwnedKeys{}); err != nil {
		return err
	}
	requestsNamespace, err := bc.getEffectiveRequestsNamespace(ctx, nb)
	if err != nil {
		return fmt.Errorf("resolve the requests namespace: %w", err)
	}
	if requestsNamespace == "" || reservedRequestsNamespaces.Has(requestsNamespace) {
		return nil
	}
	labels, ownedKeys := bc.requestsNamespaceLabels()
	return bc.repairNamespaceLabels(ctx, requestsNamespace, labels, ownedKeys)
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

// AgentRoleNameEnvVar names the environment variable that carries the name
// of the agent's core ClusterRole and ClusterRoleBinding, which the operator
// chart installs. The chart names the agent's other roles by appending a
// suffix to it.
const AgentRoleNameEnvVar = "NVCA_AGENT_ROLE_NAME"

// The agent's roles, named by the suffix the chart appends to the core role
// name. agentRoleCore is the core role itself.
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

// errAgentRoleNotConfigured is returned when the operator was started
// without the name of the agent's ClusterRole.
var errAgentRoleNotConfigured = errors.New("agent ClusterRole name is not configured (" +
	AgentRoleNameEnvVar + " is empty)")

// agentRoleName returns the name of the agent role, and of its binding, with
// the given suffix.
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
// creates the bindings; a missing one is an error. guardErr is the result of
// verifyNamespaceGuard: any error withholds the provisioning role. Every
// binding is attempted even when another fails, so a failure elsewhere never
// keeps the agent bound to provisioning after the guard is gone.
func (bc *BackendK8sCache) setAgentRoleBindings(ctx context.Context, nb *nvidiaiov1.NVCFBackend, guardErr error) error {
	agent := k8sutil.AgentSubject(getSystemNamespace(nb))
	wanted := wantedAgentRoles(nb, guardErr)
	crbs := bc.clients.K8s.RbacV1().ClusterRoleBindings()
	var errs []error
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
			errs = append(errs, fmt.Errorf("get agent ClusterRoleBinding %s: %w", name, err))
			continue
		}
		if slices.Equal(crb.Subjects, subjects) {
			continue
		}
		crb.Subjects = subjects
		if _, err := crbs.Update(ctx, crb, metav1.UpdateOptions{}); err != nil {
			errs = append(errs, fmt.Errorf("set subjects of agent ClusterRoleBinding %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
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
	// Resolve the mirror settings as the agent receives them: the
	// agent-config-merge overlay replaces a value it sets.
	mergeCfg, _, err := bc.getAgentConfigToMerge(ctx)
	if err != nil {
		return fmt.Errorf("resolve the Secret mirror source: %w", err)
	}
	source := cmp.Or(mergeCfg.Agent.SecretMirrorSourceNamespace, cfg.DeploymentConfig.SecretMirrorSourceNamespace)
	selector := cmp.Or(mergeCfg.Agent.SecretMirrorLabelSelector, cfg.DeploymentConfig.SecretMirrorLabelSelector)
	mirrorRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: mirrorRead}
	if selector == "" || source == opNS {
		source = ""
	}
	if source != "" {
		if err := bc.ensureAgentRoleBinding(ctx, nb, source, mirrorRead, mirrorRef); err != nil {
			return err
		}
	}
	return bc.removeStaleMirrorRead(ctx, mirrorRef, source, opNS)
}

// removeStaleMirrorRead deletes the agent's mirror read RoleBindings outside
// the current Secret mirror source, so a source that changed or mirroring
// that was turned off leaves no read access behind. It deletes only bindings
// of the mirror read role whose subjects are all agents.
func (bc *BackendK8sCache) removeStaleMirrorRead(ctx context.Context, ref rbacv1.RoleRef, source, opNS string) error {
	list, err := bc.clients.K8s.RbacV1().RoleBindings(metav1.NamespaceAll).List(ctx,
		metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", ref.Name).String()})
	if err != nil {
		return fmt.Errorf("list agent mirror read RoleBindings: %w", err)
	}
	var errs []error
	for _, rb := range list.Items {
		if rb.Name != ref.Name || rb.Namespace == source || rb.RoleRef != ref || !onlyAgentSubjects(rb.Subjects, opNS) {
			continue
		}
		err := bc.clients.K8s.RbacV1().RoleBindings(rb.Namespace).Delete(ctx, rb.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &rb.UID},
		})
		if err != nil && !k8serrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("delete agent mirror read RoleBinding %s/%s: %w", rb.Namespace, rb.Name, err))
		}
	}
	return errors.Join(errs...)
}

// onlyAgentSubjects reports whether every subject is an agent ServiceAccount:
// one named nvca, outside the operator namespace.
func onlyAgentSubjects(subjects []rbacv1.Subject, opNS string) bool {
	for _, s := range subjects {
		if s.Kind != rbacv1.ServiceAccountKind || s.Name != nvcaoptypes.NVCAModuleName || s.Namespace == "" || s.Namespace == opNS {
			return false
		}
	}
	return true
}

// NamespaceGuardEnvVar names the environment variable that carries the name
// of the ValidatingAdmissionPolicy, and its binding, that the operator chart
// installs to keep the agent inside NVCA-owned namespaces.
const NamespaceGuardEnvVar = "NVCA_NAMESPACE_GUARD_NAME"

// GuardCapabilitiesAnnotation lists, as a JSON array of exact tokens, what
// the namespace guard enforces.
const GuardCapabilitiesAnnotation = "nvca.nvcf.nvidia.io/guard-capabilities"

// AgentBoundaryCapability is the guard capability the agent's provisioning
// role depends on: the agent's namespace, RoleBinding, and namespaced writes
// stay inside namespaces NVCA owns.
const AgentBoundaryCapability = "agent-boundary/v1"

// AgentRBACModelAnnotation marks an agent pod template whose agent gets its
// namespaced access from nvca-namespaced RoleBindings. The operator removes
// the agent ClusterRole of earlier releases only once every agent pod runs
// such a template.
const (
	AgentRBACModelAnnotation = "nvca.nvcf.nvidia.io/rbac-model"
	AgentRBACModelNamespaced = "namespaced"
)

// legacyAgentRBACName is the ClusterRole and ClusterRoleBinding that earlier
// releases created for the agent at run time.
const legacyAgentRBACName = nvcaoptypes.NVCAModuleName

// Event reasons for the namespace guard on the NVCFBackend.
const (
	eventReasonAgentBoundaryNotEnforced = "AgentBoundaryNotEnforced"
	eventReasonLegacyAgentRBACRemoved   = "LegacyAgentRBACRemoved"
)

// errNamespaceGuardNotConfigured is returned when the operator was started
// without the name of the namespace guard policy.
var errNamespaceGuardNotConfigured = errors.New("namespace guard policy name is not configured (" +
	NamespaceGuardEnvVar + " is empty)")

// verifyNamespaceGuard confirms that the namespace guard policy and its
// binding exist, deny requests, and enforce AgentBoundaryCapability. The
// operator binds the agent's provisioning role, which lets it create
// namespaces and RoleBindings, only while this holds. Any error, including a
// read the operator is not allowed to make, counts as the guard being absent.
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
	if err := requireGuardCapability(policy, AgentBoundaryCapability); err != nil {
		return err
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

// requireGuardCapability checks that the policy's capabilities annotation, a
// JSON array of strings, holds want exactly. Other capabilities are allowed,
// so a newer guard still satisfies an older operator.
func requireGuardCapability(policy *admissionregistrationv1.ValidatingAdmissionPolicy, want string) error {
	raw, ok := policy.Annotations[GuardCapabilitiesAnnotation]
	if !ok {
		return fmt.Errorf("ValidatingAdmissionPolicy %s has no %s annotation", policy.Name, GuardCapabilitiesAnnotation)
	}
	var capabilities []string
	if err := json.Unmarshal([]byte(raw), &capabilities); err != nil {
		return fmt.Errorf("ValidatingAdmissionPolicy %s annotation %s is not a JSON list of strings: %w",
			policy.Name, GuardCapabilitiesAnnotation, err)
	}
	if !slices.Contains(capabilities, want) {
		return fmt.Errorf("ValidatingAdmissionPolicy %s does not enforce %s (capabilities %v)", policy.Name, want, capabilities)
	}
	return nil
}

// agentRolloutSettled reports whether an agent Deployment exists and every
// one of its pods runs its latest template, and that template is marked as
// using nvca-namespaced RoleBindings. Every pod the Deployment selects,
// terminating ones included since the Deployment status does not count them,
// must also carry the mark its agent sets once it runs a build that needs only
// per-namespace access. An agent image from before that change, pinned or
// chosen by the control plane, never sets it, so the old role stays.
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
	if st.ObservedGeneration < d.Generation || st.UpdatedReplicas != want ||
		st.Replicas != st.UpdatedReplicas || st.AvailableReplicas != st.UpdatedReplicas {
		return false, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
	if err != nil {
		return false, fmt.Errorf("agent Deployment %s/%s selector: %w", systemNS, d.Name, err)
	}
	pods, err := bc.clients.K8s.CoreV1().Pods(systemNS).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return false, fmt.Errorf("list agent pods in %s: %w", systemNS, err)
	}
	for _, pod := range pods.Items {
		if pod.Annotations[nvcatypes.AgentRBACModelAnnotationKey] != nvcatypes.AgentRBACModelNamespaced {
			return false, nil
		}
	}
	return true, nil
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
	bc.recordEvent(nb, corev1.EventTypeNormal, eventReasonLegacyAgentRBACRemoved,
		"Removed the agent ClusterRole and ClusterRoleBinding %q of an earlier release", legacyAgentRBACName)
	return true, nil
}

// reconcileNamespaceGuard keeps the agent's RBAC in step with the namespace
// guard on every sync, in an order that is safe to retry and to interrupt:
//
//  1. Bind the agent to the roles the NVCFBackend needs, and to the
//     provisioning role only while the guard is enforced.
//  2. Grant the agent its read access outside the namespaces it owns.
//  3. Remove the agent role of earlier releases once it is no longer needed.
//
// A transient error reading the guard changes nothing and is returned. A
// guard that is missing or does not enforce AgentBoundaryCapability withholds
// provisioning and is reported as a Warning event on the NVCFBackend; it does
// not stop the rest of the sync, so existing functions keep running and other
// changes still roll out. Failing to remove the earlier role is logged and
// retried on the next sync.
func (bc *BackendK8sCache) reconcileNamespaceGuard(ctx context.Context, nb *nvidiaiov1.NVCFBackend) error {
	log := core.GetLogger(ctx)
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
		log.WithError(err).Error("Could not remove the agent ClusterRole of an earlier release; retrying on the next sync")
	} else if !done {
		log.Info("Keeping the agent ClusterRole of an earlier release until the agent rollout completes")
	}
	if guardErr != nil && strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s) {
		log.WithError(guardErr).Error("Namespace guard is not enforced; the agent cannot create function namespaces")
		bc.recordEvent(nb, corev1.EventTypeWarning, eventReasonAgentBoundaryNotEnforced,
			"The agent cannot create function namespaces until the namespace guard is in place: %v", guardErr)
	}
	return nil
}

// recordEvent records an event on the NVCFBackend when the operator has an
// event recorder.
func (bc *BackendK8sCache) recordEvent(nb *nvidiaiov1.NVCFBackend, eventType, reason, format string, args ...any) {
	if bc.eventRecorder != nil {
		bc.eventRecorder.Eventf(nb, eventType, reason, format, args...)
	}
}
