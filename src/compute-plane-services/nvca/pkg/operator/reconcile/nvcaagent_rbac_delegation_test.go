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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

// requireChartRenderEnv makes the chart RBAC checks fail, rather than skip,
// when helm or the chart is missing.
const requireChartRenderEnv = "NVCA_REQUIRE_CHART_RENDER"

// chartPath is the operator chart this test renders. It is the single
// published chart; there is no second copy to keep in step.
const chartPath = "../../../../../../deploy/helm/nvca-operator/nvca-operator"

// Test_NVCAAgentRBAC_OperatorCanDelegate asserts the operator holds every
// permission it grants to the agent.
//
// Kubernetes RBAC escalation prevention refuses a role that grants permissions
// the granting account does not itself hold. The operator builds the agent
// ClusterRole on every reconcile, so a rule added there without a matching
// rule in the chart-managed operator role breaks installation outright:
//
//	clusterroles "nvca" is forbidden: user "system:serviceaccount:
//	nvca-operator:nvca-operator" is attempting to grant RBAC permissions not
//	currently held: {APIGroups:["nvsnap.nvcf.nvidia.io"], ...}
//
// That check runs on the delegation itself, before any feature flag is read,
// so gating the *behaviour* behind a default-off flag does not prevent it --
// which is exactly how the NvSnapFunctionState rule shipped broken.
//
// This asserts the general invariant rather than the one rule, so the next
// resource added to the agent role is caught here instead of on a customer's
// clean install.
func Test_NVCAAgentRBAC_OperatorCanDelegate(t *testing.T) {
	agentRules := agentClusterRoleRules(t)
	operatorRules := renderOperatorClusterRoleRules(t)

	var missing []string
	for _, want := range agentRules {
		for _, group := range want.APIGroups {
			for _, resource := range want.Resources {
				if !granted(operatorRules, group, resource) {
					missing = append(missing,
						fmt.Sprintf("apiGroup=%q resource=%q", group, resource))
				}
			}
		}
	}
	require.Emptyf(t, missing,
		"the operator ClusterRole in %s must grant every permission the agent "+
			"ClusterRole delegates, or a clean install fails RBAC escalation "+
			"prevention.\nmissing: %s",
		chartPath, strings.Join(missing, "\n         "))
}

// granted reports whether the operator's rules cover this group/resource.
// A rule covers a resource when it lists it, or lists the "*" wildcard.
func granted(rules []rbacv1.PolicyRule, group, resource string) bool {
	for _, r := range rules {
		if !contains(r.APIGroups, group) && !contains(r.APIGroups, "*") {
			continue
		}
		if contains(r.Resources, resource) || contains(r.Resources, "*") {
			return true
		}
	}
	return false
}

func contains(hay []string, needle string) bool {
	for _, h := range hay {
		if h == needle {
			return true
		}
	}
	return false
}

// agentClusterRoleRules drives the real reconcile path and reads back the
// ClusterRole it created, so the test always sees what production emits rather
// than a copy that can drift.
func agentClusterRoleRules(t *testing.T) []rbacv1.PolicyRule {
	t.Helper()
	ctx := newTestContext()
	clients := mockKubeClientsForIntegrationTests()
	bc := &BackendK8sCache{clients: clients, generateImagePullSecret: true}
	nb := &nvidiaiov1.NVCFBackend{
		Spec: nvidiaiov1.NVCFBackendSpec{
			NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
				AccountConfig: nvidiaiov1.AccountConfig{NCAID: "1234-5678"},
				ClusterConfig: nvidiaiov1.ClusterConfig{
					ClusterName:      "my-cluster",
					ClusterGroupName: "my-cluster-group",
					ClusterID:        "1234-45678",
					ClusterGroupID:   "1234-5678",
					CloudProvider:    "GCP",
					Region:           "us-west-1",
					LogLevel:         "info",
				},
			},
		},
	}
	require.NoError(t, bc.setupNVCARBAC(ctx, nb))

	cr, err := clients.K8s.RbacV1().ClusterRoles().
		Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotEmpty(t, cr.Rules, "agent ClusterRole has no rules")
	return cr.Rules
}

// renderOperatorClusterRoleRules renders the chart and returns the rules of
// the operator's own ClusterRole. Rendering rather than parsing the template
// keeps the test honest about what actually ships.
func renderOperatorClusterRoleRules(t *testing.T) []rbacv1.PolicyRule {
	t.Helper()
	var rules []rbacv1.PolicyRule
	for _, cr := range renderChartClusterRoles(t, "templates/role.yaml") {
		// The chart also ships narrower helper roles; the operator's own role
		// is the one the operator ServiceAccount binds to.
		if !strings.Contains(cr.Name, "cluster-validator") {
			rules = append(rules, cr.Rules...)
		}
	}
	require.NotEmpty(t, rules, "no operator ClusterRole rules rendered from chart")
	return rules
}

// renderChartClusterRoles renders one chart template and returns its
// ClusterRoles.
func renderChartClusterRoles(t *testing.T, template string) []rbacv1.ClusterRole {
	t.Helper()
	// Bazel runs the test without helm and without the chart in its
	// runfiles, so the check skips there. CI runs it in the helm charts job
	// with requireChartRenderEnv set, where a skip is a failure.
	skip := t.Skipf
	if os.Getenv(requireChartRenderEnv) != "" {
		skip = t.Fatalf
	}
	helm, err := exec.LookPath("helm")
	if err != nil {
		skip("helm not on PATH; skipping chart RBAC check")
	}
	abs, err := filepath.Abs(chartPath)
	require.NoError(t, err)
	if _, err := os.Stat(abs); err != nil {
		skip("chart not available at %s: %v", abs, err)
	}

	// ngcConfig.serviceKey is `required` by the chart's pull-secret helper.
	// Any non-empty value renders; nothing here depends on its contents.
	out, err := exec.Command(helm, "template", "nvca-operator", abs,
		"--set", "ngcConfig.serviceKey=test-key-not-a-secret",
		"--show-only", template).CombinedOutput()
	require.NoErrorf(t, err, "helm template failed: %s", out)

	var roles []rbacv1.ClusterRole
	for _, doc := range strings.Split(string(out), "\n---") {
		if !strings.Contains(doc, "kind: ClusterRole") {
			continue
		}
		var cr rbacv1.ClusterRole
		if err := yaml.Unmarshal([]byte(doc), &cr); err != nil {
			continue // not a ClusterRole document we can read; skip
		}
		if cr.Kind == "ClusterRole" {
			roles = append(roles, cr)
		}
	}
	return roles
}

// Test_NamespacedRole_CoversInstanceRole asserts nvca-namespaced holds every
// permission in the instance Role the agent grants in an instance namespace.
// RBAC escalation prevention rejects that grant when the agent's access in
// the namespace comes only from nvca-namespaced and misses a permission.
func Test_NamespacedRole_CoversInstanceRole(t *testing.T) {
	var namespaced []rbacv1.PolicyRule
	for _, cr := range renderChartClusterRoles(t, "templates/namespaced-rbac.yaml") {
		if cr.Name == "nvca-namespaced" {
			namespaced = cr.Rules
		}
	}
	require.NotEmpty(t, namespaced, "nvca-namespaced not rendered from chart")

	bc := &BackendK8sCache{clients: mockKubeClientsForIntegrationTests()}
	data, err := bc.getMiniServiceRBACCmData(newTestContext(), nil)
	require.NoError(t, err)
	var role rbacv1.Role
	require.NoError(t, yaml.Unmarshal([]byte(data[MiniServicesPermissionsRoleName]), &role))
	require.NotEmpty(t, role.Rules)

	missing := uncovered(role.Rules, namespaced)
	require.Emptyf(t, missing,
		"nvca-namespaced must cover the instance Role the agent grants.\nmissing: %s",
		strings.Join(missing, "\n         "))
}

// Test_InstanceRole_ExtraTypesCovered asserts the agent holds every
// permission of the instance Role when the agent config allows an extra
// type: the fixed rules through nvca-namespaced, and the extra type's rule
// through the agent's cluster-wide role, which reads the same setting.
func Test_InstanceRole_ExtraTypesCovered(t *testing.T) {
	var namespaced []rbacv1.PolicyRule
	for _, cr := range renderChartClusterRoles(t, "templates/namespaced-rbac.yaml") {
		if cr.Name == "nvca-namespaced" {
			namespaced = cr.Rules
		}
	}
	require.NotEmpty(t, namespaced, "nvca-namespaced not rendered from chart")

	ctx := newTestContext()
	clients := mockKubeClientsForIntegrationTests()
	_, err := clients.K8s.CoreV1().ConfigMaps(NVCAOperatorNamespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: agentConfigMergeConfigMapName, Namespace: NVCAOperatorNamespace},
		Data: map[string]string{agentConfigFile: "cluster:\n  validationPolicy:\n    name: Unrestricted\n" +
			"    allowedExtraKubernetesTypes:\n      - group: example.com\n        kind: Widget\n" +
			"        resource: widgets\n        version: v1\n"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	bc := &BackendK8sCache{clients: clients, operatorNamespace: NVCAOperatorNamespace, generateImagePullSecret: true}

	data, err := bc.getMiniServiceRBACCmData(ctx, nil)
	require.NoError(t, err)
	var role rbacv1.Role
	require.NoError(t, yaml.Unmarshal([]byte(data[MiniServicesPermissionsRoleName]), &role))
	require.True(t, covers(role.Rules, "example.com", "widgets", "create", ""), "the instance Role must carry the extra type")

	nb := &nvidiaiov1.NVCFBackend{Spec: nvidiaiov1.NVCFBackendSpec{NVCFBackendSpecT: nvidiaiov1.NVCFBackendSpecT{
		AccountConfig: nvidiaiov1.AccountConfig{NCAID: "1234-5678"},
		ClusterConfig: nvidiaiov1.ClusterConfig{ClusterName: "my-cluster"},
	}}}
	require.NoError(t, bc.setupNVCARBAC(ctx, nb))
	agentRole, err := clients.K8s.RbacV1().ClusterRoles().Get(ctx, nvcaoptypes.NVCAModuleName, metav1.GetOptions{})
	require.NoError(t, err)

	missing := uncovered(role.Rules, append(slices.Clone(namespaced), agentRole.Rules...))
	require.Emptyf(t, missing, "the agent must hold every permission of the instance Role.\nmissing: %s",
		strings.Join(missing, "\n         "))
}

// Test_NamespacedRole_WithinAgentRole asserts the agent already holds every
// permission in nvca-namespaced through its cluster-wide role. The agent binds
// nvca-namespaced in its own namespaces without bind permission, which RBAC
// escalation prevention allows only in that case.
func Test_NamespacedRole_WithinAgentRole(t *testing.T) {
	var namespaced []rbacv1.PolicyRule
	for _, cr := range renderChartClusterRoles(t, "templates/namespaced-rbac.yaml") {
		if cr.Name == "nvca-namespaced" {
			namespaced = cr.Rules
		}
	}
	require.NotEmpty(t, namespaced, "nvca-namespaced not rendered from chart")

	missing := uncovered(namespaced, agentClusterRoleRules(t))
	require.Emptyf(t, missing,
		"the agent ClusterRole must hold every permission in nvca-namespaced.\nmissing: %s",
		strings.Join(missing, "\n         "))
}

// uncovered lists each group/resource/verb/name in want that rules do not
// grant, using the same matching the RBAC escalation check applies: a rule
// with resourceNames covers only those names.
func uncovered(want, rules []rbacv1.PolicyRule) []string {
	var missing []string
	for _, w := range want {
		names := w.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, group := range w.APIGroups {
			for _, resource := range w.Resources {
				for _, verb := range w.Verbs {
					for _, name := range names {
						if !covers(rules, group, resource, verb, name) {
							missing = append(missing, fmt.Sprintf("apiGroup=%q resource=%q verb=%q name=%q",
								group, resource, verb, name))
						}
					}
				}
			}
		}
	}
	return missing
}

func covers(rules []rbacv1.PolicyRule, group, resource, verb, name string) bool {
	for _, r := range rules {
		if !contains(r.APIGroups, group) && !contains(r.APIGroups, "*") {
			continue
		}
		if !contains(r.Resources, resource) && !contains(r.Resources, "*") {
			continue
		}
		if !contains(r.Verbs, verb) && !contains(r.Verbs, "*") {
			continue
		}
		if len(r.ResourceNames) == 0 || (name != "" && contains(r.ResourceNames, name)) {
			return true
		}
	}
	return false
}
