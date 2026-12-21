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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// chartPath is the operator chart this test renders. It is the single
// published chart; there is no second copy to keep in step.
const chartPath = "../../../../../../deploy/helm/nvca-operator/nvca-operator"

// Test_NVCAAgentRBAC_OperatorCanDelegate asserts the operator may bind the
// agent to every role the chart ships for it, with bind on the role by name,
// without holding the role's permissions itself.
//
// Kubernetes RBAC escalation prevention refuses a binding to a role whose
// permissions the caller does not hold, unless the caller has bind on that
// role. The operator sets the subjects of the agent's ClusterRoleBindings and
// creates the agent's RoleBindings to the read roles, so a role added to the
// chart without bind here fails on a customer's clean install.
func Test_NVCAAgentRBAC_OperatorCanDelegate(t *testing.T) {
	operatorRules := renderOperatorClusterRoleRules(t)
	agentRoles := renderChartClusterRoles(t, "templates/agent-rbac.yaml")
	require.Len(t, agentRoles, 7, "agent ClusterRoles in templates/agent-rbac.yaml")

	var missing []string
	for _, cr := range agentRoles {
		if !covers(operatorRules, rbacv1.GroupName, "clusterroles", "bind", cr.Name) {
			missing = append(missing, "bind on ClusterRole "+cr.Name)
		}
		// Every agent role but the two read roles has a ClusterRoleBinding
		// of the same name whose subjects the operator sets.
		if strings.HasSuffix(cr.Name, "-agent-read") || strings.HasSuffix(cr.Name, "-agent-mirror-read") {
			continue
		}
		if !covers(operatorRules, rbacv1.GroupName, "clusterrolebindings", "update", cr.Name) {
			missing = append(missing, "update on ClusterRoleBinding "+cr.Name)
		}
	}
	if !covers(operatorRules, rbacv1.GroupName, "clusterroles", "bind", "nvca-namespaced") {
		missing = append(missing, "bind on ClusterRole nvca-namespaced")
	}
	require.Emptyf(t, missing, "the operator ClusterRole in %s must let it bind the agent.\nmissing: %s",
		chartPath, strings.Join(missing, "\n         "))
}

// Test_OperatorClusterRole_LeastPrivilege fails if the operator's
// cluster-wide role again grants Secrets, ConfigMaps, impersonation,
// escalation, unrestricted bind, or ClusterRole and ClusterRoleBinding
// creation or changes beyond the names it manages.
func Test_OperatorClusterRole_LeastPrivilege(t *testing.T) {
	for _, r := range renderOperatorClusterRoleRules(t) {
		for _, g := range r.APIGroups {
			for _, res := range r.Resources {
				if g == "" && (res == "secrets" || res == "configmaps" || res == "*") {
					t.Errorf("operator ClusterRole grants %v on %q cluster-wide", r.Verbs, res)
				}
				if contains(r.Verbs, "impersonate") || contains(r.Verbs, "escalate") || contains(r.Verbs, "*") {
					t.Errorf("operator ClusterRole grants %v on %s/%s", r.Verbs, g, res)
				}
				if contains(r.Verbs, "bind") && len(r.ResourceNames) == 0 {
					t.Errorf("operator ClusterRole grants bind on every %s/%s", g, res)
				}
				if g == rbacv1.GroupName && (res == "clusterroles" || res == "clusterrolebindings") {
					if contains(r.Verbs, "create") {
						t.Errorf("operator ClusterRole grants create on %s", res)
					}
					for _, v := range []string{"update", "patch", "delete"} {
						if contains(r.Verbs, v) && len(r.ResourceNames) == 0 {
							t.Errorf("operator ClusterRole grants %s on every %s", v, res)
						}
					}
				}
			}
		}
	}
}

// Test_AgentClusterRoles_NoClusterWideSecretsOrImpersonation is the
// invariant the namespaced design exists for. It fails if a ClusterRole the
// agent is bound to cluster-wide ever again grants Secrets, ConfigMaps,
// impersonation, escalation, a bind other than nvca-namespaced, or a write on
// a namespaced type that can run code or change access.
func Test_AgentClusterRoles_NoClusterWideSecretsOrImpersonation(t *testing.T) {
	roles := renderChartClusterRoles(t, "templates/agent-rbac.yaml")
	require.NotEmpty(t, roles)
	writeVerbs := []string{"create", "update", "patch", "delete", "deletecollection", "*"}
	namespacedWorkloads := map[string][]string{
		"":                          {"pods", "pods/exec", "pods/attach", "serviceaccounts", "serviceaccounts/token", "services"},
		"apps":                      {"deployments", "replicasets", "statefulsets", "daemonsets"},
		"batch":                     {"jobs", "cronjobs"},
		"rbac.authorization.k8s.io": {"roles"},
		"networking.k8s.io":         {"networkpolicies"},
	}
	for _, cr := range roles {
		// The read roles are only ever bound per namespace, by RoleBindings.
		if strings.HasSuffix(cr.Name, "-agent-read") || strings.HasSuffix(cr.Name, "-agent-mirror-read") {
			continue
		}
		for _, r := range cr.Rules {
			for _, g := range r.APIGroups {
				for _, res := range r.Resources {
					if g == "" && (res == "secrets" || res == "configmaps" || res == "*") {
						t.Errorf("%s grants %v on %q cluster-wide", cr.Name, r.Verbs, res)
					}
					if contains(r.Verbs, "impersonate") || contains(r.Verbs, "escalate") || contains(r.Verbs, "*") {
						t.Errorf("%s grants %v on %s/%s", cr.Name, r.Verbs, g, res)
					}
					if contains(r.Verbs, "bind") && (len(r.ResourceNames) != 1 || r.ResourceNames[0] != "nvca-namespaced") {
						t.Errorf("%s grants bind on %s/%s names %v", cr.Name, g, res, r.ResourceNames)
					}
					if contains(namespacedWorkloads[g], res) {
						for _, v := range writeVerbs {
							if contains(r.Verbs, v) {
								t.Errorf("%s grants %q on %s/%s cluster-wide", cr.Name, v, g, res)
							}
						}
					}
				}
			}
		}
	}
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
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not on PATH; skipping chart RBAC check")
	}
	abs, err := filepath.Abs(chartPath)
	require.NoError(t, err)
	if _, err := os.Stat(abs); err != nil {
		// Bazel runs the test from its runfiles, which hold no chart.
		t.Skipf("chart not available at %s: %v", abs, err)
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

// Test_NamespacedRole_WithinAgentRole asserts nvca-namespaced grants, inside
// one namespace, nothing the agent's earlier cluster-wide role did not grant
// everywhere. During an upgrade the agent binds it without bind permission,
// which RBAC escalation prevention allows only in that case.
func Test_NamespacedRole_WithinAgentRole(t *testing.T) {
	var namespaced []rbacv1.PolicyRule
	for _, cr := range renderChartClusterRoles(t, "templates/namespaced-rbac.yaml") {
		if cr.Name == "nvca-namespaced" {
			namespaced = cr.Rules
		}
	}
	require.NotEmpty(t, namespaced, "nvca-namespaced not rendered from chart")

	missing := uncovered(namespaced, mainAgentRules(k8sBackend(), nil))
	require.Emptyf(t, missing,
		"nvca-namespaced must grant nothing the agent's earlier cluster-wide role did not.\nmissing: %s",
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
