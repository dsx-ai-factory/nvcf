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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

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
	operatorRules := renderChartClusterRoleRules(t, "templates/role.yaml", "")

	missing := uncovered(agentRules, operatorRules)
	require.Emptyf(t, missing,
		"the operator ClusterRole in %s must grant every permission the agent "+
			"ClusterRole delegates, or a clean install fails RBAC escalation "+
			"prevention.\nmissing: %s",
		chartPath, strings.Join(missing, "\n         "))
}

// Test_NamespacedRole_CoversInstanceRole asserts the agent holds, through the
// chart's nvca-namespaced ClusterRole, every permission of the Role it grants
// the instance ServiceAccount in each namespace it creates. Without that,
// RBAC escalation prevention rejects the instance Role and Helm workloads
// cannot be installed.
func Test_NamespacedRole_CoversInstanceRole(t *testing.T) {
	namespaced := renderChartClusterRoleRules(t, "templates/namespaced-rbac.yaml", "nvca-namespaced")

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

// Test_OperatorClusterRole_LeastPrivilege fails if the operator's
// cluster-wide role again grants Secrets, ConfigMaps, impersonation,
// escalation, or unrestricted bind.
func Test_OperatorClusterRole_LeastPrivilege(t *testing.T) {
	for _, r := range renderChartClusterRoleRules(t, "templates/role.yaml", "") {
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
			}
		}
	}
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
					Attributes:       []string{featureflag.AttrNVLinkOptimized.Key + "=true"},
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

// renderChartClusterRoleRules renders one chart template and returns the
// rules of its ClusterRoles, or of the one named name. Rendering rather than
// parsing the template keeps the test honest about what actually ships.
func renderChartClusterRoleRules(t *testing.T, template, name string) []rbacv1.PolicyRule {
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

	var rules []rbacv1.PolicyRule
	for _, doc := range strings.Split(string(out), "\n---") {
		var cr rbacv1.ClusterRole
		if err := yaml.Unmarshal([]byte(doc), &cr); err != nil || cr.Kind != "ClusterRole" {
			continue
		}
		if name == "" || cr.Name == name {
			rules = append(rules, cr.Rules...)
		}
	}
	require.NotEmptyf(t, rules, "no ClusterRole rules rendered from %s", template)
	return rules
}
