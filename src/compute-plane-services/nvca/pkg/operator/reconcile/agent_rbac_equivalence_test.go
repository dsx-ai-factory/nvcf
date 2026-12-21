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
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/internal/kubeclients"
)

// chartRBACFixture is the chart render the namespace guard tests use, from
// the package directory (go test) or the workspace root (Bazel). CI fails
// when it is stale (render_policy_testdata.sh --check), so it is the chart
// as shipped. It is rendered with one allowed extra type.
var chartRBACFixture = []string{
	"../../../internal/rbacpolicy/testdata/chart-rbac.yaml",
	"src/compute-plane-services/nvca/internal/rbacpolicy/testdata/chart-rbac.yaml",
}

// fixtureRoleBase is the agent role name the fixture's release renders.
const fixtureRoleBase = "nvca-operator-helm-nvca-operator-agent"

// fixtureExtraType is the allowed extra type the fixture is rendered with.
var fixtureExtraType = rbacv1.PolicyRule{APIGroups: []string{"nvidia.com"}, Resources: []string{"dynamographdeployments"}}

// mainAgentRules is the agent ClusterRole the operator wrote at run time
// before this change, copied unchanged from setupNVCARBAC. It is the
// baseline the chart's roles are checked against; do not update it.
func mainAgentRules(nb *nvidiaiov1.NVCFBackend, extra []rbacv1.PolicyRule) []rbacv1.PolicyRule {
	readOnlyVerbs := []string{"get", "list", "watch"}
	crudVerbs := []string{"get", "list", "watch", "create", "update", "delete", "patch"}
	crudWithCollectionVerbs := []string{"get", "list", "watch", "create", "update", "delete", "deletecollection", "patch"}
	rules := []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets", "configmaps"}, Verbs: crudVerbs},
		{APIGroups: []string{""}, Resources: []string{"persistentvolumes"}, Verbs: crudWithCollectionVerbs},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"icmsrequests"}, Verbs: crudVerbs},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"icmsrequests/status"}, Verbs: []string{"get", "update", "patch"}},
		{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{
			"modelcachebindings", "modelcachebindings/status", "storagerequests", "storagerequests/status"}, Verbs: crudVerbs},
		{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"storageclasses", "volumeattachments"}, Verbs: crudWithCollectionVerbs},
		{APIGroups: []string{"storage.k8s.io"}, Resources: []string{"csidrivers"}, Verbs: readOnlyVerbs},
		{APIGroups: []string{"security.openshift.io"}, Resources: []string{"securitycontextconstraints"},
			ResourceNames: []string{"nonroot"}, Verbs: []string{"use"}},
		{APIGroups: []string{"admissionregistration.k8s.io"},
			Resources:     []string{"mutatingwebhookconfigurations", "validatingwebhookconfigurations"},
			ResourceNames: []string{"nvca"}, Verbs: []string{"get", "list", "watch"}},
		{APIGroups: []string{"nvsnap.nvcf.nvidia.io"}, Resources: []string{"nvsnapfunctionstates", "nvsnapfunctionstates/status"}, Verbs: crudVerbs},
	}
	if nb.Spec.ClusterConfig.GPUDiscovery.Static == nil {
		rules = append(rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"},
			Verbs: []string{"get", "list", "watch", "update", "patch"}})
	} else {
		rules = append(rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: readOnlyVerbs})
	}
	if !strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s) {
		return rules
	}
	rules = append(rules,
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{
			"serviceaccounts", "namespaces", "pods", "pods/log", "pods/status", "events", "services",
			"persistentvolumes", "persistentvolumes/status", "persistentvolumeclaims", "persistentvolumeclaims/status",
			"resourcequotas"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"impersonate"}},
		rbacv1.PolicyRule{APIGroups: []string{"batch"}, Resources: []string{"jobs", "cronjobs"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"apps"}, Resources: []string{"replicasets", "deployments", "statefulsets"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"networkpolicies"}, Verbs: crudWithCollectionVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"node.k8s.io"}, Resources: []string{"runtimeclasses"}, Verbs: readOnlyVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"roles", "rolebindings"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"scheduling.run.ai"}, Resources: []string{"queues"}, Verbs: readOnlyVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"nvca.nvcf.nvidia.io"}, Resources: []string{"miniservices", "miniservices/status"}, Verbs: crudVerbs},
		rbacv1.PolicyRule{APIGroups: []string{"run.ai"}, Resources: []string{"kartas"}, Verbs: readOnlyVerbs},
	)
	if slices.Contains(nb.Spec.ClusterConfig.Attributes, featureflag.AttrNVLinkOptimized.Key+"=true") {
		rules = append(rules,
			rbacv1.PolicyRule{APIGroups: []string{"resource.nvidia.com"}, Resources: []string{"computedomains"}, Verbs: crudWithCollectionVerbs},
			rbacv1.PolicyRule{APIGroups: []string{"resource.k8s.io"}, Resources: []string{"resourceclaims", "resourceclaimtemplates"},
				Verbs: crudWithCollectionVerbs},
			rbacv1.PolicyRule{APIGroups: []string{"resource.k8s.io"}, Resources: []string{"deviceclasses", "resourceslices"}, Verbs: readOnlyVerbs},
			rbacv1.PolicyRule{APIGroups: []string{"apps"}, Resources: []string{"daemonsets"}, Verbs: readOnlyVerbs},
		)
	}
	for _, kt := range extra {
		rules = append(rules, rbacv1.PolicyRule{APIGroups: kt.APIGroups, Resources: kt.Resources, Verbs: crudVerbs})
	}
	return rules
}

// permission is one group/resource/verb/name a rule grants; name is empty
// when the rule names no resources.
type permission struct{ group, resource, verb, name string }

func (p permission) String() string {
	return fmt.Sprintf("%s/%s %s %s", p.group, p.resource, p.verb, p.name)
}

func expand(rules []rbacv1.PolicyRule) map[permission]bool {
	set := map[permission]bool{}
	for _, r := range rules {
		names := r.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, g := range r.APIGroups {
			for _, res := range r.Resources {
				for _, v := range r.Verbs {
					for _, n := range names {
						set[permission{g, res, v, n}] = true
					}
				}
			}
		}
		// A URL starts with "/", so it cannot collide with a resource name.
		for _, url := range r.NonResourceURLs {
			for _, v := range r.Verbs {
				set[permission{"", url, v, ""}] = true
			}
		}
	}
	return set
}

// A non-resource URL grant is a permission too: a role that adds one must not
// compare equal to one that does not.
func TestExpandCountsNonResourceURLs(t *testing.T) {
	base := []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get"}}}
	withURL := append(slices.Clone(base), rbacv1.PolicyRule{NonResourceURLs: []string{"/metrics"}, Verbs: []string{"get"}})
	require.NotEmpty(t, diff(expand(withURL), expand(base)))
}

// namespacedMoves are the namespaced resources whose writes the agent now
// gets only from nvca-namespaced, one RoleBinding per namespace NVCA owns.
// Their reads stay cluster-wide. Events keep create, patch, and update
// cluster-wide for events about cluster-scoped objects.
var namespacedMoves = map[string][]string{
	"": {"serviceaccounts", "pods", "pods/log", "pods/status", "events", "services",
		"persistentvolumeclaims", "persistentvolumeclaims/status", "resourcequotas"},
	"batch":                     {"jobs", "cronjobs"},
	"apps":                      {"replicasets", "deployments", "statefulsets"},
	"networking.k8s.io":         {"networkpolicies"},
	"rbac.authorization.k8s.io": {"roles", "rolebindings"},
	"coordination.k8s.io":       {"leases"},
}

var readVerbs = []string{"get", "list", "watch"}

// expectedAgentPermissions is main's agent ClusterRole with exactly the
// changes the chart roles make: no Secrets, ConfigMaps, or impersonation
// cluster-wide; no namespace writes; writes to namespaced workloads moved to
// nvca-namespaced.
func expectedAgentPermissions(nb *nvidiaiov1.NVCFBackend, extra []rbacv1.PolicyRule) map[permission]bool {
	want := map[permission]bool{}
	for p := range expand(mainAgentRules(nb, extra)) {
		switch {
		case p.group == "" && (p.resource == "secrets" || p.resource == "configmaps"):
			continue
		case p.verb == "impersonate":
			continue
		case p.group == "" && p.resource == "namespaces" && !slices.Contains(readVerbs, p.verb):
			continue
		case slices.Contains(namespacedMoves[p.group], p.resource) && !slices.Contains(readVerbs, p.verb):
			if p.group == "" && p.resource == "events" && slices.Contains([]string{"create", "patch", "update"}, p.verb) {
				break
			}
			continue
		}
		want[p] = true
	}
	return want
}

// loadChartRBAC reads the ClusterRoles and ClusterRoleBindings of the chart
// fixture.
func loadChartRBAC(t *testing.T) (map[string]*rbacv1.ClusterRole, []runtime.Object) {
	t.Helper()
	var data []byte
	var err error
	for _, path := range chartRBACFixture {
		if data, err = os.ReadFile(path); err == nil {
			break
		}
	}
	require.NoError(t, err, "chart fixture; regenerate with deploy/helm/nvca-operator/tests/render_policy_testdata.sh")
	roles := map[string]*rbacv1.ClusterRole{}
	var objs []runtime.Object
	for _, doc := range strings.Split(string(data), "\n---") {
		var meta struct{ Kind string }
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			continue
		}
		switch meta.Kind {
		case "ClusterRole":
			cr := &rbacv1.ClusterRole{}
			require.NoError(t, yaml.Unmarshal([]byte(doc), cr))
			roles[cr.Name] = cr
			objs = append(objs, cr)
		case "ClusterRoleBinding":
			crb := &rbacv1.ClusterRoleBinding{}
			require.NoError(t, yaml.Unmarshal([]byte(doc), crb))
			objs = append(objs, crb)
		case "Role":
			r := &rbacv1.Role{}
			require.NoError(t, yaml.Unmarshal([]byte(doc), r))
			roles["Role/"+r.Name] = &rbacv1.ClusterRole{ObjectMeta: r.ObjectMeta, Rules: r.Rules}
		}
	}
	require.NotEmpty(t, roles)
	return roles, objs
}

func diff(a, b map[permission]bool) []string {
	var out []string
	for p := range a {
		if !b[p] {
			out = append(out, p.String())
		}
	}
	sort.Strings(out)
	return out
}

// TestChartAgentRBAC_MatchesMain checks, for every combination of the
// settings that change the agent's cluster-wide access, that the chart's
// agent ClusterRoles, bound the way the operator binds them, grant exactly
// main's agent ClusterRole with the intended changes: nothing missing, so no
// feature loses access once that role is gone, and nothing extra, so binding
// them next to it changes nothing today. It also checks that every write
// moved off the cluster-wide role is in nvca-namespaced, and that the read
// roles grant nothing main did not.
func TestChartAgentRBAC_MatchesMain(t *testing.T) {
	roles, objs := loadChartRBAC(t)
	extra := []rbacv1.PolicyRule{fixtureExtraType}
	agent := k8sutil.AgentSubject(DefaultNVCASystemNamespace)

	for _, staticGPU := range []bool{false, true} {
		for _, nvlink := range []bool{false, true} {
			for _, backend := range []string{DefaultBackendTypeK8s, "slurm"} {
				name := fmt.Sprintf("static=%v/nvlink=%v/backend=%s", staticGPU, nvlink, backend)
				t.Run(name, func(t *testing.T) {
					nb := agentRolesBackend()
					nb.Spec.ClusterConfig.BackendType = backend
					if staticGPU {
						nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
					}
					if nvlink {
						nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
					}
					clientset := fake.NewSimpleClientset(objs...)
					bc := &BackendK8sCache{clients: &kubeclients.KubeClients{K8s: clientset}, agentRoleBase: fixtureRoleBase}
					require.NoError(t, bc.setAgentRoleBindings(context.Background(), nb))

					crbs, err := clientset.RbacV1().ClusterRoleBindings().List(context.Background(), metav1.ListOptions{})
					require.NoError(t, err)
					var got []rbacv1.PolicyRule
					for _, crb := range crbs.Items {
						if slices.Contains(crb.Subjects, agent) {
							require.Contains(t, roles, crb.RoleRef.Name, "binding %s refers to a role the chart does not ship", crb.Name)
							got = append(got, roles[crb.RoleRef.Name].Rules...)
						}
					}
					gotSet, wantSet := expand(got), expectedAgentPermissions(nb, extra)
					require.Empty(t, diff(wantSet, gotSet), "the chart's agent roles miss permissions main granted")
					require.Empty(t, diff(gotSet, wantSet), "the chart's agent roles grant permissions main did not")
					// Bound alongside the agent ClusterRole the operator
					// creates, they add nothing to what the agent holds.
					require.Empty(t, diff(gotSet, expand(mainAgentRules(nb, extra))),
						"the chart's agent roles grant permissions beyond the agent ClusterRole")
				})
			}
		}
	}

	// Impersonation is not moved whole: nvca-namespaced names the two
	// instance ServiceAccounts only, which TestAgentClusterRoles and the
	// chart test check.
	t.Run("moved writes are in nvca-namespaced", func(t *testing.T) {
		nb := agentRolesBackend()
		namespaced := expand(roles[k8sutil.NamespacedRoleName].Rules)
		var missing []string
		for p := range expand(mainAgentRules(nb, extra)) {
			if slices.Contains(namespacedMoves[p.group], p.resource) && p.verb != "impersonate" && !namespaced[p] {
				missing = append(missing, p.String())
			}
			if p.group == "" && (p.resource == "secrets" || p.resource == "configmaps") && !namespaced[p] {
				missing = append(missing, p.String())
			}
		}
		sort.Strings(missing)
		require.Empty(t, missing, "nvca-namespaced misses writes main granted cluster-wide")
	})

	t.Run("read roles stay within main", func(t *testing.T) {
		mainSet := expand(mainAgentRules(agentRolesBackend(), extra))
		for _, name := range []string{fixtureRoleBase + "-read", fixtureRoleBase + "-mirror-read", "Role/" + fixtureRoleBase + "-validator-reset"} {
			require.Contains(t, roles, name)
			var beyond []string
			for p := range expand(roles[name].Rules) {
				p.name = ""
				if !mainSet[p] {
					beyond = append(beyond, p.String())
				}
			}
			require.Empty(t, beyond, "%s grants permissions main did not", name)
		}
	})
}

// TestMainAgentRules_MatchesOperator checks that the frozen baseline is what
// the operator still creates, so the comparisons above measure the agent's
// real access.
func TestMainAgentRules_MatchesOperator(t *testing.T) {
	for _, staticGPU := range []bool{false, true} {
		for _, nvlink := range []bool{false, true} {
			for _, backend := range []string{DefaultBackendTypeK8s, "slurm"} {
				t.Run(fmt.Sprintf("static=%v/nvlink=%v/backend=%s", staticGPU, nvlink, backend), func(t *testing.T) {
					nb := agentRolesBackend()
					nb.Spec.ClusterConfig.BackendType = backend
					if staticGPU {
						nb.Spec.ClusterConfig.GPUDiscovery.Static = &nvidiaiov1.StaticGPUDiscoveryConfig{}
					}
					if nvlink {
						nb.Spec.ClusterConfig.Attributes = []string{featureflag.AttrNVLinkOptimized.Key + "=true"}
					}
					clients := mockKubeClientsForIntegrationTests()
					bc := &BackendK8sCache{clients: clients, generateImagePullSecret: true}
					require.NoError(t, bc.setupNVCARBAC(newTestContext(), nb))
					cr, err := clients.K8s.RbacV1().ClusterRoles().Get(newTestContext(), "nvca", metav1.GetOptions{})
					require.NoError(t, err)
					live, frozen := expand(cr.Rules), expand(mainAgentRules(nb, nil))
					require.Empty(t, diff(live, frozen), "the operator grants permissions the baseline lacks")
					require.Empty(t, diff(frozen, live), "the baseline grants permissions the operator does not")
				})
			}
		}
	}
}
