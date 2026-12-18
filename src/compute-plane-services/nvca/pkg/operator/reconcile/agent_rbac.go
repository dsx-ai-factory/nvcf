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
	"slices"
	"strings"

	nvcaconfig "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/types/nvca/config"
	rbacv1 "k8s.io/api/rbac/v1"

	nvidiaiov1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvcf/v1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcaoptypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/operator/types"
)

var (
	readOnlyVerbs           = []string{"get", "list", "watch"}
	crudVerbs               = []string{"get", "list", "watch", "create", "update", "delete", "patch"}
	crudWithCollectionVerbs = []string{"get", "list", "watch", "create", "update", "delete", "deletecollection", "patch"}
)

// allowedExtraKubernetesTypes returns the extra types allowed by the agent
// merge config, if one exists.
func (bc *BackendK8sCache) allowedExtraKubernetesTypes(ctx context.Context) ([]nvcaconfig.AllowedExtraKubernetesTypeConfig, error) {
	cfg, found, err := bc.getAgentConfigToMerge(ctx)
	if err != nil {
		return nil, err
	}
	if !found || cfg.Cluster.ValidationPolicy == nil {
		return nil, nil
	}
	return cfg.Cluster.ValidationPolicy.AllowedExtraKubernetesTypes, nil
}

// buildAgentClusterRoleRules returns the rules of the agent's ClusterRole,
// which is bound cluster-wide.
//
// It holds no Secret or ConfigMap access, no impersonation, and no write
// access to namespaced core or workload types. The agent gets those from the
// nvca-namespaced ClusterRole, which the operator chart ships and which is
// bound with one RoleBinding per namespace NVCA owns. What remains here is
// read access for the agent's cluster-wide watches, write access to
// cluster-scoped resources the agent manages, and NVCA's own custom resources,
// whose writes the namespace guard policy confines to NVCA-owned namespaces.
func buildAgentClusterRoleRules(nb *nvidiaiov1.NVCFBackend, extraTypes []nvcaconfig.AllowedExtraKubernetesTypeConfig) []rbacv1.PolicyRule {
	rules := []rbacv1.PolicyRule{
		{
			APIGroups: []string{""},
			Resources: []string{"persistentvolumes"},
			Verbs:     crudWithCollectionVerbs,
		},
		{
			APIGroups: []string{"nvca.nvcf.nvidia.io"},
			Resources: []string{"icmsrequests"},
			Verbs:     crudVerbs,
		},
		{
			APIGroups: []string{"nvca.nvcf.nvidia.io"},
			Resources: []string{"icmsrequests/status"},
			Verbs:     []string{"get", "update", "patch"},
		},
		{
			APIGroups: []string{"nvca.nvcf.nvidia.io"},
			Resources: []string{
				"modelcachebindings", "modelcachebindings/status",
				"storagerequests", "storagerequests/status",
			},
			Verbs: crudVerbs,
		},
		{
			APIGroups: []string{"storage.k8s.io"},
			Resources: []string{"storageclasses"},
			Verbs:     crudWithCollectionVerbs,
		},
		// The agent only waits for volumes to detach; it never writes
		// VolumeAttachments.
		{
			APIGroups: []string{"storage.k8s.io"},
			Resources: []string{"csidrivers", "volumeattachments"},
			Verbs:     readOnlyVerbs,
		},
		{
			APIGroups:     []string{"security.openshift.io"},
			Resources:     []string{"securitycontextconstraints"},
			ResourceNames: []string{"nonroot"},
			Verbs:         []string{"use"},
		},
		{
			APIGroups:     []string{"admissionregistration.k8s.io"},
			Resources:     []string{"mutatingwebhookconfigurations", "validatingwebhookconfigurations"},
			ResourceNames: []string{nvcaoptypes.NVCAModuleName},
			Verbs:         readOnlyVerbs,
		},
		// NvSnapFunctionState is a cluster-scoped CRD that tracks
		// per-function-version checkpoint state. The integration is gated
		// behind featureflag.NvSnapCheckpointRestore (default off), so this
		// rule is dormant until that flag is enabled on a cluster.
		{
			APIGroups: []string{"nvsnap.nvcf.nvidia.io"},
			Resources: []string{"nvsnapfunctionstates", "nvsnapfunctionstates/status"},
			Verbs:     crudVerbs,
		},
	}

	if nb.Spec.ClusterConfig.GPUDiscovery.Static == nil {
		rules = append(rules, rbacv1.PolicyRule{
			APIGroups: []string{""},
			Resources: []string{"nodes"},
			// Update/patch are needed for NVCA's node label updater.
			Verbs: []string{"get", "list", "watch", "update", "patch"},
		})
	} else {
		rules = append(rules, rbacv1.PolicyRule{
			APIGroups: []string{""},
			Resources: []string{"nodes"},
			Verbs:     readOnlyVerbs,
		})
	}

	if !strings.EqualFold(getBackendType(nb), DefaultBackendTypeK8s) {
		return rules
	}

	rules = append(rules,
		// The agent watches these cluster-wide. Writes come from the
		// per-namespace nvca-namespaced binding.
		rbacv1.PolicyRule{
			APIGroups: []string{""},
			Resources: []string{
				"serviceaccounts",
				"namespaces",
				"pods",
				"pods/log",
				"pods/status",
				"events",
				"services",
				"persistentvolumeclaims",
				"persistentvolumeclaims/status",
				"resourcequotas",
			},
			Verbs: readOnlyVerbs,
		},
		// The event recorder writes events about cluster-scoped objects,
		// such as MiniServices, into the default namespace.
		rbacv1.PolicyRule{
			APIGroups: []string{""},
			Resources: []string{"events"},
			Verbs:     []string{"create", "patch", "update"},
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"batch"},
			Resources: []string{"jobs", "cronjobs"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"apps"},
			Resources: []string{"replicasets", "deployments", "statefulsets"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"networking.k8s.io"},
			Resources: []string{"networkpolicies"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"node.k8s.io"},
			Resources: []string{"runtimeclasses"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"rbac.authorization.k8s.io"},
			Resources: []string{"roles", "rolebindings"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"coordination.k8s.io"},
			Resources: []string{"leases"},
			Verbs:     readOnlyVerbs,
		},
		// required for fetching run:ai queues
		rbacv1.PolicyRule{
			APIGroups: []string{"scheduling.run.ai"},
			Resources: []string{"queues"},
			Verbs:     readOnlyVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"nvca.nvcf.nvidia.io"},
			Resources: []string{"miniservices", "miniservices/status"},
			Verbs:     crudVerbs,
		},
		rbacv1.PolicyRule{
			APIGroups: []string{"run.ai"},
			Resources: []string{"kartas"},
			Verbs:     readOnlyVerbs,
		},
	)

	if slices.Contains(nb.Spec.ClusterConfig.Attributes, featureflag.AttrNVLinkOptimized.Key+"=true") {
		rules = append(rules,
			rbacv1.PolicyRule{
				APIGroups: []string{"resource.nvidia.com"},
				Resources: []string{"computedomains"},
				Verbs:     crudWithCollectionVerbs,
			},
			rbacv1.PolicyRule{
				APIGroups: []string{"resource.k8s.io"},
				Resources: []string{"resourceclaims", "resourceclaimtemplates"},
				Verbs:     crudWithCollectionVerbs,
			},
			rbacv1.PolicyRule{
				APIGroups: []string{"resource.k8s.io"},
				Resources: []string{"deviceclasses", "resourceslices"},
				Verbs:     readOnlyVerbs,
			},
			rbacv1.PolicyRule{
				APIGroups: []string{"apps"},
				Resources: []string{"daemonsets"},
				Verbs:     readOnlyVerbs,
			},
		)
	}

	// Allowed extra types may be cluster-scoped, so they stay cluster-wide.
	// Namespaced writes of them are still confined by the namespace guard.
	for _, kt := range extraTypes {
		rules = append(rules, rbacv1.PolicyRule{
			APIGroups: []string{kt.Group},
			Resources: []string{kt.Resource},
			Verbs:     crudVerbs,
		})
	}

	return rules
}
