# NVCF ClusterAgent Operator Helm Chart

This repository contains the Helm chart for deploying the NVCF ClusterAgent (NVCA) Operator on Kubernetes.

## Overview

The chart packages the NVCA Operator deployment, which manages NVCA agent pods and reconciles cluster registration with the NVCF control plane. An optional OpenTelemetry Collector sidecar can be enabled to forward Kubernetes events.

The default chart values do not set the required image registry and repository. They must be supplied through an additional values file at install time, and access to those images must be arranged separately.

## Chart Layout

`deploy/helm/nvca-operator/nvca-operator` is the only chart. Edit it directly.

It is published on two lanes from this one source. The NGC lane renames it to
`nvca-operator` and injects the control-plane endpoints that cannot live in a
public repository. The OCI lane publishes it as `helm-nvca-operator`, which the
compute-plane stack pins.

The chart ships neutral defaults: values that belong to a particular deployment
are supplied by whoever installs it, not shipped as published defaults.

Example:

```yaml
image:
  repository: <your-registry>/<your-org>/nvca-operator
  tag: <appVersion>
nvcaImage:
  repositoryOverride: <your-registry>/<your-org>/nvca
```

A `values.schema.json` is included in the chart and validates the supplied values during `helm install` / `helm upgrade`.

## Prerequisites

- Kubernetes 1.30 or newer for function deployment. The agent creates function namespaces only while the namespace guard, a ValidatingAdmissionPolicy (generally available from 1.30), is in place.
- Helm 3.x
- `kubectl`
- A reachable NVCF control plane

## Getting Started

Install the chart with the default values plus your own overrides:

```bash
helm install nvca-operator nvca-operator \
  --namespace nvca-operator \
  --create-namespace \
  --values nvca-operator/values.yaml \
  --values path/to/values.yaml \
  --wait \
  --timeout 10m
```

Upgrade an existing release:

```bash
helm upgrade nvca-operator nvca-operator \
  --namespace nvca-operator \
  --values nvca-operator/values.yaml \
  --values path/to/values.yaml \
  --wait \
  --timeout 10m
```

Uninstall the release:

```bash
helm uninstall nvca-operator --namespace nvca-operator
```

## Configuration

The default chart configuration lives in `nvca-operator/values.yaml`.

Important settings to review before deployment:

- `image.*` for the operator container image
- `nvcaImage.repositoryOverride` for the NVCA agent image, if the default needs to be overridden
- `imagePullSecretName` and `generateImagePullSecret` for private registry access
- `replicaCount`, resource requests, and limits for your environment
- `otelCollector.enabled` and `otelCollector.config.*` for the optional event-collection sidecar
- `clusterValidator.*` for the cluster-validator: the operator's init container, the CronJob, and under role `control-plane` the runs the operator starts when the validator spec changes

The default values include development-oriented placeholders. Override them before using the chart in any shared or production environment.

## Permissions

The operator and the agent run with the least access they need. Neither holds
Secret or ConfigMap access, impersonation, or writes to namespaced workloads
cluster-wide. They get namespaced access from the `nvca-namespaced`
ClusterRole, which is only ever bound with one RoleBinding per namespace NVCA
owns.

| Component | Cluster-wide | Per namespace |
|-----------|--------------|---------------|
| Agent | Reads for its watches. Writes to the cluster-scoped objects it manages: PersistentVolumes, StorageClasses, NVCA custom resources, node labels with dynamic GPU discovery, and the extra types the agent config allows. While the namespace guard is in place: create namespaces and RoleBindings, and bind `nvca-namespaced`. | `nvca-namespaced` in the system, requests, and model cache namespaces and in every function namespace. It impersonates only the two instance ServiceAccounts. Read access to Secrets and ConfigMaps in the operator namespace, and to Secrets in a separate Secret mirror source. Delete of the cluster validator reset ConfigMap in the operator namespace. |
| Operator | Reads. Writes to the objects it manages: NVCFBackends, namespaces, PersistentVolumes, StorageClasses, nodes, CRDs, and its own webhook configurations. Bind on the agent's roles and `nvca-namespaced`. Update of the subjects of the agent's ClusterRoleBindings, and delete of the agent ClusterRole and binding named `nvca` that earlier releases created. No create or rule changes on ClusterRoles or ClusterRoleBindings, no escalate, no impersonation. | `nvca-namespaced` in the system and requests namespaces. Its own Role in the operator namespace. |

## Agent roles

The chart ships the agent's cluster-wide ClusterRoles (`templates/agent-rbac.yaml`).
None grants Secrets, ConfigMaps, impersonation, or writes to namespaced
workloads; the agent gets those from `nvca-namespaced`, bound one RoleBinding
per namespace NVCA owns. Only `<release>-agent-provisioning` grants namespace
and RoleBinding writes, which the namespace guard limits to namespaces NVCA
owns, and the operator binds it only while the guard is enforced. Each ClusterRoleBinding is installed
without subjects. The operator sets the agent ServiceAccount as the subject of
the bindings the NVCFBackend needs and clears the others:

- `<release>-agent`: always.
- `<release>-agent-node-labels`: with dynamic GPU discovery.
- `<release>-agent-k8s`: for the Kubernetes backend. It includes the extra types the agent config allows.
- `<release>-agent-nvlink`: for the Kubernetes backend with the NVLink-optimized attribute.
- `<release>-agent-provisioning`: for the Kubernetes backend while the namespace guard is in place. It lets the agent create function namespaces and bind `nvca-namespaced` in them.

The operator also grants the agent read access to Secrets and ConfigMaps in
the operator namespace, read access to Secrets in a separate Secret mirror
source, and delete of the cluster validator reset ConfigMap, each with one
RoleBinding.

### Upgrades

An upgrade from a release that created the agent ClusterRole `nvca` at run
time keeps that role until every agent pod runs the new release. The operator
then binds the agent to `nvca-namespaced` in every namespace NVCA marked, and
only then deletes the `nvca` ClusterRole and ClusterRoleBinding, recording a
`LegacyAgentRBACRemoved` event on the NVCFBackend. Until then the guard keeps
the agent's writes inside NVCA's namespaces.

## Namespace guard

On Kubernetes 1.30 or newer, where the ValidatingAdmissionPolicy API is
generally available, the chart installs the `<release>-namespace-guard` policy.
Kubernetes RBAC cannot limit the agent's namespace and RoleBinding creation to
particular namespaces; the guard does. It applies to every ServiceAccount named
`nvca` (as the agent of its own namespace), the operator, and the instance
ServiceAccounts, and:

- lets the agent create only namespaces it marks as workload namespaces, and never mark a namespace that exists, except the model cache namespace;
- lets the agent bind `nvca-namespaced` only to itself, and only in namespaces NVCA marked;
- keeps the agent's and instance accounts' other namespaced writes inside namespaces NVCA marked, even while the agent's cluster-wide role grants more;
- lets the operator bind `nvca-namespaced` only to the agent and itself, and write only in its own namespace and namespaces NVCA marked;
- denies the agent and instance accounts any write to ClusterRoles or ClusterRoleBindings;
- lets the operator set only the agent as the subject of the agent's ClusterRoleBindings, and change no ClusterRole rules.

A namespace is NVCA's when it carries the workload-type label, which the agent
sets on namespaces it creates and the operator sets on the requests namespace;
when it carries the operator's app labels without a workload-type label (the
system namespace); or when it is the model cache namespace. The operator may
mark a system or requests namespace created before NVCA, except the namespaces
Kubernetes reserves.

The policy's `nvca.nvcf.nvidia.io/guard-capabilities` annotation lists what it
enforces. The operator checks the policy, its binding, and the
`agent-boundary/v1` capability on every sync. While any is missing it unbinds
the agent's provisioning role and records an `AgentBoundaryNotEnforced`
Warning event on the NVCFBackend. The agent keeps running functions in the
namespaces it is already bound in, but cannot create new function namespaces
until the guard is back. One exception: during an upgrade, until every agent
pod runs the new template and the operator removes the agent ClusterRole of
earlier releases, that role still lets the agent create namespaces. A guard
without the `operator-rbac/v1` capability is reported with an
`OperatorRBACNotEnforced` Warning event; it does not affect the agent. On an
API server without the policy API the chart skips the guard,
so new function deployments fail there. `helm template` renders the guard only when given
`--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy`.

## Notes

- If you publish or mirror the required images into another registry, set the image registry, repository, tag, and pull secret values explicitly in your override file.
- When vendoring updated NVCA chart inputs, merge with a release-generating Conventional Commit type. Use `feat` for chart behavior changes and `fix` for patch fixes. A `chore` merge does not create a chart release tag.
