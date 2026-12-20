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

- Kubernetes 1.30 or newer. The chart installs a ValidatingAdmissionPolicy, which is generally available from 1.30.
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
| Agent | Reads for its watches. Writes to the cluster-scoped objects it manages: PersistentVolumes, StorageClasses, NVCA custom resources, node labels with dynamic GPU discovery, and the extra types the agent config allows. While the namespace guard is in place: create namespaces and RoleBindings, and bind `nvca-namespaced`. | `nvca-namespaced` in the system, requests, and model cache namespaces and in every function namespace. It includes impersonation of the two instance ServiceAccounts only. Read access to Secrets and ConfigMaps in the operator namespace, and to Secrets in a separate Secret mirror source. Delete of the cluster validator reset ConfigMap in the operator namespace. |
| Operator | Reads. Writes to the objects it manages: NVCFBackends, namespaces, PersistentVolumes, StorageClasses, nodes, CRDs, and its own webhook configurations. Bind on the agent's ClusterRoles and `nvca-namespaced`. Update of the subjects of the agent's ClusterRoleBindings, and delete of the agent ClusterRole and binding named `nvca` that earlier releases created. No create or rule changes on ClusterRoles or ClusterRoleBindings, no escalate, no impersonation. | `nvca-namespaced` in the system and requests namespaces. Its own Role in the operator namespace. |

The chart ships every ClusterRole the agent is bound to (`templates/agent-rbac.yaml`).
Each ClusterRoleBinding is installed without subjects. The operator sets the
agent ServiceAccount as the subject of the bindings the NVCFBackend needs and
clears the others:

- `<release>-agent`: always.
- `<release>-agent-node-labels`: with dynamic GPU discovery.
- `<release>-agent-k8s`: for the Kubernetes backend.
- `<release>-agent-nvlink`: for the Kubernetes backend with the NVLink-optimized attribute.
- `<release>-agent-provisioning`: for the Kubernetes backend while the namespace guard is in place.

### Namespace guard

Kubernetes RBAC cannot limit namespace creation or RoleBinding creation to
particular namespaces. The `<release>-namespace-guard` ValidatingAdmissionPolicy does. It applies to
every ServiceAccount named `nvca` (as the agent of its own namespace), the
operator, and the instance ServiceAccounts, and:

- lets the agent create only namespaces it marks as workload namespaces, and never mark a namespace that exists, except the model cache namespace;
- lets the agent bind `nvca-namespaced` only to itself, and only in namespaces NVCA marked;
- keeps the agent's other namespaced writes inside namespaces NVCA marked, even while a role from an earlier release still grants more;
- lets the operator set only the agent as the subject of the agent's ClusterRoleBindings;
- denies NVCA identities any write to admission policies.

A namespace is NVCA's when it carries the workload-type label, which the agent
sets on namespaces it creates and the operator sets on the requests namespace;
when it carries the operator's app labels without a workload-type label (the
system namespace); or when it is the model cache namespace. The operator may
mark a system or requests namespace created before NVCA, except the namespaces
Kubernetes reserves.

The operator verifies the policy and its binding on every sync. While they are
missing it unbinds the agent's provisioning role and reports the error on the
NVCFBackend; the agent keeps working in namespaces it is already bound in.

### Upgrades

An upgrade from a release that created the agent ClusterRole `nvca` keeps that
role until every agent pod runs the new release. The operator then binds the
agent to `nvca-namespaced` in every namespace NVCA marked, and only then
deletes the `nvca` ClusterRole and ClusterRoleBinding. Until then the guard
keeps the agent's writes inside NVCA's namespaces.

### Known limits

- The agent can still create workloads in the namespaces it owns, including the requests namespace. A workload there runs with that namespace's ServiceAccounts and can mount that namespace's Secrets.
- Pod Security is not enforced on NVCA namespaces, so a privileged or host-access workload in a namespace NVCA owns can reach the node.
- Custom resources the agent config allows are governed by their own controllers, which may act outside NVCA's namespaces.
- The operator may mark an existing namespace as an NVCA system or requests namespace, so that namespaces created before NVCA keep working.
- The guard treats every ServiceAccount named `nvca` as an NVCA agent of its own namespace. Such an account outside NVCA keeps full use of its own namespace, but its writes to other namespaces are limited as the agent's are.

## Notes

- If you publish or mirror the required images into another registry, set the image registry, repository, tag, and pull secret values explicitly in your override file.
- When vendoring updated NVCA chart inputs, merge with a release-generating Conventional Commit type. Use `feat` for chart behavior changes and `fix` for patch fixes. A `chore` merge does not create a chart release tag.
