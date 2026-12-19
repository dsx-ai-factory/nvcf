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

- Kubernetes 1.30 or later. The chart installs ValidatingAdmissionPolicies, which are generally available from 1.30; on an older cluster the install fails.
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

## RBAC

The operator, the agent, and the accounts the agent runs function workloads
as get only the access they need, in the namespaces NVCA owns. Two mechanisms
enforce this:

- RBAC. Namespaced access comes from the `nvca-namespaced` ClusterRole, bound
  with one RoleBinding per namespace NVCA owns. It is never bound
  cluster-wide. Neither the operator nor the agent can read Secrets or
  ConfigMaps cluster-wide or impersonate arbitrary ServiceAccounts.
- The namespace guard, a ValidatingAdmissionPolicy the chart installs. It
  rejects writes by the operator, the agent, the instance accounts, and the
  cluster validator outside NVCA's namespaces, and limits what they may write
  to cluster-scoped objects. A namespace counts as NVCA's when the agent is
  bound to `nvca-namespaced` there; labels on the namespace prove nothing.

| Identity | Namespaced writes | Cluster-scoped writes |
|---|---|---|
| Operator | Agent system and requests namespaces; its own namespace through a chart Role (configuration, validator Jobs that run the validator CronJob's pod template, and the agent's read binding when the agent runs in another system namespace) | Namespaces it manages; the `nvca` ClusterRole and its binding, which may name only the agent; the `nvca` webhook configurations, which may call only the agent for NVCA namespaces; NVCA CRDs without conversion webhooks |
| Agent | Function namespaces, the model cache namespace, the requests namespace, the system namespace; deleting the validator reset ConfigMap in the operator namespace | Function and model cache namespaces; CSI PersistentVolumes bound to claims in its namespaces; the SMB and encrypted cache StorageClasses, never as the default class; the instance-type label on nodes; NVCA custom resources |
| Instance accounts | Their own namespace only | None |
| Cluster validator | Its run namespaces, and its summary ConfigMap | Creating and deleting its run namespaces |

Bindings to `nvca-namespaced` are limited to: the operator, in the system and
requests namespaces, for the agent and itself; and the agent, for itself, in
a namespace NVCA marked as a workload namespace (function namespaces, the
model cache namespace, and current or earlier requests namespaces).
No guarded identity may create or change ServiceAccount token Secrets.

The operator checks the guard on every sync by submitting a dry-run request
only the guard rejects. While the guard is missing or not enforcing, it
withdraws the agent's ability to create namespaces and fails the sync. This
is delayed containment, not continuous denial.

Pods and pod templates (Deployments, StatefulSets, ReplicaSets, Jobs, and
CronJobs) that these identities write may not use privileged containers, host
namespaces, host ports, host paths, or capabilities and security settings
beyond the Kubernetes Baseline profile. Two exceptions keep existing features
working: the optional log collector mounts the node's `/var/log` read-only,
and local mode (NVCFBackend `icmsConfig.isLocal`) runs the agent Deployment
with host networking. These workloads may run only as the `default` or
instance ServiceAccounts, as the agent in its system namespace, or as the
cluster validator in the operator namespace. PersistentVolumes the agent
creates must be CSI volumes.

The NVCFBackend may name its own agent system namespace and requests
namespace, including one created beforehand. The operator may create or adopt
such a namespace, except `kube-system`, `kube-public`, `kube-node-lease`,
`default`, and the operator namespace, which it refuses with a named error.
The guard treats every ServiceAccount named `nvca` as an agent of its own
namespace.

The agent reads the Secrets it mirrors through the chart's
`<fullname>-agent-mirror-read` ClusterRole, which the operator binds for it in
the effective mirror source namespace, wherever the chart, the NVCFBackend, or
the cluster configuration sets it. `kube-system` cannot be the mirror source.
When the source changes, the binding in the earlier source stays until every
agent pod runs with the new one. The operator removes only bindings it
created.

The agent may not change the Deployment, Service, endpoints, or certificates
that serve NVCA's webhooks, or put a pod behind that Service. NVCA's mutating
webhook injects only the instance ServiceAccounts and never AppArmor or
seccomp annotations that turn confinement off. The agent may write only its
instance Roles, limited to the instance Role template's permissions on
built-in resources; the operator writes no Roles. A PersistentVolume update
may rename its claim but may bind it only within the same namespace or one the
agent owns.

This is least-privilege hardening, not complete isolation. The rules check
requests made by NVCA's own identities. It assumes the accounts NVCA workloads
run as carry no other permissions, including through group bindings, and the
operator keeps authority over namespace adoption and local mode. Further
hardening of delegated permissions, workloads, storage credentials, and
extension controllers is tracked separately.

To check these boundaries on an installed cluster, run as a cluster
administrator:

```bash
deploy/helm/nvca-operator/tests/live/rbac_boundaries.sh
```

## Notes

- If you publish or mirror the required images into another registry, set the image registry, repository, tag, and pull secret values explicitly in your override file.
- When vendoring updated NVCA chart inputs, merge with a release-generating Conventional Commit type. Use `feat` for chart behavior changes and `fix` for patch fixes. A `chore` merge does not create a chart release tag.
