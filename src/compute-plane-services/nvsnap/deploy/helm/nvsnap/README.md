# NvSnap Helm chart

GPU checkpoint/restore for Kubernetes. The chart deploys the nvsnap agent
DaemonSet on GPU nodes (it also serves the mutating admission webhook), the
nvsnap server (REST API, web UI and catalog), the webhook registration and its
cert-manager certificate, and optionally cert-manager, the NVIDIA GPU Operator,
Jaeger, Prometheus and Grafana as subcharts.

Install, configuration choices, upgrade, uninstall and troubleshooting are in
[docs/operate/INSTALL.md](../../../docs/operate/INSTALL.md). Every value is
documented in [values.yaml](values.yaml); what the components do is in
[docs/ARCHITECTURE.md](../../../docs/ARCHITECTURE.md).

## Templates

| Template | Renders | When |
|---|---|---|
| `agent-daemonset.yaml`, `agent-rbac.yaml` | The agent DaemonSet, its headless Service and its RBAC | `agent.enabled` |
| `agent-daemonset.yaml` | The node-local Service `nvsnap-agent-local` (its own guard, outside the `agent.enabled` block) | `agent.hostNetwork: false` |
| `agent-token-secret.yaml` | The agent API token | `agent.auth.enabled` |
| `agent-servicemonitor.yaml` | Agent scrape config | `agent.enabled` and `agent.metrics.serviceMonitor.enabled` (`auto`: when the ServiceMonitor CRD exists) |
| `prometheus-rules.yaml` | Agent alert rules | `agent.enabled` and `agent.metrics.prometheusRule.enabled` (`auto`: when the PrometheusRule CRD exists) |
| `prometheus-rules.yaml` (`nvsnap-health`) | Agent health alerts (`files/prometheus-rules-health.yaml`) | as above |
| `server.yaml` | The server Deployment, Service, RBAC and, with `server.persistence.enabled`, the catalog PVC. See [temporary catalog](../../../docs/operate/INSTALL.md#server-pending-after-a-node-drain). | `server.enabled` |
| `nvsnapfunction-crd.yaml` | The `NvsnapFunction` CRD and a ClusterRole for it | `server.enabled` |
| `webhook.yaml` | The webhook Service, certificate and, with `webhook.inject`, the MutatingWebhookConfiguration | `webhook.enabled` |
| `ephemeral-container-policy.yaml` | A ValidatingAdmissionPolicy that keeps ephemeral containers off nvsnap volumes | `webhook.enabled` and `webhook.ephemeralContainerPolicy.enabled` |
| `cachedir-env-configmap.yaml` | The cachedir environment template the webhook reads | `agent.podCacheDir` set |
| `network-policy-restore-pods.yaml` | Lets restore pods in `agent.l2.restoreNamespaces` reach the server, and the agent under `webhook.restorePrepStrategy: init-container` (see [below](#init-container-restores-in-namespaces-that-deny-egress)) | `webhook.enabled` and that list set |
| `rails.yaml` | The shared secret of the rails fetch tier, and its RDMA claim template when `agent.rails.nicMode: claim` | `agent.rails.enabled` |
| `grafana-dashboard.yaml` | Overview dashboard ConfigMap from `files/` | `grafana.enabled` |
| `grafana-dashboard-history.yaml` | History dashboard ConfigMap from `files/` | `agent.metrics.dashboard.enabled` |
| `post-install-smoke.yaml` | The post-install health probe Job | `postInstallSmoke.enabled` |

`_helpers.tpl` holds shared template helpers and `NOTES.txt` the install
notes.

See [agent settings](../../../cmd/agent/README.md#capture-settings) for
capture flags, init container timing, defaults and image rollback.

## Bundled image overrides

The standalone chart keeps the upstream image settings in
[values.yaml](values.yaml). Pass overrides with `-f images.yaml`. If two files
set the same key, the last file wins. `nvsnap.imageRegistry` applies only to
NvSnap images. Set `cert-manager.enabled` or `gpu-operator.enabled` to
`false` for an existing installation of that component.

| Component | Keys under the component in `values.yaml` |
|---|---|
| `cert-manager` | `image`, `webhook.image`, `cainjector.image`, `startupapicheck.image` and `acmesolver.image` accept a qualified `repository` or a `registry` and host-free `repository` together. Empty tags inherit this chart dependency's appVersion. |
| `gpu-operator` | Set `repository` (including the registry), `image` and `version` per component. Include `operator` for the hooks and `driver.manager` for the manager image. `node-feature-discovery.image` uses a qualified `repository` and `tag`. |
| `jaeger` | `allInOne.image` supports `registry`, `repository`, `tag` and `digest`. |
| `prometheus` | `server.image` and `configmapReload.prometheus.image` use a qualified `repository` with `tag` or `digest`. |
| `grafana` | `image`, `sidecar.image`, `imageRenderer.image`, `initChownData.image`, `downloadDashboardsImage` and `testFramework.image` accept `registry`, `repository` and `tag`. All except the test image also accept `sha` as the plain SHA-256 hex value. |
| `postInstallSmoke` | Keep using `image.repository` and `image.tag`, or set `image.registry` to replace the repository host. An `image.digest` such as `sha256:...` takes precedence over the tag. |

The GPU Operator creates workloads from the rendered `ClusterPolicy` and
the optional `NVIDIADriver` resource. Both use the same driver, manager,
GDS and GDRCopy image settings. Mirror the driver variants for each node
OS and supply the licensed image before enabling vGPU Manager. The chart
tests verify image references and policy fields. Check availability and
driver compatibility on the target nodes before changing versions.

## Init-container restores in namespaces that deny egress

With `webhook.restorePrepStrategy: init-container`, the webhook adds a
`nvsnap-mount-prep` init container to each restore pod, and it calls the agent
on its node (port `webhook.agentHostPort`, default 8081). In a namespace whose
NetworkPolicies deny egress, that call needs the chart's egress policy:

- List the namespace in `agent.l2.restoreNamespaces`.
- With the default `agent.hostNetwork: true`, also set `webhook.agentHostCIDR`
  to the cluster's node-IP range. A host-network agent has the node's
  identity, which a pod selector does not match, so the policy allows that
  CIDR instead. If `webhook.agentHostCIDR` is empty, the agent policy is not
  rendered and restore pods stay in `Init`.
- With `agent.hostNetwork: false`, the policy selects the agent pods and needs
  no CIDR.

The default `inline` strategy prepares mounts in the webhook and needs no
traffic from the restore pod to the agent.

## Other directories

- `crds/`: the `GPUCheckpoint` and `GPURestore` CRDs; must match
  [`deploy/crds/nvsnap.io_gpucheckpoints.yaml`](../../crds/)
  (checked by `scripts/test-helm-chart.sh`).
- `files/`: the Grafana dashboards and the alert rules read by the
  templates above, the rules' promtool tests, and `test-rules.sh`, which runs
  them.

## Development

```bash
helm dependency build deploy/helm/nvsnap
helm lint deploy/helm/nvsnap --set agent.dataRoot=/var/lib/kubelet/nvsnap
helm template nvsnap deploy/helm/nvsnap --namespace nvsnap-system \
  --set agent.dataRoot=/var/lib/kubelet/nvsnap
scripts/test-helm-chart.sh
```

When an image version moves, bump its tag in `values.yaml`.
