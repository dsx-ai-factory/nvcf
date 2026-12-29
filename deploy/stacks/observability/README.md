# NVCF observability stack

Install this stack at most once per cluster. One profile selects what it
observes:

```yaml
observability:
  profile: control
```

## Profiles

| Profile | Defaults |
| --- | --- |
| `disabled` | Render nothing. |
| `control` | Install shared infrastructure, control-plane monitors, and the function autoscaler backend. |
| `compute` | Install shared infrastructure and NVCA, DCGM, and worker monitors. |
| `all` | Install the union of `control` and `compute`, with shared components only once. |

Enabled profiles install Prometheus Operator CRDs, the OpenTelemetry Operator,
one collector with Target Allocator and discovery RBAC, VictoriaMetrics, and
the selected monitors. The reusable stack defaults to `disabled`; the
self-managed stack defaults to `control`.

Profiles derive the plane behavior internally. There are no
`planes.control.enabled` or `planes.compute.enabled` values.

The compute-plane consumer maps `compute` and `all` to
`selfManaged.otelCollector.enabled: true` and the `BYOObservability` NVCA
feature gate. Explicit collector and feature-gate values still win.

## Overrides

Profiles are defaults, not restrictions. Monitor groups and individual targets
remain configurable:

```yaml
observability:
  profile: control

defaultMonitors:
  controlPlane:
    enabled: false
  computePlane:
    enabled: true
    worker:
      enabled: false
```

The component modes are `install`, `existing`, and `disabled`:

| Mode | Meaning |
| --- | --- |
| `install` | This stack installs and owns the component. |
| `existing` | Skip installation; the deployment workflow must verify a compatible component. |
| `disabled` | Do not install or use the component. |

This expanded configuration is equivalent to `profile: control`:

```yaml
observability:
  profile: control
  components:
    prometheusOperatorCrds:
      mode: install
    otelOperator:
      mode: install
    collector:
      mode: install
    targetAllocator:
      mode: install
    discoveryRbac:
      mode: install

metricsBackend:
  mode: install
  type: victoriaMetrics
```

For customer-managed infrastructure, override only its owners:

```yaml
observability:
  profile: control
  components:
    otelOperator:
      mode: existing

metricsBackend:
  mode: existing
  type: external
  remoteWriteEndpoint: https://metrics.example.com/write
  promqlEndpoint: https://metrics.example.com
```

Invalid dependency combinations fail during Helmfile rendering. A disabled
profile cannot install individual components.

## Chart sources

The stack installs three third-party charts from chart repositories. Each
`chartRepository` block in `environments/base.yaml` sets the repository URL,
OCI mode and optional credentials. To install a chart from a local archive or
directory instead, set `chartPath`:

| Release | Values key |
| --- | --- |
| Prometheus Operator CRDs | `prometheusOperatorCrds.chartPath` |
| OpenTelemetry Operator | `opentelemetryOperator.chartPath` |
| VictoriaMetrics | `victoriaMetrics.chartPath` |

```yaml
opentelemetryOperator:
  chartPath: ../../vendor-charts/opentelemetry-operator-0.122.0.tgz
```

A relative path resolves from `helmfile.d`. When `chartPath` is set, the
release installs that chart, the stack adds no repository for it and the
release ignores `version`. Pin the chart you supply. The default, an empty
`chartPath`, installs from `chartRepository` as before.

## Image settings

`environments/base.yaml` declares the source of every image the stack
deploys. Each image sets `registry` and `repository` as separate keys. To use
a mirror, override them in a layered environment file:

| Image | Values key | Tag |
| --- | --- | --- |
| Collector | `collector.image` | `collector.image.tag` |
| OpenTelemetry Operator | `opentelemetryOperator.manager.image` | Chart `appVersion` |
| Target Allocator | `opentelemetryOperator.manager.targetAllocatorImage` | `tag` in the same map |
| Operator Helm test | `opentelemetryOperator.testFramework.image` | Chart default (`latest`) |
| VictoriaMetrics | `victoriaMetrics.server.image` | Chart `appVersion` |

The operator default collector image follows `collector.image`. Rendering
fails when `collector.image` is a single string or when
`opentelemetryOperator.manager.collectorImage` is set; both are earlier
forms of these settings. A `repository` must not contain the registry host.
Quote tags so YAML keeps them as strings; unquoted `1.10` reads as `1.1`.

```yaml
collector:
  image:
    registry: registry.example.com
    repository: mirror/opentelemetry-collector-contrib
victoriaMetrics:
  server:
    image:
      registry: registry.example.com
      repository: mirror/victoria-metrics
```

The `nvcf-otel-collector` chart has no image defaults. A direct Helm install
sets `image.registry`, `image.repository` and `image.tag`.

## Metrics backend and autoscaler

With the default `monitoring` namespace, the bundled VictoriaMetrics endpoints
are:

```text
remote write: http://vmsingle.monitoring.svc.cluster.local:8428/api/v1/write
PromQL:       http://vmsingle.monitoring.svc.cluster.local:8428
```

If the VictoriaMetrics namespace is overridden, replace `monitoring` in these
hostnames with the configured namespace.

An external backend always requires `remoteWriteEndpoint`; `control` and `all`
also require `promqlEndpoint`. Authentication modes are `none`, `token`, and
`mtls`. Token mode requires `authnEndpoint`; mTLS requires
`clientCertificatePath` and `clientPrivateKeyPath`.

The function autoscaler is a self-managed control-plane component, not part of
this shared stack. For `control` and `all`, the self-managed Helmfile passes the
resolved PromQL and authentication values into the autoscaler chart's
`function-autoscaler-env` ConfigMap. `compute` and `disabled` do not deploy the
autoscaler.

## Monitor ownership

Application charts own metrics ports, paths, labels, and namespaces. This stack
owns the `ServiceMonitor` and `PodMonitor` resources. One generic template per
kind renders all targets from values.

All default monitors carry
`nvcf.nvidia.com/observability-target: "true"` for Target Allocator discovery.
Control-plane defaults scrape `state-metrics`, `invocation-service`,
`grpc-proxy`, `llm-api-gateway`, and `function-autoscaler` in `nvcf`.
Compute defaults select NVCA in `nvca-system`, DCGM pods by their NVCA
metrics label, and NVCA-managed workload pods by `icms-request-id`.
The worker and DCGM PodMonitors set the `job` label to `nvcf-worker` and
`nvidia-dcgm-exporter` through `jobName`. BYOO platform metrics federation
selects series by these names, so keep them aligned with the collector
templates.

Target Allocator Secret access is controlled by
`collector.targetAllocatorRbac.secretAccess`:

| Value | Secret access |
| --- | --- |
| `cluster` (default) | `get`, `list` and `watch` on Secrets through the ClusterRole, as in earlier releases. |
| `namespace` | `get`, `list` and `watch` on Secrets only in the collector namespace, through a Role and RoleBinding. The ClusterRole has no Secret rule. |

An absent or null setting means `cluster`. Any other supplied value fails the
render with an error that names the setting: an empty string, a different
spelling such as `Namespace`, a boolean, a number, a list or a map. The check
runs only while the stack manages the Target Allocator RBAC and the Target
Allocator is enabled. The ClusterRole grants ConfigMap `get` only in both
modes, because the Target Allocator reads a ConfigMap solely when a monitor
references one. The default keeps Secret access unchanged on upgrade.
`namespace` is the least-privilege setting. The default may change in a later
major release.

The default monitors reference no Secrets, so `namespace` is safe for a stack
that uses only them. The Target Allocator reads a Secret that a monitor
references with a direct `get` in the namespace of that monitor, and it watches
Secrets in the namespaces of
`collector.targetAllocator.prometheusCR.secretNamespaces`. The default for that
list is the collector namespace. In `namespace` mode this chart grants nothing
in any other namespace, including one listed in `secretNamespaces`. An install
that monitors Secret-backed targets outside the collector namespace must create
a Role and RoleBinding for the Target Allocator ServiceAccount
(`<collectorName>-targetallocator`) in each such namespace before it switches.
Roles need `get` for the monitors and `get`, `list` and `watch` for the watched
namespaces. Without `get`, the Target Allocator rejects only the monitors that
reference the Secret and keeps discovering the others. Without `list` and
`watch` in one listed namespace, monitors still load, but the Secret informer
does not sync within 15 seconds and is skipped for all listed namespaces, so
the Target Allocator no longer reacts to Secret changes.

Set it in the environment values:

```yaml
collector:
  targetAllocatorRbac:
    secretAccess: namespace
```

With the default values, this chart does not configure Target Allocator mTLS.
The Target Allocator serves Secret values to the collector only over TLS, or
when `allowInsecureAuthSecrets` is set. So with the default values, monitors
that authenticate with a Secret, for example `basicAuth` or a `tlsConfig`
client certificate, need one of those settings to work.

The default observability namespace is `monitoring`. A different namespace
also requires NetworkPolicy reachability to the collector.

## Validate

```sh
make template HELMFILE_ENV=local
make test
git diff --check
```

The profile test compares resolved release names and rendered monitor resource
names with `tests/golden/profile-matrix.txt`. It does not snapshot third-party
chart output. After an intentional profile or monitor change, update the
fixture and review its diff:

```sh
make generate-test-golden
git diff -- tests/golden/profile-matrix.txt
```

A stack release publishes each chart under `charts/` at its `Chart.yaml`
version. When a chart changes after a stack release, bump its `version` and
`appVersion`. `tests/chart-versions.sh` compares each chart with every
published stack release and release candidate, on any train. It fails when a
chart has no `appVersion`, or when the content differs from a release but keeps
that release's `version` or `appVersion`. Untracked files in a chart count as
changes unless Git ignores them; releases build from a clean checkout, so
ignored files never ship. It skips the check when no release tag is available
locally. `tests/chart-versions-selftest.sh` runs it against a scratch
repository.

Confirm that every changed row matches the intended profile contract before
committing the fixture.
