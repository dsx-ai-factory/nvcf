# containersnap Helm chart

K8s-native deploy for [containersnap](../../../README.md) —
a P2P container image distribution layer for GPU clusters.

## What this does

Installs a privileged DaemonSet on every node. The initContainer:

1. Copies the `containersnapd` binary to `/usr/local/bin/` on the host.
2. Writes `/etc/systemd/system/containersnapd.service`, and a
   `containerd.service` drop-in that runs `containersnap-activate` each time
   containerd starts.
3. Starts `containersnapd` as a systemd service.
4. Sets the containerd configuration (`[proxy_plugins.containersnap]`, the
   CRI snapshotter, `unpack_config` for containerd 2.x) in the file whose
   section containerd uses, and checks containerd's merged configuration.

It never restarts or reloads containerd. containersnap takes effect on a
node when its containerd next starts (node reboot, containerd upgrade, new
node); see
[docs/operate/containerd.md](../../../docs/operate/containerd.md#when-it-takes-effect).

This chart is for containerd. For CRI-O, see
[docs/operate/crio.md](../../../docs/operate/crio.md).

The actual `containersnapd` runs as a **host systemd service**, not as the
DaemonSet pod's main process. This avoids the chicken-and-egg of "the
snapshotter pod needs the snapshotter to schedule." The DaemonSet's
main container is a thin watchdog so the DaemonSet stays Ready, and
re-running the install is just `kubectl rollout restart`.

## Install

```bash
helm install containersnap ./deploy/helm/containersnap \
    --namespace containersnap --create-namespace \
    --set image.repository=<your registry>/containersnap-installer
```

## Configure discovery

Pick **exactly one** discovery backend. Without one, nodes serve erofs
images but never adopt from peers.

### etcd v3

```yaml
discovery:
  db:
    backend: etcd
    url: etcd-0.etcd.containersnap.svc:2379,etcd-1.etcd.containersnap.svc:2379,etcd-2.etcd.containersnap.svc:2379
    token: ""                   # `user:password` if etcd auth is enabled
```

gRPC + lease-attached self-keys + prefix watch; dead nodes drop out
when their 30 s lease expires. Use this if you already operate an etcd
cluster.

### Mesh (DB-less, gossip-based)

```yaml
discovery:
  mesh:
    seedPeers: "192.0.2.1:9881,192.0.2.2:9881"  # bootstrap only; gossip takes over
    port: 9881                                 # mesh gRPC listen port
```

No external service. Each node runs a gossip server; nodes share
membership by gossip and use HRW hashing to pick k=3 trackers per chain.
Seeds only need to get a node to one live peer; from there it learns about
everyone else. See [ARCHITECTURE.md §6](../../../docs/ARCHITECTURE.md#6-discovery).

Pick a few stable nodes' IPs as seeds. The seeds don't need to stay
reachable; after a node joins, they are ordinary members.

### Static peer (testing)

```yaml
discovery:
  peer: 192.0.2.10
```

## Tune the erofs cache

The chart caps the erofs images at 100 GiB by default and evicts the least
recently used ones above it (mounted ones are never evicted). Change the cap
in bytes; 0 means no cap:

```yaml
erofsCacheCapBytes: 107374182400   # 100 GiB (default)
```

containersnapd also skips building an erofs image that would leave less
than 1 GiB or 5% free on the disk (`--disk-min-free-bytes`,
`--disk-min-free-pct`; see [ARCHITECTURE.md §4](../../../docs/ARCHITECTURE.md#4-erofs-images)).

## Enable BitTorrent swarming (large clusters)

By default, a node adopting a layer downloads the erofs image from one
peer over HTTP. On large clusters that single source can become the
bottleneck. Opt into BitTorrent peer-wire swarming to pull pieces
from **all** peers that hold the chain:

```yaml
btPort: 9882   # 0 (default) = disabled; same value on all nodes
```

Every 256 KiB piece is SHA-256-verified on arrival, and any BT failure
(peer without btPort, dead seeder, corrupt piece) falls back to the
HTTP path automatically — enabling this never blocks adoption. With a
single seeder (N=2 clusters) BT is skipped in favor of HTTP.

## Tune the allow-list

Only image refs matching one of these prefixes go through P2P. Default
covers the public `docker.io/` and NVIDIA `nvcr.io/` registries:

```yaml
allowRefs: "docker.io/,nvcr.io/,my-private-registry.example.com/"
```

System pods (pause, calico, etc.) always use `overlayfs` directly.

## Verify

```bash
# DaemonSet rolled out cleanly?
kubectl -n containersnap rollout status daemonset/containersnap

# containersnapd active on every node?
kubectl -n containersnap logs -l app.kubernetes.io/name=containersnap -c install --tail=5

# Metrics? (host network, the configured httpPort, default 9880)
curl http://<node>:9880/metrics
```

## Metrics, alerts and dashboard

Where the Prometheus operator is installed the chart creates a
ServiceMonitor and a PrometheusRule of warning-level alerts. Set
`metrics.serviceMonitor.labels` and `metrics.prometheusRule.labels` to what
your Prometheus selects on. `metrics.dashboard.enabled=true` adds the
Grafana dashboard as a sidecar ConfigMap. See
[docs/operate/observe.md](../../../docs/operate/observe.md).

## Uninstall

`helm uninstall` alone removes the DaemonSet but leaves the host-side
artifacts (containersnapd binary, systemd unit, containerd config edits).
Revert the nodes first, then uninstall:

```bash
helm upgrade containersnap ./deploy/helm/containersnap -n containersnap \
    --reuse-values --set mode=revert
kubectl -n containersnap rollout status daemonset/containersnap --timeout=5m
helm uninstall containersnap -n containersnap
```

In revert mode the installer undoes the recorded containerd configuration
edits; containerd is not restarted. Where the running containerd does not
use containersnap, containersnapd and its files are removed at once; where
it does, they stay until containerd next starts, when a containerd.service
hook removes them. It
keeps `/var/lib/containersnap`: containerd still has records of the
snapshots in it. Images pulled through containersnap are pulled again under
overlayfs. See
[docs/operate/containerd.md](../../../docs/operate/containerd.md#remove-with-helm).
