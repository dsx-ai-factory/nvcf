# containersnap

Peer-to-peer container image distribution for GPU clusters. One node
unpacks an image; the other nodes kernel-mount what it unpacked.

containersnapd runs on every node. For allow-listed images, one node pulls
from the registry and does the usual
`download → gzip-decompress → tar-extract → overlay-commit` work. containersnapd
then packs each committed layer into a compressed, read-only **erofs** image
and serves it over HTTP (port 9880). Other nodes fetch the erofs image from
that peer, verify its SHA-256, and mount it through a loop device. They skip
the registry download, the gzip decompression and the tar extraction.

It works with two runtimes:

- **containerd**: containersnapd is a proxy snapshotter.
- **CRI-O**: containersnapd keeps a read-only containers/storage additional
  image store of erofs layers, and a registry mirror on `127.0.0.1:19890`
  that it uses only as a pull trigger. See [deploy/CRIO-SETUP.md](deploy/CRIO-SETUP.md).

Measured on an 8-node GKE cluster of a3-megagpu-8g (8x H100) nodes with vLLM
images of about 14 GB (details in [BENCHMARK.md](BENCHMARK.md)):

| Scenario | containerd 2.1.5 | containerd 1.7.26 (median of 3) |
|---|---:|---:|
| Cold pull, no peer (registry baseline) | 176s | 299s |
| Cache hit, same node | 1s | 2s |
| P2P from peer, different node | 20s | 16s (16–18s range) |
| N=8 cold stampede | 151s | 386s (307–462s range) |

In the N=8 stampede, one node does the registry pull and extract; the other
seven adopt each layer from it and mount it.

```mermaid
gantt
    title  N=8 stampede on containerd 2.x — one node unpacks, seven kernel-mount (vLLM ~14 GB)
    dateFormat  s
    axisFormat  %Ss
    section Puller (1 node)
        Parallel layer pulls + extract + erofs build :p1, 0, 135s
    section Follower 1
        Wait for puller's commits  :crit, f1w, 0, 135s
        Adopt erofs + mount        :active, after f1w, 16s
    section Follower 2
        Wait for puller's commits  :crit, f2w, 0, 135s
        Adopt erofs + mount        :active, after f2w, 16s
    section Follower 7
        Wait for puller's commits  :crit, f7w, 0, 135s
        Adopt erofs + mount        :active, after f7w, 16s
```

The cluster wall-clock equals the puller's serial extract time (containerd
unpacks a layer chain in order). The followers do no registry download and
no extraction.

## How it works

1. The **source node** pulls the image through containersnapd, which
   delegates to overlayfs.
2. A background task converts committed layers to erofs images.
3. containersnapd serves the erofs images and a chain index over HTTP on
   port 9880.
4. A **follower node** finds a peer through discovery and downloads the erofs
   images with 8 parallel HTTP range requests.
5. The follower mounts the erofs image directly. Reads are lazy and go
   through the page cache.
6. containerd gets `ErrAlreadyExists` and skips the registry download.

```text
                    ┌─────────────┐
                    │   Registry  │
                    └──────┬──────┘
                           │ pull once
                           v
┌────────────────────────────────────────────────────────────┐
│  Source Node                                               │
│  ┌────────────────┐  ┌──────────┐  ┌───────────────────┐   │
│  │ containersnapd │──│ overlayfs│──│ committed layers  │   │
│  └────────────────┘  └──────────┘  └────────┬──────────┘   │
│       │                                     │              │
│       │  background                         │ mkfs.erofs   │
│       │  (every 30s)                        v              │
│       │                           ┌──────────────────┐     │
│       │                           │ erofs images     │     │
│       └───────────────────────────│ (compressed)     │     │
│                                   └────────┬─────────┘     │
│                              HTTP :9880    │               │
│                          ┌─────────────────┘               │
│  GET /chains             │  GET /erofs/<id>.erofs          │
└──────────────────────────│─────────────────────────────────┘
                           │ 8-worker parallel range requests
┌──────────────────────────│─────────────────────────────────┐
│  Follower Node           │                                 │
│  ┌────────────────┐      v                                 │
│  │ containersnapd │──► download erofs ──► kernel mount     │
│  └────────────────┘      │                 │               │
│       │                  │          ErrAlreadyExists       │
│       │                  v                 │               │
│       │     ┌──────────────┐               v               │
│       └─────│ containerd   │──► skip unpack                │
│             │ (no re-pull) │──► container starts           │
│             └──────────────┘                               │
└────────────────────────────────────────────────────────────┘
```

### Sequence: first pull + P2P adoption

```mermaid
sequenceDiagram
    autonumber
    participant K1 as kubelet/containerd<br/>(node A — first)
    participant S1 as containersnapd (node A)
    participant R as Registry (docker.io)
    participant M as Discovery
    participant S2 as containersnapd (node B)
    participant K2 as kubelet/containerd<br/>(node B — later)

    K1->>S1: Prepare(chain X)
    S1->>M: find_peers(X)
    M-->>S1: none
    S1-->>K1: NotFound → containerd pulls
    K1->>R: pull + unpack layers (the ONLY registry pull)
    K1->>S1: Commit(chain X)
    S1->>S1: mkfs.erofs(committed snapshot) + SHA-256
    S1->>M: advertise X = Live

    Note over K2: pod lands on node B (any time later)
    K2->>S2: Prepare(chain X)
    S2->>M: find_peers(X)
    M-->>S2: node A is Live
    S2->>S1: HTTP GET X.erofs (8 parallel ranges)
    S2->>S2: verify SHA-256 → loop-attach → mount(2)
    S2-->>K2: ErrAlreadyExists → skip pull, container starts
```

Node B never contacts the registry, never runs gzip and never untars.

### Decision flow: thundering herd (wait-or-pull)

When N nodes call `Prepare()` for the same chain at once and no peer has it
yet:

```mermaid
flowchart TD
    P["Prepare(chain X)"] --> C{cached locally?}
    C -- yes --> AE([return AlreadyExists])
    C -- no --> L{peer Live?}
    L -- yes --> A[adopt: fetch erofs,<br/>verify, mount] --> AE
    L -- no --> PD[claim Pending + settle 500 ms]
    PD --> N{other claimants?}
    N -- no --> PULL([pull from registry<br/>build + advertise erofs])
    N -- yes --> SZ{"N × image_size<br/>≥ payoff threshold?"}
    SZ -- no --> PULL
    SZ -- yes --> HRW{"HRW election:<br/>am I the winner?"}
    HRW -- yes --> PULL2([pull + heartbeat Pending<br/>build + advertise per chain])
    HRW -- no --> W[wait loop: poll for Live]
    W --> LV{chain became Live?}
    LV -- yes --> A
    LV -- "puller died<br/>(lease lapsed)" --> HRW
    LV -- timeout --> PULL
```

One node pulls. The others adopt each chain after the puller commits it,
chain by chain.

## Install

- **containerd, Kubernetes:** the Helm chart in
  [deploy/helm/containersnap/](deploy/helm/containersnap/README.md). A
  privileged DaemonSet installs containersnapd as a host systemd service and
  edits the containerd config.
- **containerd, one node by hand:** `deploy/install.sh --binary <path> [--peer <ip>]`;
  undo with `deploy/uninstall.sh`, which restores the containerd config from
  its `.bak`. The install does not wipe existing snapshots; only new pulls go
  through containersnap.
- **CRI-O:** [deploy/CRIO-SETUP.md](deploy/CRIO-SETUP.md).

## Discovery

Nodes find which peer has a layer through one of these backends
(flags on `containersnapd`; see `src/main.rs`):

| Backend | Flags | Notes |
|---|---|---|
| Mesh | `--db-backend mesh --seed-peer <host:9881>[,...]` | No external service. Gossip membership plus HRW hashing. See [docs/discovery-without-db.md](docs/discovery-without-db.md). |
| etcd v3 | `--db-url <endpoints>` (`--db-backend etcd`, the default) | For clusters that already run etcd. `--db-backend etcd` takes effect only when `--db-url` is set. |
| HTTP registry | `--registry <url>` | Built-in registry for small clusters. |
| Static peer | `--peer <ip>` | Testing. |

With none of these set, a node only serves; it never adopts from peers.
If etcd cannot be reached at startup, containersnapd keeps running without
P2P (see [OPERATIONAL.md](OPERATIONAL.md) §8).

## Architecture

Single Rust binary, `containersnapd`. The installer image ships a static
`mkfs.erofs`, so the host does not need `erofs-utils`.

| Component | Description |
|-----------|-------------|
| gRPC snapshotter | containerd proxy plugin (tonic). Implements the Snapshots service. |
| Overlay delegate | redb metadata store + overlayfs. Validates parent chains before mounting. |
| HTTP server | Serves erofs images, the chain index and `/metrics`. Serves erofs files with `sendfile(2)`. |
| HTTP client | 8-worker parallel range downloader. |
| BT swarming | Opt-in (`--bt-port`, `btPort` in the chart; default off). BitTorrent peer-wire transfer that pulls 256 KiB SHA-256-verified pieces from every peer holding a chain. Any failure falls back to HTTP. |
| erofs builder | Builds erofs images from committed snapshots with `mkfs.erofs -zlz4 -Enoinline_data`. Skips active snapshots. Bounded by a disk floor and an optional cap. |
| Discovery | Pluggable `Discovery` trait: mesh, etcd, HTTP registry, static peer. |
| Self-healing | Reconciles redb, filesystem and erofs drift at startup and every 60s. See [OPERATIONAL.md](OPERATIONAL.md) §7. |
| CRI-O mode | Read-only image store, pull trigger and erofs builder for CRI-O (`src/crio/`). |

Design choices:

- **overlayfs stays the backing store.** containersnap adds P2P on top of it.
- **erofs is the wire format.** It is compressed (LZ4) for transfer and
  mounted by the kernel on receipt.
- **An allow-list gates P2P.** Only images matching `--allow-refs`
  (default `docker.io/,nvcr.io/`) go through P2P. System pods use plain
  overlayfs.
- **Switching snapshotters means pulling images again.** Images pulled
  through containersnap are pulled again under overlayfs after uninstall.

## Documentation

- [OPERATIONAL.md](OPERATIONAL.md): state stores, invariants, lifecycle,
  failure modes, recovery, metrics and alerts.
- [DESIGN.md](DESIGN.md): the registry-mirror proposal and the zero-copy data
  path principle.
- [BENCHMARK.md](BENCHMARK.md): results, test setups and protocol.
- [deploy/CRIO-SETUP.md](deploy/CRIO-SETUP.md): CRI-O mode.
- [docs/discovery-without-db.md](docs/discovery-without-db.md): mesh discovery.
- [deploy/grafana/README.md](deploy/grafana/README.md): Grafana dashboard.

## Building

```bash
cargo build --release
cargo test
```

With Bazel, from the repository root, using the targets in `BUILD.bazel`:

```bash
bazel build //src/compute-plane-services/containersnap/...
```

## Layout

```text
.
├── Cargo.toml, Cargo.lock, build.rs
├── Dockerfile               # CRI-O kit image (containersnapd + CRI-O scripts)
├── src/
│   ├── main.rs              # CLI flags, startup, background loops
│   ├── snapshotter.rs       # gRPC Snapshots service, P2P adoption, wait-or-pull
│   ├── overlay.rs           # Overlay delegate (redb + filesystem); reconcile()
│   ├── discovery.rs         # Discovery trait; etcd, HTTP registry, static peer
│   ├── mesh/                # Mesh discovery (gossip membership + HRW)
│   ├── crio/                # CRI-O mode: read-only store, pull trigger, builder
│   ├── transfer.rs          # HTTP server + parallel downloader
│   ├── peerfetch.rs         # Download and verify one erofs image from peers
│   ├── chainindex.rs        # Chain index built from committed snapshots
│   ├── erofs.rs             # mkfs.erofs wrapper
│   ├── erofs_budget.rs      # Disk floor and cap for erofs builds
│   ├── cache.rs             # erofs cache with LRU eviction
│   ├── disk_pressure.rs     # Prepare circuit breaker on low disk
│   ├── integrity.rs         # SHA-256 sidecars + transfer header
│   ├── loopdev.rs           # Loop device attach/detach
│   ├── manifest.rs          # Manifest fetcher + image size cache
│   ├── state_marker.rs      # Startup drift fence
│   ├── metrics.rs           # Prometheus /metrics
│   └── startup.rs           # Cleanup on restart
├── proto/                   # containerd snapshotter and mesh protobufs
├── docs/
│   └── discovery-without-db.md
├── deploy/
│   ├── helm/containersnap/  # Helm chart (installer DaemonSet)
│   ├── installer/           # Installer image: install-on-host.sh, uninstall-on-host.sh
│   ├── grafana/             # Grafana dashboard
│   ├── recovery/            # Host-state inspection script
│   ├── install.sh, uninstall.sh          # containerd mode, one node
│   ├── update_containerd_config.py       # Idempotent containerd config editor
│   ├── crio-install.sh, crio-rollback.sh # CRI-O mode, one node
│   ├── update_crio_config.py             # CRI-O storage.conf + registries.conf drop-in
│   ├── CRIO-SETUP.md
│   ├── bench-vllm.sh        # End-to-end P2P benchmark
│   └── test-erofs-writer.sh, test_update_crio_config.py
└── README.md, DESIGN.md, OPERATIONAL.md, BENCHMARK.md
```

## License

Apache-2.0; see [LICENSE](LICENSE).
