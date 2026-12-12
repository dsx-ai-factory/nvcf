# containersnap

containersnap shares unpacked container image layers between the nodes of a
cluster. One node downloads and unpacks a layer; containersnapd on that node
packs it into a compressed erofs image and serves it. Every other node that
needs the layer downloads that image from a peer, checks its SHA-256 and
mounts it, instead of downloading and unpacking the layer from the registry.

- Works with images exactly as they were pushed, gzip included.
- **containerd:** containersnapd injects layers into the running containerd
  through its API; install and revert do not restart or reconfigure it.
- **CRI-O:** containersnapd injects layers into the running CRI-O's own
  image store; install and rollback do not restart CRI-O or change
  `storage.conf`.
- Peers find each other through mesh gossip (no external service) or etcd.

![containersnap with containerd](docs/figures/containersnap-containerd.svg)

## Documentation

Start at [docs/START-HERE.md](docs/START-HERE.md). Every document is listed
in [docs/README.md](docs/README.md); how it works is in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Build and test

```bash
cargo build --release
cargo test
```

`build.rs` compiles the protobufs and needs `protoc` with the well-known
types. With Bazel, from the repository root:

```bash
bazel test //src/compute-plane-services/containersnap/...
```

The checks CI runs are listed in [AGENTS.md](AGENTS.md).

## Layout

| Path | What |
|---|---|
| `src/` | `containersnapd`: `snapshotter.rs` (containerd mode), `crio/` (CRI-O mode), `mesh/` and `discovery.rs` (discovery), `transfer.rs` and `peerfetch.rs` (transfer), `erofs*.rs` (erofs images) |
| `proto/` | containerd's Snapshots API and the mesh protocol |
| `deploy/helm/containersnap/` | Helm chart (containerd), with its alert rules and Grafana dashboard |
| `deploy/installer/` | Installer image: host install and revert scripts |
| `deploy/*.sh`, `deploy/*.py` | One-node install scripts and the containerd and CRI-O configuration editors |
| `docs/` | Documentation |

## License

Apache-2.0; see [LICENSE](LICENSE). Third-party notices: [NOTICE](NOTICE).
