// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! containersnapd — P2P container image distribution for GPU clusters.
//!
//! Single binary: containerd gRPC snapshotter + erofs writer + HTTP transfer.
//! One node pulls from registry, other nodes get layers from the peer.

mod cache;
mod chainindex;
mod crio;
mod ctrd;
pub mod discovery;
mod disk_pressure;
mod erofs;
mod erofs_budget;
mod integrity;
mod loopdev;
mod mesh;
mod metrics;
mod peerfetch;
mod transfer;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use std::net::IpAddr;
use std::path::PathBuf;
use tracing::{error, info, warn};

// `clippy::tabs_in_doc_comments` is from upstream containerd protobuf;
// not our code, can't fix at the source.
#[allow(clippy::tabs_in_doc_comments)]
pub mod proto {
    tonic::include_proto!("containerd.services.snapshots.v1");
}

#[allow(clippy::tabs_in_doc_comments)]
pub mod proto_leases {
    tonic::include_proto!("containerd.services.leases.v1");
}

#[allow(clippy::tabs_in_doc_comments)]
pub mod proto_images {
    tonic::include_proto!("containerd.services.images.v1");
}

#[allow(clippy::tabs_in_doc_comments)]
pub mod proto_types {
    tonic::include_proto!("containerd.types");
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
enum DbBackend {
    /// etcd v3 (gRPC + lease + prefix watch). Operators with an existing
    /// etcd cluster can point containersnap at it directly.
    Etcd,
    /// Mesh — DB-less peer discovery via HRW + SWIM gossip. No external
    /// service. Membership bootstrapped from `--seed-peer`. See
    /// docs/ARCHITECTURE.md §6.
    Mesh,
}

#[derive(Parser, Debug)]
#[command(
    name = "containersnapd",
    about = "P2P container snapshotter for GPU clusters"
)]
struct Args {
    /// Runtime mode: "containerd" (injects erofs layers into the running
    /// containerd; see ctrd/mod.rs), "containerd-revert" (one-shot, with
    /// containersnapd stopped: remove the pull trigger and turn every
    /// injected layer into plain files; exits 1 if any remain), "crio"
    /// (read-only image store + pull trigger; see crio/mod.rs), or
    /// "crio-unpublish" (one-shot, for rollback with containersnapd stopped:
    /// unpublish every layer CRI-O does not use; exits 1 if any remain)
    #[arg(long, default_value = "containerd")]
    mode: String,

    /// containerd mode: containerd's API socket
    #[arg(long, default_value = "/run/containerd/containerd.sock")]
    containerd_socket: PathBuf,

    /// containerd mode: containerd's root directory (its content store is
    /// read for manifests and configs)
    #[arg(long, default_value = "/var/lib/containerd")]
    containerd_root: PathBuf,

    /// containerd mode: the CRI plugin's namespace
    #[arg(long, default_value = "k8s.io")]
    containerd_namespace: String,

    /// containerd mode: the CRI plugin's snapshotter; layers are injected
    /// into it
    #[arg(long, default_value = "overlayfs")]
    containerd_snapshotter: String,

    /// containerd mode: the CRI registry `config_path` (one directory, or a
    /// `:`-separated list, as in containerd's configuration), where the
    /// pull trigger is listed in each registry's hosts.toml
    #[arg(long, default_value = "/etc/containerd/certs.d")]
    containerd_config_path: String,

    /// containerd mode: port of the pull trigger on 127.0.0.1
    #[arg(long, default_value_t = 19891)]
    containerd_trigger_port: u16,

    /// crio mode: our read-only image store, as listed in CRI-O's
    /// storage.conf `additionalimagestores`
    #[arg(long, default_value = "/var/lib/containersnap/crio/store")]
    layer_store: PathBuf,

    /// crio mode: port of the pull trigger on 127.0.0.1 (CRI-O's first
    /// registry mirror; registries.conf must name the same port)
    #[arg(long, default_value_t = 19890)]
    crio_trigger_port: u16,

    /// crio mode: CRI-O's API socket, asked whether CRI-O loaded our store
    #[arg(long, default_value = "/var/run/crio/crio.sock")]
    crio_socket: PathBuf,

    /// crio mode: CRI-O's containers/storage graph root
    #[arg(long, default_value = "/var/lib/containers/storage")]
    crio_storage: PathBuf,

    /// How long a pull may wait for peer downloads before the runtime is
    /// let through to the registry. Keep it under containerd's
    /// image_pull_progress_timeout (5 min by default).
    #[arg(long, alias = "crio-fetch-timeout-secs", default_value_t = 240)]
    fetch_timeout_secs: u64,

    /// Data root directory (erofs images, records)
    #[arg(long, default_value = "/var/lib/containersnap")]
    data_root: PathBuf,

    /// Static peer IP (simple mode, no registry needed)
    #[arg(long)]
    peer: Option<String>,

    /// Discovery registry URL (e.g., http://192.0.2.1:9881)
    /// If set, uses HTTP registry for peer discovery instead of --peer.
    #[arg(long)]
    registry: Option<String>,

    /// Discovery DB base URL.
    ///
    /// etcd: one or more endpoints, comma-separated (e.g.
    ///   http://etcd-1:2379,http://etcd-2:2379,http://etcd-3:2379).
    ///   For etcd, the scheme is informational; the etcd
    ///   client uses gRPC over the host:port portion.
    ///
    /// Takes precedence over --registry and --peer when set. Backend
    /// is selected via --db-backend.
    #[arg(long)]
    db_url: Option<String>,

    /// Discovery DB auth credential.
    ///
    /// etcd: `<user>:<password>` for clusters with auth enabled. Optional.
    #[arg(long)]
    db_token: Option<String>,

    /// Discovery backend: `etcd` (used with --db-url) or `mesh` (no
    /// external service; see --seed-peer).
    #[arg(long, value_enum, default_value_t = DbBackend::Etcd)]
    db_backend: DbBackend,

    /// This node's advertise address (auto-detected if not set)
    #[arg(long)]
    advertise_addr: Option<String>,

    /// Image ref prefixes to optimize via P2P (comma-separated)
    #[arg(long, default_value = "docker.io/,nvcr.io/")]
    allow_refs: String,

    /// HTTP port for erofs image serving and chain-index API
    #[arg(long, default_value_t = 9880)]
    http_port: u16,

    /// gRPC port for the mesh discovery service. Only used when
    /// --db-backend=mesh; ignored otherwise. Chosen to be adjacent
    /// to the HTTP port so operators can reason about the two
    /// listeners together (9880 = HTTP, 9881 = mesh).
    #[arg(long, default_value_t = 9881)]
    mesh_port: u16,

    /// BitTorrent peer wire port for erofs swarming (large-N clusters).
    /// Default 0 = disabled (opt-in). Set to a non-zero port (e.g. 9882)
    /// to enable BT-based piece transfer ALONGSIDE the default HTTP
    /// transfer. All peers in the cluster must use the same --bt-port.
    #[arg(long, default_value_t = 0)]
    bt_port: u16,

    /// Seed peer for mesh bootstrap. Format: `host:port` where port
    /// is a containersnapd mesh-port. Only the first contact uses this;
    /// once a node joins via any seed, subsequent gossip keeps
    /// membership current and seeds are no longer special. Comma-
    /// separated for multiple. Only used when --db-backend=mesh.
    #[arg(long)]
    seed_peer: Option<String>,

    /// Cap (in bytes) for total erofs cache size. When exceeded, the
    /// least-recently-used erofs files are evicted (kernel-mounted
    /// files are never evicted). 0 means unlimited (default — opt-in).
    /// No erofs image is built that would exceed it.
    #[arg(long, default_value_t = 0)]
    erofs_cache_cap_bytes: u64,

    /// Free-space floor, in bytes, on the filesystem hosting
    /// `--data-root`: no erofs image is built and no peer download starts
    /// that would leave less free. Default: 1 GiB.
    #[arg(long, default_value_t = 1024 * 1024 * 1024)]
    disk_min_free_bytes: u64,

    /// Disk-pressure circuit-breaker threshold: minimum fraction
    /// (0.0–1.0) of total disk that must remain free. Catches runaway
    /// growth on disks where 1 GiB is a tiny percentage. Applies to
    /// erofs builds as `--disk-min-free-bytes` does. Default: 0.05 (5%).
    #[arg(long, default_value_t = 0.05)]
    disk_min_free_pct: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    // RUST_LOG, when set, replaces the default (so it can raise the level,
    // e.g. RUST_LOG=containersnapd=debug). Colours only on a terminal: the
    // service logs to journald.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("error,containersnapd=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let args = Args::parse();
    match args.mode.as_str() {
        "containerd" => run_ctrd_mode(args).await,
        "containerd-revert" => {
            let remaining = ctrd::revert(&ctrd_config(&args))?;
            if remaining > 0 {
                anyhow::bail!("{remaining} injected layer(s) remain");
            }
            Ok(())
        }
        "crio" => run_crio_mode(args).await,
        "crio-unpublish" => {
            let remaining = crio::unpublish_unused(
                &args.crio_storage,
                &args.layer_store,
                &args.data_root.join("crio"),
            )?;
            if remaining > 0 {
                anyhow::bail!("{remaining} published layer(s) are still in use");
            }
            Ok(())
        }
        other => anyhow::bail!(
            "unknown mode: {} (use 'containerd', 'containerd-revert', 'crio' or 'crio-unpublish')",
            other
        ),
    }
}

fn ctrd_config(args: &Args) -> ctrd::Config {
    ctrd::Config {
        socket: args.containerd_socket.clone(),
        namespace: args.containerd_namespace.clone(),
        snapshotter: args.containerd_snapshotter.clone(),
        content_root: args
            .containerd_root
            .join("io.containerd.content.v1.content"),
        hosts_roots: ctrd::hosts::roots(&args.containerd_config_path),
        mnt_root: PathBuf::from("/run/containersnap/layers"),
        registries: ctrd::hosts::registries(&args.allow_refs),
        allow_refs: args
            .allow_refs
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(String::from)
            .collect(),
        work: args.data_root.join("containerd"),
        trigger_port: args.containerd_trigger_port,
        fetch_timeout: std::time::Duration::from_secs(args.fetch_timeout_secs),
        bt_port: args.bt_port,
        erofs_cache_cap_bytes: args.erofs_cache_cap_bytes,
        disk_floor: disk_pressure::DiskPressureConfig {
            min_free_bytes: args.disk_min_free_bytes,
            min_free_pct: args.disk_min_free_pct,
        },
    }
}

/// containerd mode: a client of the running containerd; see ctrd/mod.rs.
async fn run_ctrd_mode(args: Args) -> Result<()> {
    let cfg = ctrd_config(&args);
    info!("containersnapd starting (mode=containerd)");
    info!(
        "  containerd:   {} (namespace {}, snapshotter {})",
        cfg.socket.display(),
        cfg.namespace,
        cfg.snapshotter
    );
    info!("  config_path:  {}", args.containerd_config_path);
    info!("  registries:   {}", cfg.registries.join(", "));
    info!("  trigger-port: {}", cfg.trigger_port);
    info!("  work dir:     {}", cfg.work.display());
    info!("  http-port:    {}", args.http_port);
    info!(
        "  disk floor:   {} bytes and {:.1}% free; erofs cap {} bytes (0: none)",
        args.disk_min_free_bytes,
        args.disk_min_free_pct * 100.0,
        args.erofs_cache_cap_bytes
    );
    std::fs::create_dir_all(&cfg.work)?;
    let booted = ctrd::boot(&cfg)?;

    let metrics = metrics::Metrics::new();
    let (discovery, my_advertise_addr) = build_discovery(&args, &metrics).await?;
    let erofs_cache = cache::ErofsCache::new();
    let chain_index = chainindex::ChainIndex::new(cfg.work.clone());
    spawn_peer_servers(
        &args,
        cfg.work.clone(),
        &chain_index,
        &metrics,
        &erofs_cache,
        my_advertise_addr,
    );
    ctrd::run(cfg, booted, chain_index, discovery, metrics, erofs_cache).await
}

/// CRI-O mode: no snapshot database and none of containerd mode's startup
/// self-heal (it would unmount and delete this mode's erofs images). Shares
/// discovery and the peer servers; see crio/mod.rs.
async fn run_crio_mode(args: Args) -> Result<()> {
    let work = args.data_root.join("crio");
    info!("containersnapd starting (mode=crio)");
    info!("  store:        {}", args.layer_store.display());
    info!("  trigger-port: {}", args.crio_trigger_port);
    info!("  graphroot:    {}", args.crio_storage.display());
    info!("  work dir:     {}", work.display());
    info!("  http-port:    {}", args.http_port);
    info!(
        "  disk floor:   {} bytes and {:.1}% free; erofs cap {} bytes (0: none)",
        args.disk_min_free_bytes,
        args.disk_min_free_pct * 100.0,
        args.erofs_cache_cap_bytes
    );
    std::fs::create_dir_all(&work)?;

    let metrics = metrics::Metrics::new();
    let (discovery, my_advertise_addr) = build_discovery(&args, &metrics).await?;
    let erofs_cache = cache::ErofsCache::new();
    // Keys are chain IDs, as in containerd mode; sources are CRI-O layer
    // dirs (absolute paths).
    let chain_index = chainindex::ChainIndex::new(work.clone());
    spawn_peer_servers(
        &args,
        work.clone(),
        &chain_index,
        &metrics,
        &erofs_cache,
        my_advertise_addr,
    );
    crio::run(
        crio::Config {
            graphroot: args.crio_storage.clone(),
            store: args.layer_store.clone(),
            work,
            trigger_port: args.crio_trigger_port,
            crio_socket: args.crio_socket.clone(),
            fetch_timeout: std::time::Duration::from_secs(args.fetch_timeout_secs),
            bt_port: args.bt_port,
            erofs_cache_cap_bytes: args.erofs_cache_cap_bytes,
            disk_floor: disk_pressure::DiskPressureConfig {
                min_free_bytes: args.disk_min_free_bytes,
                min_free_pct: args.disk_min_free_pct,
            },
        },
        chain_index,
        discovery,
        metrics,
        erofs_cache,
    )
    .await
}

/// Build the configured discovery backend. Returns it with this node's
/// advertise address.
async fn build_discovery(
    args: &Args,
    metrics: &std::sync::Arc<metrics::Metrics>,
) -> Result<(std::sync::Arc<dyn discovery::Discovery>, IpAddr)> {
    // Create discovery backend. Precedence: --db-url > --registry > --peer > none.
    let my_advertise_addr = args
        .advertise_addr
        .as_deref()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(detect_local_ip);

    // Helper: a failure to reach the configured discovery backend at
    // startup MUST NOT take containersnapd down: it would crash-loop and
    // stop restoring injected layers and serving peers. We log loudly and
    // degrade to `NoPeer` for the lifetime of this process: pulls still
    // work (from local erofs images, or from the registry), only P2P is
    // lost. Operator restarts containersnapd once discovery recovers.
    fn fallback_to_nopeer(
        backend: &str,
        e: anyhow::Error,
    ) -> std::sync::Arc<dyn discovery::Discovery> {
        warn!(
            "discovery backend `{}` failed to initialize: {}. \
             Continuing in degraded mode (NoPeer: no P2P; pulls fall \
             back to the registry). Restart containersnapd once discovery is reachable.",
            backend, e,
        );
        std::sync::Arc::new(discovery::NoPeer)
    }

    // Hard cap on how long discovery-backend init can block containersnapd
    // startup. The Err-vs-Ok branches above only fire if the underlying
    // future *returns*; the failure mode we hit in production was a TCP
    // half-open against a sick discovery server — connection established, app
    // never responds, reqwest has no default timeout, the future hangs
    // forever. The install-script's 60s socket-wait expires and the
    // node falls into the same catch-22 the fallback was meant to
    // prevent. 20s is short enough to keep us under the install
    // script's window with margin, long enough to absorb a real-but-
    // slow leader election or DNS hiccup on a healthy cluster.
    const DISCOVERY_INIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

    // Mesh has a different config shape (no `--db-url`; uses
    // `--seed-peer` and stands up its own gRPC server) so it's
    // handled before the `--db-url`-driven chain below. Once
    // we've stood up MeshDiscovery, we skip the rest of the
    // selector. etcd / registry / peer still flow
    // through the original `if let Some(db_url)` path below.
    if matches!(args.db_backend, DbBackend::Mesh) {
        // Wired below in the dedicated mesh-setup block, which
        // also spawns the gRPC server + gossip loop.
    }

    let discovery: std::sync::Arc<dyn discovery::Discovery> = if matches!(
        args.db_backend,
        DbBackend::Mesh
    ) {
        // Build state, spawn server + gossip, return MeshDiscovery.
        let me = mesh::SelfIdentity::new(my_advertise_addr, args.mesh_port, args.http_port);
        info!(
            "  discovery:    mesh (this node: id={} mesh-port={} http-port={})",
            me.node_id, me.mesh_port, me.http_port
        );
        let state = mesh::MeshState::new(me).with_metrics(metrics.clone());

        // Bootstrap: each --seed-peer entry is dialed once via Sync.
        // After any one succeeds, gossip takes over and seeds become
        // ordinary members. We don't block startup on bootstrap —
        // a tick of the gossip loop will retry.
        let mut seed_addrs: Vec<(std::net::IpAddr, u16)> = Vec::new();
        if let Some(ref seeds) = args.seed_peer {
            let mut count = 0usize;
            for s in seeds.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
                let parts: Vec<&str> = s.rsplitn(2, ':').collect();
                if parts.len() != 2 {
                    warn!("  --seed-peer entry `{}` is not host:port; skipping", s);
                    continue;
                }
                let (port_s, host_s) = (parts[0], parts[1]);
                let port: u16 = match port_s.parse() {
                    Ok(p) => p,
                    Err(_) => {
                        warn!("  --seed-peer entry `{}` has bad port; skipping", s);
                        continue;
                    }
                };
                let addr: std::net::IpAddr = match host_s.parse() {
                    Ok(a) => a,
                    Err(_) => {
                        warn!(
                            "  --seed-peer entry `{}` host is not an IP (DNS not supported); skipping",
                            s
                        );
                        continue;
                    }
                };
                // Inject the seed as an Alive member with
                // incarnation=0. Real incarnation arrives on the
                // first successful Sync; until then we just need
                // an addr/port to dial.
                let id = mesh::membership::NodeId::from_addr(addr);
                // Skip if this seed entry IS us. Otherwise the upsert
                // overwrites SelfIdentity's row with incarnation=0
                // and last_seen=startup, which mark_stale_dead then
                // promotes to Dead 15s in. Our own row must remain
                // exactly what MeshState::new set up.
                if id == state.me.node_id {
                    info!("  --seed-peer entry `{}` is self; skipping inject", s);
                    continue;
                }
                seed_addrs.push((addr, port));
                let info_ = mesh::membership::MemberInfo::alive(addr, port, 0);
                if let Ok(mut m) = state.members.write() {
                    m.upsert(id, info_);
                }
                count += 1;
            }
            info!("  discovery:    seeded {} mesh peer(s)", count);
        }
        let state = state.with_seeds(seed_addrs);

        // Spawn the gRPC server on `mesh_port`. Same listener for
        // both the server-handler and outbound client; the client
        // dials per-RPC and pools internally via tonic.
        let server_state = state.clone();
        let listen_addr: std::net::SocketAddr = format!("0.0.0.0:{}", args.mesh_port)
            .parse()
            .expect("mesh-port parses");
        tokio::spawn(async move {
            // Wire-level cap on inbound RPCs. At MAX_SYNC_MEMBERS=10k
            // entries × ~64 bytes each = ~640 KiB; 4 MiB gives plenty
            // of headroom for prost overhead and forward-compat fields
            // while still rejecting pathological payloads before they
            // hit the application layer.
            const MAX_RPC_DECODE_BYTES: usize = 4 * 1024 * 1024;
            // Concurrency caps. A 1000-node cluster with k=3 routing
            // peaks at ~3000 inbound concurrent RPCs across the cluster,
            // and a single peer would have at most a handful in-flight
            // toward us at once. Numbers below comfortably exceed
            // healthy traffic while bounding a misbehaving peer.
            const MAX_CONCURRENT_STREAMS: u32 = 256;
            const MAX_CONCURRENT_RPCS_PER_CONN: usize = 64;
            let server = mesh::MeshServer::new(server_state);
            let svc = mesh::proto::containersnap_mesh_server::ContainersnapMeshServer::new(server)
                .max_decoding_message_size(MAX_RPC_DECODE_BYTES);
            info!("mesh: gRPC server listening on {}", listen_addr);
            if let Err(e) = tonic::transport::Server::builder()
                .concurrency_limit_per_connection(MAX_CONCURRENT_RPCS_PER_CONN)
                .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
                .add_service(svc)
                .serve(listen_addr)
                .await
            {
                error!("mesh: gRPC server exited: {}", e);
            }
        });

        // Spawn the random-pair gossip loop.
        mesh::gossip::spawn(state.clone());

        std::sync::Arc::new(mesh::MeshDiscovery::new(state))
            as std::sync::Arc<dyn discovery::Discovery>
    } else if let Some(ref db_url) = args.db_url {
        match args.db_backend {
            DbBackend::Mesh => unreachable!("mesh handled in earlier branch"),
            DbBackend::Etcd => {
                // Strip optional scheme prefix; etcd-client wants
                // `host:port`. Split on commas for multi-endpoint
                // clusters. Empty entries are filtered out so a
                // trailing comma doesn't blow up the connect.
                let endpoints: Vec<String> = db_url
                    .split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        s.strip_prefix("http://")
                            .or_else(|| s.strip_prefix("https://"))
                            .unwrap_or(s)
                            .to_string()
                    })
                    .collect();
                if endpoints.is_empty() {
                    // This one IS a config error, not a runtime
                    // failure — operator typo deserves an immediate
                    // exit, not a silent degrade.
                    anyhow::bail!("--db-url must contain at least one etcd endpoint");
                }
                // db_token shape for etcd is `user:password`. Anything
                // else is treated as anonymous (with a warning) so a
                // malformed token gets a clear hint instead of an opaque
                // auth failure.
                let auth = match args.db_token.as_deref() {
                    Some(t) if t.contains(':') => {
                        let (u, p) = t.split_once(':').unwrap();
                        Some((u.to_string(), p.to_string()))
                    }
                    Some(_) => {
                        info!(
                            "  --db-token does not contain ':' — etcd auth disabled. \
                             For etcd, --db-token must be 'user:password'."
                        );
                        None
                    }
                    None => None,
                };
                info!("  discovery:    etcd at {:?}", endpoints);
                match tokio::time::timeout(
                    DISCOVERY_INIT_TIMEOUT,
                    discovery::EtcdDiscovery::new(
                        endpoints,
                        auth,
                        my_advertise_addr,
                        args.http_port,
                    ),
                )
                .await
                {
                    Ok(Ok(d)) => std::sync::Arc::new(d) as std::sync::Arc<dyn discovery::Discovery>,
                    Ok(Err(e)) => fallback_to_nopeer("etcd", e),
                    Err(_) => fallback_to_nopeer(
                        "etcd",
                        anyhow::anyhow!(
                            "init timed out after {:?} (server reachable but unresponsive)",
                            DISCOVERY_INIT_TIMEOUT
                        ),
                    ),
                }
            }
        }
    } else if let Some(ref registry_url) = args.registry {
        info!("  discovery:    HTTP registry at {}", registry_url);
        std::sync::Arc::new(discovery::HttpRegistry::new(
            registry_url.clone(),
            my_advertise_addr,
            args.http_port,
        ))
    } else if let Some(ref peer) = args.peer {
        let addr = peer.parse().unwrap_or_else(|_| {
            panic!("invalid --peer address: {}", peer);
        });
        info!("  discovery:    static peer {}", peer);
        std::sync::Arc::new(discovery::StaticPeer::new(addr, args.http_port))
    } else {
        info!("  discovery:    none (source node)");
        std::sync::Arc::new(discovery::NoPeer)
    };
    Ok((discovery, my_advertise_addr))
}

/// Serve erofs images, `/chains`, `/metrics` and `/healthz` over HTTP, and
/// the BT peer wire when `--bt-port` is set. `root` holds the `erofs/` dir.
#[allow(clippy::too_many_arguments)]
fn spawn_peer_servers(
    args: &Args,
    root: PathBuf,
    chain_index: &chainindex::ChainIndex,
    metrics: &std::sync::Arc<metrics::Metrics>,
    erofs_cache: &std::sync::Arc<cache::ErofsCache>,
    my_advertise_addr: IpAddr,
) {
    // Start HTTP server (erofs images + chain-index API + /metrics + /healthz).
    // Runs in both containerd and CRI-O modes — serves erofs images to peers.
    let http_chain_index = chain_index.clone();
    let bt_erofs_dir = root.join("erofs");
    let http_root = root;
    let http_metrics = metrics.clone();
    let http_cache = erofs_cache.clone();
    let http_port = args.http_port;

    // BT swarming is opt-in via --bt-port. When enabled we share one
    // piece-info cache between the HTTP /bt/info/<chain> endpoint (which
    // seeders answer) and the BT peer-wire server. None = BT disabled.
    let bt_info_cache: Option<std::sync::Arc<transfer::BtInfoCache>> = if args.bt_port > 0 {
        Some(std::sync::Arc::new(std::sync::RwLock::new(
            std::collections::HashMap::new(),
        )))
    } else {
        None
    };
    let http_bt_cache = bt_info_cache.clone();
    tokio::spawn(async move {
        if let Err(e) = transfer::serve_http(
            http_port,
            http_root,
            http_chain_index,
            http_metrics,
            http_cache,
            http_bt_cache,
        )
        .await
        {
            error!("HTTP server error: {}", e);
        }
    });

    // BT peer wire server — only started when --bt-port is set.
    if args.bt_port > 0 {
        if let Some(ref cache) = bt_info_cache {
            let bt_chain_index = chain_index.clone();
            let bt_cache = cache.clone();
            let bt_my_addr = my_advertise_addr;
            let bt_port = args.bt_port;
            info!("  bt-port:      {} (swarming enabled)", bt_port);
            tokio::spawn(async move {
                if let Err(e) =
                    transfer::serve_bt(bt_port, bt_erofs_dir, bt_chain_index, bt_cache, bt_my_addr)
                        .await
                {
                    error!("BT server error: {}", e);
                }
            });
        }
    }
}

/// Detect the local non-loopback IP address.
fn detect_local_ip() -> IpAddr {
    use std::net::UdpSocket;
    // Connect to a remote address to determine which local interface is used.
    // No actual data is sent.
    let socket = UdpSocket::bind("0.0.0.0:0").expect("bind UDP");
    socket.connect("8.8.8.8:53").expect("connect UDP");
    let local_addr = socket.local_addr().expect("local addr");
    local_addr.ip()
}
