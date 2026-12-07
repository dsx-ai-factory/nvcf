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
pub mod discovery;
mod disk_pressure;
mod erofs;
mod erofs_budget;
mod integrity;
mod loopdev;
mod manifest;
mod mesh;
mod metrics;
mod overlay;
mod peerfetch;
mod snapshotter;
mod startup;
mod state_marker;
mod transfer;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use std::net::IpAddr;
use std::path::PathBuf;
use tokio::net::UnixListener;
use tokio::signal;
use tonic::transport::Server;
use tracing::{error, info, warn};

// `clippy::tabs_in_doc_comments` is from upstream containerd protobuf;
// not our code, can't fix at the source.
#[allow(clippy::tabs_in_doc_comments)]
pub mod proto {
    tonic::include_proto!("containerd.services.snapshots.v1");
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
    /// docs/discovery-without-db.md.
    Mesh,
}

#[derive(Parser, Debug)]
#[command(
    name = "containersnapd",
    about = "P2P container snapshotter for GPU clusters"
)]
struct Args {
    /// Runtime mode: "containerd" (gRPC snapshotter), "crio" (read-only
    /// image store + pull trigger; see crio/mod.rs), or "crio-unpublish"
    /// (one-shot, for rollback with containersnapd stopped: unpublish every
    /// layer CRI-O does not use; exits 1 if any remain)
    #[arg(long, default_value = "containerd")]
    mode: String,

    /// Unix socket address for containerd proxy plugin (containerd mode only)
    #[arg(long, default_value = "/run/containersnap/snapshotter.sock")]
    address: PathBuf,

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

    /// crio mode: how long a pull may wait for peer downloads before CRI-O
    /// is let through to the registry
    #[arg(long, default_value_t = 300)]
    crio_fetch_timeout_secs: u64,

    /// Overlay root directory (separate from containerd's overlayfs)
    #[arg(long, default_value = "/var/lib/containersnap/overlay")]
    overlay_root: PathBuf,

    /// Data root directory (erofs images, chain-index)
    #[arg(long, default_value = "/var/lib/containersnap")]
    data_root: PathBuf,

    /// Snapshotter name (must match containerd config)
    #[arg(long, default_value = "containersnap")]
    name: String,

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

    /// Disk-pressure circuit-breaker threshold: minimum free bytes on
    /// the filesystem hosting `--overlay-root`. When the filesystem
    /// drops below this floor, new `Prepare` ops are refused with
    /// `ResourceExhausted` rather than risking a half-committed
    /// snapshot that produces cross-store metadata drift.
    /// No erofs image is built that would leave less free (CRI-O mode:
    /// on the filesystem hosting `--data-root`, where peer downloads
    /// stop at it too). Default: 1 GiB.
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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("containersnapd=info".parse()?),
        )
        .init();

    let args = Args::parse();
    match args.mode.as_str() {
        "containerd" => {}
        "crio" => return run_crio_mode(args).await,
        "crio-unpublish" => {
            let remaining = crio::unpublish_unused(
                &args.crio_storage,
                &args.layer_store,
                &args.data_root.join("crio"),
            )?;
            if remaining > 0 {
                anyhow::bail!("{remaining} published layer(s) are still in use");
            }
            return Ok(());
        }
        other => anyhow::bail!(
            "unknown mode: {} (use 'containerd', 'crio' or 'crio-unpublish')",
            other
        ),
    }
    info!("containersnapd starting (mode={})", args.mode);
    info!("  overlay-root: {}", args.overlay_root.display());
    info!("  data-root:    {}", args.data_root.display());
    info!("  address:      {}", args.address.display());
    info!("  http-port:    {}", args.http_port);
    info!("  allow-refs:   {}", args.allow_refs);
    if args.erofs_cache_cap_bytes > 0 {
        info!(
            "  erofs cap:    {} MB ({} bytes)",
            args.erofs_cache_cap_bytes / 1_000_000,
            args.erofs_cache_cap_bytes
        );
    } else {
        info!("  erofs cap:    unlimited (--erofs-cache-cap-bytes=0)");
    }
    if let Some(ref peer) = args.peer {
        info!("  peer:         {}", peer);
    }

    // Ensure directories exist.
    std::fs::create_dir_all(&args.overlay_root)?;
    std::fs::create_dir_all(&args.data_root)?;

    // Create the overlay delegate (manages boltdb + snapshot dirs).
    // Open this first so startup cleanup can ask it which erofs mounts
    // are still valid (i.e. backing committed snapshots) and preserve
    // them. Without that, every restart would unmount perfectly good
    // P2P-adopted chains and we'd silently lose their content.
    let overlay = overlay::Overlay::open(&args.overlay_root)?;

    // Build the set of mountpoints the redb still wants live: every
    // committed snapshot's `snapshots/<id>/fs` path. The startup
    // cleanup preserves any erofs mount in this set.
    let live_mountpoints: std::collections::HashSet<String> = overlay
        .live_committed_fs_paths()
        .into_iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();

    // Startup cleanup: clean socket + unmount only orphan erofs mounts.
    let preserved_mounts = startup::cleanup(&args.address, &args.data_root, &live_mountpoints)?;

    // Process-wide metrics. Created early so startup self-heal counts
    // can be folded in.
    let metrics = metrics::Metrics::new();

    // Self-heal at startup: remove orphan redb entries / snapshot dirs / erofs
    // files. Grace window of 0 because nothing is in flight before the gRPC
    // server is up.
    let startup_report = overlay.reconcile_with_grace(std::time::Duration::ZERO)?;
    if startup_report.total() > 0 {
        info!(
            "startup self-heal: removed {} orphan redb entries, {} snapshot dirs, {} erofs files",
            startup_report.orphan_redb_entries_removed,
            startup_report.orphan_filesystem_dirs_removed,
            startup_report.orphan_erofs_files_removed
        );
        metrics.add_reconcile_heals(startup_report.total() as u64);
        metrics.record_drift(
            startup_report.orphan_redb_entries_removed as u64,
            startup_report.orphan_filesystem_dirs_removed as u64,
            startup_report.orphan_erofs_files_removed as u64,
        );
    }

    // Startup self-fence. Before we bind the gRPC socket
    // and start accepting Prepare RPCs, compare the persistent state
    // marker at /var/lib/containersnap/.state-marker.json against the
    // current redb. Path drift (--data-root changed silently while
    // new path's redb is empty) and count drift (redb wiped out of
    // band) both raise the fence. Existing in-kernel erofs mounts
    // continue to serve their containers; only NEW Prepare RPCs are
    // refused with FailedPrecondition until the operator sets
    // CONTAINERSNAP_ACK_DRIFT=1 and restarts. See state_marker.rs.
    let marker_path = state_marker::marker_path_from_env();
    let drift_check = match state_marker::read_marker(&marker_path) {
        Ok(opt) => {
            let count = overlay.snapshot_count().unwrap_or(0);
            state_marker::classify_drift(opt.as_ref(), &args.data_root, count)
        }
        Err(e) => {
            // Corrupt marker — log loudly but treat as no-prior-marker
            // so a partially-written file from a crashed containersnapd
            // doesn't permanently fence the node. Operator can `rm`
            // the marker to clear; we'll refresh on next Commit.
            warn!(
                "startup state-marker read failed: {} — proceeding as if absent",
                e
            );
            state_marker::DriftCheck::NoPriorMarker
        }
    };
    state_marker::log_drift(&drift_check, &marker_path);
    let drift_acked = state_marker::ack_drift_from_env();
    let drift_fence_raised = drift_check.is_drift() && !drift_acked;
    if drift_check.is_drift() {
        metrics.inc_startup_drift_detected();
        if drift_acked {
            info!(
                "startup drift detected but CONTAINERSNAP_ACK_DRIFT set — proceeding and refreshing marker"
            );
        }
    }
    // Refresh the marker to reflect the path we're ACTUALLY using
    // now. Either we're consistent (refresh keeps it current) or
    // operator acknowledged the drift (refresh records the new
    // post-ack state). When the fence is raised without ack we DO
    // NOT refresh — the marker stays pointing at the old data_root
    // so a subsequent boot still sees the drift until an operator
    // acts.
    if !drift_fence_raised {
        let count = overlay.snapshot_count().unwrap_or(0);
        if let Err(e) = state_marker::refresh_marker(&marker_path, &args.data_root, count) {
            warn!("state marker refresh failed: {} (non-fatal)", e);
        }
    }

    // Empty-fs prune: catch the corruption pattern where a Committed
    // snapshot exists in redb but its fs/ on disk is empty. Caused by
    // pre-fix builds that allowed empty-fs commits, or by external
    // tools / backups / botched manual cleanups. Without this scan,
    // every Prepare that selects one of these as a parent fails the
    // verify_layer_fs gate forever, with no operator-free recovery.
    match overlay.prune_empty_committed_snapshots() {
        Ok((scanned, pruned)) if pruned > 0 => {
            info!(
                "startup empty-fs prune: scanned {} committed snapshots, removed {}",
                scanned, pruned
            );
            metrics.add_reconcile_heals(pruned as u64);
        }
        Ok(_) => {}
        Err(e) => warn!("startup empty-fs prune skipped: {}", e),
    }

    // Build chain-index from overlay metadata.
    let chain_index = chainindex::ChainIndex::new(args.overlay_root.clone());
    chain_index.rebuild(&overlay)?;

    // Parse allow-refs.
    let allow_refs: Vec<String> = args
        .allow_refs
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    let (discovery, my_advertise_addr) = build_discovery(&args, &metrics).await?;

    // Process-wide LRU tracker for erofs cache eviction.
    let erofs_cache = cache::ErofsCache::new();

    // Create the snapshotter service.
    let disk_pressure_cfg = disk_pressure::DiskPressureConfig {
        min_free_bytes: args.disk_min_free_bytes,
        min_free_pct: args.disk_min_free_pct,
    };
    info!(
        "  disk floor:   {} bytes OR {:.1}% free",
        disk_pressure_cfg.min_free_bytes,
        disk_pressure_cfg.min_free_pct * 100.0
    );
    let snapshotter = snapshotter::NvSnapshotter::new(
        overlay.clone(),
        chain_index.clone(),
        discovery.clone(),
        allow_refs,
        args.overlay_root.clone(),
        args.data_root.clone(),
        args.http_port,
        args.bt_port,
        metrics.clone(),
        erofs_cache.clone(),
        disk_pressure_cfg,
    );

    // Raise the startup self-fence on the snapshotter if state-marker
    // drift was detected and not operator-acknowledged. Existing erofs
    // mounts (restored above) keep serving — only NEW Prepare RPCs
    // hit the fence. The snapshotter stays bound to gRPC so /metrics
    // and other RPCs continue working; this gives operators visibility
    // into the degraded state without taking the node fully offline.
    if drift_fence_raised {
        snapshotter.raise_drift_fence();
        warn!(
            "containersnapd starting in DEGRADED mode: drift fence raised, \
             new Prepare RPCs will return FailedPrecondition. \
             Operator must reconcile and set CONTAINERSNAP_ACK_DRIFT=1 to clear."
        );
    }

    // Re-register the erofs mounts we preserved across the restart.
    // Without this, Remove() for a P2P-adopted chain wouldn't unmount
    // the kernel-side erofs and the cache eviction logic wouldn't
    // protect the file from being deleted out from under a live mount.
    let restored = snapshotter.restore_erofs_mounts(preserved_mounts);
    if restored > 0 {
        info!("restored {} erofs mounts across restart", restored);
    }

    spawn_peer_servers(
        &args,
        args.overlay_root.clone(),
        &chain_index,
        Some(overlay.clone()),
        &metrics,
        &erofs_cache,
        my_advertise_addr,
    );

    run_containerd_mode(args, chain_index, snapshotter, discovery).await
}

async fn run_containerd_mode(
    args: Args,
    chain_index: chainindex::ChainIndex,
    snapshotter: snapshotter::NvSnapshotter,
    discovery: std::sync::Arc<dyn discovery::Discovery>,
) -> Result<()> {
    // Background builder: wakes on Commit or every 30s.
    let bg_chain_index = chain_index.clone();
    let bg_snapshotter = snapshotter.clone();
    let bg_data_root = args.data_root.clone();
    let bg_erofs_dir = args.overlay_root.join("erofs");
    let bg_cap_bytes = args.erofs_cache_cap_bytes;
    let bg_limits = erofs_budget::Limits {
        floor: disk_pressure::DiskPressureConfig {
            min_free_bytes: args.disk_min_free_bytes,
            min_free_pct: args.disk_min_free_pct,
        },
        cap: args.erofs_cache_cap_bytes,
    };
    let bg_discovery = discovery.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
        let mut tick = 0u64;
        // Layer sizes, counted once per chain (a committed snapshot does
        // not change), and what stopped the last pass, to log changes only.
        let mut sizes: std::collections::HashMap<String, u64> = Default::default();
        let mut last_stop: Option<metrics::BuildStop> = None;
        loop {
            tokio::select! {
                _ = interval.tick() => {},
                _ = bg_snapshotter.build_notify().notified() => {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                },
            }
            if let Err(e) = bg_chain_index.rebuild(bg_snapshotter.overlay()) {
                error!("chain-index rebuild: {}", e);
            }
            // Build erofs images for committed layers that have none, each
            // only if it fits above the free-space floor and under the cap
            // (crate::erofs_budget). mkfs.erofs blocks
            // for tens of seconds on multi-GB layers, so this runs on
            // tokio's blocking pool, not a runtime thread.
            let blk_index = bg_chain_index.clone();
            let blk_metrics = bg_snapshotter.metrics().clone();
            let blk_cache = bg_snapshotter.erofs_cache().clone();
            let blk_dir = bg_erofs_dir.clone();
            let blk_limits = bg_limits.clone();
            let mut blk_sizes = std::mem::take(&mut sizes);
            let pass = tokio::task::spawn_blocking(move || {
                let todo = blk_index.build_candidates(&mut blk_sizes);
                let pass = erofs_budget::build_within(
                    &blk_dir,
                    todo,
                    &blk_limits,
                    &blk_metrics,
                    &blk_cache,
                );
                (pass, blk_sizes)
            })
            .await;
            if let Ok((pass, s)) = pass {
                sizes = s;
                let now = pass.skipped.map(|(s, _)| s);
                if now != last_stop {
                    match pass.skipped {
                        Some((s, n)) => warn!(
                            "{} layer(s) wait for an erofs image: {}",
                            n,
                            match s {
                                metrics::BuildStop::DiskFloor =>
                                    "the disk is at its free-space floor",
                                metrics::BuildStop::Cap => "the erofs cache is at its cap",
                            }
                        ),
                        None => info!("every committed layer has an erofs image"),
                    }
                    last_stop = now;
                }
            }

            // Publish every chain we can serve to the discovery DB so peers
            // can find us. Idempotent (PUT-with-lease); safe to call every
            // tick. Only chains with an erofs image on disk are served.
            let served_ids: Vec<String> = bg_chain_index
                .list_chains()
                .into_iter()
                .filter(|c| c.erofs)
                .map(|c| c.id)
                .collect();
            if !served_ids.is_empty() {
                if let Err(e) = bg_discovery.register_chains(&served_ids).await {
                    warn!("discovery register_chains: {}", e);
                }
            }

            startup::check_mount_health(&bg_data_root);

            // Enforce erofs disk cap (LRU eviction). Cheap when under cap;
            // we walk the dir at most once per tick. Skipped when cap is 0.
            if bg_cap_bytes > 0 {
                let mounted = bg_snapshotter.mounted_erofs_paths();
                let evicted =
                    bg_snapshotter
                        .erofs_cache()
                        .enforce_cap(&bg_erofs_dir, bg_cap_bytes, &mounted);
                if evicted > 0 {
                    info!(
                        "erofs cache: evicted {} files to stay under {} MB cap",
                        evicted,
                        bg_cap_bytes / 1_000_000
                    );
                    bg_snapshotter.metrics().add_erofs_evictions(evicted as u64);
                }
            }

            // Self-heal every other tick (~60s). Grace window of 60s avoids
            // racing with in-flight Prepare/Commit operations whose dir
            // creation and redb write happen ms apart.
            tick = tick.wrapping_add(1);
            if tick.is_multiple_of(2) {
                let grace = std::time::Duration::from_secs(60);
                match bg_snapshotter.overlay().reconcile_with_grace(grace) {
                    Ok(r) if r.total() > 0 => {
                        info!(
                            "background self-heal: removed {} orphan redb entries, {} snapshot dirs, {} erofs files",
                            r.orphan_redb_entries_removed,
                            r.orphan_filesystem_dirs_removed,
                            r.orphan_erofs_files_removed
                        );
                        bg_snapshotter
                            .metrics()
                            .add_reconcile_heals(r.total() as u64);
                        bg_snapshotter.metrics().record_drift(
                            r.orphan_redb_entries_removed as u64,
                            r.orphan_filesystem_dirs_removed as u64,
                            r.orphan_erofs_files_removed as u64,
                        );
                    }
                    Err(e) => error!("reconcile failed: {}", e),
                    _ => {}
                }
            }

            // Refresh the state marker. Cheap — one redb
            // read tx for the count + one atomic file write. Skipped
            // when the drift fence is raised so a degraded node
            // doesn't overwrite the marker that's still pointing at
            // the divergent state an operator needs to reconcile.
            if !bg_snapshotter.is_drift_fenced() {
                if let Ok(count) = bg_snapshotter.overlay().snapshot_count() {
                    let marker_path = state_marker::marker_path_from_env();
                    if let Err(e) = state_marker::refresh_marker(&marker_path, &bg_data_root, count)
                    {
                        warn!("background marker refresh failed: {} (non-fatal)", e);
                    }
                }
            }
        }
    });

    // gRPC server on Unix socket.
    if let Some(parent) = args.address.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let uds = UnixListener::bind(&args.address)?;
    info!("gRPC listening on {}", args.address.display());

    let svc = proto::snapshots_server::SnapshotsServer::new(snapshotter);

    Server::builder()
        .add_service(svc)
        .serve_with_incoming_shutdown(
            tokio_stream::wrappers::UnixListenerStream::new(uds),
            async {
                signal::ctrl_c().await.ok();
                info!("shutting down");
            },
        )
        .await?;

    Ok(())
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
        None,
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
            fetch_timeout: std::time::Duration::from_secs(args.crio_fetch_timeout_secs),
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
    // startup MUST NOT take containersnapd down. Without this fallback, an
    // etcd outage cascades catastrophically: containersnapd
    // crashes -> systemd respawns -> gRPC socket never appears ->
    // containerd's CRI hangs every CreateContainer call against this
    // node -> ALL pod creates fail, including the containersnap-installer
    // pod we'd use to push a fix. We instead log loudly and degrade
    // to `NoPeer` for the lifetime of this process. The cluster
    // loses P2P optimization but containersnap keeps serving as a
    // correct overlayfs pass-through. Operator restarts containersnapd
    // once discovery recovers.
    fn fallback_to_nopeer(
        backend: &str,
        e: anyhow::Error,
    ) -> std::sync::Arc<dyn discovery::Discovery> {
        warn!(
            "discovery backend `{}` failed to initialize: {}. \
             Continuing in degraded mode (NoPeer — no P2P, plain overlayfs \
             pass-through). Restart containersnapd once discovery is reachable.",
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
                let info_ = mesh::membership::MemberInfo::alive(addr, port, 0);
                if let Ok(mut m) = state.members.write() {
                    m.upsert(id, info_);
                }
                count += 1;
            }
            info!("  discovery:    seeded {} mesh peer(s)", count);
        }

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
    overlay: Option<std::sync::Arc<overlay::Overlay>>,
    metrics: &std::sync::Arc<metrics::Metrics>,
    erofs_cache: &std::sync::Arc<cache::ErofsCache>,
    my_advertise_addr: IpAddr,
) {
    // Start HTTP server (erofs images + chain-index API + /metrics + /healthz).
    // Runs in both containerd and CRI-O modes — serves erofs images to peers.
    let http_chain_index = chain_index.clone();
    let bt_erofs_dir = root.join("erofs");
    let http_overlay_root = root;
    let http_overlay = overlay;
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
            http_overlay_root,
            http_chain_index,
            http_overlay,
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
