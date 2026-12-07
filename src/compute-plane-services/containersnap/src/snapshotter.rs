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

//! gRPC snapshotter service — implements containerd's Snapshots service.
//!
//! Wraps the overlay delegate. Intercepts Prepare() for allow-listed images
//! to adopt layers from peers via P2P. All other methods pass through to overlay.

use crate::cache::ErofsCache;
use crate::chainindex::ChainIndex;
use crate::metrics::Metrics;
use crate::overlay::{Overlay, SnapshotKind};
use crate::proto;
use crate::proto_types;
use std::collections::HashSet;

use anyhow::Result;
use prost_types::Timestamp;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};

/// Label key for the image reference (set by containerd CRI).
/// RAII guard for a freshly attached loop device. Detaches on Drop
/// unless explicitly disarmed. Used to plug the leak that the
/// external review caught: between LoopDevice::attach() and the
/// erofs_mounts.insert() that records the device for later cleanup,
/// any early-return path (mount failure, erofs corruption, commit
/// failure) used to leave the loop attachment dangling.
///
/// Pattern: attach → wrap in guard → do all the fallible work →
/// disarm right before recording ownership in erofs_mounts.
struct LoopDeviceGuard {
    inner: Option<crate::loopdev::LoopDevice>,
}

impl LoopDeviceGuard {
    fn new(dev: crate::loopdev::LoopDevice) -> Self {
        Self { inner: Some(dev) }
    }
    /// Borrow the device's path. Panics if disarmed (caller error).
    fn path(&self) -> &std::path::Path {
        &self
            .inner
            .as_ref()
            .expect("LoopDeviceGuard::path called after disarm")
            .path
    }
    /// Mark ownership as transferred — Drop becomes a no-op.
    fn disarm(&mut self) {
        self.inner = None;
    }
}

impl Drop for LoopDeviceGuard {
    fn drop(&mut self) {
        if let Some(dev) = self.inner.take() {
            // Best-effort detach. Log on failure but don't panic
            // from Drop — the kernel will eventually reclaim the
            // loop slot via LOOP_CTL_REMOVE on next free-slot
            // scan, but we want to log the leak so it's visible.
            if let Err(e) = dev.detach() {
                warn!(
                    "LoopDeviceGuard: failed to detach {} on drop: {} (kernel will reclaim)",
                    dev.path.display(),
                    e
                );
            }
        }
    }
}

/// Three-way outcome of the pre-arbitration decision: should we
/// engage the wait-or-pull coordination, or take the fast-path
/// straight to overlay delegate?
///
/// Extracted as a pure function from `wait_or_pull` so the decision
/// math has its own unit tests; the I/O-dispatch wrapper handles the
/// metrics + logging based on the returned variant.
#[derive(Debug, PartialEq, Eq)]
enum CoordinationDecision {
    /// Below STAMPEDE_THRESHOLD claimants — nothing to coordinate
    /// against. Single-attempter case; just pull.
    SkipSmallN,
    /// Cluster-aggregate work (N × image_bytes) is below the payoff
    /// threshold. Small image / modest N — parallel registry pulls
    /// beat coordinated-pull-plus-share on wall-clock.
    SkipSmallSize,
    /// Engage the wait-or-pull arbitration: claim Pending, HRW-pick
    /// puller, others wait.
    Engage,
}

/// Pure decision math: given the count of concurrent claimants
/// (self + others) and the image's total layer bytes (None when
/// unknown), should we engage coordination or skip?
///
/// Rules, in order:
///   1. Below STAMPEDE_THRESHOLD → SkipSmallN (nothing to coordinate)
///   2. image_bytes known AND N × bytes < COORDINATION_PAYOFF_BYTES → SkipSmallSize
///   3. otherwise → Engage (conservative when size is unknown)
fn coordination_decision(total_claimants: usize, image_bytes: Option<u64>) -> CoordinationDecision {
    if total_claimants < STAMPEDE_THRESHOLD {
        return CoordinationDecision::SkipSmallN;
    }
    if let Some(bytes) = image_bytes {
        let aggregate = (total_claimants as u64).saturating_mul(bytes);
        if aggregate < COORDINATION_PAYOFF_BYTES {
            return CoordinationDecision::SkipSmallSize;
        }
    }
    CoordinationDecision::Engage
}

/// Outcome of `wait_or_pull` arbitration.
#[derive(Debug)]
enum WaitOrPullOutcome {
    /// A peer became Live during the wait window and we successfully
    /// adopted its erofs. The caller should return AlreadyExists.
    Adopted,
    /// This node is the HRW-designated puller (or no peer-discovery
    /// backend with Pending support is in use). The caller should
    /// fall through to overlay delegate.
    PullAsDesignated,
    /// We waited the full timeout without seeing a Live peer.
    /// Fallback: pull from registry anyway so we don't hang.
    PullAfterTimeout,
}

/// Wait-or-pull arbitration tunables. When Prepare() runs and no peer
/// has the chain yet, the snapshotter picks between (a) becoming the
/// puller — claim a Pending advertisement and delegate to overlay —
/// and (b) waiting for whoever the designated puller is to finish.
/// Backends without a Pending story (etcd, registry, peer,
/// no-peer) trivially pick (a) every time via the trait's default
/// am_i_designated_puller=true.
const WAIT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(3);

/// Between claiming Pending and asking "who else claimed?", we
/// settle for this long so concurrent claimants' advertisements
/// propagate to the k=3 trackers. One LAN RTT is sub-1ms, so
/// 500ms is comfortable headroom that still keeps the puller
/// decision fast.
const SETTLE_PERIOD: std::time::Duration = std::time::Duration::from_millis(500);

/// Concurrency threshold below which the wait-or-pull arbitration is
/// skipped entirely — each claimant just pulls. Only the degenerate
/// "I'm the single attempter" case skips; if there's anyone else
/// claiming the same chain, we coordinate.
///
/// Earlier revisions used threshold=4 to avoid a wall-clock regression
/// at N=3 in a small dev-cluster bench (parallel pulls beat one-puller-
/// plus-two-mounts when the registry isn't actually rate-limited). That
/// optimization is wrong for the workload containersnap targets: production
/// clusters keep growing, the small-N case is academic, and we'd rather
/// always pay the small coordination cost to get the cluster-aggregate
/// unpack reduction. At threshold=2, *any* concurrent claim from
/// another node engages the mechanism.
const STAMPEDE_THRESHOLD: usize = 2;

/// Cluster-aggregate work threshold (in bytes) above which the
/// wait-or-pull arbitration is justified. Computed as
/// `total_claimants × image_bytes`. Below this, parallel registry
/// pulls beat coordinated-pull-plus-share on wall-clock; above this,
/// the registry can't keep up and coordination wins.
///
/// 100 GB chosen as the crossover-band ballpark: a 3 GB image needs
/// ~33 concurrent claimants to engage; a 30 GB image needs only ~4.
/// This matches the intuition that small images / small N should run
/// parallel-pull, while large images at any modest N benefit from
/// coordination. Tunable via helm values if a deployment has
/// different registry characteristics.
const COORDINATION_PAYOFF_BYTES: u64 = 100 * 1024 * 1024 * 1024; // 100 GiB

/// Absolute backstop for the waiter side. The waiter normally exits
/// either when a Live peer appears (it adopts) or when the Pending
/// marker disappears (puller died — fall through to delegate). This
/// timeout exists only for catastrophic cases (a puller that keeps
/// heartbeating but never commits).
const WAIT_HARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// Grace period at the start of the wait loop during which we don't
/// treat empty find_pending_peers as "puller died" — gives the
/// puller's first advertise_pending RPC time to propagate to all
/// k=3 trackers and be visible to waiters' Lookups.
const WAIT_PENDING_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// Heartbeat: while the puller is fetching from upstream, it re-
/// advertises Pending on this cadence so waiters see a fresh marker
/// and keep waiting (instead of timing out and racing to pull
/// themselves). Sized well below the Pending TTL so a couple of
/// missed heartbeats (transient network blips) don't expire the slot.
const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// Absolute lifetime cap on a single chain's heartbeat. After this
/// the heartbeat task exits regardless of whether the chain has been
/// committed — covers the "puller is wedged" pathological case so a
/// stale Pending claim doesn't hold a chain hostage forever. Tuned
/// generously: a 30-minute pull is far beyond any expected workload.
const HEARTBEAT_MAX_LIFETIME: std::time::Duration = std::time::Duration::from_secs(30 * 60);

const LABEL_IMAGE_REF: &str = "containerd.io/snapshot/cri.image-ref";
/// Label key for the target chain ID (set during unpack).
const LABEL_SNAPSHOT_REF: &str = "containerd.io/snapshot.ref";

#[derive(Clone)]
pub struct NvSnapshotter {
    inner: Arc<Inner>,
}

#[allow(dead_code)] // chain_index, data_root, http_port retained for future use
struct Inner {
    overlay: Arc<Overlay>,
    chain_index: ChainIndex,
    discovery: Arc<dyn crate::discovery::Discovery>,
    allow_refs: Vec<String>,
    overlay_root: PathBuf,
    data_root: PathBuf,
    http_port: u16,
    /// BitTorrent peer-wire port for swarming erofs downloads. 0 = disabled
    /// (opt-in via --bt-port). When non-zero and ≥2 peers hold the chain,
    /// try_adopt_from_peer swarms the erofs from all peers via bt_download,
    /// falling back to HTTP parallel_download on any BT error.
    bt_port: u16,
    /// Per-image-ref total-layer-bytes cache, used by wait_or_pull to
    /// decide whether cluster-aggregate work justifies coordination.
    /// See `crate::manifest` for the underlying fetcher.
    image_size_cache: Arc<crate::manifest::ImageSizeCache>,

    /// Per-chain serialization for P2P-adoption + wait-or-pull work.
    /// Replaces an earlier global Mutex<()> that serialized ALL P2P
    /// Prepare work on the node (one slow chain → all other chains
    /// blocked for up to WAIT_HARD_TIMEOUT). Each Prepare for chain X
    /// holds only chain X's lock. Lookup is brief (inner sync mutex);
    /// the per-chain async mutex covers try_adopt + wait_or_pull.
    ///
    /// Memory: bounded by the cluster's distinct chain count (≤
    /// thousands in our workloads). We never evict — entries are
    /// small (~40 bytes per chain) and cleanup logic would add more
    /// complexity than the leak is worth.
    adopt_locks: std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
    /// Disk-pressure circuit-breaker config. Checked at the top of
    /// `prepare()` — if the filesystem hosting `overlay_root` is below
    /// the configured threshold, return `Status::resource_exhausted`
    /// rather than starting work that risks ENOSPC mid-flight (the
    /// most likely trigger of the metadata-drift class).
    disk_pressure_cfg: crate::disk_pressure::DiskPressureConfig,
    /// Notifies the background builder that a Commit happened.
    build_notify: tokio::sync::Notify,
    /// Startup self-fence. Set to true at process start
    /// when the persistent state marker disagrees with the current
    /// redb (path drift or count drift). While true, Prepare RPCs
    /// return FailedPrecondition with a diagnostic instead of
    /// silently producing the cross-store-drift failure mode. Existing in-kernel erofs mounts
    /// continue to serve their running containers — only NEW Prepare
    /// requests are fenced. Cleared only by operator restart after
    /// setting CONTAINERSNAP_ACK_DRIFT=1.
    drift_fence: std::sync::atomic::AtomicBool,
    /// Tracks erofs kernel mounts:
    ///   chain_id → (erofs_file_path, mount_point, Option<loop_device_path>)
    ///
    /// The loop device path is `Some(/dev/loopN)` when the mount was
    /// established by this containersnapd process (we attached the loop and
    /// know which one to detach on Remove). It's `None` for mounts
    /// restored from a previous instance's state — we don't scan
    /// /sys/block/loop* to recover the linkage, so cross-restart
    /// loops leak until reboot. That's an acceptable trade given how
    /// rare cross-restart Remove calls are; the alternative (loop ↔
    /// backing-file scan on every startup) is more code than the
    /// few-loops-per-day leak is worth.
    erofs_mounts: std::sync::RwLock<HashMap<String, ErofsMountRecord>>,
}

/// (erofs_file_path, mount_point, Option<loop_device_path>) — see
/// `Inner::erofs_mounts` docstring for the loop-device semantics.
type ErofsMountRecord = (PathBuf, String, Option<PathBuf>);

impl NvSnapshotter {
    #[allow(clippy::too_many_arguments)] // Inner is a bag of dependencies; refactoring to a builder buys nothing here.
    pub fn new(
        overlay: Arc<Overlay>,
        chain_index: ChainIndex,
        discovery: Arc<dyn crate::discovery::Discovery>,
        allow_refs: Vec<String>,
        overlay_root: PathBuf,
        data_root: PathBuf,
        http_port: u16,
        bt_port: u16,
        metrics: Arc<Metrics>,
        erofs_cache: Arc<ErofsCache>,
        disk_pressure_cfg: crate::disk_pressure::DiskPressureConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                overlay,
                chain_index,
                discovery,
                allow_refs,
                overlay_root,
                data_root,
                http_port,
                bt_port,
                image_size_cache: Arc::new(crate::manifest::ImageSizeCache::new()),
                adopt_locks: std::sync::Mutex::new(HashMap::new()),
                metrics,
                erofs_cache,
                disk_pressure_cfg,
                build_notify: tokio::sync::Notify::new(),
                erofs_mounts: std::sync::RwLock::new(HashMap::new()),
                drift_fence: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }

    /// Raise the startup self-fence. Called by main.rs
    /// once at startup if the state-marker check detected drift.
    /// Idempotent — repeated calls just leave the flag set.
    pub fn raise_drift_fence(&self) {
        self.inner
            .drift_fence
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the drift fence is currently raised. Read by Prepare
    /// to decide whether to refuse new ops.
    pub fn is_drift_fenced(&self) -> bool {
        self.inner
            .drift_fence
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn overlay(&self) -> &Arc<Overlay> {
        &self.inner.overlay
    }

    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.inner.metrics
    }

    pub fn erofs_cache(&self) -> &Arc<ErofsCache> {
        &self.inner.erofs_cache
    }

    /// Snapshot of erofs files currently kernel-mounted by containersnapd.
    /// Used by `ErofsCache::enforce_cap` to skip them during eviction —
    /// unlinking a file the kernel has open via loop device is unsafe.
    pub fn mounted_erofs_paths(&self) -> HashSet<PathBuf> {
        self.inner
            .erofs_mounts
            .read()
            .map(|g| g.values().map(|(p, _, _)| p.clone()).collect())
            .unwrap_or_default()
    }

    /// Re-register erofs kernel mounts that survived a containersnapd restart.
    /// Without this, `Remove()` for a P2P-adopted chain wouldn't know
    /// the mount is there and `mounted_erofs_paths()` wouldn't protect
    /// it from cache eviction.
    ///
    /// The chain ID for a preserved mount is recovered from its mount
    /// point via redb: `snapshots/<id>/fs` → look up the snapshot at
    /// id `<id>` and use its `name` (= chain ID for committed
    /// snapshots) as the HashMap key.
    pub fn restore_erofs_mounts(
        &self,
        preserved: Vec<crate::startup::PreservedErofsMount>,
    ) -> usize {
        if preserved.is_empty() {
            return 0;
        }
        // Build id → chain_id map by walking redb once.
        let mut id_to_chain: HashMap<u64, String> = HashMap::new();
        let _ = self.inner.overlay.walk(|info| {
            if info.kind == crate::overlay::SnapshotKind::Committed {
                id_to_chain.insert(info.id, info.name.clone());
            }
            Ok(())
        });

        let mut restored = 0usize;
        let mut guard = match self.inner.erofs_mounts.write() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        for m in preserved {
            // Mount path: <root>/snapshots/<id>/fs — extract <id>.
            let id = std::path::Path::new(&m.mountpoint)
                .components()
                .rev()
                .nth(1)
                .and_then(|c| c.as_os_str().to_str())
                .and_then(|s| s.parse::<u64>().ok());
            let id = match id {
                Some(i) => i,
                None => continue,
            };
            let chain = match id_to_chain.get(&id) {
                Some(c) => c.clone(),
                None => continue, // mountpoint we don't have a redb entry for
            };
            // Loop device path: None — we don't recover the
            // erofs→loop linkage from /sys on restart. Future
            // Remove() on these chains will umount cleanly but
            // won't explicitly detach the underlying loop. See
            // the erofs_mounts type docstring.
            guard.insert(chain, (PathBuf::from(&m.source), m.mountpoint, None));
            restored += 1;
        }
        restored
    }

    /// Get a reference to the build notifier (used by background builder).
    pub fn build_notify(&self) -> &tokio::sync::Notify {
        &self.inner.build_notify
    }

    /// Check if an image ref should be optimized via P2P.
    fn should_optimize(&self, image_ref: &str) -> bool {
        if image_ref.is_empty() {
            return false;
        }
        self.inner
            .allow_refs
            .iter()
            .any(|prefix| image_ref.starts_with(prefix))
    }

    /// Outcome of the wait-or-pull arbitration after `try_adopt_from_peer`
    /// has already failed (no live peers OR adoption error). Tells the
    /// caller whether to keep retrying adoption (a peer became live) or
    /// to fall through to overlay delegate as the designated puller.
    async fn wait_or_pull(
        &self,
        chain_id: &str,
        key: &str,
        parent: &str,
        labels: HashMap<String, String>,
        image_ref: &str,
    ) -> WaitOrPullOutcome {
        // Step 1: claim Pending unconditionally. The Advertisements
        // table accepts multiple Pending entries per chain — we'll
        // arbitrate among them in step 3. We DON'T spawn the heartbeat
        // yet; only the winner of step 3 does.
        if let Err(e) = self.inner.discovery.advertise_pending(chain_id).await {
            warn!(
                "Prepare -> advertise_pending claim failed for {}: {} (proceeding without arbitration)",
                chain_id, e
            );
        }

        // Step 2: settle period IN PARALLEL with image-size lookup.
        // Running them concurrently means the manifest-fetch RTT
        // doesn't add to the cold-start critical path — by the time
        // SETTLE_PERIOD elapses (500ms), the manifest is typically
        // already cached for next time, and we can make the size-
        // aware decision below without waiting on the network.
        let (_, image_bytes) = tokio::join!(
            tokio::time::sleep(SETTLE_PERIOD),
            self.inner.image_size_cache.size_bytes(image_ref),
        );

        // Step 3: query other claimants.
        let other_claimants = self
            .inner
            .discovery
            .find_pending_peers(chain_id)
            .await
            .unwrap_or_default();
        let total_claimants = 1 + other_claimants.len();

        // Step 4: pre-arbitration decision (pure function, see tests).
        match coordination_decision(total_claimants, image_bytes) {
            CoordinationDecision::SkipSmallN => {
                info!(
                    "Prepare -> SMALL-N FAST PATH for {} ({} concurrent claimants); pulling directly",
                    chain_id, total_claimants
                );
                self.inner.metrics.inc_pending_small_n_skipped();
                return WaitOrPullOutcome::PullAsDesignated;
            }
            CoordinationDecision::SkipSmallSize => {
                let bytes = image_bytes.unwrap_or(0);
                let aggregate = (total_claimants as u64).saturating_mul(bytes);
                info!(
                    "Prepare -> SIZE FAST PATH for {} ({} claimants × {} bytes = {} < {} threshold); pulling directly",
                    chain_id, total_claimants, bytes, aggregate, COORDINATION_PAYOFF_BYTES
                );
                self.inner.metrics.inc_coordination_skipped_size();
                return WaitOrPullOutcome::PullAsDesignated;
            }
            CoordinationDecision::Engage => {
                if image_bytes.is_some() {
                    self.inner.metrics.inc_coordination_engaged_size();
                }
            }
        }

        // Step 5: at or above thresholds, engage HRW arbitration over
        // (self ∪ other_claimants).
        let am_puller = self
            .inner
            .discovery
            .am_i_designated_puller(chain_id, &other_claimants)
            .await
            .unwrap_or(true);

        if am_puller {
            self.spawn_pending_heartbeat(chain_id.to_string());
            return WaitOrPullOutcome::PullAsDesignated;
        }

        info!(
            "Prepare -> WAITING for {} (other claimants seen={})",
            chain_id,
            other_claimants.len()
        );
        self.inner.metrics.inc_wait_for_pending_started();
        let start = std::time::Instant::now();

        // Loop until: (a) a Live peer appears and we adopt, (b) the
        // Pending marker disappears past the grace period (puller
        // died), or (c) the absolute hard timeout fires.
        while start.elapsed() < WAIT_HARD_TIMEOUT {
            tokio::time::sleep(WAIT_POLL_INTERVAL).await;

            if let Ok(()) = self
                .try_adopt_from_peer(chain_id, key, parent, labels.clone())
                .await
            {
                self.inner.metrics.inc_wait_for_pending_adopted();
                // How long the follower spent waiting for the puller
                // to commit (from joining the wait to successful
                // adoption). The p99 here tells us whether
                // dissemination is bottlenecked on puller-side latency.
                self.inner
                    .metrics
                    .observe_wait_for_pending_seconds(start.elapsed().as_secs_f64());
                return WaitOrPullOutcome::Adopted;
            }

            // Honor Pending freshness: as long as a puller is actively
            // heartbeating, stay in the wait. When the Pending marker
            // disappears (heartbeat stopped, TTL expired), the puller
            // is gone — fall through immediately so a new HRW puller
            // can be selected on the next pass.
            if start.elapsed() > WAIT_PENDING_GRACE {
                let pending_now = self
                    .inner
                    .discovery
                    .find_pending_peers(chain_id)
                    .await
                    .unwrap_or_default();
                if pending_now.is_empty() {
                    info!(
                        "Prepare -> PENDING DISAPPEARED for {} after {:?}; falling through to registry",
                        chain_id,
                        start.elapsed()
                    );
                    self.inner.metrics.inc_wait_for_pending_puller_died();
                    return WaitOrPullOutcome::PullAfterTimeout;
                }
            }
        }

        warn!(
            "Prepare -> WAIT HARD TIMEOUT for {} after {:?}; puller appears wedged, falling through to registry",
            chain_id, WAIT_HARD_TIMEOUT
        );
        self.inner.metrics.inc_wait_for_pending_timed_out();
        WaitOrPullOutcome::PullAfterTimeout
    }

    /// Spawn the heartbeat task that keeps a Pending advertisement
    /// alive while this node is fetching `chain_id` from upstream.
    /// Refreshes via `advertise_pending` every HEARTBEAT_INTERVAL;
    /// exits when (a) the local erofs file appears (meaning the BG
    /// builder will promote to Live shortly), or (b) the absolute
    /// HEARTBEAT_MAX_LIFETIME cap fires (catastrophic wedge guard).
    ///
    /// The first advertise_pending happens INSIDE this task before
    /// the first sleep, so by the time `wait_or_pull` returns
    /// PullAsDesignated and the caller starts the overlay delegate,
    /// the cluster has already seen our Pending claim.
    fn spawn_pending_heartbeat(&self, chain_id: String) {
        let discovery = self.inner.discovery.clone();
        let chain_index = self.inner.chain_index.clone();
        let metrics = self.inner.metrics.clone();
        tokio::spawn(async move {
            // Initial advertisement before any sleep — cluster-visible
            // lock takes effect ASAP.
            if let Err(e) = discovery.advertise_pending(&chain_id).await {
                warn!(
                    "pending heartbeat: initial advertise_pending({}) failed: {}",
                    chain_id, e
                );
                // Continue anyway; subsequent ticks might succeed.
            } else {
                metrics.inc_pending_advertise_initial();
                info!(
                    "Prepare -> PULLER for {} (claimed Pending, heartbeat spawned)",
                    chain_id
                );
            }

            let start = std::time::Instant::now();
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            interval.tick().await; // first tick fires immediately; skip it
            loop {
                interval.tick().await;

                // Exit cleanly once we're Live. The BG builder will
                // (or already did) call register_chains for this
                // chain, replacing Pending with Live on the trackers.
                // Continuing to heartbeat after that would downgrade
                // Live back to Pending — explicitly stop.
                if chain_index.has_erofs(&chain_id) {
                    info!(
                        "pending heartbeat: {} now has erofs locally; stopping refresh",
                        chain_id
                    );
                    break;
                }

                // Hard ceiling — a wedged puller shouldn't hold the
                // slot forever.
                if start.elapsed() > HEARTBEAT_MAX_LIFETIME {
                    warn!(
                        "pending heartbeat: {} exceeded max lifetime {:?}; stopping refresh (Pending TTL will expire)",
                        chain_id, HEARTBEAT_MAX_LIFETIME
                    );
                    break;
                }

                if let Err(e) = discovery.advertise_pending(&chain_id).await {
                    debug!("pending heartbeat: refresh {} failed: {}", chain_id, e);
                } else {
                    metrics.inc_pending_heartbeat_refresh();
                }
            }
        });
    }

    /// Try to adopt a layer from a peer via erofs/HTTP.
    async fn try_adopt_from_peer(
        &self,
        chain_id: &str,
        key: &str,
        parent: &str,
        labels: HashMap<String, String>,
    ) -> Result<()> {
        // Download + verify the erofs image from a peer (shared with the
        // CRI-O layer store; see crate::peerfetch).
        let start = std::time::Instant::now();
        let fetched = crate::peerfetch::fetch_erofs(
            self.inner.discovery.as_ref(),
            chain_id,
            &self.inner.overlay_root.join("erofs"),
            self.inner.bt_port,
            &self.inner.metrics,
            &self.inner.erofs_cache,
        )
        .await?;
        let erofs_local = fetched.path;
        let size = fetched.size;
        let download_time = fetched.download_time;
        let peer_addr = fetched.peer.addr.to_string();

        // Prepare active snapshot using containerd's key. We use the
        // returned SnapshotInfo to locate fs/ directly rather than
        // parsing mount options — Active snapshots with no parent now
        // come back as a bind mount with no `upperdir=`, and parsing
        // would silently fail there.
        let (info, _mounts) = self.inner.overlay.prepare(key, parent, labels.clone())?;
        let upper_dir = self
            .inner
            .overlay_root
            .join("snapshots")
            .join(info.id.to_string())
            .join("fs")
            .to_string_lossy()
            .into_owned();

        // Mount the erofs image at the upperdir via a loop device.
        //
        // We can't pass the .erofs file directly to mount(2) on
        // kernel < 6.5 — the syscall rejects file-source with
        // ENOTBLK. Kernel 6.5+ accepts file sources directly, and
        // 5.13+ supports file sources via the new mount API, but
        // the loop-device path works on every kernel we care about
        // (3.x+) and is what `mount -o loop` in util-linux does
        // under the hood. See `crate::loopdev` for the cleanup
        // model and why we don't use AUTOCLEAR.
        //
        // Every early-return path between
        // attach() and the erofs_mounts.insert() at the bottom of
        // this function must detach the loop device. The
        // LoopDeviceGuard below makes that automatic via Drop —
        // arm on attach, disarm only after the mount is recorded.
        let loop_dev = match crate::loopdev::LoopDevice::attach(&erofs_local) {
            Ok(d) => d,
            Err(e) => {
                let _ = self.inner.overlay.remove(key);
                let _ = std::fs::remove_file(&erofs_local);
                anyhow::bail!("loop-device attach for erofs: {}", e);
            }
        };
        let mut loop_guard = LoopDeviceGuard::new(loop_dev);

        if let Err(e) = nix::mount::mount(
            Some(loop_guard.path()),
            upper_dir.as_str(),
            Some("erofs"),
            nix::mount::MsFlags::MS_RDONLY,
            None::<&str>,
        ) {
            // loop_guard's Drop will detach.
            let _ = self.inner.overlay.remove(key);
            let _ = std::fs::remove_file(&erofs_local);
            anyhow::bail!("mount erofs: {}", e);
        }

        // Verify the erofs mount is healthy — read the root directory.
        // If the filesystem is corrupted (EUCLEAN / "structure needs cleaning"),
        // unmount, delete the bad erofs image, and fall through to registry.
        if let Err(e) = std::fs::read_dir(&upper_dir) {
            warn!(
                "erofs mount corrupted for {}: {} — cleaning up",
                chain_id, e
            );
            let _ = nix::mount::umount2(upper_dir.as_str(), nix::mount::MntFlags::MNT_DETACH);
            // loop_guard's Drop will detach.
            let _ = self.inner.overlay.remove(key);
            let _ = std::fs::remove_file(&erofs_local);
            anyhow::bail!("erofs corrupted: {}", e);
        }

        // Commit as the chain ID.
        let mut commit_labels = HashMap::new();
        commit_labels.insert(LABEL_SNAPSHOT_REF.to_string(), chain_id.to_string());
        if let Err(e) = self.inner.overlay.commit(chain_id, key, commit_labels) {
            let _ = nix::mount::umount2(upper_dir.as_str(), nix::mount::MntFlags::MNT_DETACH);
            // loop_guard's Drop will detach.
            let _ = std::fs::remove_file(&erofs_local);
            anyhow::bail!("commit: {}", e);
        }

        // Track the erofs mount for cleanup on Remove(). We
        // captured the loop device's path before mounting; record
        // it so we can `LOOP_CLR_FD` on the same /dev/loopN when
        // the chain is removed.
        let loop_path = loop_guard.path().to_path_buf();
        // Hand ownership of the LoopDevice to erofs_mounts via the
        // disarm — anything that errors before this point causes the
        // guard's Drop to detach automatically.
        loop_guard.disarm();
        self.inner.erofs_mounts.write().unwrap().insert(
            chain_id.to_string(),
            (erofs_local, upper_dir, Some(loop_path)),
        );

        let total_time = start.elapsed();
        // End-to-end adoption timing + byte size — answers
        // "how fast did we disseminate this chain to a follower?"
        // Pair the seconds + bytes histograms at scrape time to get
        // effective transfer rate distribution.
        self.inner
            .metrics
            .observe_p2p_adopt(total_time.as_secs_f64(), size);
        info!(
            "adopted {} via P2P from {} ({}MB in {:?}, total {:?})",
            chain_id,
            peer_addr,
            size / 1_000_000,
            download_time,
            total_time
        );

        Ok(())
    }

    /// Unmount erofs and clean up for a chain being removed.
    ///
    /// Cleanup ordering matters: umount first (drops the kernel's
    /// in-use reference on the loop device), then `LOOP_CLR_FD` on
    /// the loop device. Reversing the order makes the LOOP_CLR_FD
    /// fail with EBUSY because the loop is still mounted.
    fn cleanup_erofs_mount(&self, key: &str) {
        let entry = self.inner.erofs_mounts.write().unwrap().remove(key);
        if let Some((_erofs_file, mount_point, loop_path)) = entry {
            info!("unmounting erofs for {}: {}", key, mount_point);
            if let Err(e) =
                nix::mount::umount2(mount_point.as_str(), nix::mount::MntFlags::MNT_DETACH)
            {
                warn!("unmount {} failed: {}", mount_point, e);
            }
            // Detach the loop device if we know which one (i.e., we
            // attached it in this process — not on cross-restart
            // restored mounts, which we tracked with None).
            if let Some(lp) = loop_path {
                let loop_dev = crate::loopdev::LoopDevice { path: lp.clone() };
                if let Err(e) = loop_dev.detach() {
                    warn!("loop detach {} failed: {}", lp.display(), e);
                }
            }
            // The erofs file stays for now: the background self-heal
            // (Overlay::reconcile_with_grace) deletes it once no committed
            // snapshot has its chain.
        }
    }
}

// Convert our SnapshotInfo to the proto Info type.
fn to_proto_info(info: &crate::overlay::SnapshotInfo) -> proto::Info {
    let kind = match info.kind {
        SnapshotKind::Active => proto::Kind::Active as i32,
        SnapshotKind::Committed => proto::Kind::Committed as i32,
        SnapshotKind::View => proto::Kind::View as i32,
    };
    let created_at = info
        .created_at
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let updated_at = info
        .updated_at
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();

    proto::Info {
        name: info.name.clone(),
        parent: info.parent.clone(),
        kind,
        created_at: Some(Timestamp {
            seconds: created_at.as_secs() as i64,
            nanos: created_at.subsec_nanos() as i32,
        }),
        updated_at: Some(Timestamp {
            seconds: updated_at.as_secs() as i64,
            nanos: updated_at.subsec_nanos() as i32,
        }),
        labels: info.labels.clone(),
    }
}

fn to_proto_mounts(mounts: &[crate::overlay::MountInfo]) -> Vec<proto_types::Mount> {
    mounts
        .iter()
        .map(|m| proto_types::Mount {
            r#type: m.mount_type.clone(),
            source: m.source.clone(),
            target: String::new(),
            options: m.options.clone(),
        })
        .collect()
}

#[tonic::async_trait]
impl proto::snapshots_server::Snapshots for NvSnapshotter {
    async fn prepare(
        &self,
        request: Request<proto::PrepareSnapshotRequest>,
    ) -> std::result::Result<Response<proto::PrepareSnapshotResponse>, Status> {
        // Startup self-fence. If the persistent state
        // marker check at boot detected cross-store drift (e.g.
        // --data-root changed silently and our redb is empty while
        // containerd's meta.db still has containersnap-namespace refs), refuse
        // new Prepare RPCs with FailedPrecondition. Existing in-kernel
        // erofs mounts continue to serve their running containers; only
        // NEW Prepare calls are blocked. This is the runtime
        // complement to install-on-host.sh's data-root check — even if an
        // operator bypasses install-on-host.sh and edits the systemd
        // unit directly, containersnapd itself refuses to silently produce
        // the cluster-breaking failure mode described in state_marker.rs.
        if self.is_drift_fenced() {
            return Err(Status::failed_precondition(
                "containersnap: startup self-fence raised — \
                 redb state inconsistent with last known marker. \
                 Existing pods continue; new Prepare RPCs are refused. \
                 Operator: verify containerd's meta.db is consistent \
                 with containersnap's --data-root, then set CONTAINERSNAP_ACK_DRIFT=1 \
                 and restart containersnapd. See /var/lib/containersnap/.state-marker.json \
                 for the divergence detail.",
            ));
        }

        // Disk-pressure pre-check. Refuse new Prepare ops when the
        // filesystem hosting our overlay root is below the configured
        // free-space threshold. This catches the most likely trigger of
        // the cross-store metadata drift (containerd's meta.db vs
        // containersnap's redb getting half-committed under ENOSPC). See
        // Better to fail fast with ResourceExhausted —
        // kubelet surfaces a clear retryable error — than to start work
        // that risks landing the cluster in drift.
        if let Err(e) =
            crate::disk_pressure::check(&self.inner.overlay_root, &self.inner.disk_pressure_cfg)
        {
            warn!("Prepare REFUSED: {}", e);
            self.inner.metrics.inc_prepare_disk_pressure_refused();
            return Err(Status::resource_exhausted(format!(
                "containersnap: refusing Prepare due to disk pressure: {}",
                e
            )));
        }

        let req = request.into_inner();
        let key = &req.key;
        let parent = &req.parent;
        let labels = req.labels.clone();

        let image_ref = labels.get(LABEL_IMAGE_REF).cloned().unwrap_or_default();
        let chain_id = labels.get(LABEL_SNAPSHOT_REF).cloned().unwrap_or_default();

        info!(
            "Prepare key={} parent={} chainID={} image={}",
            key, parent, chain_id, image_ref
        );

        // If we have a chain ID, check if it's already committed.
        if !chain_id.is_empty() {
            match self.inner.overlay.stat(&chain_id) {
                Ok(info) if info.kind == SnapshotKind::Committed => {
                    self.inner.metrics.inc_prepare_cache_hit();
                    info!("Prepare -> CACHE HIT {} (image={})", chain_id, image_ref);
                    return Err(Status::already_exists(format!(
                        "snapshot {} already exists",
                        chain_id
                    )));
                }
                _ => {}
            }

            // Try P2P adoption. The allow-list is a safety filter on image_ref,
            // but containerd 2.2+ doesn't always pass cri.image-ref as a label.
            // If image_ref is empty, still attempt adoption: the peer's chain
            // index is the authoritative membership gate — a chain only exists
            // there if we built it from an allowed pull in the first place.
            let try_p2p = if image_ref.is_empty() {
                true
            } else {
                self.should_optimize(&image_ref)
            };
            if try_p2p {
                self.inner.metrics.inc_p2p_attempt();
                info!(
                    "Prepare -> TRYING P2P for {} (image={})",
                    chain_id, image_ref
                );
                // Per-chain serialization. Acquire the chain's async
                // mutex, holding only the brief sync-mutex on the map
                // while looking it up. Different chains can adopt
                // concurrently on this node; same chain's repeated
                // Prepare calls (typically from kubelet retries) wait
                // in order.
                let chain_lock = {
                    let mut map = self
                        .inner
                        .adopt_locks
                        .lock()
                        .expect("adopt_locks mutex poisoned");
                    map.entry(chain_id.clone())
                        .or_insert_with(|| Arc::new(Mutex::new(())))
                        .clone()
                };
                let _lock = chain_lock.lock().await;
                match self
                    .try_adopt_from_peer(&chain_id, key, parent, labels.clone())
                    .await
                {
                    Ok(()) => {
                        self.inner.metrics.inc_prepare_p2p_adopted();
                        info!("Prepare -> P2P ADOPTED {} (image={})", chain_id, image_ref);
                        return Err(Status::already_exists(format!(
                            "snapshot {} already exists",
                            chain_id
                        )));
                    }
                    Err(e) => {
                        self.inner.metrics.inc_p2p_failed();
                        warn!("Prepare -> P2P FAILED for {}: {}", chain_id, e);
                        // Stampede arbitration: on cold start, N
                        // nodes hit Prepare() for the same chain
                        // simultaneously and all see empty find_peers.
                        // Without arbitration, all N pull from registry
                        // and unpack independently — the work containersnap
                        // is meant to eliminate. The wait_or_pull
                        // helper picks one HRW-designated puller via
                        // Pending advertisement; the rest wait briefly
                        // and adopt once Live appears.
                        match self
                            .wait_or_pull(&chain_id, key, parent, labels.clone(), &image_ref)
                            .await
                        {
                            WaitOrPullOutcome::Adopted => {
                                self.inner.metrics.inc_prepare_p2p_adopted();
                                info!(
                                    "Prepare -> P2P ADOPTED {} (via wait, image={})",
                                    chain_id, image_ref
                                );
                                return Err(Status::already_exists(format!(
                                    "snapshot {} already exists",
                                    chain_id
                                )));
                            }
                            WaitOrPullOutcome::PullAsDesignated
                            | WaitOrPullOutcome::PullAfterTimeout => {
                                // Fall through to delegate below.
                            }
                        }
                    }
                }
            }
        }

        // Default: delegate to overlay.
        match self.inner.overlay.prepare(key, parent, labels) {
            Ok((_, mounts)) => {
                self.inner.metrics.inc_prepare_delegated();
                info!("Prepare -> DELEGATE key={}", key);
                Ok(Response::new(proto::PrepareSnapshotResponse {
                    mounts: to_proto_mounts(&mounts),
                }))
            }
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("already exists") {
                    Err(Status::already_exists(msg))
                } else if msg.contains("does not exist") {
                    self.inner.metrics.inc_prepare_not_found();
                    Err(Status::not_found(msg))
                } else {
                    error!("Prepare -> ERROR key={}: {}", key, e);
                    Err(Status::internal(msg))
                }
            }
        }
    }

    async fn view(
        &self,
        request: Request<proto::ViewSnapshotRequest>,
    ) -> std::result::Result<Response<proto::ViewSnapshotResponse>, Status> {
        let req = request.into_inner();
        match self.inner.overlay.view(&req.key, &req.parent, req.labels) {
            Ok((_, mounts)) => Ok(Response::new(proto::ViewSnapshotResponse {
                mounts: to_proto_mounts(&mounts),
            })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    async fn mounts(
        &self,
        request: Request<proto::MountsRequest>,
    ) -> std::result::Result<Response<proto::MountsResponse>, Status> {
        let req = request.into_inner();
        match self.inner.overlay.mounts(&req.key) {
            Ok(mounts) => Ok(Response::new(proto::MountsResponse {
                mounts: to_proto_mounts(&mounts),
            })),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    async fn commit(
        &self,
        request: Request<proto::CommitSnapshotRequest>,
    ) -> std::result::Result<Response<()>, Status> {
        let req = request.into_inner();
        info!("Commit name={} key={}", req.name, req.key);
        match self.inner.overlay.commit(&req.name, &req.key, req.labels) {
            Ok(()) => {
                self.inner.metrics.inc_commit();
                // Notify the background builder that new data is available.
                // The builder runs in its own task — we don't block the Commit response.
                self.inner.build_notify.notify_one();
                Ok(Response::new(()))
            }
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    async fn remove(
        &self,
        request: Request<proto::RemoveSnapshotRequest>,
    ) -> std::result::Result<Response<()>, Status> {
        let req = request.into_inner();
        info!("Remove key={}", req.key);
        // Unmount erofs before removing the snapshot.
        self.cleanup_erofs_mount(&req.key);
        match self.inner.overlay.remove(&req.key) {
            Ok(()) => {
                self.inner.metrics.inc_remove();
                Ok(Response::new(()))
            }
            Err(e) => {
                if e.to_string().contains("does not exist") {
                    Err(Status::not_found(e.to_string()))
                } else {
                    Err(Status::internal(e.to_string()))
                }
            }
        }
    }

    async fn stat(
        &self,
        request: Request<proto::StatSnapshotRequest>,
    ) -> std::result::Result<Response<proto::StatSnapshotResponse>, Status> {
        let req = request.into_inner();
        match self.inner.overlay.stat(&req.key) {
            Ok(info) => Ok(Response::new(proto::StatSnapshotResponse {
                info: Some(to_proto_info(&info)),
            })),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    async fn update(
        &self,
        request: Request<proto::UpdateSnapshotRequest>,
    ) -> std::result::Result<Response<proto::UpdateSnapshotResponse>, Status> {
        let req = request.into_inner();
        let proto_info = req
            .info
            .ok_or_else(|| Status::invalid_argument("missing info"))?;

        let info = crate::overlay::SnapshotInfo {
            id: 0, // Not used for update.
            name: proto_info.name,
            parent: proto_info.parent,
            kind: SnapshotKind::Active, // Not used for update.
            labels: proto_info.labels,
            created_at: std::time::UNIX_EPOCH,
            updated_at: std::time::UNIX_EPOCH,
        };

        match self.inner.overlay.update(&info) {
            Ok(updated) => Ok(Response::new(proto::UpdateSnapshotResponse {
                info: Some(to_proto_info(&updated)),
            })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    type ListStream = tokio_stream::wrappers::ReceiverStream<
        std::result::Result<proto::ListSnapshotsResponse, Status>,
    >;

    async fn list(
        &self,
        _request: Request<proto::ListSnapshotsRequest>,
    ) -> std::result::Result<Response<Self::ListStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let overlay = self.inner.overlay.clone();

        tokio::task::spawn_blocking(move || {
            let mut batch = Vec::new();
            let _ = overlay.walk(|info| {
                batch.push(to_proto_info(&info));
                if batch.len() >= 100 {
                    let resp = proto::ListSnapshotsResponse {
                        info: std::mem::take(&mut batch),
                    };
                    let _ = tx.blocking_send(Ok(resp));
                }
                Ok(())
            });
            if !batch.is_empty() {
                let resp = proto::ListSnapshotsResponse { info: batch };
                let _ = tx.blocking_send(Ok(resp));
            }
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }

    async fn usage(
        &self,
        request: Request<proto::UsageRequest>,
    ) -> std::result::Result<Response<proto::UsageResponse>, Status> {
        let req = request.into_inner();
        match self.inner.overlay.usage(&req.key) {
            Ok((size, inodes)) => Ok(Response::new(proto::UsageResponse { size, inodes })),
            Err(e) => Err(Status::not_found(e.to_string())),
        }
    }

    async fn cleanup(
        &self,
        _request: Request<proto::CleanupRequest>,
    ) -> std::result::Result<Response<()>, Status> {
        self.inner
            .overlay
            .cleanup()
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Helpers for readability.
    const GB: u64 = 1024 * 1024 * 1024;

    #[test]
    fn coord_decision_single_claimant_always_skips() {
        // Below STAMPEDE_THRESHOLD (2) regardless of image size.
        // No one to coordinate WITH, so coordination is meaningless.
        assert_eq!(
            coordination_decision(1, Some(30 * GB)),
            CoordinationDecision::SkipSmallN
        );
        assert_eq!(
            coordination_decision(1, Some(u64::MAX)),
            CoordinationDecision::SkipSmallN
        );
        assert_eq!(
            coordination_decision(1, None),
            CoordinationDecision::SkipSmallN
        );
        assert_eq!(
            coordination_decision(0, Some(30 * GB)),
            CoordinationDecision::SkipSmallN
        );
    }

    #[test]
    fn coord_decision_small_image_few_claimants_skips() {
        // 3 GB × 7 claimants = 21 GB, well below 100 GB threshold.
        // Parallel registry pulls win wall-clock at this scale.
        assert_eq!(
            coordination_decision(7, Some(3 * GB)),
            CoordinationDecision::SkipSmallSize
        );
    }

    #[test]
    fn coord_decision_small_image_many_claimants_engages() {
        // 3 GB × 1000 = ~3 TB → far above the 100 GB threshold.
        // Registry would saturate; coordination is the right call.
        assert_eq!(
            coordination_decision(1000, Some(3 * GB)),
            CoordinationDecision::Engage
        );
    }

    #[test]
    fn coord_decision_large_image_few_claimants_engages() {
        // 30 GB × 7 = 210 GB → above threshold. Large-image regime
        // where unpack cost matters even at modest N.
        assert_eq!(
            coordination_decision(7, Some(30 * GB)),
            CoordinationDecision::Engage
        );
    }

    #[test]
    fn coord_decision_unknown_size_engages_by_default() {
        // Manifest fetch failed (private registry without creds,
        // network blip, etc.). Conservative behavior: coordinate.
        // Matches pre-arbitration behavior at N≥2 — no regression.
        assert_eq!(coordination_decision(2, None), CoordinationDecision::Engage);
        assert_eq!(
            coordination_decision(1000, None),
            CoordinationDecision::Engage
        );
    }

    #[test]
    fn coord_decision_at_boundary_threshold_engages() {
        // Aggregate exactly at COORDINATION_PAYOFF_BYTES → engage
        // (>= comparison). The skip branch is strictly <.
        let claimants = 10usize;
        let bytes = COORDINATION_PAYOFF_BYTES / claimants as u64;
        assert_eq!(
            coordination_decision(claimants, Some(bytes)),
            CoordinationDecision::Engage
        );
    }

    #[test]
    fn coord_decision_saturating_mul_no_overflow() {
        // Pathological huge values must not panic from overflow.
        // saturating_mul caps at u64::MAX; aggregate >> threshold
        // so we engage.
        assert_eq!(
            coordination_decision(1_000_000, Some(u64::MAX)),
            CoordinationDecision::Engage
        );
    }

    #[test]
    fn coord_decision_zero_bytes_treats_as_known_small() {
        // Zero-byte image (degenerate manifest, no layers) — known
        // size of 0, aggregate is 0, below threshold → skip via size.
        // Could argue for either behavior; we go with "skip" because
        // there's nothing to coordinate over.
        assert_eq!(
            coordination_decision(100, Some(0)),
            CoordinationDecision::SkipSmallSize
        );
    }

    // --- Disk-pressure pre-check integration ------------------------
    //
    // Verifies that the disk_pressure::check call wired at the top of
    // `prepare()` actually fires and the gRPC handler returns
    // ResourceExhausted (gRPC code 8). Without this end-to-end test,
    // a future refactor that quietly drops the check would compile
    // clean — only this test catches that class of regression.

    fn make_snapshotter(
        disk_cfg: crate::disk_pressure::DiskPressureConfig,
    ) -> (NvSnapshotter, tempfile::TempDir) {
        // Return the TempDir alongside so the caller's `_tmp` keeps it
        // alive for the test's lifetime — dropping it would unlink the
        // overlay state out from under the snapshotter.
        let tmp = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(tmp.path()).unwrap();
        let chain_index = ChainIndex::new(tmp.path().join("erofs"));
        let snap = NvSnapshotter::new(
            overlay,
            chain_index,
            Arc::new(crate::discovery::NoPeer),
            vec!["docker.io/".to_string()],
            tmp.path().to_path_buf(),
            tmp.path().to_path_buf(),
            9880,
            0, // bt_port: BT disabled in this test helper
            Metrics::new(),
            ErofsCache::new(),
            disk_cfg,
        );
        (snap, tmp)
    }

    #[tokio::test]
    async fn prepare_refuses_on_disk_pressure() {
        // Threshold set above any real disk → check ALWAYS fires.
        // Proves the wired-up pre-check returns ResourceExhausted
        // before doing any other Prepare work.
        let (snap, _tmp) = make_snapshotter(crate::disk_pressure::DiskPressureConfig {
            min_free_bytes: u64::MAX / 2, // unsatisfiable
            min_free_pct: 0.0,
        });
        let req = tonic::Request::new(proto::PrepareSnapshotRequest {
            snapshotter: "containersnap".to_string(),
            key: "test-key".to_string(),
            parent: "".to_string(),
            labels: Default::default(),
        });
        let resp = <NvSnapshotter as proto::snapshots_server::Snapshots>::prepare(&snap, req).await;
        match resp {
            Err(status) => {
                assert_eq!(
                    status.code(),
                    tonic::Code::ResourceExhausted,
                    "expected ResourceExhausted, got {:?}: {}",
                    status.code(),
                    status.message(),
                );
                assert!(
                    status.message().contains("disk pressure"),
                    "expected message to mention disk pressure, got: {}",
                    status.message()
                );
            }
            Ok(_) => panic!("expected Prepare to be refused under disk pressure"),
        }
        // Metric should have ticked exactly once.
        assert_eq!(
            snap.metrics().prepare_disk_pressure_refused_count(),
            1,
            "expected prepare_disk_pressure_refused counter to increment"
        );
    }

    // --- Startup self-fence integration -----------------
    //
    // Verifies that the drift fence raised on the snapshotter actually
    // short-circuits Prepare with FailedPrecondition (gRPC code 9)
    // BEFORE the disk-pressure check or any other Prepare work.
    // Mirrors the disk-pressure pattern above — without this an
    // accidental ordering change in prepare() would compile clean.

    #[tokio::test]
    async fn prepare_refuses_when_drift_fence_raised() {
        let (snap, _tmp) = make_snapshotter(crate::disk_pressure::DiskPressureConfig::default());
        snap.raise_drift_fence();
        assert!(snap.is_drift_fenced(), "fence should report raised");

        let req = tonic::Request::new(proto::PrepareSnapshotRequest {
            snapshotter: "containersnap".to_string(),
            key: "test-key".to_string(),
            parent: "".to_string(),
            labels: Default::default(),
        });
        let resp = <NvSnapshotter as proto::snapshots_server::Snapshots>::prepare(&snap, req).await;
        match resp {
            Err(status) => {
                assert_eq!(
                    status.code(),
                    tonic::Code::FailedPrecondition,
                    "expected FailedPrecondition, got {:?}: {}",
                    status.code(),
                    status.message(),
                );
                assert!(
                    status.message().contains("startup self-fence"),
                    "expected message to reference startup self-fence, got: {}",
                    status.message()
                );
                assert!(
                    status.message().contains("CONTAINERSNAP_ACK_DRIFT"),
                    "expected message to mention the operator escape hatch, got: {}",
                    status.message()
                );
            }
            Ok(_) => panic!("expected Prepare to be refused under raised drift fence"),
        }
        // Disk-pressure counter must NOT have ticked — we want to
        // assert the fence fires BEFORE the disk-pressure check, not
        // after. (If both checks fired we'd see this at 1.)
        assert_eq!(
            snap.metrics().prepare_disk_pressure_refused_count(),
            0,
            "drift fence must short-circuit before the disk-pressure check"
        );
    }

    #[tokio::test]
    async fn prepare_proceeds_when_drift_fence_clear() {
        // Default state: fence is clear. Prepare may fail for other
        // reasons (we pass an empty key) but MUST NOT fail with
        // FailedPrecondition from the fence path.
        let (snap, _tmp) = make_snapshotter(crate::disk_pressure::DiskPressureConfig::default());
        assert!(
            !snap.is_drift_fenced(),
            "fresh snapshotter should not be fenced"
        );

        let req = tonic::Request::new(proto::PrepareSnapshotRequest {
            snapshotter: "containersnap".to_string(),
            key: "test-key".to_string(),
            parent: "".to_string(),
            labels: Default::default(),
        });
        let resp = <NvSnapshotter as proto::snapshots_server::Snapshots>::prepare(&snap, req).await;
        if let Err(ref status) = resp {
            assert_ne!(
                status.code(),
                tonic::Code::FailedPrecondition,
                "Prepare should not return FailedPrecondition with the fence clear, got: {}",
                status.message()
            );
        }
    }

    #[tokio::test]
    async fn prepare_proceeds_when_disk_is_fine() {
        // Default thresholds — any real-world dev / CI environment
        // satisfies them. The Prepare may fail for other reasons (we
        // pass an empty key, etc.) but it MUST NOT fail with
        // ResourceExhausted from the disk-pressure path.
        let (snap, _tmp) = make_snapshotter(crate::disk_pressure::DiskPressureConfig::default());
        let req = tonic::Request::new(proto::PrepareSnapshotRequest {
            snapshotter: "containersnap".to_string(),
            key: "test-key".to_string(),
            parent: "".to_string(),
            labels: Default::default(),
        });
        let resp = <NvSnapshotter as proto::snapshots_server::Snapshots>::prepare(&snap, req).await;
        // Regardless of whether the Prepare itself succeeds, it must
        // not have failed with ResourceExhausted.
        if let Err(ref status) = resp {
            assert_ne!(
                status.code(),
                tonic::Code::ResourceExhausted,
                "Prepare should not return ResourceExhausted with default disk thresholds"
            );
        }
        assert_eq!(
            snap.metrics().prepare_disk_pressure_refused_count(),
            0,
            "expected counter to stay at 0 when disk is fine"
        );
    }
}
