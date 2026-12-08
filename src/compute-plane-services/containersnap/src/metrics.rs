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

//! Prometheus-format metrics for `/metrics` endpoint.
//!
//! Counters use `AtomicU64` (always-increasing). Gauges are computed
//! on-demand from the overlay + chain-index (cheap; same code as the
//! existing `/chains` handler). Histograms are
//! fixed-bucket atomic Prometheus histograms — minimal own-implementation
//! (no `prometheus` crate dep), enough to answer "where is time
//! actually being spent in this pull?" without bringing in the full
//! client library.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// --- Histogram bucket boundaries -------------------------------------
//
// DURATION_BUCKETS spans 5 ms → 600 s, covering everything from a
// fast in-cluster P2P transfer (~10 ms for a small chain) to a
// cold cold-cluster registry pull (~5 min for a large image). The
// log-spaced layout gives p50/p99 resolution where it matters.
//
// BYTES_BUCKETS spans 1 KiB → 10 GiB. Real-world chain sizes are
// usually MB-to-GB; the very small and very large ends just keep
// the boundaries honest at the extremes.

const DURATION_BUCKETS_SECONDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];

const BYTES_BUCKETS: &[f64] = &[
    1_024.0,          //   1 KiB
    10_240.0,         //  10 KiB
    102_400.0,        // 100 KiB
    1_048_576.0,      //   1 MiB
    10_485_760.0,     //  10 MiB
    104_857_600.0,    // 100 MiB
    1_073_741_824.0,  //   1 GiB
    10_737_418_240.0, //  10 GiB
];

/// A simple Prometheus histogram. Fixed bucket boundaries. All atomic.
///
/// Bucket counts are **cumulative** per Prometheus convention:
/// `bucket_counts[i]` is the number of observations with `value ≤ bucket_bounds[i]`.
/// An implicit `+Inf` bucket (== total count) is emitted by render() and
/// equals `count`.
///
/// `sum` stored in the same unit as `observe()` calls (seconds for
/// duration histograms, bytes for byte histograms). Stored as
/// nanoseconds (multiplied by 1e9) in a `u64` to avoid the awkwardness
/// of CAS-loops on atomic f64. Rendered back to seconds via /1e9.
pub struct Histogram {
    bucket_bounds: &'static [f64],
    bucket_counts: Vec<AtomicU64>,
    /// Sum, multiplied by 1e9 for sub-microsecond resolution on durations.
    /// For bytes histograms, we just store the bytes directly (the *1e9
    /// scaling is unnecessary but harmless — we /1e9 at render time).
    sum_scaled: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    pub fn new(bounds: &'static [f64]) -> Self {
        Self {
            bucket_bounds: bounds,
            // One slot per finite bucket boundary; +Inf is implicit (equals count).
            bucket_counts: (0..bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum_scaled: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    /// Observe a value. For duration histograms, pass seconds (e.g. 2.5
    /// for 2.5 s). For byte histograms, pass the byte count as f64.
    pub fn observe(&self, value: f64) {
        if value.is_nan() {
            return; // ignore garbage, never panic in instrumentation
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        // Scale by 1e9 so we can use u64 atomic add. Saturates at u64::MAX
        // which corresponds to ~584 years of seconds — well past anything
        // we care about.
        let scaled = (value * 1e9) as u64;
        self.sum_scaled.fetch_add(scaled, Ordering::Relaxed);
        for (i, &bound) in self.bucket_bounds.iter().enumerate() {
            if value <= bound {
                self.bucket_counts[i].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Append Prometheus histogram lines for this metric.
    pub fn render(&self, name: &str, help: &str, out: &mut String) {
        use std::fmt::Write;
        let _ = writeln!(out, "# HELP {} {}", name, help);
        let _ = writeln!(out, "# TYPE {} histogram", name);
        for (i, &bound) in self.bucket_bounds.iter().enumerate() {
            let count = self.bucket_counts[i].load(Ordering::Relaxed);
            // Render bound as canonical Prometheus le label.
            // Trim trailing zeros for readability (e.g. "0.05" not "0.050000").
            let _ = writeln!(
                out,
                "{}_bucket{{le=\"{}\"}} {}",
                name,
                format_le(bound),
                count
            );
        }
        let total = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{}_bucket{{le=\"+Inf\"}} {}", name, total);
        let sum_seconds = self.sum_scaled.load(Ordering::Relaxed) as f64 / 1e9;
        let _ = writeln!(out, "{}_sum {}", name, sum_seconds);
        let _ = writeln!(out, "{}_count {}", name, total);
    }
}

/// Convenience: a duration-scoped histogram with the standard bucket set.
pub fn new_duration_histogram() -> Histogram {
    Histogram::new(DURATION_BUCKETS_SECONDS)
}

/// Convenience: a byte-scoped histogram with the standard bucket set.
pub fn new_bytes_histogram() -> Histogram {
    Histogram::new(BYTES_BUCKETS)
}

fn format_le(v: f64) -> String {
    // Pretty-print without trailing zeros. {:.4} then strip.
    let s = format!("{:.4}", v);
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// All atomic counters live here. Gauges come from the overlay /
/// chain-index via `render()`. Histograms (durations + byte sizes)
/// live alongside the counters.
pub struct Metrics {
    // P2P adoption pipeline
    p2p_attempts: AtomicU64,
    p2p_adopted: AtomicU64,
    p2p_failed: AtomicU64,
    p2p_bytes_in: AtomicU64,
    p2p_checksum_mismatches: AtomicU64,

    // erofs lifecycle
    erofs_builds: AtomicU64,
    erofs_serves: AtomicU64,
    erofs_evictions: AtomicU64,

    // Snapshotter call counts (bucketed by outcome)
    prepare_cache_hit: AtomicU64,
    prepare_p2p_adopted: AtomicU64,
    prepare_delegated: AtomicU64,
    prepare_not_found: AtomicU64,
    /// Prepare ops refused at the disk-pressure pre-check. Operators should alert when this rises — it signals
    /// the cluster's about to run out of disk on this node and containersnap
    /// is fail-fasting to avoid producing cross-store drift.
    prepare_disk_pressure_refused: AtomicU64,
    commits_total: AtomicU64,
    removes_total: AtomicU64,

    // Self-healing
    reconcile_heals: AtomicU64,

    // Drift detection. reconcile_heals counts
    // total actions; the per-direction breakdown below tells the
    // operator WHICH way drift was happening — useful for diagnosing
    // root cause.
    //
    //   redb_only:  redb claimed a snapshot existed but the filesystem
    //               dir was gone (the "we crashed mid-Commit / mid-
    //               Remove" direction)
    //   fs_only:    filesystem dir existed but no redb entry (the "we
    //               were in the middle of creating it" direction)
    //   erofs_only: erofs file existed for a chain we have no
    //               committed snapshot for (orphan from a Remove that
    //               ran after we built the erofs but before redb agreed)
    drift_redb_only: AtomicU64,
    drift_fs_only: AtomicU64,
    drift_erofs_only: AtomicU64,

    // Startup self-fence. Bumped once per containersnapd boot
    // when the persistent state-marker check at
    // /var/lib/containersnap/.state-marker.json detects path drift (data_root
    // changed while redb went empty) or count drift (redb wiped
    // out-of-band). When this counter is > 0, Prepare RPCs return
    // FailedPrecondition until the operator acknowledges via
    // CONTAINERSNAP_ACK_DRIFT=1 and restarts. Operators should alert when
    // this is > 0 — the node is in degraded mode and pods can't extract
    // images through containersnap until reconciled.
    startup_drift_detected: AtomicU64,

    // Stampede prevention. Counts how often we acted as a puller
    // (advertise_pending), refreshed via heartbeat, and waited for an
    // active Pending peer to commit. Together with the existing
    // prepare_p2p_adopted / prepare_delegated counters these tell the
    // operator how the wait-or-pull arbitration is performing.
    pending_advertise_initial: AtomicU64,
    pending_heartbeat_refresh: AtomicU64,
    pending_small_n_skipped: AtomicU64,
    /// Coordination skipped because the cluster-aggregate work
    /// (N × image_size) didn't justify the wait+P2P overhead. Hot
    /// path for small images; bench tool for tuning
    /// COORDINATION_PAYOFF_BYTES.
    coordination_skipped_size: AtomicU64,
    /// Coordination engaged because the aggregate work crossed the
    /// payoff threshold. Counterpart of the above; together they
    /// describe what the size-aware decision is actually doing.
    coordination_engaged_size: AtomicU64,
    wait_for_pending_started: AtomicU64,
    wait_for_pending_adopted: AtomicU64,
    wait_for_pending_timed_out: AtomicU64,
    wait_for_pending_puller_died: AtomicU64,

    // Mesh discovery — only nonzero when --db-backend=mesh is selected.
    // Counters are sticky across the process lifetime; absence of motion
    // is itself a useful diagnostic ("are we gossiping at all?").
    mesh_gossip_ticks: AtomicU64,
    mesh_gossip_errors: AtomicU64,
    mesh_sync_rpc_in: AtomicU64,
    mesh_advertise_rpc_in: AtomicU64,
    mesh_lookup_rpc_in: AtomicU64,
    mesh_advertise_rpc_out: AtomicU64,
    mesh_lookup_rpc_out: AtomicU64,
    mesh_marked_dead: AtomicU64,
    mesh_evicted: AtomicU64,
    mesh_gossip_restarts: AtomicU64,

    // Mesh gauges. Periodic samples written by the gossip tick. Frozen
    // (not zeroed) when the gossip loop isn't running, so the last
    // known state is still visible after a configuration change.
    mesh_members_alive: AtomicU64,
    mesh_members_suspect: AtomicU64,
    mesh_members_dead: AtomicU64,
    mesh_advertisement_chains: AtomicU64,
    mesh_advertisement_entries: AtomicU64,
    mesh_membership_epoch: AtomicU64,

    // --- Histograms ---
    //
    // These tell us "where is the time going?" — they're what makes
    // bench data interpretable. Without them, we know the cluster-
    // aggregate outcome but not whether dissemination is efficient.
    //
    // Naming convention: `containersnap_<thing>_seconds` for durations,
    // `containersnap_<thing>_bytes` for sizes. Prometheus histogram text
    // format with cumulative buckets + _sum + _count.
    /// Time spent by a follower waiting for the elected puller to
    /// commit a chain (from "I joined wait_for_pending" to "puller
    /// committed, I can adopt"). Long tail here = puller is slow
    /// for some chains, or coordination overhead is excessive.
    wait_for_pending_seconds: Histogram,

    /// End-to-end time for one P2P adoption: from "decided to adopt
    /// from peer" to "erofs file fetched + mounted + chain committed
    /// to redb". Includes HTTP transfer + erofs mount + commit.
    /// Compare to the bytes histogram below for an effective transfer-
    /// rate distribution.
    p2p_adopt_seconds: Histogram,

    /// Size in bytes of P2P adoptions. Pair with p2p_adopt_seconds
    /// to compute effective transfer bandwidth distribution.
    p2p_adopt_bytes: Histogram,

    /// Time to build one erofs image from a committed overlay snapshot
    /// (`mkfs.erofs` exec, in this version). Captures puller-side
    /// build cost. p99 here is the dominant "what's slow about being
    /// the puller" signal.
    erofs_build_seconds: Histogram,

    /// HTTP server: time spent serving one /erofs/* response. Long
    /// tail = bandwidth contention, slow consumer, or server-side
    /// CPU contention.
    http_serve_seconds: Histogram,

    /// HTTP server: bytes served per /erofs/* response. Pair with
    /// http_serve_seconds for the puller-side effective send rate.
    http_serve_bytes: Histogram,

    /// CRI-O mode: pulls the trigger saw, by [`CrioLookup`] result.
    crio_lookups: [AtomicU64; 5],

    /// CRI-O mode: 1 when the running CRI-O has loaded our store.
    crio_store_loaded: AtomicU64,

    /// Layers left without an erofs image by the last build pass, by what
    /// stopped them ([`BuildStop`]).
    erofs_builds_deferred: [AtomicU64; 2],

    /// erofs images deleted because no layer on the node uses them any more.
    erofs_removed: AtomicU64,
}

/// Why the erofs builder skipped a layer (label `reason` of
/// `containersnap_erofs_builds_deferred`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildStop {
    /// Building would leave less free disk than the floor.
    DiskFloor = 0,
    /// Building would take the erofs directory over its cap.
    Cap = 1,
}

impl BuildStop {
    const LABELS: [&'static str; 2] = ["disk_floor", "cap"];
}

/// What the pull trigger did for one CRI-O pull (label `result` of
/// `containersnap_crio_lookups_total`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrioLookup {
    /// Layers published from erofs images already on this node.
    Local = 0,
    /// Layers published after downloading erofs images from peers.
    Peer = 1,
    /// No peer has the image: CRI-O pulls every layer from the registry.
    Miss = 2,
    /// Lookup, download, verification or mount failed (or timed out):
    /// CRI-O pulls the layers we did not publish from the registry.
    Error = 3,
    /// The running CRI-O has not loaded our store (it does at its next
    /// start): nothing published, CRI-O pulls from the registry.
    Inactive = 4,
}

impl CrioLookup {
    const LABELS: [&'static str; 5] = ["local", "peer", "miss", "error", "inactive"];
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            // All counters / gauges default to AtomicU64::new(0).
            p2p_attempts: AtomicU64::new(0),
            p2p_adopted: AtomicU64::new(0),
            p2p_failed: AtomicU64::new(0),
            p2p_bytes_in: AtomicU64::new(0),
            p2p_checksum_mismatches: AtomicU64::new(0),
            erofs_builds: AtomicU64::new(0),
            erofs_serves: AtomicU64::new(0),
            erofs_evictions: AtomicU64::new(0),
            prepare_cache_hit: AtomicU64::new(0),
            prepare_p2p_adopted: AtomicU64::new(0),
            prepare_delegated: AtomicU64::new(0),
            prepare_not_found: AtomicU64::new(0),
            prepare_disk_pressure_refused: AtomicU64::new(0),
            commits_total: AtomicU64::new(0),
            removes_total: AtomicU64::new(0),
            reconcile_heals: AtomicU64::new(0),
            drift_redb_only: AtomicU64::new(0),
            drift_fs_only: AtomicU64::new(0),
            drift_erofs_only: AtomicU64::new(0),
            startup_drift_detected: AtomicU64::new(0),
            pending_advertise_initial: AtomicU64::new(0),
            pending_heartbeat_refresh: AtomicU64::new(0),
            pending_small_n_skipped: AtomicU64::new(0),
            coordination_skipped_size: AtomicU64::new(0),
            coordination_engaged_size: AtomicU64::new(0),
            wait_for_pending_started: AtomicU64::new(0),
            wait_for_pending_adopted: AtomicU64::new(0),
            wait_for_pending_timed_out: AtomicU64::new(0),
            wait_for_pending_puller_died: AtomicU64::new(0),
            mesh_gossip_ticks: AtomicU64::new(0),
            mesh_gossip_errors: AtomicU64::new(0),
            mesh_sync_rpc_in: AtomicU64::new(0),
            mesh_advertise_rpc_in: AtomicU64::new(0),
            mesh_lookup_rpc_in: AtomicU64::new(0),
            mesh_advertise_rpc_out: AtomicU64::new(0),
            mesh_lookup_rpc_out: AtomicU64::new(0),
            mesh_marked_dead: AtomicU64::new(0),
            mesh_evicted: AtomicU64::new(0),
            mesh_gossip_restarts: AtomicU64::new(0),
            mesh_members_alive: AtomicU64::new(0),
            mesh_members_suspect: AtomicU64::new(0),
            mesh_members_dead: AtomicU64::new(0),
            mesh_advertisement_chains: AtomicU64::new(0),
            mesh_advertisement_entries: AtomicU64::new(0),
            mesh_membership_epoch: AtomicU64::new(0),

            // Histograms with appropriate bucket sets.
            wait_for_pending_seconds: new_duration_histogram(),
            p2p_adopt_seconds: new_duration_histogram(),
            p2p_adopt_bytes: new_bytes_histogram(),
            erofs_build_seconds: new_duration_histogram(),
            http_serve_seconds: new_duration_histogram(),
            http_serve_bytes: new_bytes_histogram(),
            crio_lookups: Default::default(),
            crio_store_loaded: AtomicU64::new(0),
            erofs_builds_deferred: Default::default(),
            erofs_removed: AtomicU64::new(0),
        })
    }

    pub fn set_crio_store_loaded(&self, loaded: bool) {
        self.crio_store_loaded
            .store(loaded as u64, Ordering::Relaxed);
    }

    /// Layers left unbuilt by the last build pass: `stop` says why, `None`
    /// means no layer was skipped.
    pub fn set_erofs_builds_deferred(&self, stop: Option<BuildStop>, layers: u64) {
        for (i, g) in self.erofs_builds_deferred.iter().enumerate() {
            let v = if stop.map(|s| s as usize) == Some(i) {
                layers
            } else {
                0
            };
            g.store(v, Ordering::Relaxed);
        }
    }

    pub fn add_erofs_removed(&self, n: u64) {
        self.erofs_removed.fetch_add(n, Ordering::Relaxed);
    }

    pub fn inc_crio_lookup(&self, result: CrioLookup) {
        self.crio_lookups[result as usize].fetch_add(1, Ordering::Relaxed);
    }

    // --- counter increments ---

    pub fn inc_p2p_attempt(&self) {
        self.p2p_attempts.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_p2p_adopted(&self, bytes: u64) {
        self.p2p_adopted.fetch_add(1, Ordering::Relaxed);
        self.p2p_bytes_in.fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn inc_p2p_failed(&self) {
        self.p2p_failed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_p2p_checksum_mismatch(&self) {
        self.p2p_checksum_mismatches.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_erofs_build(&self) {
        self.erofs_builds.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_erofs_serve(&self) {
        self.erofs_serves.fetch_add(1, Ordering::Relaxed);
    }
    pub fn add_erofs_evictions(&self, n: u64) {
        if n > 0 {
            self.erofs_evictions.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub fn inc_prepare_cache_hit(&self) {
        self.prepare_cache_hit.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_prepare_p2p_adopted(&self) {
        self.prepare_p2p_adopted.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_prepare_delegated(&self) {
        self.prepare_delegated.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_prepare_not_found(&self) {
        self.prepare_not_found.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_prepare_disk_pressure_refused(&self) {
        self.prepare_disk_pressure_refused
            .fetch_add(1, Ordering::Relaxed);
    }
    /// Read-only accessor for the disk-pressure refused counter.
    /// Used by tests to verify the wired-up pre-check actually fired.
    #[allow(dead_code)] // used in #[cfg(test)] modules only; bin target sees as dead
    pub fn prepare_disk_pressure_refused_count(&self) -> u64 {
        self.prepare_disk_pressure_refused.load(Ordering::Relaxed)
    }

    /// Bumped once per containersnapd boot when the state marker check
    /// detects drift. Snapshot of the counter exposed for tests +
    /// future operator alerting.
    pub fn inc_startup_drift_detected(&self) {
        self.startup_drift_detected.fetch_add(1, Ordering::Relaxed);
    }

    #[allow(dead_code)] // accessor for future operator-alerting integration + tests
    pub fn startup_drift_detected_count(&self) -> u64 {
        self.startup_drift_detected.load(Ordering::Relaxed)
    }

    // --- Histogram observe methods ---

    pub fn observe_wait_for_pending_seconds(&self, seconds: f64) {
        self.wait_for_pending_seconds.observe(seconds);
    }
    pub fn observe_p2p_adopt(&self, seconds: f64, bytes: u64) {
        self.p2p_adopt_seconds.observe(seconds);
        self.p2p_adopt_bytes.observe(bytes as f64);
    }
    pub fn observe_erofs_build_seconds(&self, seconds: f64) {
        self.erofs_build_seconds.observe(seconds);
    }
    pub fn observe_http_serve(&self, seconds: f64, bytes: u64) {
        self.http_serve_seconds.observe(seconds);
        self.http_serve_bytes.observe(bytes as f64);
    }
    pub fn inc_commit(&self) {
        self.commits_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_remove(&self) {
        self.removes_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_reconcile_heals(&self, n: u64) {
        if n > 0 {
            self.reconcile_heals.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Record per-direction drift counts from a reconcile pass. Each
    /// call adds to the cumulative counters. `redb_only` / `fs_only` /
    /// `erofs_only` correspond directly to the three fields of
    /// `overlay::ReconcileReport`. Use this in addition to (not
    /// instead of) `add_reconcile_heals` — the labeled counters tell
    /// the operator which direction drift was; the total tells them
    /// how much work the self-heal did.
    pub fn record_drift(&self, redb_only: u64, fs_only: u64, erofs_only: u64) {
        if redb_only > 0 {
            self.drift_redb_only.fetch_add(redb_only, Ordering::Relaxed);
        }
        if fs_only > 0 {
            self.drift_fs_only.fetch_add(fs_only, Ordering::Relaxed);
        }
        if erofs_only > 0 {
            self.drift_erofs_only
                .fetch_add(erofs_only, Ordering::Relaxed);
        }
    }

    pub fn inc_pending_advertise_initial(&self) {
        self.pending_advertise_initial
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_pending_heartbeat_refresh(&self) {
        self.pending_heartbeat_refresh
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_pending_small_n_skipped(&self) {
        self.pending_small_n_skipped.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_coordination_skipped_size(&self) {
        self.coordination_skipped_size
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_coordination_engaged_size(&self) {
        self.coordination_engaged_size
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_wait_for_pending_started(&self) {
        self.wait_for_pending_started
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_wait_for_pending_adopted(&self) {
        self.wait_for_pending_adopted
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_wait_for_pending_timed_out(&self) {
        self.wait_for_pending_timed_out
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_wait_for_pending_puller_died(&self) {
        self.wait_for_pending_puller_died
            .fetch_add(1, Ordering::Relaxed);
    }

    // --- mesh ---
    pub fn inc_mesh_gossip_tick(&self) {
        self.mesh_gossip_ticks.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_gossip_error(&self) {
        self.mesh_gossip_errors.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_sync_rpc_in(&self) {
        self.mesh_sync_rpc_in.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_advertise_rpc_in(&self) {
        self.mesh_advertise_rpc_in.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_lookup_rpc_in(&self) {
        self.mesh_lookup_rpc_in.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_advertise_rpc_out(&self) {
        self.mesh_advertise_rpc_out.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_mesh_lookup_rpc_out(&self) {
        self.mesh_lookup_rpc_out.fetch_add(1, Ordering::Relaxed);
    }
    pub fn add_mesh_marked_dead(&self, n: u64) {
        if n > 0 {
            self.mesh_marked_dead.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn add_mesh_evicted(&self, n: u64) {
        if n > 0 {
            self.mesh_evicted.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub fn inc_mesh_gossip_restart(&self) {
        self.mesh_gossip_restarts.fetch_add(1, Ordering::Relaxed);
    }

    /// Set all six mesh gauges in one call. Called once per gossip
    /// tick from the membership-aware loop; cheap (six relaxed
    /// atomic stores). No cross-field atomicity is needed — a
    /// scraper reading mid-update at worst sees the previous values
    /// for some fields and the new ones for others, which is fine
    /// for a Prometheus gauge.
    pub fn set_mesh_gauges(
        &self,
        alive: u64,
        suspect: u64,
        dead: u64,
        ad_chains: u64,
        ad_entries: u64,
        epoch: u64,
    ) {
        self.mesh_members_alive.store(alive, Ordering::Relaxed);
        self.mesh_members_suspect.store(suspect, Ordering::Relaxed);
        self.mesh_members_dead.store(dead, Ordering::Relaxed);
        self.mesh_advertisement_chains
            .store(ad_chains, Ordering::Relaxed);
        self.mesh_advertisement_entries
            .store(ad_entries, Ordering::Relaxed);
        self.mesh_membership_epoch.store(epoch, Ordering::Relaxed);
    }

    // --- snapshot for rendering ---

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            p2p_attempts: self.p2p_attempts.load(Ordering::Relaxed),
            p2p_adopted: self.p2p_adopted.load(Ordering::Relaxed),
            p2p_failed: self.p2p_failed.load(Ordering::Relaxed),
            p2p_bytes_in: self.p2p_bytes_in.load(Ordering::Relaxed),
            p2p_checksum_mismatches: self.p2p_checksum_mismatches.load(Ordering::Relaxed),
            erofs_builds: self.erofs_builds.load(Ordering::Relaxed),
            erofs_serves: self.erofs_serves.load(Ordering::Relaxed),
            erofs_evictions: self.erofs_evictions.load(Ordering::Relaxed),
            prepare_cache_hit: self.prepare_cache_hit.load(Ordering::Relaxed),
            prepare_p2p_adopted: self.prepare_p2p_adopted.load(Ordering::Relaxed),
            prepare_delegated: self.prepare_delegated.load(Ordering::Relaxed),
            prepare_not_found: self.prepare_not_found.load(Ordering::Relaxed),
            prepare_disk_pressure_refused: self
                .prepare_disk_pressure_refused
                .load(Ordering::Relaxed),
            commits_total: self.commits_total.load(Ordering::Relaxed),
            removes_total: self.removes_total.load(Ordering::Relaxed),
            reconcile_heals: self.reconcile_heals.load(Ordering::Relaxed),
            drift_redb_only: self.drift_redb_only.load(Ordering::Relaxed),
            drift_fs_only: self.drift_fs_only.load(Ordering::Relaxed),
            drift_erofs_only: self.drift_erofs_only.load(Ordering::Relaxed),
            startup_drift_detected: self.startup_drift_detected.load(Ordering::Relaxed),
            pending_advertise_initial: self.pending_advertise_initial.load(Ordering::Relaxed),
            pending_heartbeat_refresh: self.pending_heartbeat_refresh.load(Ordering::Relaxed),
            pending_small_n_skipped: self.pending_small_n_skipped.load(Ordering::Relaxed),
            coordination_skipped_size: self.coordination_skipped_size.load(Ordering::Relaxed),
            coordination_engaged_size: self.coordination_engaged_size.load(Ordering::Relaxed),
            wait_for_pending_started: self.wait_for_pending_started.load(Ordering::Relaxed),
            wait_for_pending_adopted: self.wait_for_pending_adopted.load(Ordering::Relaxed),
            wait_for_pending_timed_out: self.wait_for_pending_timed_out.load(Ordering::Relaxed),
            wait_for_pending_puller_died: self.wait_for_pending_puller_died.load(Ordering::Relaxed),
            mesh_gossip_ticks: self.mesh_gossip_ticks.load(Ordering::Relaxed),
            mesh_gossip_errors: self.mesh_gossip_errors.load(Ordering::Relaxed),
            mesh_sync_rpc_in: self.mesh_sync_rpc_in.load(Ordering::Relaxed),
            mesh_advertise_rpc_in: self.mesh_advertise_rpc_in.load(Ordering::Relaxed),
            mesh_lookup_rpc_in: self.mesh_lookup_rpc_in.load(Ordering::Relaxed),
            mesh_advertise_rpc_out: self.mesh_advertise_rpc_out.load(Ordering::Relaxed),
            mesh_lookup_rpc_out: self.mesh_lookup_rpc_out.load(Ordering::Relaxed),
            mesh_marked_dead: self.mesh_marked_dead.load(Ordering::Relaxed),
            mesh_evicted: self.mesh_evicted.load(Ordering::Relaxed),
            mesh_gossip_restarts: self.mesh_gossip_restarts.load(Ordering::Relaxed),
            mesh_members_alive: self.mesh_members_alive.load(Ordering::Relaxed),
            mesh_members_suspect: self.mesh_members_suspect.load(Ordering::Relaxed),
            mesh_members_dead: self.mesh_members_dead.load(Ordering::Relaxed),
            mesh_advertisement_chains: self.mesh_advertisement_chains.load(Ordering::Relaxed),
            mesh_advertisement_entries: self.mesh_advertisement_entries.load(Ordering::Relaxed),
            mesh_membership_epoch: self.mesh_membership_epoch.load(Ordering::Relaxed),
        }
    }

    /// Render Prometheus exposition format. `gauges` carries the
    /// current snapshot/erofs counts the caller computed (we don't hold
    /// references to overlay / chain-index from here).
    pub fn render(&self, gauges: &Gauges) -> String {
        let s = self.snapshot();
        let mut out = String::with_capacity(2048);

        // Counters
        line(
            &mut out,
            "containersnap_p2p_attempts_total",
            "counter",
            "Total P2P adoption attempts.",
            s.p2p_attempts,
        );
        line(
            &mut out,
            "containersnap_p2p_adopted_total",
            "counter",
            "Total successful P2P adoptions.",
            s.p2p_adopted,
        );
        line(
            &mut out,
            "containersnap_p2p_failed_total",
            "counter",
            "Total P2P attempts that fell through to registry.",
            s.p2p_failed,
        );
        line(
            &mut out,
            "containersnap_p2p_bytes_in_total",
            "counter",
            "Total bytes downloaded from peers.",
            s.p2p_bytes_in,
        );
        line(
            &mut out,
            "containersnap_p2p_checksum_mismatches_total",
            "counter",
            "Total downloads rejected due to sha256 mismatch — security signal.",
            s.p2p_checksum_mismatches,
        );
        line(
            &mut out,
            "containersnap_erofs_builds_total",
            "counter",
            "Total erofs images built (this process lifetime).",
            s.erofs_builds,
        );
        line(
            &mut out,
            "containersnap_erofs_serves_total",
            "counter",
            "Total /erofs/* HTTP responses sent.",
            s.erofs_serves,
        );
        line(
            &mut out,
            "containersnap_erofs_evictions_total",
            "counter",
            "Total erofs files evicted by LRU cache cap.",
            s.erofs_evictions,
        );
        line(
            &mut out,
            "containersnap_prepare_cache_hit_total",
            "counter",
            "Prepare calls that returned AlreadyExists from local DB.",
            s.prepare_cache_hit,
        );
        line(
            &mut out,
            "containersnap_prepare_p2p_adopted_total",
            "counter",
            "Prepare calls that adopted from a peer.",
            s.prepare_p2p_adopted,
        );
        line(
            &mut out,
            "containersnap_prepare_delegated_total",
            "counter",
            "Prepare calls that fell through to overlay delegate.",
            s.prepare_delegated,
        );
        line(
            &mut out,
            "containersnap_prepare_not_found_total",
            "counter",
            "Prepare calls that returned NotFound (e.g. unknown parent chain).",
            s.prepare_not_found,
        );
        line(
            &mut out,
            "containersnap_prepare_disk_pressure_refused_total",
            "counter",
            "Prepare calls refused at the disk-pressure pre-check (free \
             space below threshold). Defence against the metadata-drift \
             class. Sustained > 0 means the node is about to \
             ENOSPC; operator should alert.",
            s.prepare_disk_pressure_refused,
        );
        line(
            &mut out,
            "containersnap_drift_redb_only_total",
            "counter",
            "Drift detected by reconcile: snapshots that existed in redb \
             but had no filesystem dir. Signal of interrupted Remove or \
             OOM-killed Commit.",
            s.drift_redb_only,
        );
        line(
            &mut out,
            "containersnap_drift_fs_only_total",
            "counter",
            "Drift detected by reconcile: filesystem dirs that existed \
             without a matching redb entry. Signal of interrupted Prepare \
             or crash mid-create.",
            s.drift_fs_only,
        );
        line(
            &mut out,
            "containersnap_drift_erofs_only_total",
            "counter",
            "Drift detected by reconcile: erofs cache files with no \
             matching committed chain in redb. Orphan from a Remove \
             that completed after the erofs was built.",
            s.drift_erofs_only,
        );
        line(
            &mut out,
            "containersnap_startup_drift_detected_total",
            "counter",
            "Startup self-fence: bumped once per containersnapd \
             boot when the persistent state marker disagrees with the \
             current redb — e.g. data_root changed silently or redb \
             was wiped out-of-band. While > 0, Prepare RPCs are \
             refused with FailedPrecondition until the operator \
             acknowledges via CONTAINERSNAP_ACK_DRIFT=1 and restarts. Alert \
             when this is > 0.",
            s.startup_drift_detected,
        );
        line(
            &mut out,
            "containersnap_commits_total",
            "counter",
            "Total Commit RPCs handled.",
            s.commits_total,
        );
        line(
            &mut out,
            "containersnap_removes_total",
            "counter",
            "Total Remove RPCs handled.",
            s.removes_total,
        );
        line(
            &mut out,
            "containersnap_reconcile_heals_total",
            "counter",
            "Total self-heal actions taken (orphan redb/dir/erofs/sidecar removals).",
            s.reconcile_heals,
        );

        // Pending-advertisement / wait-or-pull arbitration counters.
        line(
            &mut out,
            "containersnap_pending_advertise_initial_total",
            "counter",
            "Times this node became the HRW-designated puller and claimed a Pending advertisement at the start of a fetch.",
            s.pending_advertise_initial,
        );
        line(
            &mut out,
            "containersnap_pending_heartbeat_refresh_total",
            "counter",
            "Pending-advertisement heartbeat refreshes sent — keeps the cluster-visible 'I'm pulling' marker alive while the pull is in progress.",
            s.pending_heartbeat_refresh,
        );
        line(
            &mut out,
            "containersnap_pending_small_n_skipped_total",
            "counter",
            "Times the wait-or-pull arbitration was skipped because concurrent claimants were below STAMPEDE_THRESHOLD — small-N fast path, every claimant pulls in parallel.",
            s.pending_small_n_skipped,
        );
        line(
            &mut out,
            "containersnap_coordination_skipped_size_total",
            "counter",
            "Times coordination was skipped because (N claimants × image bytes) was below COORDINATION_PAYOFF_BYTES — small image / small N regime where parallel pulls win wall-clock.",
            s.coordination_skipped_size,
        );
        line(
            &mut out,
            "containersnap_coordination_engaged_size_total",
            "counter",
            "Times coordination engaged because the cluster-aggregate work crossed COORDINATION_PAYOFF_BYTES — large image or high N regime where coordination pays back.",
            s.coordination_engaged_size,
        );
        line(
            &mut out,
            "containersnap_wait_for_pending_started_total",
            "counter",
            "Times this node entered the wait-for-Live loop because another peer holds the Pending slot for a chain.",
            s.wait_for_pending_started,
        );
        line(
            &mut out,
            "containersnap_wait_for_pending_adopted_total",
            "counter",
            "Wait-for-Live loops that successfully adopted after the puller's Pending → Live promotion.",
            s.wait_for_pending_adopted,
        );
        line(
            &mut out,
            "containersnap_wait_for_pending_timed_out_total",
            "counter",
            "Wait-for-Live loops that hit the absolute backstop without seeing Live — fell through to registry. Sustained motion indicates a wedged puller.",
            s.wait_for_pending_timed_out,
        );
        line(
            &mut out,
            "containersnap_wait_for_pending_puller_died_total",
            "counter",
            "Wait-for-Live loops that exited early because the Pending marker disappeared (puller crashed or never claimed).",
            s.wait_for_pending_puller_died,
        );

        // Mesh discovery counters. All zero when --db-backend != mesh.
        line(
            &mut out,
            "containersnap_mesh_gossip_ticks_total",
            "counter",
            "Mesh: gossip ticks attempted (one per gossip interval).",
            s.mesh_gossip_ticks,
        );
        line(
            &mut out,
            "containersnap_mesh_gossip_errors_total",
            "counter",
            "Mesh: gossip ticks that failed (no peer / dial / RPC error).",
            s.mesh_gossip_errors,
        );
        line(
            &mut out,
            "containersnap_mesh_sync_rpc_in_total",
            "counter",
            "Mesh: inbound Sync RPCs handled.",
            s.mesh_sync_rpc_in,
        );
        line(
            &mut out,
            "containersnap_mesh_advertise_rpc_in_total",
            "counter",
            "Mesh: inbound Advertise RPCs handled.",
            s.mesh_advertise_rpc_in,
        );
        line(
            &mut out,
            "containersnap_mesh_lookup_rpc_in_total",
            "counter",
            "Mesh: inbound Lookup RPCs handled.",
            s.mesh_lookup_rpc_in,
        );
        line(
            &mut out,
            "containersnap_mesh_advertise_rpc_out_total",
            "counter",
            "Mesh: outbound Advertise RPCs dispatched (k per register_chain).",
            s.mesh_advertise_rpc_out,
        );
        line(
            &mut out,
            "containersnap_mesh_lookup_rpc_out_total",
            "counter",
            "Mesh: outbound Lookup RPCs dispatched (k per find_peers).",
            s.mesh_lookup_rpc_out,
        );
        line(
            &mut out,
            "containersnap_mesh_marked_dead_total",
            "counter",
            "Mesh: members promoted Alive/Suspect → Dead via stale-eviction sweep.",
            s.mesh_marked_dead,
        );
        line(
            &mut out,
            "containersnap_mesh_evicted_total",
            "counter",
            "Mesh: Dead members removed from the table after DEFAULT_EVICT_AFTER.",
            s.mesh_evicted,
        );
        line(
            &mut out,
            "containersnap_mesh_gossip_restarts_total",
            "counter",
            "Mesh: gossip loop restarted by the supervisor (panic recovery). Sustained motion indicates a crash loop.",
            s.mesh_gossip_restarts,
        );

        // Gauges
        line(
            &mut out,
            "containersnap_snapshots_active",
            "gauge",
            "Active snapshots in containersnapd's redb.",
            gauges.snapshots_active,
        );
        line(
            &mut out,
            "containersnap_snapshots_committed",
            "gauge",
            "Committed snapshots in containersnapd's redb.",
            gauges.snapshots_committed,
        );
        line(
            &mut out,
            "containersnap_chain_index_entries",
            "gauge",
            "Chain-index entries (one per committed chain ID).",
            gauges.chain_index_entries,
        );
        line(
            &mut out,
            "containersnap_erofs_files",
            "gauge",
            "Number of .erofs files on disk.",
            gauges.erofs_files,
        );
        line(
            &mut out,
            "containersnap_erofs_bytes",
            "gauge",
            "Total bytes of .erofs files on disk.",
            gauges.erofs_bytes,
        );
        line(
            &mut out,
            "containersnap_containerd_switch_pending",
            "gauge",
            "1 while containerd has not yet started with containersnap since install; it switches at its next start (reboot, upgrade).",
            gauges.containerd_switch_pending,
        );
        line(
            &mut out,
            "containersnap_containerd_revert_pending",
            "gauge",
            "1 while a revert waits for containerd's next start to drop containersnap.",
            gauges.containerd_revert_pending,
        );

        // Mesh gauges. Frozen at zero until the gossip loop runs;
        // last-known values are preserved across a mesh shutdown.
        line(
            &mut out,
            "containersnap_mesh_members_alive",
            "gauge",
            "Mesh: members in Alive state (current view, ≤1s stale).",
            s.mesh_members_alive,
        );
        line(
            &mut out,
            "containersnap_mesh_members_suspect",
            "gauge",
            "Mesh: members in Suspect state — failure detection limbo.",
            s.mesh_members_suspect,
        );
        line(
            &mut out,
            "containersnap_mesh_members_dead",
            "gauge",
            "Mesh: members marked Dead — excluded from HRW.",
            s.mesh_members_dead,
        );
        line(
            &mut out,
            "containersnap_mesh_advertisement_chains",
            "gauge",
            "Mesh: distinct chain_ids with at least one live advertisement on this node.",
            s.mesh_advertisement_chains,
        );
        line(
            &mut out,
            "containersnap_mesh_advertisement_entries",
            "gauge",
            "Mesh: total (chain_id, advertiser) advertisement entries on this node.",
            s.mesh_advertisement_entries,
        );
        line(
            &mut out,
            "containersnap_mesh_membership_epoch",
            "gauge",
            "Mesh: local membership-table epoch, bumped on any mutation.",
            s.mesh_membership_epoch,
        );

        // --- Histograms ---
        // These tell us where time is going inside the dissemination
        // pipeline. Without them, bench numbers are uninterpretable.
        self.wait_for_pending_seconds.render(
            "containersnap_wait_for_pending_seconds",
            "Follower wait time from joining wait_for_pending to puller's commit.",
            &mut out,
        );
        self.p2p_adopt_seconds.render(
            "containersnap_p2p_adopt_seconds",
            "End-to-end P2P adoption time: HTTP fetch + erofs mount + redb commit.",
            &mut out,
        );
        self.p2p_adopt_bytes.render(
            "containersnap_p2p_adopt_bytes",
            "Bytes per P2P adoption (pair with containersnap_p2p_adopt_seconds for rate).",
            &mut out,
        );
        self.erofs_build_seconds.render(
            "containersnap_erofs_build_seconds",
            "Per-chain erofs build duration (mkfs.erofs invocation on puller).",
            &mut out,
        );
        self.http_serve_seconds.render(
            "containersnap_http_serve_seconds",
            "HTTP server: time to serve one /erofs/* response.",
            &mut out,
        );
        self.http_serve_bytes.render(
            "containersnap_http_serve_bytes",
            "HTTP server: bytes per /erofs/* response (pair with seconds for rate).",
            &mut out,
        );

        {
            use std::fmt::Write;
            let name = "containersnap_crio_lookups_total";
            writeln!(out, "# HELP {name} CRI-O mode: layer lookups answered, by result (miss and error fall back to a registry pull).").ok();
            writeln!(out, "# TYPE {name} counter").ok();
            for (i, label) in CrioLookup::LABELS.iter().enumerate() {
                let v = self.crio_lookups[i].load(Ordering::Relaxed);
                writeln!(out, "{name}{{result=\"{label}\"}} {v}").ok();
            }
            let name = "containersnap_crio_store_loaded";
            writeln!(out, "# HELP {name} CRI-O mode: 1 when the running CRI-O has loaded the read-only store (it reads storage.conf only at start).").ok();
            writeln!(out, "# TYPE {name} gauge").ok();
            writeln!(
                out,
                "{name} {}",
                self.crio_store_loaded.load(Ordering::Relaxed)
            )
            .ok();
            let name = "containersnap_erofs_builds_deferred";
            writeln!(out, "# HELP {name} Layers left without an erofs image by the last build pass because building would cross the free-space floor or the erofs cap, by which (first reason seen).").ok();
            writeln!(out, "# TYPE {name} gauge").ok();
            for (i, label) in BuildStop::LABELS.iter().enumerate() {
                let v = self.erofs_builds_deferred[i].load(Ordering::Relaxed);
                writeln!(out, "{name}{{reason=\"{label}\"}} {v}").ok();
            }
            let name = "containersnap_erofs_removed_total";
            writeln!(
                out,
                "# HELP {name} erofs images deleted because no layer on the node uses them."
            )
            .ok();
            writeln!(out, "# TYPE {name} counter").ok();
            writeln!(out, "{name} {}", self.erofs_removed.load(Ordering::Relaxed)).ok();
        }

        out
    }
}

/// Internal counter snapshot — atomic loads collected once.
struct Snapshot {
    p2p_attempts: u64,
    p2p_adopted: u64,
    p2p_failed: u64,
    p2p_bytes_in: u64,
    p2p_checksum_mismatches: u64,
    erofs_builds: u64,
    erofs_serves: u64,
    erofs_evictions: u64,
    prepare_cache_hit: u64,
    prepare_p2p_adopted: u64,
    prepare_delegated: u64,
    prepare_not_found: u64,
    prepare_disk_pressure_refused: u64,
    commits_total: u64,
    removes_total: u64,
    reconcile_heals: u64,
    drift_redb_only: u64,
    drift_fs_only: u64,
    drift_erofs_only: u64,
    startup_drift_detected: u64,
    pending_advertise_initial: u64,
    pending_heartbeat_refresh: u64,
    pending_small_n_skipped: u64,
    coordination_skipped_size: u64,
    coordination_engaged_size: u64,
    wait_for_pending_started: u64,
    wait_for_pending_adopted: u64,
    wait_for_pending_timed_out: u64,
    wait_for_pending_puller_died: u64,
    mesh_gossip_ticks: u64,
    mesh_gossip_errors: u64,
    mesh_sync_rpc_in: u64,
    mesh_advertise_rpc_in: u64,
    mesh_lookup_rpc_in: u64,
    mesh_advertise_rpc_out: u64,
    mesh_lookup_rpc_out: u64,
    mesh_marked_dead: u64,
    mesh_evicted: u64,
    mesh_gossip_restarts: u64,
    mesh_members_alive: u64,
    mesh_members_suspect: u64,
    mesh_members_dead: u64,
    mesh_advertisement_chains: u64,
    mesh_advertisement_entries: u64,
    mesh_membership_epoch: u64,
}

/// Computed-on-demand state. Caller fills these in immediately before
/// rendering; we don't hold long-lived references to the overlay /
/// chain-index from this module.
#[derive(Default)]
pub struct Gauges {
    pub snapshots_active: u64,
    pub snapshots_committed: u64,
    pub chain_index_entries: u64,
    pub erofs_files: u64,
    pub erofs_bytes: u64,
    /// 1 while /etc/containerd/containersnap-drop-pending exists: installed,
    /// waiting for containerd's next start to switch to containersnap.
    pub containerd_switch_pending: u64,
    /// 1 while /etc/containerd/containersnap-revert-pending exists: reverted,
    /// waiting for containerd's next start to drop containersnap.
    pub containerd_revert_pending: u64,
}

/// Where the installer's markers live (deploy/installer/containersnap-activate.sh).
pub const CONTAINERD_SWITCH_MARKER: &str = "/etc/containerd/containersnap-drop-pending";
pub const CONTAINERD_REVERT_MARKER: &str = "/etc/containerd/containersnap-revert-pending";

fn line(out: &mut String, name: &str, kind: &str, help: &str, value: u64) {
    use std::fmt::Write;
    writeln!(out, "# HELP {} {}", name, help).ok();
    writeln!(out, "# TYPE {} {}", name, kind).ok();
    writeln!(out, "{} {}", name, value).ok();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_render_includes_all_counters_and_gauges() {
        let m = Metrics::new();
        m.inc_p2p_attempt();
        m.inc_p2p_adopted(1024);
        m.inc_p2p_failed();
        m.inc_p2p_checksum_mismatch();
        m.inc_erofs_build();
        m.inc_erofs_serve();
        m.inc_prepare_cache_hit();
        m.inc_prepare_p2p_adopted();
        m.inc_prepare_delegated();
        m.inc_prepare_not_found();
        m.inc_commit();
        m.inc_remove();
        m.add_reconcile_heals(3);
        m.inc_mesh_gossip_tick();
        m.inc_mesh_gossip_error();
        m.inc_mesh_sync_rpc_in();
        m.inc_mesh_advertise_rpc_in();
        m.inc_mesh_lookup_rpc_in();
        m.inc_mesh_advertise_rpc_out();
        m.inc_mesh_lookup_rpc_out();
        m.add_mesh_marked_dead(2);
        m.set_mesh_gauges(4, 1, 2, 7, 14, 42);

        let gauges = Gauges {
            snapshots_active: 2,
            snapshots_committed: 27,
            chain_index_entries: 27,
            erofs_files: 27,
            erofs_bytes: 1_234_567_890,
            containerd_switch_pending: 1,
            containerd_revert_pending: 0,
        };

        let out = m.render(&gauges);

        // All metric names present.
        for name in [
            "containersnap_p2p_attempts_total",
            "containersnap_p2p_adopted_total",
            "containersnap_p2p_failed_total",
            "containersnap_p2p_bytes_in_total",
            "containersnap_p2p_checksum_mismatches_total",
            "containersnap_erofs_builds_total",
            "containersnap_erofs_serves_total",
            "containersnap_erofs_evictions_total",
            "containersnap_prepare_cache_hit_total",
            "containersnap_prepare_p2p_adopted_total",
            "containersnap_prepare_delegated_total",
            "containersnap_prepare_not_found_total",
            "containersnap_prepare_disk_pressure_refused_total",
            "containersnap_drift_redb_only_total",
            "containersnap_drift_fs_only_total",
            "containersnap_drift_erofs_only_total",
            "containersnap_startup_drift_detected_total",
            "containersnap_commits_total",
            "containersnap_removes_total",
            "containersnap_reconcile_heals_total",
            "containersnap_mesh_gossip_ticks_total",
            "containersnap_mesh_gossip_errors_total",
            "containersnap_mesh_sync_rpc_in_total",
            "containersnap_mesh_advertise_rpc_in_total",
            "containersnap_mesh_lookup_rpc_in_total",
            "containersnap_mesh_advertise_rpc_out_total",
            "containersnap_mesh_lookup_rpc_out_total",
            "containersnap_mesh_marked_dead_total",
            "containersnap_mesh_gossip_restarts_total",
            "containersnap_mesh_members_alive",
            "containersnap_mesh_members_suspect",
            "containersnap_mesh_members_dead",
            "containersnap_mesh_advertisement_chains",
            "containersnap_mesh_advertisement_entries",
            "containersnap_mesh_membership_epoch",
            "containersnap_snapshots_active",
            "containersnap_snapshots_committed",
            "containersnap_chain_index_entries",
            "containersnap_erofs_files",
            "containersnap_erofs_bytes",
            "containersnap_containerd_switch_pending",
            "containersnap_containerd_revert_pending",
            "containersnap_mesh_evicted_total",
        ] {
            assert!(
                out.contains(&format!("# TYPE {} ", name)),
                "missing TYPE for {}\n--- output ---\n{}",
                name,
                out
            );
            assert!(
                out.contains(&format!("# HELP {} ", name)),
                "missing HELP for {}",
                name
            );
            assert!(
                out.lines().any(|l| l.starts_with(&format!("{} ", name))),
                "missing value line for {}",
                name
            );
        }

        // Specific values landed.
        assert!(out.contains("containersnap_p2p_adopted_total 1\n"));
        assert!(out.contains("containersnap_p2p_bytes_in_total 1024\n"));
        assert!(out.contains("containersnap_reconcile_heals_total 3\n"));
        assert!(out.contains("containersnap_erofs_bytes 1234567890\n"));
        assert!(out.contains("containersnap_containerd_switch_pending 1\n"));
        assert!(out.contains("containersnap_containerd_revert_pending 0\n"));
        assert!(out.contains("containersnap_mesh_gossip_ticks_total 1\n"));
        assert!(out.contains("containersnap_mesh_marked_dead_total 2\n"));
        assert!(out.contains("containersnap_mesh_members_alive 4\n"));
        assert!(out.contains("containersnap_mesh_members_suspect 1\n"));
        assert!(out.contains("containersnap_mesh_members_dead 2\n"));
        assert!(out.contains("containersnap_mesh_advertisement_chains 7\n"));
        assert!(out.contains("containersnap_mesh_advertisement_entries 14\n"));
        assert!(out.contains("containersnap_mesh_membership_epoch 42\n"));
    }

    #[test]
    fn test_mesh_gauges_overwrite_not_accumulate() {
        let m = Metrics::new();
        m.set_mesh_gauges(3, 0, 0, 0, 0, 1);
        m.set_mesh_gauges(5, 1, 0, 0, 0, 2);
        let g = Gauges::default();
        let out = m.render(&g);
        // Last call wins — gauges are overwrite, not accumulate.
        assert!(out.contains("containersnap_mesh_members_alive 5\n"));
        assert!(out.contains("containersnap_mesh_members_suspect 1\n"));
        assert!(out.contains("containersnap_mesh_membership_epoch 2\n"));
    }

    #[test]
    fn test_counters_are_sticky_across_calls() {
        let m = Metrics::new();
        m.inc_p2p_attempt();
        m.inc_p2p_attempt();
        m.inc_p2p_attempt();
        let g = Gauges::default();
        assert!(m
            .render(&g)
            .contains("containersnap_p2p_attempts_total 3\n"));
    }

    #[test]
    fn test_add_reconcile_heals_zero_is_noop() {
        let m = Metrics::new();
        m.add_reconcile_heals(0);
        let g = Gauges::default();
        assert!(m
            .render(&g)
            .contains("containersnap_reconcile_heals_total 0\n"));
    }

    // --- Histogram tests ---

    #[test]
    fn histogram_bucket_counts_are_cumulative() {
        let h = new_duration_histogram();
        h.observe(0.001); // falls in 0.005 bucket
        h.observe(0.05); // falls in 0.05 bucket
        h.observe(3.0); // falls in 5.0 bucket
        let mut out = String::new();
        h.render("test_seconds", "test", &mut out);
        // 0.005 bucket: 1 obs (the 0.001)
        assert!(
            out.contains("test_seconds_bucket{le=\"0.005\"} 1\n"),
            "got:\n{}",
            out
        );
        // 0.05 bucket: 2 obs (0.001 + 0.05) — cumulative
        assert!(
            out.contains("test_seconds_bucket{le=\"0.05\"} 2\n"),
            "got:\n{}",
            out
        );
        // 5.0 bucket: 3 obs (cumulative)
        assert!(
            out.contains("test_seconds_bucket{le=\"5\"} 3\n"),
            "got:\n{}",
            out
        );
        // +Inf bucket = total count
        assert!(
            out.contains("test_seconds_bucket{le=\"+Inf\"} 3\n"),
            "got:\n{}",
            out
        );
        // sum = 0.001 + 0.05 + 3.0 = 3.051
        assert!(out.contains("test_seconds_sum 3.051\n"), "got:\n{}", out);
        assert!(out.contains("test_seconds_count 3\n"), "got:\n{}", out);
    }

    #[test]
    fn histogram_observe_zero_and_huge_values() {
        let h = new_duration_histogram();
        h.observe(0.0); // edge: zero
        h.observe(1_000_000.0); // edge: way past all buckets
        let mut out = String::new();
        h.render("edge_seconds", "edge", &mut out);
        // Zero falls in the smallest bucket
        assert!(
            out.contains("edge_seconds_bucket{le=\"0.005\"} 1\n"),
            "got:\n{}",
            out
        );
        // Huge value doesn't land in any finite bucket but +Inf gets it
        assert!(
            out.contains("edge_seconds_bucket{le=\"+Inf\"} 2\n"),
            "got:\n{}",
            out
        );
        // Largest finite bucket should still only have the zero observation
        assert!(
            out.contains("edge_seconds_bucket{le=\"600\"} 1\n"),
            "got:\n{}",
            out
        );
    }

    #[test]
    fn histogram_nan_is_ignored() {
        let h = new_duration_histogram();
        h.observe(f64::NAN);
        h.observe(1.0);
        let mut out = String::new();
        h.render("nan_seconds", "nan", &mut out);
        assert!(out.contains("nan_seconds_count 1\n"), "got:\n{}", out);
    }

    #[test]
    fn metrics_render_includes_histograms() {
        let m = Metrics::new();
        m.observe_p2p_adopt(2.5, 100 * 1024 * 1024);
        m.observe_wait_for_pending_seconds(0.5);
        m.observe_erofs_build_seconds(10.0);
        m.observe_http_serve(1.2, 50 * 1024 * 1024);
        let g = Gauges::default();
        let out = m.render(&g);
        assert!(
            out.contains("containersnap_p2p_adopt_seconds_count 1\n"),
            "got:\n{}",
            out
        );
        assert!(
            out.contains("containersnap_p2p_adopt_bytes_count 1\n"),
            "got:\n{}",
            out
        );
        assert!(
            out.contains("containersnap_wait_for_pending_seconds_count 1\n"),
            "got:\n{}",
            out
        );
        assert!(
            out.contains("containersnap_erofs_build_seconds_count 1\n"),
            "got:\n{}",
            out
        );
        assert!(
            out.contains("containersnap_http_serve_seconds_count 1\n"),
            "got:\n{}",
            out
        );
        assert!(
            out.contains("containersnap_http_serve_bytes_count 1\n"),
            "got:\n{}",
            out
        );
        // p2p_adopt_seconds sum should be 2.5
        assert!(
            out.contains("containersnap_p2p_adopt_seconds_sum 2.5\n"),
            "got:\n{}",
            out
        );
    }
}

#[cfg(test)]
mod crio_tests {
    use super::*;

    #[test]
    fn crio_lookups_render_every_result() {
        let m = Metrics::new();
        m.inc_crio_lookup(CrioLookup::Peer);
        m.inc_crio_lookup(CrioLookup::Peer);
        m.inc_crio_lookup(CrioLookup::Miss);
        let out = m.render(&Gauges::default());
        assert!(out.contains("containersnap_crio_lookups_total{result=\"local\"} 0\n"));
        assert!(out.contains("containersnap_crio_lookups_total{result=\"peer\"} 2\n"));
        assert!(out.contains("containersnap_crio_lookups_total{result=\"miss\"} 1\n"));
        assert!(out.contains("containersnap_crio_lookups_total{result=\"error\"} 0\n"));
        assert!(out.contains("containersnap_crio_lookups_total{result=\"inactive\"} 0\n"));
        assert!(out.contains("containersnap_crio_store_loaded 0\n"));
        m.set_erofs_builds_deferred(Some(BuildStop::Cap), 3);
        m.add_erofs_removed(2);
        let out = m.render(&Gauges::default());
        assert!(out.contains("containersnap_erofs_builds_deferred{reason=\"cap\"} 3\n"));
        assert!(out.contains("containersnap_erofs_builds_deferred{reason=\"disk_floor\"} 0\n"));
        assert!(out.contains("containersnap_erofs_removed_total 2\n"));
    }
}
