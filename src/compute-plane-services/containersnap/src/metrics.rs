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
    /// Time for one P2P adoption: from "found a peer" to "erofs file
    /// downloaded and verified".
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

    /// containerd mode: pulls the trigger saw, by [`CtrdLookup`] result.
    ctrd_lookups: [AtomicU64; 4],
    /// containerd mode: layers we injected (erofs mounts we own).
    ctrd_injected_layers: AtomicU64,
    /// containerd mode: injected layers whose erofs image is missing.
    ctrd_missing_layers: AtomicU64,
    /// containerd mode: registries whose hosts.toml lists the trigger first.
    ctrd_trigger_registries: AtomicU64,
    /// containerd mode: registries the trigger should be listed for.
    ctrd_trigger_registries_wanted: AtomicU64,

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

/// What the pull trigger did for one containerd pull (label `result` of
/// `containersnap_containerd_lookups_total`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtrdLookup {
    /// Layers injected from erofs images already on this node (or already
    /// in containerd).
    Local = 0,
    /// Layers injected after downloading erofs images from peers.
    Peer = 1,
    /// No peer has the image: containerd pulls every layer itself.
    Miss = 2,
    /// Lookup, download or injection failed (or timed out): containerd
    /// pulls the layers we did not inject.
    Error = 3,
}

impl CtrdLookup {
    const LABELS: [&'static str; 4] = ["local", "peer", "miss", "error"];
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
            p2p_adopt_seconds: new_duration_histogram(),
            p2p_adopt_bytes: new_bytes_histogram(),
            erofs_build_seconds: new_duration_histogram(),
            http_serve_seconds: new_duration_histogram(),
            http_serve_bytes: new_bytes_histogram(),
            crio_lookups: Default::default(),
            crio_store_loaded: AtomicU64::new(0),
            ctrd_lookups: Default::default(),
            ctrd_injected_layers: AtomicU64::new(0),
            ctrd_missing_layers: AtomicU64::new(0),
            ctrd_trigger_registries: AtomicU64::new(0),
            ctrd_trigger_registries_wanted: AtomicU64::new(0),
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

    pub fn inc_ctrd_lookup(&self, result: CtrdLookup) {
        self.ctrd_lookups[result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// containerd mode: injected layers, those without their erofs image,
    /// and registries whose hosts.toml lists the trigger first, of how many.
    pub fn set_ctrd_state(&self, injected: u64, missing: u64, registries: u64, wanted: u64) {
        self.ctrd_injected_layers.store(injected, Ordering::Relaxed);
        self.ctrd_missing_layers.store(missing, Ordering::Relaxed);
        self.ctrd_trigger_registries
            .store(registries, Ordering::Relaxed);
        self.ctrd_trigger_registries_wanted
            .store(wanted, Ordering::Relaxed);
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

    // --- Histogram observe methods ---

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

        // Pending-advertisement / wait-or-pull arbitration counters.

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
        self.p2p_adopt_seconds.render(
            "containersnap_p2p_adopt_seconds",
            "P2P adoption time: erofs download from a peer and verification.",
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
            let name = "containersnap_containerd_lookups_total";
            writeln!(out, "# HELP {name} containerd mode: pulls the trigger saw, by result (miss and error: containerd pulls the layers itself).").ok();
            writeln!(out, "# TYPE {name} counter").ok();
            for (i, label) in CtrdLookup::LABELS.iter().enumerate() {
                let v = self.ctrd_lookups[i].load(Ordering::Relaxed);
                writeln!(out, "{name}{{result=\"{label}\"}} {v}").ok();
            }
            for (name, help, v) in [
                (
                    "containersnap_containerd_injected_layers",
                    "containerd mode: layers injected into containerd as erofs mounts.",
                    &self.ctrd_injected_layers,
                ),
                (
                    "containersnap_containerd_missing_layers",
                    "containerd mode: injected layers whose erofs image is missing; containers on them fail to start.",
                    &self.ctrd_missing_layers,
                ),
                (
                    "containersnap_containerd_trigger_registries",
                    "containerd mode: registries whose hosts.toml lists the pull trigger first.",
                    &self.ctrd_trigger_registries,
                ),
                (
                    "containersnap_containerd_trigger_registries_wanted",
                    "containerd mode: registries the pull trigger should be listed for (from --allow-refs); 0 in other modes.",
                    &self.ctrd_trigger_registries_wanted,
                ),
            ] {
                writeln!(out, "# HELP {name} {help}").ok();
                writeln!(out, "# TYPE {name} gauge").ok();
                writeln!(out, "{name} {}", v.load(Ordering::Relaxed)).ok();
            }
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
    pub chain_index_entries: u64,
    pub erofs_files: u64,
    pub erofs_bytes: u64,
}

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
            chain_index_entries: 27,
            erofs_files: 27,
            erofs_bytes: 1_234_567_890,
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
            "containersnap_chain_index_entries",
            "containersnap_erofs_files",
            "containersnap_erofs_bytes",
            "containersnap_containerd_injected_layers",
            "containersnap_containerd_missing_layers",
            "containersnap_containerd_trigger_registries",
            "containersnap_containerd_trigger_registries_wanted",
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
        assert!(out.contains("containersnap_erofs_bytes 1234567890\n"));
        assert!(out.contains("containersnap_containerd_lookups_total{result=\"peer\"} 0\n"));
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
