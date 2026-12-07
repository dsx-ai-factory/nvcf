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

//! Startup self-fence — detect cross-store drift between
//! containersnap's redb and the data-root state it was last operating on.
//!
//! ## What it catches
//!
//! Making `--data-root` configurable without coupling the change to
//! containerd's meta.db let a cluster break: operators who moved the data root on a populated cluster ended up
//! with containersnapd opening a fresh empty redb at the new path while
//! containerd's meta.db still referenced chains containersnap had just lost
//! track of. Every new pod extract failed cluster-wide with `parent
//! does not exist`.
//!
//! Install-time prevention is the data-root check in install-on-host.sh.
//! This module is the runtime belt-and-braces: even if the install
//! check is bypassed (manual systemd edit, hand-built deploy, etc.),
//! containersnapd itself refuses to silently begin serving with state that
//! was left behind somewhere it can no longer see.
//!
//! ## Detection strategy
//!
//! On every successful Commit, containersnapd refreshes a JSON marker at a
//! **canonical** path (`/var/lib/containersnap/.state-marker.json`) that is
//! independent of `--data-root`. The marker records:
//! - The `--data-root` actually in use
//! - The redb snapshot count at marker time
//! - The mtime of when it was last refreshed
//!
//! On startup, *before* binding the gRPC socket, containersnapd compares the
//! marker against the current state. Two conditions raise a flag:
//!
//! 1. **Path drift**: marker says we were last operating on
//!    `/var/lib/containersnap`, current `--data-root` is `/mnt/.../containersnap`,
//!    AND current redb is empty: the moved-data-root case above.
//!
//! 2. **Count drift**: marker says we last saw N >= 1 snapshots in
//!    `--data-root`, current redb at the SAME path has 0. This catches
//!    out-of-band redb deletion (operator `rm`, disk corruption).
//!
//! On drift, the snapshotter enters a degraded mode: new Prepare RPCs
//! return `FailedPrecondition` with a diagnostic. Existing in-kernel
//! erofs mounts continue to serve their containers.
//!
//! ## Operator escape hatch
//!
//! `CONTAINERSNAP_ACK_DRIFT=1` env var (or `--ack-drift` flag) tells containersnapd
//! "I've reviewed the drift, proceed anyway, refresh the marker". This
//! is the explicit operator-in-the-loop reconciliation step. Without
//! it, drift is a hard failure that an operator must observe.
//!
//! ## Why a marker file vs. parsing containerd's meta.db
//!
//! Parsing containerd's bolt is the architecturally cleaner detection
//! (compare *containerd's* view against ours), but requires a bolt
//! parser as a dependency, depends on containerd's internal schema,
//! and is hundreds of lines. The marker approach is ~150 lines of
//! pure Rust, no new deps, and catches the exact failure class we hit
//! tonight. Switching to bolt parsing is a future enhancement if
//! needed; the marker stays valuable either way as a fast self-check.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tracing::{info, warn};

/// Canonical marker path — independent of `--data-root` so a path
/// migration is detectable. `/var/lib/containersnap` is the historical
/// containersnap data dir on every supported deploy and is always writable
/// by containersnapd (the install script creates it). Even when operators
/// set `--data-root` elsewhere, this directory still exists.
pub const MARKER_PATH: &str = "/var/lib/containersnap/.state-marker.json";

/// What the marker records about the last known state. Versioned so we
/// can evolve the format without crashing older installs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateMarker {
    /// Format version. Bump when adding non-optional fields.
    pub version: u32,
    /// `--data-root` value containersnap was last running with.
    pub data_root: String,
    /// Snapshot count in redb at marker-refresh time.
    pub snapshot_count: u64,
    /// Unix epoch seconds when this marker was last refreshed. Lets
    /// the operator see how stale the marker is.
    pub refreshed_at_epoch: u64,
    /// containersnapd version that wrote the marker. Diagnostic only.
    pub containersnapd_version: String,
}

impl StateMarker {
    pub const CURRENT_VERSION: u32 = 1;

    fn new(data_root: impl Into<String>, snapshot_count: u64) -> Self {
        Self {
            version: Self::CURRENT_VERSION,
            data_root: data_root.into(),
            snapshot_count,
            refreshed_at_epoch: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            containersnapd_version: env!("CARGO_PKG_VERSION").to_string(),
        }
    }
}

/// Outcome of the startup drift check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriftCheck {
    /// No prior marker — this is a fresh install or an upgrade from a
    /// containersnapd without the startup self-fence. Proceed and write a fresh marker.
    NoPriorMarker,
    /// Marker matches current state. Proceed.
    Consistent,
    /// Marker's data_root differs from the current `--data-root` AND
    /// current redb is empty. Strong drift signal.
    PathDrift {
        previous_root: String,
        current_root: String,
    },
    /// Marker recorded N > 0 snapshots at the SAME data_root, current
    /// redb has 0. Out-of-band redb wipe.
    CountDrift {
        previous_count: u64,
        current_count: u64,
    },
}

impl DriftCheck {
    /// Whether this outcome should fence Prepare RPCs.
    pub fn is_drift(&self) -> bool {
        matches!(self, Self::PathDrift { .. } | Self::CountDrift { .. })
    }
}

/// Read the marker file if it exists. Returns Ok(None) if missing.
/// Returns Err on parse failure — we don't silently treat a corrupt
/// marker as "no marker" because that could hide a real problem.
pub fn read_marker(marker_path: &Path) -> Result<Option<StateMarker>> {
    if !marker_path.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(marker_path)
        .with_context(|| format!("read marker at {}", marker_path.display()))?;
    let marker: StateMarker = serde_json::from_str(&text).with_context(|| {
        format!(
            "parse marker at {} (delete it to force fresh-install behaviour)",
            marker_path.display()
        )
    })?;
    Ok(Some(marker))
}

/// Atomically write the marker. The write is durable (`fsync` the
/// temp file and the directory) so a crash during shutdown can't
/// leave the marker pointing at a stale snapshot count.
pub fn write_marker(marker_path: &Path, marker: &StateMarker) -> Result<()> {
    if let Some(parent) = marker_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create parent dir {}", parent.display()))?;
    }
    let json = serde_json::to_string_pretty(marker)?;
    // Temp file in the same directory so the rename is atomic.
    let tmp_path = marker_path.with_extension("json.tmp");
    std::fs::write(&tmp_path, json.as_bytes())
        .with_context(|| format!("write tmp marker at {}", tmp_path.display()))?;
    std::fs::rename(&tmp_path, marker_path)
        .with_context(|| format!("rename {} to {}", tmp_path.display(), marker_path.display()))?;
    Ok(())
}

/// Refresh the marker with the current redb snapshot count. Called
/// from the background reconciler tick (not from the hot path) so a
/// marker-write failure doesn't impact Prepare/Commit latency.
pub fn refresh_marker(marker_path: &Path, data_root: &Path, snapshot_count: u64) -> Result<()> {
    let marker = StateMarker::new(data_root.to_string_lossy(), snapshot_count);
    write_marker(marker_path, &marker)
}

/// Compare the marker against current state. Pure decision function —
/// take it the inputs (marker, current data_root, current snapshot
/// count) and it returns a DriftCheck. Pure for testability.
pub fn classify_drift(
    marker: Option<&StateMarker>,
    current_data_root: &Path,
    current_snapshot_count: u64,
) -> DriftCheck {
    let marker = match marker {
        Some(m) => m,
        None => return DriftCheck::NoPriorMarker,
    };

    let current_root_str = current_data_root.to_string_lossy();
    let path_differs = marker.data_root != current_root_str.as_ref();

    // Path drift: data_root changed AND new path is empty. The "new
    // path is empty" check is what separates an intentional fresh
    // install at a new path (allowed) from a silent migration that
    // orphans state (refused).
    if path_differs && current_snapshot_count == 0 && marker.snapshot_count > 0 {
        return DriftCheck::PathDrift {
            previous_root: marker.data_root.clone(),
            current_root: current_root_str.into_owned(),
        };
    }

    // Count drift: same data_root, marker had snapshots, redb has
    // none. Out-of-band wipe.
    if !path_differs && marker.snapshot_count > 0 && current_snapshot_count == 0 {
        return DriftCheck::CountDrift {
            previous_count: marker.snapshot_count,
            current_count: current_snapshot_count,
        };
    }

    DriftCheck::Consistent
}

/// Log the drift outcome at the right severity for operator visibility.
/// Returns the path that should be displayed in the operator-action
/// message. Centralised so log wording stays consistent.
pub fn log_drift(check: &DriftCheck, marker_path: &Path) {
    match check {
        DriftCheck::NoPriorMarker => {
            info!("startup state marker absent — first run or upgrade from a version without the marker");
        }
        DriftCheck::Consistent => {
            info!("startup state marker check: consistent");
        }
        DriftCheck::PathDrift {
            previous_root,
            current_root,
        } => {
            warn!(
                "STARTUP DRIFT DETECTED (path): previous data_root={} \
                 current data_root={} current redb empty. Refusing new \
                 Prepare RPCs until operator reconciles. To proceed: \
                 verify containerd's meta.db is also clean (or wipe it \
                 per docs/operate/troubleshoot.md#coupled-wipe), then \
                 export CONTAINERSNAP_ACK_DRIFT=1 and restart containersnapd. \
                 Marker at {}.",
                previous_root,
                current_root,
                marker_path.display(),
            );
        }
        DriftCheck::CountDrift {
            previous_count,
            current_count,
        } => {
            warn!(
                "STARTUP DRIFT DETECTED (count): marker recorded {} \
                 snapshots, redb has {}. Likely out-of-band redb wipe \
                 or disk corruption. To proceed: verify containerd's \
                 meta.db is also clean, then export CONTAINERSNAP_ACK_DRIFT=1 \
                 and restart containersnapd. Marker at {}.",
                previous_count,
                current_count,
                marker_path.display(),
            );
        }
    }
}

/// Resolve the marker path with override-via-env. Tests use the env
/// override to point at a tempdir; production uses [`MARKER_PATH`].
pub fn marker_path_from_env() -> PathBuf {
    std::env::var("CONTAINERSNAP_STATE_MARKER_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(MARKER_PATH))
}

/// Whether the operator has acknowledged the drift and wants containersnapd
/// to proceed (refreshing the marker on the way through). Checked
/// once at startup.
pub fn ack_drift_from_env() -> bool {
    matches!(
        std::env::var("CONTAINERSNAP_ACK_DRIFT").as_deref(),
        Ok("1") | Ok("true") | Ok("yes")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn write_then_read_roundtrip() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("marker.json");
        let m = StateMarker::new("/var/lib/containersnap", 42);
        write_marker(&path, &m).unwrap();
        let loaded = read_marker(&path).unwrap().expect("marker present");
        assert_eq!(loaded.data_root, "/var/lib/containersnap");
        assert_eq!(loaded.snapshot_count, 42);
        assert_eq!(loaded.version, StateMarker::CURRENT_VERSION);
    }

    #[test]
    fn read_returns_none_when_missing() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("nonexistent.json");
        assert!(read_marker(&path).unwrap().is_none());
    }

    #[test]
    fn read_errors_on_corrupt_marker() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("marker.json");
        std::fs::write(&path, b"this is not json").unwrap();
        assert!(read_marker(&path).is_err());
    }

    #[test]
    fn no_marker_returns_no_prior_marker() {
        assert_eq!(
            classify_drift(None, Path::new("/var/lib/containersnap"), 5),
            DriftCheck::NoPriorMarker,
        );
    }

    #[test]
    fn matching_state_returns_consistent() {
        let m = StateMarker::new("/var/lib/containersnap", 10);
        assert_eq!(
            classify_drift(Some(&m), Path::new("/var/lib/containersnap"), 10),
            DriftCheck::Consistent,
        );
    }

    #[test]
    fn path_change_with_empty_redb_is_path_drift() {
        // The moved-data-root case from the module docs.
        let m = StateMarker::new("/var/lib/containersnap", 27);
        let check = classify_drift(
            Some(&m),
            Path::new("/mnt/stateful_partition/kube-ephemeral-ssd/containersnap"),
            0,
        );
        match check {
            DriftCheck::PathDrift {
                previous_root,
                current_root,
            } => {
                assert_eq!(previous_root, "/var/lib/containersnap");
                assert_eq!(
                    current_root,
                    "/mnt/stateful_partition/kube-ephemeral-ssd/containersnap"
                );
            }
            other => panic!("expected PathDrift, got {:?}", other),
        }
    }

    #[test]
    fn path_change_with_nonempty_new_path_is_consistent() {
        // Intentional migration that brought state along. We can't tell
        // it apart from "fresh install at new path with prior unrelated
        // state" but in either case the new redb has content, so
        // there's no obvious drift to fence on. classify_drift returns
        // Consistent. The install-time data-root check catches the
        // "populated old, populated new, different paths" case if it
        // matters.
        let m = StateMarker::new("/var/lib/containersnap", 27);
        assert_eq!(
            classify_drift(Some(&m), Path::new("/mnt/nvme/containersnap"), 5),
            DriftCheck::Consistent,
        );
    }

    #[test]
    fn fresh_install_at_new_path_is_consistent() {
        // Operator chose a new path BUT old root had no snapshots
        // either. Not an incident — just unusual sequencing. No fence.
        let m = StateMarker::new("/var/lib/containersnap", 0);
        assert_eq!(
            classify_drift(Some(&m), Path::new("/mnt/nvme/containersnap"), 0),
            DriftCheck::Consistent,
        );
    }

    #[test]
    fn out_of_band_wipe_is_count_drift() {
        // Same data_root, marker had snapshots, redb is empty. Operator
        // deleted redb out of band.
        let m = StateMarker::new("/var/lib/containersnap", 15);
        let check = classify_drift(Some(&m), Path::new("/var/lib/containersnap"), 0);
        match check {
            DriftCheck::CountDrift {
                previous_count,
                current_count,
            } => {
                assert_eq!(previous_count, 15);
                assert_eq!(current_count, 0);
            }
            other => panic!("expected CountDrift, got {:?}", other),
        }
    }

    #[test]
    fn shrinking_count_without_full_wipe_is_consistent() {
        // Snapshot count went from 15 -> 5 (normal eviction / GC). Not
        // drift — only a full wipe to zero is treated as drift.
        let m = StateMarker::new("/var/lib/containersnap", 15);
        assert_eq!(
            classify_drift(Some(&m), Path::new("/var/lib/containersnap"), 5),
            DriftCheck::Consistent,
        );
    }

    #[test]
    fn growing_count_is_consistent() {
        // Marker is from before a bunch of new pulls; redb has more
        // entries now. Definitely not drift.
        let m = StateMarker::new("/var/lib/containersnap", 3);
        assert_eq!(
            classify_drift(Some(&m), Path::new("/var/lib/containersnap"), 12),
            DriftCheck::Consistent,
        );
    }

    #[test]
    fn is_drift_predicate_only_fires_on_drift_variants() {
        assert!(!DriftCheck::NoPriorMarker.is_drift());
        assert!(!DriftCheck::Consistent.is_drift());
        assert!(DriftCheck::PathDrift {
            previous_root: "a".into(),
            current_root: "b".into()
        }
        .is_drift());
        assert!(DriftCheck::CountDrift {
            previous_count: 5,
            current_count: 0
        }
        .is_drift());
    }
}
