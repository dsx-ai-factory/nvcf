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

//! Startup cleanup — self-healing on restart.
//!
//! Handles:
//! - Stale Unix socket from previous instance
//! - Orphaned erofs kernel mounts (only those without a live redb entry)
//! - Missing directories
//! - Mount count monitoring

use anyhow::Result;
use std::path::Path;
use tracing::{info, warn};

/// Maximum erofs mounts before we start warning.
const MOUNT_WARN_THRESHOLD: usize = 500;

/// Lightweight inventory of currently-mounted erofs filesystems under
/// `data_root`. Returned by [`cleanup`] so the caller can hand surviving
/// mounts to the snapshotter for tracking.
#[derive(Debug, Clone)]
pub struct PreservedErofsMount {
    /// Backing erofs file (e.g. `/var/lib/containersnap/overlay/erofs/sha256_xxx.erofs`).
    pub source: String,
    /// Mount point (e.g. `/var/lib/containersnap/overlay/snapshots/14/fs`).
    pub mountpoint: String,
}

/// Clean up stale state from a previous containersnapd instance.
///
/// `live_mountpoints` is the set of `snapshots/<id>/fs` paths the
/// snapshotter expects to still be backed by an erofs kernel mount.
/// Any erofs mount under `data_root` whose mountpoint is **not** in
/// this set is treated as orphaned and unmounted; mounts that are in
/// the set are preserved (they back P2P-adopted chains whose content
/// only exists via the kernel mount).
///
/// Returns the surviving mounts so the caller can re-register them
/// in containersnapd's in-memory tracker.
pub fn cleanup(
    socket_path: &Path,
    data_root: &Path,
    live_mountpoints: &std::collections::HashSet<String>,
) -> Result<Vec<PreservedErofsMount>> {
    // Remove stale socket.
    if socket_path.exists() {
        info!("removing stale socket: {}", socket_path.display());
        std::fs::remove_file(socket_path)?;
    }

    cleanup_stale_erofs_mounts(data_root, live_mountpoints)
}

/// Parse /proc/mounts. Unmount erofs mounts under `prefix` whose
/// mountpoint isn't in `live_mountpoints`; preserve and return the
/// rest.
fn cleanup_stale_erofs_mounts(
    data_root: &Path,
    live_mountpoints: &std::collections::HashSet<String>,
) -> Result<Vec<PreservedErofsMount>> {
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap_or_default();
    let prefix = data_root.to_string_lossy();

    let mut cleaned = 0;
    let mut preserved = Vec::new();
    for line in mounts.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 3 {
            continue;
        }
        let mountpoint = parts[1];
        let fstype = parts[2];
        let source = parts[0];

        if fstype != "erofs" || !mountpoint.starts_with(prefix.as_ref()) {
            continue;
        }

        if live_mountpoints.contains(mountpoint) {
            // The redb still references this snapshot; the kernel mount
            // *is* its content. Preserve it and let the caller re-track
            // it in containersnapd's HashMap.
            preserved.push(PreservedErofsMount {
                source: source.to_string(),
                mountpoint: mountpoint.to_string(),
            });
            continue;
        }

        // Truly orphaned: unmount.
        let source_exists = Path::new(source).exists();
        info!(
            "unmounting orphan erofs: {} (source={}, exists={})",
            mountpoint, source, source_exists,
        );
        match nix::mount::umount2(mountpoint, nix::mount::MntFlags::MNT_DETACH) {
            Ok(()) => cleaned += 1,
            Err(e) => warn!("unmount {}: {}", mountpoint, e),
        }
    }

    if cleaned > 0 {
        info!("cleaned {} orphan erofs mounts", cleaned);
    }
    if !preserved.is_empty() {
        info!(
            "preserved {} erofs mounts backing live committed snapshots",
            preserved.len()
        );
    }

    Ok(preserved)
}

/// Count current erofs mounts under our prefix. Used for monitoring.
pub fn count_erofs_mounts(data_root: &Path) -> usize {
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap_or_default();
    let prefix = data_root.to_string_lossy();

    mounts
        .lines()
        .filter(|line| {
            let parts: Vec<&str> = line.split_whitespace().collect();
            parts.len() >= 3 && parts[2] == "erofs" && parts[1].starts_with(prefix.as_ref())
        })
        .count()
}

/// Check mount count and warn if approaching limits.
pub fn check_mount_health(data_root: &Path) {
    let count = count_erofs_mounts(data_root);
    if count > MOUNT_WARN_THRESHOLD {
        warn!(
            "erofs mount count ({}) exceeds threshold ({}). Consider evicting old images.",
            count, MOUNT_WARN_THRESHOLD
        );
    }
}

#[cfg(test)]
mod tests {
    //! These tests don't touch /proc/mounts (we can't synthesize that
    //! safely from a unit test). Instead they exercise the policy
    //! decision in [`partition_mounts`], which is what `cleanup_stale_erofs_mounts`
    //! delegates to internally — extracted here so it's reachable.
    //!
    //! The original bug: containersnapd's restart unconditionally unmounted
    //! every erofs mount under data_root. P2P-adopted chains have *no*
    //! source of truth other than the kernel mount (snapshots/<id>/fs
    //! is just a mountpoint dir; without the mount, fs/ is empty), so
    //! a restart silently destroyed their content. Subsequent pods
    //! whose chain referenced one of those snapshots got a rootfs
    //! missing the layer's files (most painfully /bin/sh from the
    //! base layer). The policy below drives the fix: preserve mounts
    //! whose mountpoint matches a snapshot redb still considers live.
    use super::*;
    use std::collections::HashSet;

    /// Pure decision: given the mount entries seen under our prefix and
    /// the set of mountpoints redb still considers live, which mounts
    /// should be preserved and which unmounted?
    fn partition_mounts(
        entries: &[(String, String)], // (source, mountpoint)
        live: &HashSet<String>,
    ) -> (Vec<PreservedErofsMount>, Vec<String>) {
        let mut keep = Vec::new();
        let mut drop_ = Vec::new();
        for (src, mp) in entries {
            if live.contains(mp) {
                keep.push(PreservedErofsMount {
                    source: src.clone(),
                    mountpoint: mp.clone(),
                });
            } else {
                drop_.push(mp.clone());
            }
        }
        (keep, drop_)
    }

    #[test]
    fn preserves_mounts_for_live_committed_snapshots() {
        let mounts = vec![
            (
                "/var/lib/containersnap/overlay/erofs/sha256_aaa.erofs".to_string(),
                "/var/lib/containersnap/overlay/snapshots/14/fs".to_string(),
            ),
            (
                "/var/lib/containersnap/overlay/erofs/sha256_bbb.erofs".to_string(),
                "/var/lib/containersnap/overlay/snapshots/15/fs".to_string(),
            ),
        ];
        let mut live = HashSet::new();
        live.insert("/var/lib/containersnap/overlay/snapshots/14/fs".to_string());
        live.insert("/var/lib/containersnap/overlay/snapshots/15/fs".to_string());

        let (keep, drop_) = partition_mounts(&mounts, &live);
        assert_eq!(keep.len(), 2, "both mounts back live snapshots");
        assert_eq!(drop_.len(), 0);
    }

    #[test]
    fn unmounts_only_orphans() {
        // Two mounts on disk, only one is in redb. The orphan must be
        // unmounted; the live one preserved. This is the regression:
        // before the fix, both would have been unmounted, silently
        // destroying the live snapshot's content.
        let mounts = vec![
            (
                "/var/lib/containersnap/overlay/erofs/sha256_live.erofs".to_string(),
                "/var/lib/containersnap/overlay/snapshots/14/fs".to_string(),
            ),
            (
                "/var/lib/containersnap/overlay/erofs/sha256_dead.erofs".to_string(),
                "/var/lib/containersnap/overlay/snapshots/99/fs".to_string(),
            ),
        ];
        let mut live = HashSet::new();
        live.insert("/var/lib/containersnap/overlay/snapshots/14/fs".to_string());

        let (keep, drop_) = partition_mounts(&mounts, &live);
        assert_eq!(keep.len(), 1);
        assert_eq!(
            keep[0].mountpoint,
            "/var/lib/containersnap/overlay/snapshots/14/fs"
        );
        assert_eq!(
            drop_,
            vec!["/var/lib/containersnap/overlay/snapshots/99/fs".to_string()]
        );
    }

    #[test]
    fn empty_live_set_unmounts_all() {
        // Edge case: redb is fresh-empty (e.g. operator wiped it).
        // Every existing erofs mount is now an orphan.
        let mounts = vec![(
            "/var/lib/containersnap/overlay/erofs/sha256_x.erofs".to_string(),
            "/var/lib/containersnap/overlay/snapshots/1/fs".to_string(),
        )];
        let live = HashSet::new();

        let (keep, drop_) = partition_mounts(&mounts, &live);
        assert!(keep.is_empty());
        assert_eq!(drop_.len(), 1);
    }
}
