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

//! Disk-pressure circuit breaker for the `Prepare` path.
//!
//! Refuses new snapshot operations when the filesystem hosting containersnap's
//! data root is below a configured free-space threshold. The point is to
//! catch ENOSPC *before* containerd has committed half of a cross-store
//! Prepare/Commit pair — the most likely trigger for the metadata-drift
//! class of failure we hit on AKS.
//!
//! Behaviour:
//!
//!   - Pre-check at the top of `prepare()` (the gRPC handler).
//!   - If the data-root filesystem is below the configured threshold,
//!     return `Status::resource_exhausted` to containerd. The pod
//!     surfaces as ImagePullBackOff with a clear "disk pressure"
//!     reason — much better than the silent half-commit that causes
//!     drift later.
//!   - Threshold is the MAX of an absolute byte floor and a fractional
//!     floor. Default: at least 1 GiB free AND at least 5% free. Either
//!     bound trigger refuses.
//!
//! Not a perfect defence: there is still a tiny window between the
//! check and the actual write. But ENOSPC during a snapshotter Prepare
//! is by far the dominant trigger we've seen, and catching the common
//! case is the bulk of the value.

use std::path::{Path, PathBuf};

use nix::sys::statvfs::statvfs;

/// Returned when the data-root filesystem has insufficient free space
/// to safely accept a new snapshot operation.
#[derive(Debug)]
pub struct DiskPressureError {
    pub path: PathBuf,
    pub free_bytes: u64,
    #[allow(dead_code)] // captured for future observability + log message extensions
    pub total_bytes: u64,
    pub free_pct: f64,
    pub min_free_bytes: u64,
    pub min_free_pct: f64,
}

impl std::fmt::Display for DiskPressureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "disk pressure on {}: only {} bytes / {:.1}% free \
             (threshold: ≥{} bytes AND ≥{:.1}% free)",
            self.path.display(),
            self.free_bytes,
            self.free_pct,
            self.min_free_bytes,
            self.min_free_pct,
        )
    }
}

impl std::error::Error for DiskPressureError {}

/// Configuration for the pre-check.
#[derive(Debug, Clone)]
pub struct DiskPressureConfig {
    /// Absolute minimum free bytes on the data-root filesystem.
    pub min_free_bytes: u64,
    /// Minimum fraction (0.0–1.0) of total bytes that must be free.
    pub min_free_pct: f64,
}

impl Default for DiskPressureConfig {
    fn default() -> Self {
        // 1 GiB OR 5% — whichever is the binding constraint on a given
        // disk. On a 100 GiB disk, 5% (5 GiB) is the binding floor; on a
        // 5 TiB disk, the 1 GiB floor is effectively never binding (the
        // 5% one catches first). This means a runaway leak gets caught
        // ~5% from full regardless of disk size.
        Self {
            min_free_bytes: 1024 * 1024 * 1024,
            min_free_pct: 0.05,
        }
    }
}

/// Check the filesystem hosting `path`.
///
/// Returns `Ok(())` if there's enough space, or a `DiskPressureError`
/// describing the shortfall otherwise.
pub fn check(path: &Path, cfg: &DiskPressureConfig) -> Result<(), DiskPressureError> {
    // statvfs is the POSIX-portable way to ask "how much free space on
    // the filesystem hosting this path?". Works on overlay mounts (the
    // overlay reports its underlying disk's stats), tmpfs, ext4, xfs.
    let stat = match statvfs(path) {
        Ok(s) => s,
        Err(e) => {
            // If we can't statvfs the path, we err on the side of letting
            // the operation proceed — refusing every Prepare on transient
            // statvfs errors would be worse than the failure mode we're
            // trying to prevent. Log and continue.
            tracing::warn!(
                "disk_pressure: statvfs({}) failed: {e} — proceeding without check",
                path.display()
            );
            return Ok(());
        }
    };

    let frag_size = stat.fragment_size() as u64;
    let free_bytes = stat.blocks_available() * frag_size;
    let total_bytes = stat.blocks() * frag_size;
    let free_pct = if total_bytes == 0 {
        0.0
    } else {
        free_bytes as f64 / total_bytes as f64
    };

    if free_bytes < cfg.min_free_bytes || free_pct < cfg.min_free_pct {
        return Err(DiskPressureError {
            path: path.to_path_buf(),
            free_bytes,
            total_bytes,
            free_pct: free_pct * 100.0,
            min_free_bytes: cfg.min_free_bytes,
            min_free_pct: cfg.min_free_pct * 100.0,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn check_passes_on_a_normal_filesystem() {
        // Run against /tmp — modern dev machines / CI have far more than
        // 1 GiB / 5% free there. If this test fails, the test environment
        // is genuinely full and the failure is informative.
        let tmp = env::temp_dir();
        let cfg = DiskPressureConfig::default();
        match check(&tmp, &cfg) {
            Ok(_) => {} // expected
            Err(e) => panic!(
                "expected disk_pressure::check to pass on {}, but got: {e}",
                tmp.display()
            ),
        }
    }

    #[test]
    fn check_returns_error_when_threshold_is_set_higher_than_disk_total() {
        // Force the threshold above the actual disk size so the check
        // always trips. This exercises the error path deterministically
        // without needing to actually fill a disk.
        let tmp = env::temp_dir();
        let cfg = DiskPressureConfig {
            min_free_bytes: u64::MAX / 2, // bigger than any real disk
            min_free_pct: 0.0,
        };
        let err = check(&tmp, &cfg).expect_err("expected disk pressure error");
        assert!(err.free_bytes < err.min_free_bytes);
        assert_eq!(err.path, tmp);
    }

    #[test]
    fn check_returns_error_when_pct_threshold_is_one() {
        // 100% free required — no real filesystem satisfies this.
        let tmp = env::temp_dir();
        let cfg = DiskPressureConfig {
            min_free_bytes: 0,
            min_free_pct: 1.0,
        };
        let err = check(&tmp, &cfg).expect_err("expected disk pressure error");
        // free_pct field is in percentage (0-100), min_free_pct field too
        assert!(err.free_pct < err.min_free_pct);
    }

    #[test]
    fn default_thresholds_are_1gib_and_5pct() {
        let cfg = DiskPressureConfig::default();
        assert_eq!(cfg.min_free_bytes, 1024 * 1024 * 1024);
        assert!((cfg.min_free_pct - 0.05).abs() < 1e-9);
    }

    #[test]
    fn check_on_nonexistent_path_does_not_panic() {
        // Per the policy in the module doc: statvfs failures degrade
        // gracefully (Ok), rather than refusing every op. This protects
        // against transient FS errors becoming a denial-of-service.
        let bad = PathBuf::from("/this/path/should/not/exist/blarg");
        let cfg = DiskPressureConfig::default();
        let r = check(&bad, &cfg);
        assert!(
            r.is_ok(),
            "expected statvfs failure to degrade to Ok, got: {:?}",
            r
        );
    }
}
