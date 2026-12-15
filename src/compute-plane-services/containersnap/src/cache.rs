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

//! Bounded erofs cache with LRU eviction.
//!
//! Without this, `/var/lib/containersnap/overlay/erofs/` grows unbounded as
//! more images are pulled. On nodes that run many distinct workloads
//! over time, this is a real disk-fill risk.
//!
//! Design:
//!
//!   - LRU is tracked in memory (`last_used`) and bumped on every
//!     /erofs/* HTTP serve and every successful peer adoption.
//!   - Eviction never removes a file that is currently kernel-mounted —
//!     callers pass the set of mounted erofs paths from the snapshotter.
//!   - Files without a recorded `last_used` (fresh process, never accessed
//!     since restart) fall back to file mtime — so we still pick a sane
//!     eviction order on a node that just restarted.
//!   - Sidecar `*.erofs.sha256` files are evicted alongside their
//!     parent erofs.
//!
//! The eviction loop is driven by `enforce_cap`, called periodically
//! from the same background tick that runs reconcile and erofs builds.
//! Cap of 0 disables the feature entirely (default).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;
use tracing::{info, warn};

/// In-memory LRU tracker for erofs files. Keyed by absolute path so the
/// transfer layer can mark-used directly without sanitizing chain IDs.
#[derive(Default)]
pub struct ErofsCache {
    last_used: RwLock<HashMap<PathBuf, SystemTime>>,
}

impl ErofsCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Bump the access timestamp for an erofs file. Idempotent and cheap
    /// (single map insert under a write lock).
    pub fn mark_used(&self, path: &Path) {
        let mut guard = match self.last_used.write() {
            Ok(g) => g,
            Err(_) => return, // Poisoned lock — skip rather than panic.
        };
        guard.insert(path.to_path_buf(), SystemTime::now());
    }

    /// Forget the access record for a path (called after eviction so we
    /// don't leak entries indefinitely).
    pub fn forget(&self, path: &Path) {
        if let Ok(mut g) = self.last_used.write() {
            g.remove(path);
        }
    }

    /// Walk `erofs_dir`, evict least-recently-used `.erofs` files (and
    /// their `.sha256` sidecars) until the total size of erofs files is
    /// `<= cap_bytes`. Files in `mounted` are never evicted regardless
    /// of age.
    ///
    /// Returns the number of erofs files actually evicted.
    pub fn enforce_cap(
        &self,
        erofs_dir: &Path,
        cap_bytes: u64,
        mounted: &HashSet<PathBuf>,
    ) -> usize {
        if cap_bytes == 0 {
            return 0;
        }

        // 1. Snapshot the directory: collect (path, size, last_used) tuples.
        let mut entries: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
        let mut total: u64 = 0;
        let dir_iter = match std::fs::read_dir(erofs_dir) {
            Ok(d) => d,
            Err(_) => return 0,
        };

        let last_used_snapshot: HashMap<PathBuf, SystemTime> =
            self.last_used.read().map(|g| g.clone()).unwrap_or_default();

        for entry in dir_iter.flatten() {
            let path = entry.path();
            let name = match path.file_name().and_then(|n| n.to_str()) {
                Some(n) => n.to_string(),
                None => continue,
            };
            // Skip `.sha256` sidecars — they're cleared along with their parent.
            if !name.ends_with(".erofs") {
                continue;
            }
            let meta = match entry.metadata() {
                Ok(m) => m,
                Err(_) => continue,
            };
            let size = meta.len();
            // Prefer last_used; fall back to file mtime so post-restart
            // we still evict the oldest-built first.
            let when = last_used_snapshot
                .get(&path)
                .copied()
                .or_else(|| meta.modified().ok())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            total += size;
            entries.push((path, size, when));
        }

        if total <= cap_bytes {
            return 0;
        }

        // 2. Sort oldest first, evict in order until under cap.
        entries.sort_by_key(|(_, _, when)| *when);

        let mut evicted = 0;
        for (path, size, _) in entries {
            if total <= cap_bytes {
                break;
            }
            if mounted.contains(&path) {
                // Never delete what the kernel still has open.
                continue;
            }
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    info!(
                        "erofs cache: evicted {} ({} bytes) to stay under cap",
                        path.display(),
                        size
                    );
                    // Also drop the sidecar — it's dead weight without its erofs.
                    let sidecar = crate::integrity::sidecar_for(&path);
                    let _ = std::fs::remove_file(&sidecar);
                    self.forget(&path);
                    total = total.saturating_sub(size);
                    evicted += 1;
                }
                Err(e) => {
                    warn!("erofs cache: failed to evict {}: {}", path.display(), e);
                }
            }
        }

        evicted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Create a fake erofs file of `size` bytes at `path` and set its
    /// mtime to `mtime`.
    fn plant_erofs(path: &Path, size: usize, mtime: SystemTime) {
        fs::write(path, vec![0u8; size]).unwrap();
        let f = fs::File::open(path).unwrap();
        f.set_modified(mtime).unwrap();
    }

    #[test]
    fn test_no_eviction_when_under_cap() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        plant_erofs(&dir.path().join("a.erofs"), 100, now);

        let cache = ErofsCache::new();
        let evicted = cache.enforce_cap(dir.path(), 1024, &HashSet::new());
        assert_eq!(evicted, 0);
        assert!(dir.path().join("a.erofs").exists());
    }

    #[test]
    fn test_no_eviction_when_cap_zero() {
        let dir = tempfile::tempdir().unwrap();
        plant_erofs(&dir.path().join("a.erofs"), 100, SystemTime::now());
        plant_erofs(&dir.path().join("b.erofs"), 100, SystemTime::now());

        let cache = ErofsCache::new();
        // cap=0 means disabled — even with files present we evict nothing.
        let evicted = cache.enforce_cap(dir.path(), 0, &HashSet::new());
        assert_eq!(evicted, 0);
    }

    #[test]
    fn test_evicts_oldest_first() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let old = now - std::time::Duration::from_secs(3600);
        let older = now - std::time::Duration::from_secs(7200);

        let a = dir.path().join("a.erofs"); // newest, must be kept
        let b = dir.path().join("b.erofs"); // 1h old
        let c = dir.path().join("c.erofs"); // 2h old, must be evicted first

        plant_erofs(&a, 50, now);
        plant_erofs(&b, 50, old);
        plant_erofs(&c, 50, older);

        let cache = ErofsCache::new();
        // Cap of 100 bytes. With three 50-byte files = 150 total, evict one.
        let evicted = cache.enforce_cap(dir.path(), 100, &HashSet::new());
        assert_eq!(evicted, 1);
        assert!(!c.exists(), "oldest file should have been evicted");
        assert!(b.exists());
        assert!(a.exists());
    }

    #[test]
    fn test_mounted_files_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - std::time::Duration::from_secs(7200);
        let a = dir.path().join("a.erofs");
        plant_erofs(&a, 1000, old);

        let cache = ErofsCache::new();
        let mut mounted = HashSet::new();
        mounted.insert(a.clone());

        // Cap of 0 bytes would normally evict everything, but `a` is mounted.
        // (Explicitly testing the "never evict mounted" guarantee, not the
        // cap=0 branch — use cap=1 so the eviction logic actually runs.)
        let evicted = cache.enforce_cap(dir.path(), 1, &mounted);
        assert_eq!(evicted, 0);
        assert!(a.exists(), "mounted file must not be evicted");
    }

    #[test]
    fn test_mark_used_overrides_mtime_order() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let old = now - std::time::Duration::from_secs(7200);

        let a = dir.path().join("a.erofs"); // mtime old
        let b = dir.path().join("b.erofs"); // mtime new
        plant_erofs(&a, 100, old);
        plant_erofs(&b, 100, now);

        let cache = ErofsCache::new();
        // Mark `a` as recently used — it should outlive `b`.
        cache.mark_used(&a);

        // Cap forces one eviction.
        let evicted = cache.enforce_cap(dir.path(), 100, &HashSet::new());
        assert_eq!(evicted, 1);
        assert!(a.exists(), "a should survive — was marked used");
        assert!(
            !b.exists(),
            "b should be evicted — older by mtime, no last_used record"
        );
    }

    #[test]
    fn test_evicts_sidecar_alongside_erofs() {
        let dir = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - std::time::Duration::from_secs(7200);
        let a = dir.path().join("a.erofs");
        plant_erofs(&a, 100, old);
        let sidecar = crate::integrity::sidecar_for(&a);
        fs::write(&sidecar, "0".repeat(64)).unwrap();

        let cache = ErofsCache::new();
        let evicted = cache.enforce_cap(dir.path(), 50, &HashSet::new());
        assert_eq!(evicted, 1);
        assert!(!a.exists());
        assert!(
            !sidecar.exists(),
            "sidecar should be removed alongside erofs"
        );
    }
}
