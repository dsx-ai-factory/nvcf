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

//! How much disk erofs images may take, in both modes.
//!
//! An erofs image is a second copy of a layer the runtime already unpacked,
//! so building one for every layer can fill the disk. Before each build the
//! layer's uncompressed size must fit above the disk's free-space floor and
//! under the erofs cap ([`fits`]); a layer that does not fit is skipped, so
//! a pass never overshoots either, and a layer the cap evicted is not
//! rebuilt until there is room. Images no layer on the node needs any more
//! are deleted ([`remove_unused`]) once older than [`GC_GRACE`].

use crate::cache::ErofsCache;
use crate::disk_pressure::DiskPressureConfig;
use crate::metrics::{BuildStop, Metrics};
use crate::peerfetch::sanitize;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// An erofs image no layer uses is kept this long after it was written: a
/// pull may have just downloaded it and not yet recorded its layer.
pub const GC_GRACE: Duration = Duration::from_secs(600);

/// Free-space floor and cap (0: no cap) for erofs images.
#[derive(Debug, Clone)]
pub struct Limits {
    pub floor: DiskPressureConfig,
    pub cap: u64,
}

/// A layer to build: its chain ID, the runtime's unpacked dir, and its size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub chain: String,
    pub src: PathBuf,
    /// Uncompressed size; `None`: count the bytes in `src`.
    pub size: Option<u64>,
}

/// What a build pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Pass {
    pub built: usize,
    /// Why layers were skipped (the first reason) and how many.
    pub skipped: Option<(BuildStop, usize)>,
}

/// Free and total bytes of the filesystem holding `path`.
pub fn disk_space(path: &Path) -> Option<(u64, u64)> {
    let s = nix::sys::statvfs::statvfs(path).ok()?;
    let frag = s.fragment_size() as u64;
    Some((s.blocks_available() * frag, s.blocks() * frag))
}

/// Whether writing `size` more bytes keeps at least the floor free (both its
/// bytes and its share of `total`) and keeps `erofs_bytes` within `cap`
/// (0: no cap).
pub fn fits(
    size: u64,
    free: u64,
    total: u64,
    floor: &DiskPressureConfig,
    erofs_bytes: u64,
    cap: u64,
) -> Result<(), BuildStop> {
    let left = free.saturating_sub(size);
    let min = floor
        .min_free_bytes
        .max((floor.min_free_pct * total as f64).ceil() as u64);
    if size > free || left < min {
        return Err(BuildStop::DiskFloor);
    }
    if cap > 0 && erofs_bytes.saturating_add(size) > cap {
        return Err(BuildStop::Cap);
    }
    Ok(())
}

/// Bytes in a directory tree (not following symlinks).
pub fn tree_bytes(dir: &Path) -> u64 {
    walkdir::WalkDir::new(dir)
        .follow_links(false)
        .into_iter()
        .flatten()
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

/// Bytes of the `.erofs` images in `dir`.
pub fn erofs_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .map(|it| {
            it.flatten()
                .filter(|e| e.file_name().to_string_lossy().ends_with(".erofs"))
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

/// Where the erofs image of `chain` lives in `erofs_dir`.
pub fn erofs_path(erofs_dir: &Path, chain: &str) -> PathBuf {
    erofs_dir.join(format!("{}.erofs", sanitize(chain)))
}

/// Build erofs images for `todo` in order, each only if it fits `limits`; a
/// layer that does not fit is skipped, so a smaller one after it still may.
/// Sets `containersnap_erofs_builds_deferred` from the outcome.
pub fn build_within(
    erofs_dir: &Path,
    todo: Vec<Candidate>,
    limits: &Limits,
    metrics: &Metrics,
    cache: &ErofsCache,
) -> Pass {
    if let Err(e) = std::fs::create_dir_all(erofs_dir) {
        warn!("erofs dir {}: {}", erofs_dir.display(), e);
        return Pass::default();
    }
    let mut erofs_total = if limits.cap > 0 {
        erofs_bytes(erofs_dir)
    } else {
        0
    };
    let mut pass = Pass::default();
    for c in todo {
        let size = c.size.unwrap_or_else(|| tree_bytes(&c.src));
        if let Some((free, disk)) = disk_space(erofs_dir) {
            if let Err(stop) = fits(size, free, disk, &limits.floor, erofs_total, limits.cap) {
                let (_, n) = pass.skipped.get_or_insert((stop, 0));
                *n += 1;
                continue;
            }
        }
        let dst = erofs_path(erofs_dir, &c.chain);
        let t = Instant::now();
        match crate::erofs::build_image(&c.src, &dst) {
            Ok(()) => {
                pass.built += 1;
                metrics.inc_erofs_build();
                metrics.observe_erofs_build_seconds(t.elapsed().as_secs_f64());
                cache.mark_used(&dst);
                erofs_total += std::fs::metadata(&dst).map(|m| m.len()).unwrap_or(size);
            }
            Err(e) => warn!("erofs build for {}: {:#}", c.chain, e),
        }
    }
    if pass.built > 0 {
        info!("built {} erofs image(s)", pass.built);
    }
    metrics.set_erofs_builds_deferred(
        pass.skipped.map(|(s, _)| s),
        pass.skipped.map_or(0, |(_, n)| n as u64),
    );
    pass
}

/// Chain IDs of complete erofs images in `erofs_dir`, with their path.
pub fn erofs_on_disk(erofs_dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(erofs_dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let hex = name.strip_prefix("sha256_")?.strip_suffix(".erofs")?;
            let ok = hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit());
            ok.then(|| (format!("sha256:{hex}"), e.path()))
        })
        .collect()
}

/// Delete erofs images (and their checksum sidecars) whose chain is not in
/// `keep` and whose file is not in `mounted`, once older than [`GC_GRACE`].
/// Returns how many were deleted.
pub fn remove_unused(
    erofs_dir: &Path,
    keep: &HashSet<String>,
    mounted: &HashSet<PathBuf>,
    cache: &ErofsCache,
) -> usize {
    let mut removed = 0;
    for (chain, path) in erofs_on_disk(erofs_dir) {
        if keep.contains(&chain) || mounted.contains(&path) {
            continue;
        }
        let age = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok());
        if age.is_none_or(|a| a < GC_GRACE) {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            let _ = std::fs::remove_file(crate::integrity::sidecar_for(&path));
            cache.forget(&path);
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Gauges;
    use std::time::SystemTime;

    const GIB: u64 = 1 << 30;

    fn floor() -> DiskPressureConfig {
        DiskPressureConfig {
            min_free_bytes: GIB,
            min_free_pct: 0.05,
        }
    }

    fn chain(c: char) -> String {
        format!("sha256:{}", c.to_string().repeat(64))
    }

    #[test]
    fn floor_counts_the_layer_before_building() {
        let total = 100 * GIB; // 5% = 5 GiB
        assert_eq!(fits(4 * GIB, 10 * GIB, total, &floor(), 0, 0), Ok(()));
        assert_eq!(
            fits(6 * GIB, 10 * GIB, total, &floor(), 0, 0),
            Err(BuildStop::DiskFloor)
        );
        assert_eq!(
            fits(11 * GIB, 10 * GIB, total, &floor(), 0, 0),
            Err(BuildStop::DiskFloor)
        );
        // Small disk: the byte floor (1 GiB) is above 5%.
        assert_eq!(
            fits(GIB / 2, GIB + GIB / 4, 4 * GIB, &floor(), 0, 0),
            Err(BuildStop::DiskFloor)
        );
    }

    #[test]
    fn cap_counts_the_layer_before_building() {
        let (free, total) = (500 * GIB, 1000 * GIB);
        assert_eq!(fits(GIB, free, total, &floor(), 9 * GIB, 10 * GIB), Ok(()));
        assert_eq!(
            fits(GIB + 1, free, total, &floor(), 9 * GIB, 10 * GIB),
            Err(BuildStop::Cap)
        );
        assert_eq!(fits(GIB, free, total, &floor(), 900 * GIB, 0), Ok(()));
    }

    #[test]
    fn byte_counts() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.erofs"), [0u8; 100]).unwrap();
        std::fs::write(dir.path().join("a.erofs.sha256"), [0u8; 12]).unwrap();
        assert_eq!(erofs_bytes(dir.path()), 100);
        assert_eq!(tree_bytes(dir.path()), 112);
    }

    #[test]
    fn layers_over_the_cap_are_skipped_not_built() {
        let dir = tempfile::tempdir().unwrap();
        let erofs = dir.path().join("erofs");
        let src = dir.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("f"), [0u8; 4096]).unwrap();
        let todo = vec![
            Candidate {
                chain: chain('a'),
                src: src.clone(),
                size: None, // counted: 4096 bytes
            },
            Candidate {
                chain: chain('b'),
                src,
                size: Some(1 << 40),
            },
        ];
        let limits = Limits {
            floor: DiskPressureConfig {
                min_free_bytes: 0,
                min_free_pct: 0.0,
            },
            cap: 1024,
        };
        let m = Metrics::new();
        let pass = build_within(&erofs, todo, &limits, &m, &ErofsCache::new());
        assert_eq!(pass.built, 0);
        assert!(matches!(pass.skipped, Some((_, 2))));
        assert!(erofs_on_disk(&erofs).is_empty());
        assert!(m
            .render(&Gauges::default())
            .lines()
            .any(|l| l.starts_with("containersnap_erofs_builds_deferred{") && l.ends_with(" 2")));
    }

    #[test]
    fn erofs_on_disk_lists_only_chain_files() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let a = chain('a');
        std::fs::write(erofs_path(d, &a), b"x").unwrap();
        std::fs::write(d.join("sha256_zz.erofs"), b"x").unwrap();
        std::fs::write(d.join(format!("{}.imageinfo.json", sanitize(&a))), b"{}").unwrap();
        std::fs::write(d.join(format!("{}.erofs.tmp", sanitize(&a))), b"x").unwrap();
        assert_eq!(erofs_on_disk(d), vec![(a.clone(), erofs_path(d, &a))]);
    }

    #[test]
    fn unused_erofs_is_removed_once_old() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let old = SystemTime::now() - GC_GRACE - Duration::from_secs(60);
        let plant = |c: char, when: SystemTime| {
            let chain = chain(c);
            let path = erofs_path(d, &chain);
            std::fs::write(&path, b"x").unwrap();
            std::fs::write(crate::integrity::sidecar_for(&path), b"h").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(when)
                .unwrap();
            (chain, path)
        };
        let (kept, kept_p) = plant('a', old);
        let (_, mounted_p) = plant('b', old);
        let (_, unused_p) = plant('c', old);
        let (_, recent_p) = plant('d', SystemTime::now());
        let n = remove_unused(
            d,
            &HashSet::from([kept]),
            &HashSet::from([mounted_p.clone()]),
            &ErofsCache::new(),
        );
        assert_eq!(n, 1);
        assert!(kept_p.exists() && mounted_p.exists() && recent_p.exists());
        assert!(!unused_p.exists());
        assert!(!crate::integrity::sidecar_for(&unused_p).exists());
    }
}
