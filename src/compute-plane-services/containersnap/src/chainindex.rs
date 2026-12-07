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

//! Chain-index — maps chain IDs to overlay snapshot paths.
//!
//! Periodically scans the overlay metadata database and builds an in-memory
//! map of committed snapshots with their chain ID labels. This index is
//! served via the HTTP /chains endpoint for peer discovery.

use crate::erofs_budget::Candidate;
use crate::overlay::{Overlay, SnapshotKind};

use anyhow::Result;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tracing::info;

/// Label key used by containerd to store the chain ID on committed snapshots.
const LABEL_SNAPSHOT_REF: &str = "containerd.io/snapshot.ref";

#[derive(Clone)]
pub struct ChainIndex {
    overlay_root: PathBuf,
    index: Arc<RwLock<HashMap<String, String>>>,
}

/// Entry returned by the /chains HTTP endpoint.
#[derive(serde::Serialize)]
pub struct ChainEntry {
    pub id: String,
    pub size: u64,
    pub erofs: bool,
}

impl ChainIndex {
    pub fn new(overlay_root: PathBuf) -> Self {
        Self {
            overlay_root,
            index: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Rebuild the index from the overlay metadata database.
    ///
    /// CRITICAL: only includes COMMITTED snapshots. Active snapshots already
    /// carry the chain_id label (set by Prepare), but their fs/ directory is
    /// still being written to by containerd's layer extraction. Building an
    /// erofs from a partial fs/ produces a tiny/empty file that mounts but
    /// is missing data — observed empirically as containers failing to find
    /// /bin/sh after a "successful" P2P pull.
    pub fn rebuild(&self, overlay: &Arc<Overlay>) -> Result<()> {
        let mut new_index = HashMap::new();

        overlay.walk(|info| {
            if info.kind != SnapshotKind::Committed {
                return Ok(());
            }
            if let Some(chain_id) = info.labels.get(LABEL_SNAPSHOT_REF) {
                if !chain_id.is_empty() {
                    let rel_path = format!("snapshots/{}/fs", info.id);
                    new_index.insert(chain_id.clone(), rel_path);
                }
            }
            Ok(())
        })?;

        let count = new_index.len();
        *self.index.write().unwrap() = new_index;

        if count > 0 {
            info!("chain-index: {} entries", count);
        }

        Ok(())
    }

    /// Replace the whole index (CRI-O mode, which has no snapshot database).
    /// Values are source dirs relative to the index root, or absolute.
    pub fn replace(&self, entries: HashMap<String, String>) {
        *self.index.write().unwrap() = entries;
    }

    /// List all chains for the HTTP API.
    pub fn list_chains(&self) -> Vec<ChainEntry> {
        let index = self.index.read().unwrap();
        let erofs_dir = self.overlay_root.join("erofs");

        index
            .keys()
            .map(|chain_id| {
                let sanitized = chain_id.replace([':', '/'], "_");
                let erofs_path = erofs_dir.join(format!("{}.erofs", sanitized));
                let (erofs_exists, size) = if erofs_path.exists() {
                    let size = std::fs::metadata(&erofs_path).map(|m| m.len()).unwrap_or(0);
                    (true, size)
                } else {
                    (false, 0)
                };

                ChainEntry {
                    id: chain_id.clone(),
                    size,
                    erofs: erofs_exists,
                }
            })
            .collect()
    }

    /// Check if a specific chain exists.
    #[allow(dead_code)] // public API; used by tests + future Discovery hooks
    pub fn has_chain(&self, chain_id: &str) -> bool {
        self.index.read().unwrap().contains_key(chain_id)
    }

    /// Does this chain have its erofs file built and on disk? Used by
    /// the pending-advertisement heartbeat loop to decide when to stop
    /// re-advertising: once the local erofs exists, the background
    /// builder will (or already did) call register_chains and promote
    /// the entry from Pending to Live.
    pub fn has_erofs(&self, chain_id: &str) -> bool {
        let sanitized = chain_id.replace([':', '/'], "_");
        self.overlay_root
            .join("erofs")
            .join(format!("{}.erofs", sanitized))
            .exists()
    }

    /// Get the snapshot map for erofs building.
    pub fn snapshot_map(&self) -> HashMap<String, String> {
        self.index.read().unwrap().clone()
    }

    /// Chains with no erofs image whose unpacked dir exists, to build in
    /// chain-ID order (stable from pass to pass). `sizes` caches each dir's
    /// byte count across passes (a committed snapshot does not change) and
    /// drops chains that left the index.
    pub fn build_candidates(&self, sizes: &mut HashMap<String, u64>) -> Vec<Candidate> {
        let chains = self.snapshot_map();
        sizes.retain(|c, _| chains.contains_key(c));
        let mut out: Vec<Candidate> = chains
            .into_iter()
            .filter(|(chain, _)| !self.has_erofs(chain))
            .filter_map(|(chain, rel)| {
                let src = self.overlay_root.join(rel);
                if !src.is_dir() {
                    return None;
                }
                let size = *sizes
                    .entry(chain.clone())
                    .or_insert_with(|| crate::erofs_budget::tree_bytes(&src));
                Some(Candidate {
                    chain,
                    src,
                    size: Some(size),
                })
            })
            .collect();
        out.sort_by(|a, b| a.chain.cmp(&b.chain));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlay::Overlay;
    use std::collections::HashMap;

    /// Regression: chain-index must skip Active snapshots. Active snapshots
    /// already carry the snapshot.ref label (set by Prepare) but their fs/
    /// dir is mid-extraction; building erofs from them produces garbage.
    /// Pre-fix, this test would have shown 1 entry instead of 0.
    #[test]
    fn test_rebuild_skips_active_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        // Active snapshot WITH a chain-id label (mimics what Prepare does
        // when containerd passes containerd.io/snapshot.ref).
        let mut labels = HashMap::new();
        labels.insert(LABEL_SNAPSHOT_REF.to_string(), "sha256:racy".to_string());
        overlay.prepare("active-key", "", labels).unwrap();

        let idx = ChainIndex::new(dir.path().to_path_buf());
        idx.rebuild(&overlay).unwrap();
        assert_eq!(
            idx.snapshot_map().len(),
            0,
            "active snapshots must not appear in chain-index until committed"
        );

        // Drop a placeholder file in fs/ so commit() passes the
        // empty-fs gate. This test is about chain-index visibility,
        // not extraction; the Active really has been "extracted" by
        // the time containerd calls Commit.
        let active = overlay.stat("active-key").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(active.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"x",
        )
        .unwrap();

        // After commit, the chain should appear.
        let mut commit_labels = HashMap::new();
        commit_labels.insert(LABEL_SNAPSHOT_REF.to_string(), "sha256:racy".to_string());
        overlay
            .commit("sha256:racy", "active-key", commit_labels)
            .unwrap();

        idx.rebuild(&overlay).unwrap();
        assert_eq!(idx.snapshot_map().len(), 1);
        assert!(idx.has_chain("sha256:racy"));
    }

    #[test]
    fn build_candidates_skip_built_and_missing_and_cache_sizes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for (id, bytes) in [("1", 10usize), ("2", 20), ("3", 30)] {
            let fs = root.join("snapshots").join(id).join("fs");
            std::fs::create_dir_all(&fs).unwrap();
            std::fs::write(fs.join("f"), vec![0u8; bytes]).unwrap();
        }
        std::fs::create_dir_all(root.join("erofs")).unwrap();
        std::fs::write(root.join("erofs/sha256_b.erofs"), b"x").unwrap();
        let idx = ChainIndex::new(root.to_path_buf());
        idx.replace(HashMap::from([
            ("sha256:c".to_string(), "snapshots/3/fs".to_string()),
            ("sha256:a".to_string(), "snapshots/1/fs".to_string()),
            ("sha256:b".to_string(), "snapshots/2/fs".to_string()), // built
            ("sha256:d".to_string(), "snapshots/9/fs".to_string()), // no dir
        ]));
        let mut sizes = HashMap::from([("sha256:gone".to_string(), 1)]);
        let got = idx.build_candidates(&mut sizes);
        let got: Vec<(&str, Option<u64>)> =
            got.iter().map(|c| (c.chain.as_str(), c.size)).collect();
        assert_eq!(got, vec![("sha256:a", Some(10)), ("sha256:c", Some(30))]);
        assert!(!sizes.contains_key("sha256:gone"));

        // A cached size is reused, not recounted.
        sizes.insert("sha256:a".to_string(), 999);
        let again = idx.build_candidates(&mut sizes);
        assert_eq!(again[0].size, Some(999));
    }
}
