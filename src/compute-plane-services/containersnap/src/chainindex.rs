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

//! Chain-index: the chain IDs this node can serve, each with the erofs
//! image (or source) it maps to. The mode's background pass replaces it;
//! it is served via the HTTP /chains endpoint for peer discovery.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

#[derive(Clone)]
pub struct ChainIndex {
    root: PathBuf,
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
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            index: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Replace the whole index.
    /// Values are source dirs relative to the index root, or absolute.
    pub fn replace(&self, entries: HashMap<String, String>) {
        *self.index.write().unwrap() = entries;
    }

    /// List all chains for the HTTP API.
    pub fn list_chains(&self) -> Vec<ChainEntry> {
        let index = self.index.read().unwrap();
        let erofs_dir = self.root.join("erofs");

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

    /// Every indexed chain and what it maps to.
    pub fn snapshot_map(&self) -> HashMap<String, String> {
        self.index.read().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replace_lists_chains_with_their_erofs_state() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("erofs")).unwrap();
        std::fs::write(dir.path().join("erofs/sha256_b.erofs"), b"x").unwrap();
        let idx = ChainIndex::new(dir.path().to_path_buf());
        idx.replace(HashMap::from([
            ("sha256:a".to_string(), "/x/a".to_string()),
            ("sha256:b".to_string(), "/x/b".to_string()),
        ]));
        assert!(idx.has_chain("sha256:a") && !idx.has_chain("sha256:c"));
        let erofs: HashMap<_, _> = idx
            .list_chains()
            .into_iter()
            .map(|e| (e.id, e.erofs))
            .collect();
        assert!(erofs["sha256:b"]);
        assert!(!erofs["sha256:a"]);
        assert_eq!(idx.snapshot_map().len(), 2);
    }
}
