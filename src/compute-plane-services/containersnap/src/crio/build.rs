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

//! Which CRI-O layers become erofs images, and when building stops.
//!
//! Only layers of images that were pulled while containersnapd ran are
//! built ([`Wanted`]): images already on the node are left alone (a GPU node
//! can hold hundreds of GB of them). The floor and cap each build must fit
//! are in [`crate::erofs_budget`].

use crate::crio::ids::image_key;
use crate::crio::storage::Scan;
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

/// A wanted image no longer on the node is forgotten after this long. A
/// pull can take a while before CRI-O records the image.
const WANTED_TTL_SECS: u64 = 24 * 3600;

/// Image keys a pull asked the trigger for, with when (Unix seconds), kept
/// in a file so a restart does not forget them.
pub struct Wanted {
    path: PathBuf,
    keys: Mutex<HashMap<String, u64>>,
}

impl Wanted {
    /// Read `path`; a missing or unreadable file starts empty.
    pub fn load(path: PathBuf) -> Self {
        let keys = match std::fs::read(&path) {
            Ok(b) => serde_json::from_slice(&b).unwrap_or_else(|e| {
                warn!("crio: {}: {}; starting empty", path.display(), e);
                HashMap::new()
            }),
            Err(_) => HashMap::new(),
        };
        Self {
            path,
            keys: Mutex::new(keys),
        }
    }

    /// Record a pull of the image with this key.
    pub fn add(&self, key: &str) -> Result<()> {
        let mut keys = self.keys.lock().unwrap();
        keys.insert(key.to_string(), now_secs());
        self.save(&keys)
    }

    /// Keys, most recently pulled first.
    pub fn newest_first(&self) -> Vec<String> {
        let keys = self.keys.lock().unwrap();
        let mut v: Vec<(&String, &u64)> = keys.iter().collect();
        v.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        v.into_iter().map(|(k, _)| k.clone()).collect()
    }

    /// Forget keys of images the node no longer holds, once older than
    /// [`WANTED_TTL_SECS`].
    pub fn prune(&self, held: &HashSet<String>) -> Result<()> {
        let now = now_secs();
        let mut keys = self.keys.lock().unwrap();
        let before = keys.len();
        keys.retain(|k, at| held.contains(k) || now.saturating_sub(*at) < WANTED_TTL_SECS);
        if keys.len() != before {
            self.save(&keys)?;
        }
        Ok(())
    }

    fn save(&self, keys: &HashMap<String, u64>) -> Result<()> {
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(keys)?)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub use crate::erofs_budget::Candidate;

/// Layers of wanted images (in `wanted` order, each image bottom up) that
/// CRI-O unpacked itself and that have no erofs image yet.
pub fn candidates(
    scan: &Scan,
    wanted: &[String],
    has_erofs: impl Fn(&str) -> bool,
) -> Vec<Candidate> {
    let mut by_key: HashMap<String, usize> = HashMap::new();
    for (i, img) in scan.images.iter().enumerate() {
        for r in &img.refs {
            by_key.entry(image_key(r)).or_insert(i);
        }
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for key in wanted {
        let Some(&i) = by_key.get(key) else {
            continue;
        };
        for l in &scan.images[i].info.layers {
            let Some(src) = scan.sources.get(&l.chain_id) else {
                continue;
            };
            if has_erofs(&l.chain_id) || !seen.insert(l.chain_id.clone()) {
                continue;
            }
            out.push(Candidate {
                chain: l.chain_id.clone(),
                src: src.clone(),
                size: l.diff_size.and_then(|s| u64::try_from(s).ok()),
            });
        }
    }
    out
}

/// Image keys of every image the node holds.
pub fn held_keys(scan: &Scan) -> HashSet<String> {
    scan.images
        .iter()
        .flat_map(|i| i.refs.iter().map(|r| image_key(r)))
        .collect()
}

/// Chain IDs of every image the node holds.
pub fn held_chains(scan: &Scan) -> HashSet<String> {
    scan.images
        .iter()
        .flat_map(|i| i.info.layers.iter().map(|l| l.chain_id.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crio::ids::chain_id;
    use crate::crio::ids::tests::digest;
    use crate::crio::storage::{Image, ImageInfo, LayerMeta};

    fn image(r: &str, diffs: &[char], size: i64) -> Image {
        let mut parent: Option<String> = None;
        let layers = diffs
            .iter()
            .map(|c| {
                let diff_id = digest(*c);
                let chain = chain_id(parent.as_deref(), &diff_id);
                parent = Some(chain.clone());
                LayerMeta {
                    chain_id: chain,
                    diff_id,
                    diff_size: Some(size),
                    compressed_digest: digest('f'),
                    compressed_size: 1,
                    compression: 2,
                }
            })
            .collect();
        Image {
            refs: vec![r.to_string()],
            info: ImageInfo { layers },
        }
    }

    fn scan_of(images: Vec<Image>) -> Scan {
        let mut scan = Scan::default();
        for img in &images {
            for l in &img.info.layers {
                scan.sources.insert(
                    l.chain_id.clone(),
                    PathBuf::from(format!("/d/{}", l.chain_id)),
                );
            }
        }
        scan.images = images;
        scan
    }

    #[test]
    fn only_wanted_images_are_built_newest_first() {
        let scan = scan_of(vec![
            image("nvcr.io/old:1", &['a', 'b'], 10),
            image("nvcr.io/new:1", &['a', 'c'], 10),
            image("nvcr.io/newer:1", &['d'], 10),
        ]);
        let wanted = vec![image_key("nvcr.io/newer:1"), image_key("nvcr.io/new:1")];
        let got: Vec<String> = candidates(&scan, &wanted, |_| false)
            .into_iter()
            .map(|c| c.chain)
            .collect();
        let new = &scan.images[1].info.layers;
        let newer = &scan.images[2].info.layers;
        // Base layer `a` is shared with the unwanted image: built once, for
        // the wanted one. The unwanted image's own layer `b` is not built.
        assert_eq!(
            got,
            vec![
                newer[0].chain_id.clone(),
                new[0].chain_id.clone(),
                new[1].chain_id.clone()
            ]
        );
    }

    #[test]
    fn built_layers_and_layers_without_source_are_skipped() {
        let mut scan = scan_of(vec![image("nvcr.io/x:1", &['a', 'b', 'c'], 10)]);
        let l = scan.images[0].info.layers.clone();
        scan.sources.remove(&l[2].chain_id); // CRI-O does not hold it unpacked
        let built = l[0].chain_id.clone();
        let got = candidates(&scan, &[image_key("nvcr.io/x:1")], |c| c == built);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].chain, l[1].chain_id);
        assert_eq!(got[0].size, Some(10));
    }

    #[test]
    fn unknown_keys_build_nothing() {
        let scan = scan_of(vec![image("nvcr.io/x:1", &['a'], 10)]);
        assert!(candidates(&scan, &[image_key("nvcr.io/y:1")], |_| false).is_empty());
    }

    #[test]
    fn wanted_persists_and_prunes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wanted.json");
        let w = Wanted::load(path.clone());
        w.add("k1").unwrap();
        w.add("k2").unwrap();
        let w = Wanted::load(path.clone());
        let mut keys = w.newest_first();
        keys.sort();
        assert_eq!(keys, vec!["k1", "k2"]);

        // An old key for an image the node no longer holds is dropped; an old
        // key still held, and a recent one, stay.
        {
            let mut k = w.keys.lock().unwrap();
            k.insert("k1".into(), 0);
            k.insert("k3".into(), 0);
        }
        w.prune(&HashSet::from(["k3".to_string()])).unwrap();
        let mut keys = Wanted::load(path).newest_first();
        keys.sort();
        assert_eq!(keys, vec!["k2", "k3"]);
    }

    #[test]
    fn corrupt_wanted_file_starts_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wanted.json");
        std::fs::write(&path, b"{not json").unwrap();
        assert!(Wanted::load(path).newest_first().is_empty());
    }
}
