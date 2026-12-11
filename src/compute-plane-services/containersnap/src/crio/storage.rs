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

//! Read-only view of CRI-O's containers/storage graph root.
//!
//! Format (containers/storage 1.59, as vendored by CRI-O 1.34):
//! - `overlay-images/images.json`: `[{id, names, digest, layer (top layer id)}]`
//! - `overlay-layers/{layers,volatile-layers}.json`: `[{id, parent, diff-digest, diff-size}]`
//! - `overlay-images/<id>/<name>`: image "big data"; `name` is the key itself
//!   when it is only `[.0-9a-z]`, else `=` + base64(key). The image manifest
//!   is key `manifest`, the config is key `<config digest>`.
//! - `overlay/<layer id>/diff`: the unpacked layer.
//!
//! Images that don't parse are skipped, never fatal: this runs on a live store.

use super::ids::{chain_id, is_hex64, is_sha256_digest, storage_id};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use tracing::debug;

/// One layer of an image, as a peer needs it to publish the layer: identity
/// (chain ID, DiffID) and the digests containers/image matches on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerMeta {
    pub chain_id: String,
    pub diff_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_size: Option<i64>,
    /// Digest and size of the blob in the registry (the manifest entry).
    pub compressed_digest: String,
    pub compressed_size: i64,
    /// containers/storage `compression` value of the blob's media type.
    #[serde(default)]
    pub compression: u8,
}

/// An image's layers, bottom to top: the `/imageinfo/` document peers serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageInfo {
    pub layers: Vec<LayerMeta>,
}

impl ImageInfo {
    /// Every chain ID must follow from the DiffIDs below it, and every digest
    /// must be well formed: a peer's document is checked before any use.
    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(!self.layers.is_empty(), "no layers");
        let mut parent: Option<String> = None;
        for l in &self.layers {
            anyhow::ensure!(
                is_sha256_digest(&l.diff_id) && is_sha256_digest(&l.compressed_digest),
                "malformed digest"
            );
            anyhow::ensure!(l.compressed_size >= 0, "negative size");
            let want = chain_id(parent.as_deref(), &l.diff_id);
            anyhow::ensure!(l.chain_id == want, "chain ID does not follow from DiffIDs");
            parent = Some(want);
        }
        Ok(())
    }

    /// containers/storage layer IDs, bottom to top.
    pub fn storage_ids(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::with_capacity(self.layers.len());
        for l in &self.layers {
            let id = storage_id(out.last().map(String::as_str), &l.diff_id);
            out.push(id);
        }
        out
    }
}

/// An image CRI-O holds: the references it answers to and its layers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    pub refs: Vec<String>,
    pub info: ImageInfo,
}

#[derive(Debug, Default)]
pub struct Scan {
    pub images: Vec<Image>,
    /// chain ID → unpacked `diff` dir, for layers CRI-O unpacked itself.
    pub sources: HashMap<String, PathBuf>,
    /// Layer IDs the main store references but does not hold itself: image
    /// top layers and parents of its own layers. Our published layers in
    /// this set (and their parents) must stay.
    pub external_refs: HashSet<String>,
}

#[derive(Deserialize)]
struct ImageRec {
    id: String,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    digest: Option<String>,
    #[serde(default)]
    digests: Vec<String>,
    #[serde(default)]
    layer: Option<String>,
}

#[derive(Deserialize)]
struct LayerRec {
    id: String,
    #[serde(default)]
    parent: Option<String>,
    #[serde(rename = "diff-size", default)]
    diff_size: Option<i64>,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    config: Option<Descriptor>,
    #[serde(default)]
    layers: Option<Vec<Descriptor>>,
}

#[derive(Deserialize)]
struct Descriptor {
    digest: String,
    #[serde(default)]
    size: i64,
    #[serde(rename = "mediaType", default)]
    media_type: String,
}

#[derive(Deserialize)]
struct Config {
    #[serde(default)]
    rootfs: Option<RootFs>,
}

#[derive(Deserialize)]
struct RootFs {
    #[serde(default)]
    diff_ids: Vec<String>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

/// Read a JSON array file; a missing file is an empty list.
pub(crate) fn read_json_list<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Vec<T>> {
    match std::fs::read(path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
    }
}

fn read_layers(graphroot: &Path) -> Result<HashMap<String, LayerRec>> {
    let dir = graphroot.join("overlay-layers");
    let mut layers = HashMap::new();
    for file in ["layers.json", "volatile-layers.json"] {
        for l in read_json_list::<LayerRec>(&dir.join(file))? {
            layers.insert(l.id.clone(), l);
        }
    }
    Ok(layers)
}

/// File name containers/storage uses for an image big-data key.
fn big_data_file_name(key: &str) -> String {
    if key
        .bytes()
        .all(|b| b == b'.' || b.is_ascii_digit() || b.is_ascii_lowercase())
    {
        key.to_string()
    } else {
        format!("={}", base64_std(key.as_bytes()))
    }
}

/// Standard base64 with padding (RFC 4648 §4), as Go's base64.StdEncoding.
fn base64_std(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// containers/storage (`pkg/archive`) compression value of a layer media type.
pub(crate) fn compression_of(media_type: &str) -> u8 {
    if media_type.ends_with("gzip") {
        2
    } else if media_type.ends_with("zstd") {
        4
    } else {
        0
    }
}

/// `repo:tag` → `repo`; `repo@digest` → `repo`. The tag colon is the one
/// after the last `/` (a registry host may carry a port).
fn repository(name: &str) -> &str {
    let name = name.split('@').next().unwrap_or(name);
    let slash = name.rfind('/').map_or(0, |i| i + 1);
    match name[slash..].rfind(':') {
        Some(i) => &name[..slash + i],
        None => name,
    }
}

/// References an image answers to: each name, plus `repo@digest` for each
/// manifest digest.
fn references(img: &ImageRec) -> Vec<String> {
    let mut refs: Vec<String> = Vec::new();
    let digests: Vec<&String> = img.digest.iter().chain(img.digests.iter()).collect();
    for name in &img.names {
        refs.push(name.clone());
        for d in &digests {
            if is_sha256_digest(d) {
                refs.push(format!("{}@{}", repository(name), d));
            }
        }
    }
    refs.sort();
    refs.dedup();
    refs
}

/// Scan CRI-O's store. `published` holds the layers of our read-only store,
/// by ID: an image whose layers are there still lists them.
pub fn scan(graphroot: &Path, published: &HashMap<String, PublishedLayer>) -> Result<Scan> {
    let images: Vec<ImageRec> =
        read_json_list(&graphroot.join("overlay-images").join("images.json"))?;
    let layers = read_layers(graphroot)?;

    let mut scan = Scan::default();
    for l in layers.values() {
        if let Some(p) = l.parent.as_deref().filter(|p| !layers.contains_key(*p)) {
            scan.external_refs.insert(p.to_string());
        }
    }
    for img in &images {
        let Some(top) = img.layer.as_deref().filter(|t| !t.is_empty()) else {
            continue;
        };
        if !layers.contains_key(top) {
            scan.external_refs.insert(top.to_string());
        }
        match read_image(graphroot, img, top, &layers, published) {
            Ok(info) => {
                for (l, id) in info.layers.iter().zip(info.storage_ids()) {
                    let diff = graphroot.join("overlay").join(&id).join("diff");
                    if layers.contains_key(&id) && diff.is_dir() {
                        scan.sources.entry(l.chain_id.clone()).or_insert(diff);
                    }
                }
                scan.images.push(Image {
                    refs: references(img),
                    info,
                });
            }
            Err(e) => debug!("crio scan: skip image {}: {:#}", img.id, e),
        }
    }
    Ok(scan)
}

/// What we keep for each layer of our read-only store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedLayer {
    pub parent: Option<String>,
    pub diff_size: Option<i64>,
}

fn read_image(
    graphroot: &Path,
    img: &ImageRec,
    top: &str,
    layers: &HashMap<String, LayerRec>,
    published: &HashMap<String, PublishedLayer>,
) -> Result<ImageInfo> {
    // Image ids are hex; refuse anything that could walk out of the dir.
    anyhow::ensure!(is_hex64(&img.id), "unexpected image id");
    let img_dir = graphroot.join("overlay-images").join(&img.id);
    let manifest: Manifest = read_json(&img_dir.join(big_data_file_name("manifest")))?;
    let mlayers = manifest.layers.context("manifest has no layers (index?)")?;
    let config = manifest
        .config
        .filter(|c| is_sha256_digest(&c.digest))
        .context("manifest has no config digest")?;
    let diff_ids = read_json::<Config>(&img_dir.join(big_data_file_name(&config.digest)))?
        .rootfs
        .map(|r| r.diff_ids)
        .unwrap_or_default();
    anyhow::ensure!(
        diff_ids.len() == mlayers.len(),
        "{} DiffIDs vs {} manifest layers",
        diff_ids.len(),
        mlayers.len()
    );

    let mut out = Vec::with_capacity(mlayers.len());
    let mut chain: Option<String> = None;
    let mut sid: Option<String> = None;
    for (diff_id, ml) in diff_ids.iter().zip(&mlayers) {
        anyhow::ensure!(
            is_sha256_digest(diff_id) && is_sha256_digest(&ml.digest),
            "malformed digest"
        );
        let c = chain_id(chain.as_deref(), diff_id);
        let s = storage_id(sid.as_deref(), diff_id);
        let diff_size = layers
            .get(&s)
            .map(|l| l.diff_size)
            .or_else(|| published.get(&s).map(|p| p.diff_size))
            .flatten();
        out.push(LayerMeta {
            chain_id: c.clone(),
            diff_id: diff_id.clone(),
            diff_size,
            compressed_digest: ml.digest.clone(),
            compressed_size: ml.size,
            compression: compression_of(&ml.media_type),
        });
        chain = Some(c);
        sid = Some(s);
    }
    // Layers pulled by TOC (zstd:chunked partial pulls) get other IDs; we
    // only serve images whose IDs we can reproduce.
    anyhow::ensure!(
        sid.as_deref() == Some(top),
        "top layer {} is not the one DiffIDs give ({:?})",
        top,
        sid
    );
    Ok(ImageInfo { layers: out })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::crio::ids::tests::{digest, CUDA_LAYERS};

    /// Lay out a graph root holding one image with the CUDA layers (all of
    /// them in this store unless `in_store` says otherwise).
    pub(crate) fn fixture(root: &Path, image_id: &str, in_store: &[bool; 5]) {
        let mut recs = Vec::new();
        let mut parent: Option<&str> = None;
        for ((_, id), here) in CUDA_LAYERS.iter().zip(in_store) {
            if *here {
                let mut v = serde_json::json!({"id": id, "diff-size": 10});
                if let Some(p) = parent {
                    v["parent"] = serde_json::json!(p);
                }
                recs.push(v);
                std::fs::create_dir_all(root.join("overlay").join(id).join("diff")).unwrap();
            }
            parent = Some(id);
        }
        std::fs::create_dir_all(root.join("overlay-layers")).unwrap();
        std::fs::write(
            root.join("overlay-layers/layers.json"),
            serde_json::to_vec(&recs).unwrap(),
        )
        .unwrap();
        let img_dir = root.join("overlay-images").join(image_id);
        std::fs::create_dir_all(&img_dir).unwrap();
        std::fs::write(
            root.join("overlay-images/images.json"),
            serde_json::to_vec(&serde_json::json!([{
                "id": image_id,
                "names": ["nvcr.io/nvidia/cuda:12.4"],
                "digest": digest('e'),
                "layer": CUDA_LAYERS[4].1,
            }]))
            .unwrap(),
        )
        .unwrap();
        let mlayers: Vec<serde_json::Value> = (0..5)
            .map(|_| {
                serde_json::json!({
                    "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                    "digest": digest('c'), "size": 123})
            })
            .collect();
        std::fs::write(
            img_dir.join("manifest"),
            serde_json::to_vec(
                &serde_json::json!({"config": {"digest": digest('f')}, "layers": mlayers}),
            )
            .unwrap(),
        )
        .unwrap();
        let diff_ids: Vec<&str> = CUDA_LAYERS.iter().map(|(d, _)| *d).collect();
        std::fs::write(
            img_dir.join(big_data_file_name(&digest('f'))),
            serde_json::to_vec(&serde_json::json!({"rootfs": {"diff_ids": diff_ids}})).unwrap(),
        )
        .unwrap();
    }

    const IMG: &str = "ca14dc8401b66a20e1ca678268250834c5c66ac3f458dd570088bb681444ffc0";

    #[test]
    fn base64_matches_go_std_encoding() {
        assert_eq!(base64_std(b""), "");
        assert_eq!(base64_std(b"f"), "Zg==");
        assert_eq!(base64_std(b"fo"), "Zm8=");
        assert_eq!(base64_std(b"foo"), "Zm9v");
        assert_eq!(base64_std(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn big_data_file_name_matches_containers_storage() {
        assert_eq!(big_data_file_name("manifest"), "manifest");
        assert_eq!(big_data_file_name("sha256:ab"), "=c2hhMjU2OmFi");
    }

    #[test]
    fn repository_strips_tag_and_digest_but_not_port() {
        assert_eq!(
            repository("nvcr.io/nvidia/cuda:12.4"),
            "nvcr.io/nvidia/cuda"
        );
        assert_eq!(
            repository("127.0.0.1:5000/test/cuda:orig"),
            "127.0.0.1:5000/test/cuda"
        );
        assert_eq!(
            repository("127.0.0.1:5000/test/cuda"),
            "127.0.0.1:5000/test/cuda"
        );
        assert_eq!(
            repository(&format!("docker.io/library/busybox@{}", digest('a'))),
            "docker.io/library/busybox"
        );
    }

    #[test]
    fn scan_reports_refs_layers_and_sources() {
        let dir = tempfile::tempdir().unwrap();
        fixture(dir.path(), IMG, &[true; 5]);
        let s = scan(dir.path(), &HashMap::new()).unwrap();
        assert_eq!(s.images.len(), 1);
        let img = &s.images[0];
        assert_eq!(
            img.refs,
            vec![
                "nvcr.io/nvidia/cuda:12.4".to_string(),
                format!("nvcr.io/nvidia/cuda@{}", digest('e')),
            ]
        );
        img.info.validate().unwrap();
        let ids: Vec<&str> = CUDA_LAYERS.iter().map(|(_, id)| *id).collect();
        assert_eq!(img.info.storage_ids(), ids);
        assert_eq!(img.info.layers[0].diff_size, Some(10));
        assert_eq!(img.info.layers[0].compression, 2);
        assert_eq!(s.sources.len(), 5);
        assert!(s.external_refs.is_empty());
    }

    #[test]
    fn scan_of_image_on_published_layers_has_no_sources_and_refs_them() {
        let dir = tempfile::tempdir().unwrap();
        fixture(dir.path(), IMG, &[false; 5]);
        let s = scan(dir.path(), &HashMap::new()).unwrap();
        assert_eq!(s.images.len(), 1);
        assert!(s.sources.is_empty());
        assert_eq!(
            s.external_refs,
            HashSet::from([CUDA_LAYERS[4].1.to_string()])
        );
    }

    #[test]
    fn scan_records_published_parent_of_a_pulled_layer() {
        let dir = tempfile::tempdir().unwrap();
        // Bottom 3 layers came from our store, top 2 were pulled.
        fixture(dir.path(), IMG, &[false, false, false, true, true]);
        let s = scan(dir.path(), &HashMap::new()).unwrap();
        assert_eq!(s.sources.len(), 2);
        assert_eq!(
            s.external_refs,
            HashSet::from([CUDA_LAYERS[2].1.to_string()])
        );
    }

    #[test]
    fn scan_skips_image_whose_ids_do_not_follow_from_diff_ids() {
        let dir = tempfile::tempdir().unwrap();
        fixture(dir.path(), IMG, &[true; 5]);
        let p = dir.path().join("overlay-images/images.json");
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v[0]["layer"] = serde_json::json!("f".repeat(64));
        std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
        assert!(scan(dir.path(), &HashMap::new()).unwrap().images.is_empty());
    }

    #[test]
    fn scan_of_empty_graphroot_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let s = scan(dir.path(), &HashMap::new()).unwrap();
        assert!(s.images.is_empty() && s.sources.is_empty());
    }

    #[test]
    fn image_info_validate_rejects_forged_chain() {
        let dir = tempfile::tempdir().unwrap();
        fixture(dir.path(), IMG, &[true; 5]);
        let mut info = scan(dir.path(), &HashMap::new()).unwrap().images[0]
            .info
            .clone();
        info.validate().unwrap();
        info.layers[2].chain_id = digest('x');
        assert!(info.validate().is_err());
        let mut info2 = ImageInfo { layers: vec![] };
        assert!(info2.validate().is_err());
        info2.layers = info.layers[..1].to_vec();
        info2.layers[0].compressed_size = -1;
        assert!(info2.validate().is_err());
    }
}
