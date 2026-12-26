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

//! The images containerd holds, as layer lists ([`ImageInfo`], the document
//! peers serve at `/imageinfo/`, the same one CRI-O nodes serve).
//!
//! Names and targets come from containerd's Images API; manifests and
//! configs are read from its content store on disk, checked against their
//! digests. Layer blobs are not needed: an image whose layers containersnapd
//! injected has none.

use anyhow::{Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;

use crate::crio::ids::{chain_id, is_sha256_digest};
use crate::crio::storage::{compression_of, Image, ImageInfo, LayerMeta, Scan};
use crate::proto_types::Descriptor;

/// Manifests, indexes and configs are small; refuse anything larger.
const MAX_DOC_BYTES: u64 = 8 << 20;

const INDEX_TYPES: [&str; 2] = [
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
];

#[derive(Deserialize)]
struct Doc {
    #[serde(rename = "mediaType", default)]
    media_type: String,
    #[serde(default)]
    manifests: Option<Vec<Desc>>,
    #[serde(default)]
    config: Option<Desc>,
    #[serde(default)]
    layers: Option<Vec<Desc>>,
}

#[derive(Deserialize, Clone)]
struct Desc {
    #[serde(rename = "mediaType", default)]
    media_type: String,
    digest: String,
    #[serde(default)]
    size: i64,
    #[serde(default)]
    platform: Option<Platform>,
}

#[derive(Deserialize, Clone)]
struct Platform {
    #[serde(default)]
    architecture: String,
    #[serde(default)]
    os: String,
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

/// This node's architecture as OCI names it.
pub fn oci_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

/// Read a blob from containerd's content store (`<root>/blobs/sha256/<hex>`)
/// and check it against its digest.
fn read_blob(content_root: &Path, digest: &str) -> Result<Vec<u8>> {
    anyhow::ensure!(is_sha256_digest(digest), "malformed digest {digest}");
    let hex = &digest["sha256:".len()..];
    let path = content_root.join("blobs/sha256").join(hex);
    let len = std::fs::metadata(&path)
        .with_context(|| format!("blob {digest}"))?
        .len();
    anyhow::ensure!(len <= MAX_DOC_BYTES, "blob {digest} is {len} bytes");
    let b = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    let got = Sha256::digest(&b);
    let got: String = got.iter().map(|x| format!("{x:02x}")).collect();
    anyhow::ensure!(got == hex, "blob {digest} does not match its digest");
    Ok(b)
}

/// The layer list of the image `target` points at, for this platform, and,
/// when `target` is an index, the digest of this platform's manifest.
fn read_image(
    content_root: &Path,
    target: &Descriptor,
    arch: &str,
) -> Result<(ImageInfo, Option<String>)> {
    let mut doc: Doc = serde_json::from_slice(&read_blob(content_root, &target.digest)?)?;
    let mut platform = None;
    let media = if doc.media_type.is_empty() {
        target.media_type.clone()
    } else {
        doc.media_type.clone()
    };
    if INDEX_TYPES.contains(&media.as_str()) || doc.manifests.is_some() {
        let m = doc
            .manifests
            .unwrap_or_default()
            .into_iter()
            .find(|m| {
                m.platform
                    .as_ref()
                    .is_some_and(|p| p.os == "linux" && p.architecture == arch)
            })
            .with_context(|| format!("no linux/{arch} manifest in index {}", target.digest))?;
        doc = serde_json::from_slice(&read_blob(content_root, &m.digest)?)?;
        platform = Some(m.digest);
    }
    let layers = doc.layers.context("manifest has no layers")?;
    let config = doc.config.context("manifest has no config")?;
    let cfg: Config = serde_json::from_slice(&read_blob(content_root, &config.digest)?)?;
    let diff_ids = cfg.rootfs.map(|r| r.diff_ids).unwrap_or_default();
    anyhow::ensure!(
        diff_ids.len() == layers.len() && !layers.is_empty(),
        "{} DiffIDs vs {} manifest layers",
        diff_ids.len(),
        layers.len()
    );
    let mut out = Vec::with_capacity(layers.len());
    let mut parent: Option<String> = None;
    for (diff_id, l) in diff_ids.iter().zip(&layers) {
        anyhow::ensure!(
            is_sha256_digest(diff_id) && is_sha256_digest(&l.digest),
            "malformed digest"
        );
        let c = chain_id(parent.as_deref(), diff_id);
        out.push(LayerMeta {
            chain_id: c.clone(),
            diff_id: diff_id.clone(),
            diff_size: None,
            compressed_digest: l.digest.clone(),
            compressed_size: l.size,
            compression: compression_of(&l.media_type),
        });
        parent = Some(c);
    }
    Ok((ImageInfo { layers: out }, platform))
}

/// `name` without its tag or digest.
fn repository(name: &str) -> &str {
    if let Some((repo, _)) = name.split_once('@') {
        return repo;
    }
    match name.rfind(':') {
        Some(i) if !name[i..].contains('/') => &name[..i],
        _ => name,
    }
}

/// Group `images` (name, target) by target and read each one's layers.
/// Bare image IDs (`sha256:…`, names CRI gives the config digest) are not
/// references and are skipped; images that cannot be read are skipped too.
pub fn scan(images: &[(String, Descriptor)], content_root: &Path, arch: &str) -> Scan {
    let mut by_target: HashMap<String, (Descriptor, Vec<String>)> = HashMap::new();
    for (name, target) in images {
        if name.starts_with("sha256:") || !name.contains('/') {
            continue;
        }
        by_target
            .entry(target.digest.clone())
            .or_insert_with(|| (target.clone(), Vec::new()))
            .1
            .push(name.clone());
    }
    let mut out = Scan::default();
    let mut targets: Vec<_> = by_target.into_values().collect();
    targets.sort_by(|a, b| a.0.digest.cmp(&b.0.digest));
    for (target, mut refs) in targets {
        match read_image(content_root, &target, arch) {
            Ok((info, platform)) => {
                // containerd asks the trigger for an index's platform
                // manifest too (by digest): name the image by it as well,
                // or that request finds nothing and counts as a miss.
                if let Some(m) = platform {
                    let repos: Vec<String> =
                        refs.iter().map(|r| repository(r).to_string()).collect();
                    refs.extend(repos.into_iter().map(|r| format!("{r}@{m}")));
                }
                refs.sort();
                refs.dedup();
                out.images.push(Image { refs, info });
            }
            Err(e) => tracing::debug!("containerd: image {}: {:#}", refs.join(", "), e),
        }
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::crio::ids::tests::digest;

    /// Write `body` into a content store at `root`; returns its digest.
    pub(crate) fn put(root: &Path, body: &[u8]) -> String {
        let hex: String = Sha256::digest(body)
            .iter()
            .map(|x| format!("{x:02x}"))
            .collect();
        let dir = root.join("blobs/sha256");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(&hex), body).unwrap();
        format!("sha256:{hex}")
    }

    /// A content store holding an index (amd64 + arm64) for a 2-layer image.
    /// Returns the index descriptor and the expected amd64 layer list.
    pub(crate) fn fixture(root: &Path) -> (Descriptor, ImageInfo) {
        let d1 = digest('1');
        let d2 = digest('2');
        let config = put(
            root,
            format!(r#"{{"rootfs":{{"type":"layers","diff_ids":["{d1}","{d2}"]}}}}"#).as_bytes(),
        );
        let (b1, b2) = (digest('a'), digest('b'));
        let manifest = put(
            root,
            format!(
                r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json",
                "config":{{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"{config}","size":1}},
                "layers":[
                 {{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"{b1}","size":100}},
                 {{"mediaType":"application/vnd.oci.image.layer.v1.tar+zstd","digest":"{b2}","size":200}}]}}"#
            )
            .as_bytes(),
        );
        let other = digest('9');
        let index = put(
            root,
            format!(
                r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[
                 {{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"{other}","size":1,"platform":{{"os":"linux","architecture":"arm64"}}}},
                 {{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"{manifest}","size":1,"platform":{{"os":"linux","architecture":"amd64"}}}}]}}"#
            )
            .as_bytes(),
        );
        let c1 = chain_id(None, &d1);
        let c2 = chain_id(Some(&c1), &d2);
        let info = ImageInfo {
            layers: vec![
                LayerMeta {
                    chain_id: c1,
                    diff_id: d1,
                    diff_size: None,
                    compressed_digest: b1,
                    compressed_size: 100,
                    compression: 2,
                },
                LayerMeta {
                    chain_id: c2,
                    diff_id: d2,
                    diff_size: None,
                    compressed_digest: b2,
                    compressed_size: 200,
                    compression: 4,
                },
            ],
        };
        let target = Descriptor {
            media_type: "application/vnd.oci.image.index.v1+json".into(),
            digest: index,
            size: 0,
            annotations: Default::default(),
        };
        (target, info)
    }

    #[test]
    fn scan_reads_index_manifest_config_and_groups_refs() {
        let dir = tempfile::tempdir().unwrap();
        let (target, want) = fixture(dir.path());
        let images = vec![
            ("nvcr.io/nvidia/cuda:12".to_string(), target.clone()),
            (
                format!("nvcr.io/nvidia/cuda@{}", target.digest),
                target.clone(),
            ),
            (digest('5'), target.clone()), // bare image ID: not a reference
        ];
        let s = scan(&images, dir.path(), "amd64");
        assert_eq!(s.images.len(), 1);
        assert_eq!(s.images[0].info, want);
        want.validate().unwrap();
        // The index's amd64 manifest names the image too: containerd asks
        // the trigger for it by digest.
        let platform = {
            let index: Doc =
                serde_json::from_slice(&read_blob(dir.path(), &target.digest).unwrap()).unwrap();
            index.manifests.unwrap()[1].digest.clone()
        };
        let mut expect = vec![
            "nvcr.io/nvidia/cuda:12".to_string(),
            format!("nvcr.io/nvidia/cuda@{}", target.digest),
            format!("nvcr.io/nvidia/cuda@{platform}"),
        ];
        expect.sort();
        assert_eq!(s.images[0].refs, expect);
        assert!(s.sources.is_empty());
    }

    #[test]
    fn repository_strips_tag_and_digest() {
        assert_eq!(
            repository("docker.io/library/busybox:1.37"),
            "docker.io/library/busybox"
        );
        assert_eq!(
            repository("registry:5000/e2e/nginx:1.27"),
            "registry:5000/e2e/nginx"
        );
        assert_eq!(
            repository("registry:5000/e2e/nginx"),
            "registry:5000/e2e/nginx"
        );
        assert_eq!(
            repository("registry.example.com/x/y@sha256:abc"),
            "registry.example.com/x/y"
        );
    }

    #[test]
    fn scan_skips_missing_platform_and_tampered_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let (target, _) = fixture(dir.path());
        let images = vec![("nvcr.io/x:1".to_string(), target.clone())];
        // The index's arm64 manifest is not in the store.
        assert!(scan(&images, dir.path(), "arm64").images.is_empty());
        // A blob that no longer matches its digest is refused.
        let hex = &target.digest["sha256:".len()..];
        std::fs::write(dir.path().join("blobs/sha256").join(hex), b"{}").unwrap();
        assert!(scan(&images, dir.path(), "amd64").images.is_empty());
    }
}
