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

//! OCI image manifest fetcher + per-image size cache.
//!
//! Used by the snapshotter's wait_or_pull arbitration to
//! decide whether the cluster-aggregate work for a given image
//! justifies the coordination overhead. Small images at modest N
//! are better off doing parallel registry pulls; large images or
//! high-N stampedes pay back the wait+P2P cost.
//!
//! The fetcher hits the standard OCI distribution API
//! (`GET /v2/<repo>/manifests/<reference>`), parses the manifest
//! (or a manifest list, picking the linux/amd64 entry), sums the
//! advertised layer sizes, and caches the total per image reference.
//!
//! Initial implementation: anonymous fetches only. Private-registry
//! support (bearer tokens via image-pull secrets) is a follow-up.
//! On any fetch failure the caller falls back to "coordinate by
//! default" (current behavior, no regression).

use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;
use tracing::{debug, warn};

/// How long to wait for the registry to respond. The decision needs
/// to land while wait_or_pull's settle period is still happening; we
/// run the manifest fetch in parallel with settle so as long as this
/// timeout is comparable to settle, we don't add latency.
const MANIFEST_FETCH_TIMEOUT: Duration = Duration::from_secs(3);

/// What an unsuccessful fetch returns. The cache stores Option<u64>
/// so that a known-failed lookup doesn't retry on every Prepare —
/// failure is also a cacheable result for a bounded TTL.
const NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(60);

/// Per-image total uncompressed-layer size in bytes. None means we
/// tried and failed (negatively cached for a short window so we don't
/// retry on every Prepare).
#[derive(Clone, Copy, Debug)]
struct CacheEntry {
    size: Option<u64>,
    cached_at: std::time::Instant,
}

/// Per-image-ref size cache, shared across all Prepare calls on a
/// snapshotter instance.
pub struct ImageSizeCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
    client: reqwest::Client,
}

impl ImageSizeCache {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            client: reqwest::Client::builder()
                .timeout(MANIFEST_FETCH_TIMEOUT)
                .build()
                .expect("reqwest client builder cannot fail with default config"),
        }
    }

    /// Look up the total layer size in bytes for an image reference.
    /// Returns None on any error (fetch failed, registry rate-limited,
    /// manifest unparseable). Caller treats None as "coordinate by
    /// default" — same behavior as before this cache existed.
    pub async fn size_bytes(&self, image_ref: &str) -> Option<u64> {
        if image_ref.is_empty() {
            return None;
        }
        // Cache check first; clone the entry out so we don't hold the
        // lock across the await.
        if let Some(entry) = self.lookup_cached(image_ref) {
            return entry.size;
        }

        let size = match fetch_image_size(&self.client, image_ref).await {
            Ok(b) => Some(b),
            Err(e) => {
                debug!("manifest fetch failed for {}: {}", image_ref, e);
                None
            }
        };
        self.store(image_ref, size);
        size
    }

    fn lookup_cached(&self, image_ref: &str) -> Option<CacheEntry> {
        let map = match self.entries.lock() {
            Ok(g) => g,
            Err(_) => return None,
        };
        let entry = map.get(image_ref).copied()?;
        // Negative entries expire after a short TTL so a transient
        // registry hiccup doesn't permanently disable coordination
        // for an image. Positive entries are valid forever within
        // a process lifetime — image manifests are content-addressed
        // (or at worst tag-mutable, but the size of a tag rarely
        // changes in ways that affect our decision).
        if entry.size.is_none() && entry.cached_at.elapsed() > NEGATIVE_CACHE_TTL {
            return None;
        }
        Some(entry)
    }

    fn store(&self, image_ref: &str, size: Option<u64>) {
        if let Ok(mut map) = self.entries.lock() {
            map.insert(
                image_ref.to_string(),
                CacheEntry {
                    size,
                    cached_at: std::time::Instant::now(),
                },
            );
        }
    }
}

impl Default for ImageSizeCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Split an image reference like "docker.io/vllm/vllm-openai:v0.19.1"
/// or "nvcr.io/nvidia/pytorch:24.10-py3" into (registry, repo, reference).
///
/// Rules (matching containerd's parsing):
///   - If the first component contains a "." or ":", or is "localhost",
///     treat it as a registry host. Otherwise, the registry is
///     "docker.io" (Docker Hub) and the leading component is the org.
///   - Reference is whatever follows ":" or "@" at the end; defaults
///     to "latest" if absent.
///
/// We only parse what we need to make the manifest URL; we don't
/// resolve the host's HTTPS endpoint, follow auth challenges, or
/// support manifest references by digest (yet).
fn parse_image_ref(image_ref: &str) -> Result<(String, String, String)> {
    let s = image_ref.trim();
    if s.is_empty() {
        anyhow::bail!("empty image reference");
    }

    // Split off the reference (tag or digest). Tag uses ':', digest uses '@'.
    // Digest is more specific (always has '@sha256:...'), so check it first.
    let (path, reference) = if let Some(idx) = s.rfind('@') {
        (&s[..idx], s[idx + 1..].to_string())
    } else if let Some(idx) = s.rfind(':') {
        // Careful: a registry like "host:port/repo" has a colon that
        // is NOT the reference separator. The tag-separator colon must
        // come AFTER the last '/' if any.
        let slash = s.rfind('/').unwrap_or(0);
        if idx > slash {
            (&s[..idx], s[idx + 1..].to_string())
        } else {
            (s, "latest".to_string())
        }
    } else {
        (s, "latest".to_string())
    };

    // Split registry from repo. The first slash-separated component
    // is the registry IF it contains "." or ":", or equals "localhost";
    // otherwise the registry is docker.io.
    let (registry, repo) = match path.find('/') {
        Some(idx) => {
            let head = &path[..idx];
            let tail = &path[idx + 1..];
            if head.contains('.') || head.contains(':') || head == "localhost" {
                (head.to_string(), tail.to_string())
            } else {
                // Old-style "library/foo" or "user/foo" — docker.io
                ("docker.io".to_string(), path.to_string())
            }
        }
        None => {
            // Bare "alpine" → docker.io/library/alpine.
            ("docker.io".to_string(), format!("library/{}", path))
        }
    };

    // docker.io's API host is registry-1.docker.io (the user-facing
    // docker.io is a redirect-only frontend). Normalize.
    let registry = if registry == "docker.io" {
        "registry-1.docker.io".to_string()
    } else {
        registry
    };

    // For docker.io, single-component repos need the "library/" prefix.
    let repo = if registry == "registry-1.docker.io" && !repo.contains('/') {
        format!("library/{}", repo)
    } else {
        repo
    };

    Ok((registry, repo, reference))
}

/// OCI / Docker manifest layer descriptor. We only care about size.
#[derive(Deserialize, Debug)]
struct ManifestLayer {
    #[serde(default)]
    size: u64,
}

/// A v2 manifest. Either layers (Docker schema 2) or fsLayers (older
/// schema 1, which we don't support — schema 1 doesn't carry sizes).
#[derive(Deserialize, Debug)]
struct ManifestV2 {
    #[serde(default)]
    layers: Vec<ManifestLayer>,
}

/// Manifest list entry — one per platform. We pick the linux/amd64
/// one. (Could extend to arm64 with runtime detection.)
#[derive(Deserialize, Debug)]
struct ManifestListEntry {
    digest: String,
    platform: Platform,
}

#[derive(Deserialize, Debug)]
struct Platform {
    #[serde(default)]
    architecture: String,
    #[serde(default)]
    os: String,
}

#[derive(Deserialize, Debug)]
struct ManifestList {
    #[serde(default)]
    manifests: Vec<ManifestListEntry>,
}

/// Fetch + parse the manifest, return total layer size in bytes.
async fn fetch_image_size(client: &reqwest::Client, image_ref: &str) -> Result<u64> {
    let (registry, repo, reference) = parse_image_ref(image_ref)?;
    let url = format!("https://{}/v2/{}/manifests/{}", registry, repo, reference);

    let resp = client
        .get(&url)
        .header(
            "Accept",
            // Ask for both manifest and manifest-list types; the
            // server picks one based on what the image actually is.
            "application/vnd.docker.distribution.manifest.v2+json,\
             application/vnd.docker.distribution.manifest.list.v2+json,\
             application/vnd.oci.image.manifest.v1+json,\
             application/vnd.oci.image.index.v1+json",
        )
        .send()
        .await
        .with_context(|| format!("GET {}", url))?;

    if !resp.status().is_success() {
        anyhow::bail!("manifest GET {} returned {}", url, resp.status());
    }

    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let body = resp.bytes().await.context("read manifest body")?;

    // Multi-arch: pick linux/amd64, then recurse to fetch that
    // platform's manifest.
    if content_type.contains("manifest.list") || content_type.contains("image.index") {
        let list: ManifestList = serde_json::from_slice(&body).context("parse manifest list")?;
        let chosen = list
            .manifests
            .iter()
            .find(|m| m.platform.os == "linux" && m.platform.architecture == "amd64")
            .ok_or_else(|| anyhow::anyhow!("no linux/amd64 entry in manifest list"))?;
        let nested_url = format!(
            "https://{}/v2/{}/manifests/{}",
            registry, repo, chosen.digest
        );
        let nested_resp = client
            .get(&nested_url)
            .header(
                "Accept",
                "application/vnd.docker.distribution.manifest.v2+json,\
                 application/vnd.oci.image.manifest.v1+json",
            )
            .send()
            .await
            .with_context(|| format!("GET {}", nested_url))?;
        if !nested_resp.status().is_success() {
            anyhow::bail!(
                "nested manifest GET {} returned {}",
                nested_url,
                nested_resp.status()
            );
        }
        let nested: ManifestV2 = nested_resp
            .json()
            .await
            .context("parse nested image manifest")?;
        return Ok(nested.layers.iter().map(|l| l.size).sum());
    }

    // Single-arch manifest.
    let m: ManifestV2 = serde_json::from_slice(&body).context("parse image manifest")?;
    let total: u64 = m.layers.iter().map(|l| l.size).sum();
    if total == 0 {
        warn!(
            "manifest for {} has zero total layer size — schema 1 or malformed",
            image_ref
        );
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_dockerhub_implicit() {
        let (reg, repo, refr) = parse_image_ref("alpine").unwrap();
        assert_eq!(reg, "registry-1.docker.io");
        assert_eq!(repo, "library/alpine");
        assert_eq!(refr, "latest");
    }

    #[test]
    fn parse_dockerhub_explicit() {
        let (reg, repo, refr) = parse_image_ref("docker.io/library/alpine:3.20").unwrap();
        assert_eq!(reg, "registry-1.docker.io");
        assert_eq!(repo, "library/alpine");
        assert_eq!(refr, "3.20");
    }

    #[test]
    fn parse_dockerhub_user_repo() {
        let (reg, repo, refr) = parse_image_ref("pytorch/pytorch:2.4.1").unwrap();
        assert_eq!(reg, "registry-1.docker.io");
        assert_eq!(repo, "pytorch/pytorch");
        assert_eq!(refr, "2.4.1");
    }

    #[test]
    fn parse_nvcr() {
        let (reg, repo, refr) = parse_image_ref("nvcr.io/nvidia/pytorch:24.10-py3").unwrap();
        assert_eq!(reg, "nvcr.io");
        assert_eq!(repo, "nvidia/pytorch");
        assert_eq!(refr, "24.10-py3");
    }

    #[test]
    fn parse_registry_with_port() {
        let (reg, repo, refr) = parse_image_ref("registry.example.com:5000/foo/bar:v1").unwrap();
        assert_eq!(reg, "registry.example.com:5000");
        assert_eq!(repo, "foo/bar");
        assert_eq!(refr, "v1");
    }

    #[test]
    fn parse_digest_reference() {
        let (reg, repo, refr) = parse_image_ref("docker.io/library/alpine@sha256:abc123").unwrap();
        assert_eq!(reg, "registry-1.docker.io");
        assert_eq!(repo, "library/alpine");
        assert_eq!(refr, "sha256:abc123");
    }

    #[test]
    fn parse_no_tag_defaults_to_latest() {
        let (_reg, _repo, refr) = parse_image_ref("pytorch/pytorch").unwrap();
        assert_eq!(refr, "latest");
    }

    #[test]
    fn parse_empty_is_error() {
        assert!(parse_image_ref("").is_err());
        assert!(parse_image_ref("   ").is_err());
    }

    #[tokio::test]
    async fn cache_returns_none_for_empty_ref() {
        let cache = ImageSizeCache::new();
        assert_eq!(cache.size_bytes("").await, None);
    }

    #[tokio::test]
    async fn cache_remembers_failures_briefly() {
        // Use a guaranteed-unreachable hostname so the fetch fails
        // deterministically (and quickly) within the timeout.
        let cache = ImageSizeCache::new();
        let unreachable = "unreachable.invalid.example/nope/nope:nope";
        let a = cache.size_bytes(unreachable).await;
        let b = cache.size_bytes(unreachable).await;
        assert_eq!(a, None);
        assert_eq!(b, None);
        // Both lookups should have produced the same (cached) result;
        // we can't directly assert that only one network call happened
        // without a mock, but the negative-cache code path is exercised.
    }
}
