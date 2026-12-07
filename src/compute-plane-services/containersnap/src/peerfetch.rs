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

//! Download one erofs image from peers and verify it.
//!
//! Shared by the containerd snapshotter (`Prepare`) and CRI-O mode (pull
//! trigger). Both key erofs images by the layer's OCI chain ID.

use crate::cache::ErofsCache;
use crate::discovery::{Discovery, PeerInfo};
use crate::metrics::Metrics;
use crate::transfer;
use anyhow::Result;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{info, warn};

/// File name stem used for a key on disk and in peer URLs: `sha256:abc` → `sha256_abc`.
pub fn sanitize(key: &str) -> String {
    key.replace([':', '/'], "_")
}

/// A verified erofs image now on local disk.
pub struct Fetched {
    pub path: PathBuf,
    pub size: u64,
    pub peer: PeerInfo,
    pub download_time: Duration,
}

/// Find a peer that serves `key`, download its erofs image into `erofs_dir`,
/// and verify it. Fails if no peer has the key or the bytes don't verify; the
/// caller then falls back to the registry.
///
/// Transport: when `bt_port` is set and ≥2 peers hold the key, swarm via the
/// BT peer-wire protocol (every 256 KiB piece verified by SHA-256); otherwise,
/// or if BT fails, one HTTP source with an end-to-end SHA-256 check.
pub async fn fetch_erofs(
    discovery: &dyn Discovery,
    key: &str,
    erofs_dir: &Path,
    bt_port: u16,
    metrics: &Metrics,
    erofs_cache: &ErofsCache,
) -> Result<Fetched> {
    let peers = discovery.find_peers(key).await?;
    if peers.is_empty() {
        anyhow::bail!("no peer has {}", key);
    }

    // Select the best peer (subnet affinity + load).
    let my_addr = crate::detect_local_ip();
    let peer = crate::discovery::select_peer(&peers, my_addr)
        .ok_or_else(|| anyhow::anyhow!("no suitable peer for {}", key))?
        .clone();

    let sanitized = sanitize(key);
    std::fs::create_dir_all(erofs_dir)?;
    let erofs_local = erofs_dir.join(format!("{}.erofs", sanitized));
    let erofs_url = format!(
        "http://{}:{}/erofs/{}.erofs",
        peer.addr, peer.port, sanitized
    );

    let start = std::time::Instant::now();
    // A peer without --bt-port answers /bt/info with 404, so fetch fails
    // and we fall back to HTTP: BT never blocks adoption.
    let result = if bt_port > 0 && peers.len() >= 2 {
        match bt_fetch(&peers, &peer, bt_port, my_addr, key, &erofs_local).await {
            Ok(r) => {
                info!(
                    "fetched {} via BT swarm ({} peers, {} MB)",
                    key,
                    peers.len(),
                    r.size / 1_000_000
                );
                r
            }
            Err(e) => {
                warn!("BT swarm for {} failed ({}); falling back to HTTP", key, e);
                // Clear any partial artifact the BT path may have left.
                let _ = std::fs::remove_file(&erofs_local);
                transfer::parallel_download(&erofs_url, &erofs_local, 8).await?
            }
        }
    } else {
        transfer::parallel_download(&erofs_url, &erofs_local, 8).await?
    };
    let size = result.size;
    let download_time = start.elapsed();

    // End-to-end integrity check: if the source advertised a sha256 in its
    // response headers, our received bytes must match. A mismatch means a
    // network bit-flip or a divergent peer; refuse the file.
    if let Some(expected) = result.source_sha256.as_ref() {
        match crate::integrity::compute_sha256(&erofs_local) {
            Ok(actual) if actual == *expected => {
                // Trusted: write the sidecar so we don't hash it again when a
                // downstream peer asks us for this same erofs.
                let _ = std::fs::write(crate::integrity::sidecar_for(&erofs_local), &actual);
            }
            Ok(actual) => {
                metrics.inc_p2p_checksum_mismatch();
                let _ = std::fs::remove_file(&erofs_local);
                anyhow::bail!(
                    "erofs sha256 mismatch for {}: source advertised {}, got {}",
                    key,
                    expected,
                    actual
                );
            }
            Err(e) => {
                let _ = std::fs::remove_file(&erofs_local);
                anyhow::bail!("compute sha256 of {}: {}", erofs_local.display(), e);
            }
        }
    }

    // Counted only when the download (and integrity check) succeeded.
    metrics.inc_p2p_adopted(size);
    // Successful adoption = recently used, for LRU purposes.
    erofs_cache.mark_used(&erofs_local);

    Ok(Fetched {
        path: erofs_local,
        size,
        peer,
        download_time,
    })
}

/// Swarm-download an erofs image from all `peers` via the BT peer wire.
/// Piece info (piece count + per-piece SHA-256) comes from `info_peer`.
async fn bt_fetch(
    peers: &[PeerInfo],
    info_peer: &PeerInfo,
    bt_port: u16,
    my_addr: std::net::IpAddr,
    key: &str,
    erofs_local: &Path,
) -> Result<transfer::DownloadResult> {
    let piece_info = transfer::fetch_bt_piece_info(info_peer.addr, info_peer.port, key).await?;
    transfer::bt_download(&piece_info, peers, bt_port, my_addr, erofs_local).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_replaces_colon_and_slash() {
        assert_eq!(sanitize("sha256:abc"), "sha256_abc");
        assert_eq!(sanitize("a/b:c"), "a_b_c");
    }
}
