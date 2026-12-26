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

//! erofs image builder — converts a committed snapshot directory to an
//! erofs image suitable for P2P transfer.
//!
//! Uses the `mkfs.erofs` CLI from `erofs-utils`. A native Rust writer
//! lived here previously but produced files that mounted but failed at
//! read time (`inline data across blocks @ nid N` → kernel EUCLEAN). It
//! was removed in favor of the upstream mkfs.erofs which has been
//! battle-tested. See docs/ARCHITECTURE.md §4 for the `-Enoinline_data`
//! requirement.

use anyhow::{Context, Result};
use std::path::Path;
use tracing::warn;

/// Build an erofs image from a source directory.
///
/// Invokes `mkfs.erofs -zlz4 -Enoinline_data <dst> <src>`. The
/// `-Enoinline_data` flag disables the inline-data optimization for
/// small files, which produced kernel EUCLEAN when a small file's data
/// would span a block boundary (observed empirically on `/etc/passwd`
/// inside vLLM v0.19.1's rootfs layer).
pub fn build_image(src_dir: &Path, dst_path: &Path) -> Result<()> {
    let tmp_path = dst_path.with_extension("erofs.tmp");
    let output = std::process::Command::new("mkfs.erofs")
        .arg("-zlz4")
        .arg("-Enoinline_data")
        .arg(&tmp_path)
        .arg(src_dir)
        .output()
        .context("mkfs.erofs not found — install erofs-utils")?;

    if !output.status.success() {
        let _ = std::fs::remove_file(&tmp_path);
        anyhow::bail!(
            "mkfs.erofs failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    std::fs::rename(&tmp_path, dst_path)?;

    // Record the sha256 of what was built, replacing any earlier sidecar;
    // peers verify what they download against it. Best-effort: if this
    // fails we log and continue — the transfer layer computes it on demand.
    if let Err(e) = crate::integrity::record_sha256(dst_path) {
        warn!(
            "record_sha256 failed for {} (transfer layer will compute it): {}",
            dst_path.display(),
            e
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Smoke test: confirm `mkfs.erofs` is invokable and produces a non-empty
    /// file from a real directory. Marked `#[ignore]` because CI runners
    /// without erofs-utils installed would otherwise spuriously fail.
    #[test]
    #[ignore]
    fn test_build_image_against_real_mkfs() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("hello.txt"), b"hello world").unwrap();

        let dst = dir.path().join("test.erofs");
        build_image(&src, &dst).unwrap();

        let meta = std::fs::metadata(&dst).unwrap();
        assert!(meta.len() > 0, "erofs image should not be empty");
        // Smallest valid erofs is ~4 KB (one block of metadata).
        assert!(meta.len() >= 4096, "erofs image too small: {}", meta.len());
    }
}
