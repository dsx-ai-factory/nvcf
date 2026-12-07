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

//! End-to-end integrity for erofs transfer.
//!
//! When containersnap builds an erofs image, it writes a sidecar `<name>.sha256`
//! file holding the lowercase hex sha256 of the erofs bytes. The HTTP
//! transfer layer reads this sidecar to populate an `X-Containersnap-SHA256`
//! response header on every `/erofs/*` response. The downloading peer
//! verifies the bytes it received against that header before mounting.
//!
//! Failure mode this prevents: a peer delivers bytes that mount as a
//! valid erofs but whose contents diverge from what the source built —
//! whether from in-flight corruption, a buggy source, or a misbehaving
//! peer. Without this check, the divergence surfaces as random read
//! errors inside the running container.

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

/// Sidecar extension (kept short so it doesn't bloat the erofs/ dir listing).
const SHA_EXT: &str = "sha256";

/// Sidecar path for an erofs file (or any file): `<file>.sha256`.
pub fn sidecar_for(file_path: &Path) -> PathBuf {
    let mut s = file_path.as_os_str().to_owned();
    s.push(".");
    s.push(SHA_EXT);
    PathBuf::from(s)
}

/// Compute and persist the sha256 of `file_path`. Idempotent and cheap on
/// the hot path: if a fresh sidecar already exists it is reused; otherwise
/// the hash is computed once and the sidecar is written.
///
/// "Fresh" means the sidecar's mtime is at or after the file's mtime —
/// we never trust a sidecar that's older than its file.
pub fn ensure_sha256(file_path: &Path) -> Result<String> {
    let sidecar = sidecar_for(file_path);

    // Try the cached sidecar first.
    if let Some(cached) = read_fresh_sidecar(file_path, &sidecar) {
        return Ok(cached);
    }

    // Compute the digest by streaming the file (so we don't load
    // multi-GB erofs images into memory).
    let digest = compute_sha256(file_path)
        .with_context(|| format!("compute sha256 of {}", file_path.display()))?;

    // Best-effort write; if the sidecar can't be persisted we still return
    // the digest — the caller gets the right answer, future requests just
    // recompute.
    let _ = std::fs::write(&sidecar, &digest);

    Ok(digest)
}

/// Read the sidecar iff it exists and is at-or-newer than the file.
fn read_fresh_sidecar(file_path: &Path, sidecar: &Path) -> Option<String> {
    let file_meta = std::fs::metadata(file_path).ok()?;
    let sidecar_meta = std::fs::metadata(sidecar).ok()?;
    let file_mtime = file_meta.modified().ok()?;
    let sidecar_mtime = sidecar_meta.modified().ok()?;
    if sidecar_mtime < file_mtime {
        return None;
    }
    let s = std::fs::read_to_string(sidecar).ok()?;
    let digest = s.trim().to_string();
    if digest.len() == 64 && digest.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(digest)
    } else {
        None
    }
}

/// Stream the file through Sha256 and return the lowercase hex digest.
pub fn compute_sha256(file_path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(file_path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sidecar_for_appends_extension() {
        let p = Path::new("/var/lib/containersnap/overlay/erofs/sha256_abc.erofs");
        assert_eq!(
            sidecar_for(p),
            PathBuf::from("/var/lib/containersnap/overlay/erofs/sha256_abc.erofs.sha256")
        );
    }

    #[test]
    fn test_compute_sha256_known_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"hello world").unwrap();
        // sha256("hello world") = b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9
        let digest = compute_sha256(&path).unwrap();
        assert_eq!(
            digest,
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
    }

    #[test]
    fn test_ensure_sha256_writes_and_reuses_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"hello world").unwrap();

        // First call computes + writes sidecar.
        let d1 = ensure_sha256(&path).unwrap();
        let sidecar = sidecar_for(&path);
        assert!(sidecar.exists(), "sidecar should be written");
        let on_disk = std::fs::read_to_string(&sidecar).unwrap();
        assert_eq!(on_disk.trim(), d1);

        // Second call returns the same value from cache.
        let d2 = ensure_sha256(&path).unwrap();
        assert_eq!(d1, d2);
    }

    #[test]
    fn test_ensure_sha256_invalidates_stale_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"hello world").unwrap();

        // Plant a wrong sidecar with mtime BEFORE the file (stale).
        let sidecar = sidecar_for(&path);
        std::fs::write(&sidecar, "0".repeat(64)).unwrap();
        // Make the file newer than the sidecar.
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        let file = std::fs::File::open(&path).unwrap();
        file.set_modified(later).unwrap();

        // ensure_sha256 must ignore the stale sidecar and recompute.
        let d = ensure_sha256(&path).unwrap();
        assert_eq!(
            d,
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
        // And it should have rewritten the sidecar.
        let new_on_disk = std::fs::read_to_string(&sidecar).unwrap();
        assert_eq!(new_on_disk.trim(), d);
    }

    #[test]
    fn test_ensure_sha256_rejects_garbage_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"hello world").unwrap();

        // Plant a sidecar with garbage content (not 64 hex chars).
        let sidecar = sidecar_for(&path);
        std::fs::write(&sidecar, "not-a-real-hash").unwrap();

        // Even though the sidecar is fresh-mtime, the content is
        // invalid — we must recompute.
        let d = ensure_sha256(&path).unwrap();
        assert_eq!(
            d,
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
    }
}
