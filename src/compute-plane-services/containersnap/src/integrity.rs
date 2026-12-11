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
//! When containersnap builds or receives an erofs image, it writes a sidecar
//! `<name>.sha256` file holding the lowercase hex sha256 of the erofs bytes.
//! The HTTP transfer layer reads this sidecar to populate an
//! `X-Containersnap-SHA256` response header on every `/erofs/*` response,
//! and leaves the header out for a file that changed after its sidecar was
//! written. The downloading peer verifies the bytes it received against
//! that header before mounting, and refuses a file sent without one.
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

/// Compute the sha256 of a file just built or received and record it in
/// its sidecar, replacing any earlier one.
pub fn record_sha256(file_path: &Path) -> Result<String> {
    let digest = compute_sha256(file_path)
        .with_context(|| format!("compute sha256 of {}", file_path.display()))?;
    std::fs::write(sidecar_for(file_path), &digest)
        .with_context(|| format!("write sidecar of {}", file_path.display()))?;
    Ok(digest)
}

/// The recorded sha256 of `file_path`, to send with it. Cheap on the hot
/// path: a sidecar at least as new as the file is used as is.
///
/// A file modified after its sidecar was written is hashed again, and
/// refused if it no longer matches: serving it with a fresh hash would
/// pass a corrupted or tampered image on to every peer that fetches it.
/// With no sidecar at all, the hash is computed and recorded.
pub fn ensure_sha256(file_path: &Path) -> Result<String> {
    let sidecar = sidecar_for(file_path);
    if let Some(cached) = read_fresh_sidecar(file_path, &sidecar) {
        return Ok(cached);
    }
    let recorded = read_sidecar(&sidecar);
    let digest = compute_sha256(file_path)
        .with_context(|| format!("compute sha256 of {}", file_path.display()))?;
    if let Some(recorded) = recorded {
        anyhow::ensure!(
            recorded == digest,
            "{} changed after its sha256 was recorded ({} now, {} recorded)",
            file_path.display(),
            digest,
            recorded
        );
    }
    // Best-effort write; if the sidecar can't be persisted we still return
    // the digest — future requests just recompute.
    let _ = std::fs::write(&sidecar, &digest);
    Ok(digest)
}

/// The digest in `sidecar`, if it holds one.
fn read_sidecar(sidecar: &Path) -> Option<String> {
    let s = std::fs::read_to_string(sidecar).ok()?;
    let digest = s.trim().to_string();
    (digest.len() == 64 && digest.chars().all(|c| c.is_ascii_hexdigit())).then_some(digest)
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
    read_sidecar(sidecar)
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
    fn test_ensure_sha256_refuses_a_file_changed_after_its_hash() {
        // Found in an end-to-end test: an erofs image modified on the
        // serving node was rehashed and served, and the receiver injected
        // the corrupted layer.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"hello world").unwrap();
        let recorded = record_sha256(&path).unwrap();
        let sidecar = sidecar_for(&path);
        // The sidecar predates the file's last write.
        let age = |p: &Path| {
            let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
            std::fs::File::options()
                .write(true)
                .open(p)
                .unwrap()
                .set_modified(earlier)
                .unwrap();
        };

        // Rewritten with the same bytes: confirmed, sidecar refreshed.
        age(&sidecar);
        std::fs::write(&path, b"hello world").unwrap();
        assert_eq!(ensure_sha256(&path).unwrap(), recorded);
        assert!(read_fresh_sidecar(&path, &sidecar).is_some());

        // Changed after the hash was recorded: refused, sidecar kept.
        age(&sidecar);
        std::fs::write(&path, b"hello w0rld").unwrap();
        let err = ensure_sha256(&path).unwrap_err().to_string();
        assert!(
            err.contains("changed after its sha256 was recorded"),
            "{err}"
        );
        assert_eq!(read_sidecar(&sidecar).unwrap(), recorded);

        // Rebuilt: record_sha256 replaces the hash.
        let rebuilt = record_sha256(&path).unwrap();
        assert_ne!(rebuilt, recorded);
        assert_eq!(ensure_sha256(&path).unwrap(), rebuilt);
    }

    #[test]
    fn test_ensure_sha256_ignores_a_malformed_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        std::fs::write(sidecar_for(&path), "not a digest").unwrap();
        std::fs::write(&path, b"hello world").unwrap();
        assert_eq!(
            ensure_sha256(&path).unwrap(),
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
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
