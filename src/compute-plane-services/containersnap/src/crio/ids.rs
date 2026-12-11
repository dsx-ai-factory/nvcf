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

//! Identifiers derived from a layer's DiffIDs. All are pure functions of the
//! image content, so every node computes the same values without trusting a
//! peer for them.
//!
//! - chain ID: the OCI chain ID, the key containerd mode already uses for
//!   erofs images and discovery. CRI-O mode uses the same key, so an erofs
//!   image built on either runtime serves both.
//! - storage ID: the layer ID containers/image gives a layer it pulls
//!   (containers/image 5.36 `storage_dest.go` `layerID`, non-TOC case). A
//!   layer we publish must carry exactly this ID: containers/image then takes
//!   it as is instead of copying it.
//! - image key: the discovery key under which a node advertises an image
//!   reference it holds.

use sha2::{Digest, Sha256};

fn sha256_hex(s: &str) -> String {
    let d = Sha256::digest(s.as_bytes());
    d.iter().map(|b| format!("{b:02x}")).collect()
}

/// `sha256:` followed by 64 lowercase hex digits. Anything used as a file
/// name, key or ID must pass this.
pub fn is_sha256_digest(s: &str) -> bool {
    s.strip_prefix("sha256:").is_some_and(is_hex64)
}

/// 64 lowercase hex digits (a containers/storage layer ID).
pub fn is_hex64(h: &str) -> bool {
    h.len() == 64
        && h.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// OCI chain ID of a layer on top of `parent` (None for the base layer):
/// `sha256(parent + " " + diffID)`. `diff_id` must be a sha256 digest.
pub fn chain_id(parent: Option<&str>, diff_id: &str) -> String {
    match parent {
        None => diff_id.to_string(),
        Some(p) => format!("sha256:{}", sha256_hex(&format!("{p} {diff_id}"))),
    }
}

/// containers/storage layer ID containers/image assigns to a layer pulled on
/// top of `parent_id`: the DiffID's hex for a base layer, else
/// `sha256(parentID + "+" + diffIDhex)`.
pub fn storage_id(parent_id: Option<&str>, diff_id: &str) -> String {
    let hex = diff_id.strip_prefix("sha256:").unwrap_or(diff_id);
    match parent_id {
        None => hex.to_string(),
        Some(p) => sha256_hex(&format!("{p}+{hex}")),
    }
}

/// Discovery key for an image reference such as `nvcr.io/nvidia/cuda:12.4`
/// or `nvcr.io/nvidia/cuda@sha256:…`. Hashed so it is a valid key and file
/// name; the prefix keeps it from ever equalling a chain ID.
pub fn image_key(reference: &str) -> String {
    format!(
        "sha256:{}",
        sha256_hex(&format!("containersnap-image\0{reference}"))
    )
}

/// The 26-character `overlay/l/<link>` name containers/storage uses to keep
/// overlay mount options short. Any unique `[A-Z2-7]{26}` works; deriving it
/// from the layer ID keeps it stable across restarts.
pub fn link_name(storage_id: &str) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let d = Sha256::digest(format!("containersnap-link\0{storage_id}").as_bytes());
    // 26 base32 characters = 130 bits; take 5 bits at a time from the digest.
    let mut bits: u128 = 0;
    for b in &d[..16] {
        bits = (bits << 8) | u128::from(*b);
    }
    let mut out = String::with_capacity(26);
    for i in 0..26i32 {
        let shift: i32 = 125 - 5 * i;
        let v = if shift >= 0 {
            (bits >> shift) & 31
        } else {
            (bits << -shift) & 31
        };
        out.push(ALPHABET[v as usize] as char);
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn digest(c: char) -> String {
        format!("sha256:{}", c.to_string().repeat(64))
    }

    /// Layer IDs containers/image 5.36.2 (CRI-O 1.34.0) assigned on
    /// to nvcr.io/nvidia/cuda:12.4.1-base-ubuntu22.04, pulled as
    /// plain gzip: (DiffID, layer ID), bottom to top.
    pub(crate) const CUDA_LAYERS: [(&str, &str); 5] = [
        (
            "sha256:e0a9f5911802534ba097660206feabeb0247a81e409029167b30e2e1f2803b57",
            "e0a9f5911802534ba097660206feabeb0247a81e409029167b30e2e1f2803b57",
        ),
        (
            "sha256:47654eeadbc543f1dd44ebb41c6ca0954b9f1813efabdcd46b0e7f17ac4e9fd1",
            "ed7d3f7f15e5d19f6683a6ef37cfd0f3a3dfb57f85f2546d35eeeb75cb2ca89e",
        ),
        (
            "sha256:efe2b79b53de08e199a2ce107d83adc0cbdff94f605e03f5ef51f3df3ae31cfd",
            "c7ae30aa1e9a7eca0dcdf18df8e1b97d8172fb60c424afe271db4b7def450482",
        ),
        (
            "sha256:46d54736d31f4bfeb749544e22e8611dba11128bdb2cebb820a3b452b50e7d52",
            "b392983722964a2bea045aaba61d7f8f45b6a6b2bd3bd9550620e85c63f5d761",
        ),
        (
            "sha256:809d3bb9c80fb3d31d4c061ba0b38ba4e83b6329e33c2cb2bbf27251a8e527c6",
            "d81cc968e992881b53f7a3b9959298e5d459a4e8ee7f2e8bfebdf02f7a32eead",
        ),
    ];

    #[test]
    fn storage_id_matches_containers_image() {
        let mut parent: Option<String> = None;
        for (diff, want) in CUDA_LAYERS {
            let id = storage_id(parent.as_deref(), diff);
            assert_eq!(id, want);
            parent = Some(id);
        }
    }

    #[test]
    fn chain_id_follows_oci_rule() {
        let a = digest('a');
        assert_eq!(chain_id(None, &a), a);
        let b = digest('b');
        let expect = format!("sha256:{}", sha256_hex(&format!("{a} {b}")));
        assert_eq!(chain_id(Some(&a), &b), expect);
    }

    #[test]
    fn image_key_is_a_digest_and_differs_per_reference() {
        let a = image_key("nvcr.io/nvidia/cuda:12.4");
        let b = image_key("nvcr.io/nvidia/cuda:12.5");
        assert!(is_sha256_digest(&a) && is_sha256_digest(&b));
        assert_ne!(a, b);
        assert_eq!(a, image_key("nvcr.io/nvidia/cuda:12.4"));
    }

    #[test]
    fn link_name_is_26_base32_chars_and_stable() {
        let l = link_name(&"a".repeat(64));
        assert_eq!(l.len(), 26);
        assert!(l
            .bytes()
            .all(|b| b.is_ascii_uppercase() || (b'2'..=b'7').contains(&b)));
        assert_eq!(l, link_name(&"a".repeat(64)));
        assert_ne!(l, link_name(&"b".repeat(64)));
    }

    #[test]
    fn digest_validation() {
        assert!(is_sha256_digest(&digest('a')));
        assert!(!is_sha256_digest("sha256:ABC"));
        assert!(!is_sha256_digest(&format!("sha256:{}", "a".repeat(63))));
        assert!(!is_sha256_digest(&format!("sha512:{}", "a".repeat(64))));
        assert!(!is_sha256_digest(&format!("sha256:{}/..", "a".repeat(62))));
    }
}
