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

//! Ask the running CRI-O whether it loaded our read-only store.
//!
//! CRI-O reads `storage.conf` `additionalimagestores` only when it starts
//! (its SIGHUP reload does not cover storage), so listing the store takes
//! effect at CRI-O's next start. Its running configuration, served on its
//! socket at `GET /config` (what `crio status config` prints), lists every
//! additional image store as a storage option `overlay.imagestore=<path>`.

use anyhow::{Context, Result};
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(2);

/// Whether the CRI-O serving `socket` runs with `store` as an additional
/// image store.
pub fn store_loaded(socket: &Path, store: &Path) -> Result<bool> {
    let mut s =
        UnixStream::connect(socket).with_context(|| format!("connect {}", socket.display()))?;
    s.set_read_timeout(Some(TIMEOUT))?;
    s.set_write_timeout(Some(TIMEOUT))?;
    // HTTP/1.0: the reply is not chunked and ends when the socket closes.
    s.write_all(b"GET /config HTTP/1.0\r\nHost: crio\r\n\r\n")?;
    let mut reply = String::new();
    s.read_to_string(&mut reply).context("read CRI-O /config")?;
    let (head, body) = reply
        .split_once("\r\n\r\n")
        .context("CRI-O /config: no HTTP header")?;
    anyhow::ensure!(
        head.starts_with("HTTP/1.0 200") || head.starts_with("HTTP/1.1 200"),
        "CRI-O /config: {}",
        head.lines().next().unwrap_or("")
    );
    Ok(config_lists_store(body, &store.to_string_lossy()))
}

/// Whether CRI-O's TOML configuration has a `storage_option` entry
/// `<driver>.imagestore=<store>`.
pub fn config_lists_store(config: &str, store: &str) -> bool {
    let Some(start) = config.find("storage_option") else {
        return false;
    };
    let rest = &config[start..];
    let Some(open) = rest.find('[') else {
        return false;
    };
    let Some(close) = rest[open..].find(']') else {
        return false;
    };
    rest[open + 1..open + close]
        .split(',')
        .map(|e| e.trim().trim_matches('"'))
        .filter_map(|e| e.split_once('='))
        .any(|(k, v)| (k == "imagestore" || k.ends_with(".imagestore")) && v == store)
}

#[cfg(test)]
mod tests {
    use super::*;

    const STORE: &str = "/var/lib/containersnap/crio/store";

    #[test]
    fn finds_store_in_running_config() {
        // As printed by `crio status config` (CRI-O 1.34.0) on the test node.
        let cfg = "[crio]\n  root = \"/var/lib/containers/storage\"\n  imagestore = \"\"\n  storage_driver = \"overlay\"\n  storage_option = [\"overlay.imagestore=/var/lib/containersnap/crio/store\", \"overlay.mountopt=nodev\"]\n";
        assert!(config_lists_store(cfg, STORE));
    }

    #[test]
    fn multi_line_array() {
        let cfg = "storage_option = [\n  \"overlay.mountopt=nodev\",\n  \"overlay.imagestore=/var/lib/containersnap/crio/store\",\n]\n";
        assert!(config_lists_store(cfg, STORE));
    }

    #[test]
    fn other_or_no_store() {
        assert!(!config_lists_store(
            "storage_option = [\"overlay.mountopt=nodev\"]\n",
            STORE
        ));
        assert!(!config_lists_store(
            "storage_option = [\"overlay.imagestore=/var/lib/containersnap/crio/store2\"]\n",
            STORE
        ));
        // The graph root's own image store is a different setting.
        assert!(!config_lists_store(
            "imagestore = \"/var/lib/containersnap/crio/store\"\nstorage_option = []\n",
            STORE
        ));
        assert!(!config_lists_store("[crio]\n", STORE));
    }
}
