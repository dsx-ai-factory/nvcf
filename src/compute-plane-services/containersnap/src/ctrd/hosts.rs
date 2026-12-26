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

//! Our entry in containerd's registry host files
//! (`<config_path>/<registry>/hosts.toml`): the pull trigger on 127.0.0.1,
//! listed first so containerd asks it before any other host.
//!
//! containerd's CRI reads these files on every pull (`config_path`), so the
//! entry takes effect at once: containerd is never restarted. Other tools
//! write these files too (NVCF's container cache rewrites them when its
//! pod starts), so the entry is checked and put back on every tick, and
//! only the lines between our markers are ever ours.
//!
//! The file edited is the one containerd would read, found the way it finds
//! it (`config.HostDirFromRoot`, `hostDirFromRoots`): `config_path` is a
//! list of roots, and in each, `<host>_<port>_`, then `<host>`, then
//! `_default`; the first root with any of them wins. A registry with no
//! file of its own gets one, made from the `_default` file it would
//! otherwise use, so a mirror configured there still applies.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

const BEGIN: &str = "# containersnap: begin (pull trigger; managed by containersnapd)";
const END: &str = "# containersnap: end";
/// First line of a file we created because the registry had none.
const CREATED: &str = "# containersnap: created this file";

fn block(port: u16) -> String {
    format!("{BEGIN}\n[host.\"http://127.0.0.1:{port}\"]\n  capabilities = [\"resolve\"]\n{END}\n")
}

/// `text` without our block.
fn without_block(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut inside = false;
    for line in text.split_inclusive('\n') {
        let t = line.trim_end();
        if t == BEGIN {
            inside = true;
        } else if inside && t == END {
            inside = false;
        } else if !inside {
            out.push_str(line);
        }
    }
    out
}

/// `text` with our block as the first host: after the top-level keys
/// (`server = …`), before the first table. TOML puts every key after a
/// table header into that table, so the block cannot go above them.
pub fn with_block(text: &str, port: u16) -> String {
    let base = without_block(text);
    let mut out = String::with_capacity(base.len() + 128);
    let mut placed = false;
    for line in base.split_inclusive('\n') {
        if !placed && line.trim_start().starts_with('[') {
            out.push_str(&block(port));
            placed = true;
        }
        out.push_str(line);
    }
    if !placed {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(&block(port));
    }
    out
}

/// The roots in a `config_path` value (a `:`-separated list).
pub fn roots(config_path: &str) -> Vec<PathBuf> {
    std::env::split_paths(config_path)
        .filter(|p| !p.as_os_str().is_empty())
        .collect()
}

/// The directory names containerd tries for `registry`, most specific
/// first (`hostPaths` in containerd's config_unix.go), without `_default`.
fn registry_dirs(registry: &str) -> Vec<String> {
    let mut out = Vec::with_capacity(2);
    if let Some(i) = registry.rfind(':').filter(|&i| i > 0) {
        out.push(format!("{}_{}_", &registry[..i], &registry[i + 1..]));
    }
    out.push(registry.to_string());
    out
}

/// Where containerd looks for `registry`'s hosts, as it decides it.
enum Found {
    /// The registry's own directory.
    Own(PathBuf),
    /// No own directory; this root's `_default` applies.
    Default { root: PathBuf, dir: PathBuf },
    /// Nothing anywhere: containerd uses the registry itself.
    Nothing,
}

fn find(roots: &[PathBuf], registry: &str) -> Found {
    for root in roots {
        for name in registry_dirs(registry) {
            let d = root.join(name);
            if d.exists() {
                return Found::Own(d);
            }
        }
        let d = root.join("_default");
        if d.exists() {
            return Found::Default {
                root: root.clone(),
                dir: d,
            };
        }
    }
    Found::Nothing
}

fn write_atomic(path: &Path, body: &str) -> Result<()> {
    let tmp = path.with_extension("toml.containersnap-tmp");
    std::fs::write(&tmp, body).with_context(|| format!("write {}", tmp.display()))?;
    std::fs::rename(&tmp, path).with_context(|| format!("rename to {}", path.display()))
}

fn read_or_empty(path: &Path) -> Result<String> {
    match std::fs::read_to_string(path) {
        Ok(t) => Ok(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
    }
}

/// What a file we create for a registry holds: our marker and whatever the
/// `_default` file it shadows says (nothing if there is none: containerd
/// then talks to the registry itself, as it would have).
fn created_body(default_dir: Option<&Path>) -> Result<String> {
    let base = match default_dir {
        Some(d) => read_or_empty(&d.join("hosts.toml"))?,
        None => String::new(),
    };
    let mut out = format!("{CREATED}\n");
    out.push_str(&without_block(&base));
    Ok(out)
}

/// Make our block the first host in the hosts.toml containerd reads for
/// `registry`, creating the registry's own file when it has none. Returns
/// the file, and whether it changed.
pub fn ensure(roots: &[PathBuf], registry: &str, port: u16) -> Result<(PathBuf, bool)> {
    anyhow::ensure!(!roots.is_empty(), "no config_path root");
    let (path, text) = match find(roots, registry) {
        Found::Own(dir) => {
            let path = dir.join("hosts.toml");
            let text = read_or_empty(&path)?;
            // A file we made follows the `_default` it shadows.
            let text = if text.starts_with(CREATED) {
                let root = dir.parent().unwrap_or(&roots[0]);
                let def = root.join("_default");
                created_body(def.exists().then_some(def.as_path()))?
            } else {
                text
            };
            (path, text)
        }
        Found::Default { root, dir } => {
            let path = root.join(registry).join("hosts.toml");
            (path, created_body(Some(&dir))?)
        }
        Found::Nothing => (
            roots[0].join(registry).join("hosts.toml"),
            created_body(None)?,
        ),
    };
    let want = with_block(&text, port);
    if read_or_empty(&path)? == want {
        return Ok((path, false));
    }
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    }
    write_atomic(&path, &want)?;
    Ok((path, true))
}

/// Take our block out of every hosts.toml `registry` has under `roots`;
/// delete files we created. Returns whether anything changed.
pub fn remove(roots: &[PathBuf], registry: &str) -> Result<bool> {
    let mut changed = false;
    for root in roots {
        for name in registry_dirs(registry) {
            let path = root.join(name).join("hosts.toml");
            let text = read_or_empty(&path)?;
            if text.starts_with(CREATED) {
                std::fs::remove_file(&path)
                    .with_context(|| format!("remove {}", path.display()))?;
                if let Some(dir) = path.parent() {
                    let _ = std::fs::remove_dir(dir); // only if empty
                }
                changed = true;
                continue;
            }
            let rest = without_block(&text);
            if rest != text {
                write_atomic(&path, &rest)?;
                changed = true;
            }
        }
    }
    Ok(changed)
}

/// Registries named by `--allow-refs` prefixes (`nvcr.io/` → `nvcr.io`).
pub fn registries(allow_refs: &str) -> Vec<String> {
    let mut out: Vec<String> = allow_refs
        .split(',')
        .map(str::trim)
        .filter_map(|p| p.split('/').next())
        .filter(|r| !r.is_empty() && (r.contains('.') || r.contains(':') || *r == "localhost"))
        .map(String::from)
        .collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const CACHE: &str = "server = \"https://nvcr.io\"\n\
[host.\"https://10.1.40.173:30347\"]\n\
capabilities = [\"pull\", \"resolve\"]\n\
ca = \"/etc/ssl/nginx_container_cache.crt\"\n\
[host.\"https://nvcr.io\"]\n\
capabilities = [\"pull\", \"resolve\"]\n";

    #[test]
    fn block_goes_before_the_first_host_and_is_idempotent() {
        let got = with_block(CACHE, 19891);
        let first_host = got.find("[host.").unwrap();
        assert!(got[first_host..].starts_with("[host.\"http://127.0.0.1:19891\"]\n"));
        assert!(got.starts_with("server = \"https://nvcr.io\"\n# containersnap: begin"));
        assert_eq!(with_block(&got, 19891), got);
        // A new port replaces the old block, never adds a second one.
        let moved = with_block(&got, 19999);
        assert_eq!(moved.matches(BEGIN).count(), 1);
        assert!(moved.contains("127.0.0.1:19999") && !moved.contains("127.0.0.1:19891"));
        assert_eq!(without_block(&got), CACHE);
    }

    #[test]
    fn indented_tables_and_files_without_hosts() {
        let indented = "    server = \"https://docker.io\"\n    [host.\"https://x\"]\n";
        let got = with_block(indented, 1);
        assert!(got.find(BEGIN).unwrap() < got.find("[host.\"https://x\"]").unwrap());
        let only_server = "server = \"https://nvcr.io\"";
        assert_eq!(
            with_block(only_server, 1),
            format!("server = \"https://nvcr.io\"\n{}", block(1))
        );
    }

    fn read(p: &Path) -> String {
        std::fs::read_to_string(p).unwrap()
    }

    #[test]
    fn edits_the_registry_file_in_place_and_back() {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().to_path_buf()];
        let reg = dir.path().join("nvcr.io");
        std::fs::create_dir_all(&reg).unwrap();
        std::fs::write(reg.join("hosts.toml"), CACHE).unwrap();
        let (path, changed) = ensure(&roots, "nvcr.io", 19891).unwrap();
        assert!(changed && path == reg.join("hosts.toml"));
        assert!(!ensure(&roots, "nvcr.io", 19891).unwrap().1);
        assert!(remove(&roots, "nvcr.io").unwrap());
        assert_eq!(read(&reg.join("hosts.toml")), CACHE);
        assert!(!remove(&roots, "nvcr.io").unwrap());
        // Someone else overwrote it meanwhile: the next ensure puts us back.
        ensure(&roots, "nvcr.io", 19891).unwrap();
        std::fs::write(reg.join("hosts.toml"), CACHE).unwrap();
        assert!(ensure(&roots, "nvcr.io", 19891).unwrap().1);
    }

    #[test]
    fn a_registry_without_a_file_gets_one_and_loses_it_on_remove() {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().to_path_buf()];
        let (path, changed) = ensure(&roots, "docker.io", 19891).unwrap();
        assert!(changed && path == dir.path().join("docker.io/hosts.toml"));
        // No server line: containerd keeps its own default for the registry.
        assert_eq!(read(&path), format!("{CREATED}\n{}", block(19891)));
        assert!(remove(&roots, "docker.io").unwrap());
        assert!(!dir.path().join("docker.io").exists());
    }

    #[test]
    fn a_default_file_is_copied_and_followed() {
        let dir = tempfile::tempdir().unwrap();
        let roots = vec![dir.path().to_path_buf()];
        let def = dir.path().join("_default");
        std::fs::create_dir_all(&def).unwrap();
        let mirror = "[host.\"https://mirror.local\"]\n  capabilities = [\"pull\", \"resolve\"]\n";
        std::fs::write(def.join("hosts.toml"), mirror).unwrap();
        let (path, _) = ensure(&roots, "nvcr.io", 19891).unwrap();
        let got = read(&path);
        assert!(got.starts_with(CREATED));
        assert!(got.find(BEGIN).unwrap() < got.find("mirror.local").unwrap());
        // The default changes: our copy follows on the next tick.
        let mirror2 = mirror.replace("mirror.local", "mirror2.local");
        std::fs::write(def.join("hosts.toml"), &mirror2).unwrap();
        assert!(ensure(&roots, "nvcr.io", 19891).unwrap().1);
        assert!(read(&path).contains("mirror2.local") && !read(&path).contains("//mirror.local"));
        remove(&roots, "nvcr.io").unwrap();
        assert!(!path.exists() && def.join("hosts.toml").exists());
    }

    #[test]
    fn roots_and_port_dirs_follow_containerd_order() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let roots = roots(&format!("{}:{}", a.path().display(), b.path().display()));
        assert_eq!(roots.len(), 2);
        // Only the second root has the registry: that file is edited, not
        // shadowed by a new one in the first.
        let own = b.path().join("nvcr.io");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join("hosts.toml"), CACHE).unwrap();
        assert_eq!(
            ensure(&roots, "nvcr.io", 1).unwrap().0,
            own.join("hosts.toml")
        );
        assert!(!a.path().join("nvcr.io").exists());
        // host:port: the `host_port_` directory wins over `host:port`.
        let port_dir = a.path().join("reg.local_5000_");
        std::fs::create_dir_all(&port_dir).unwrap();
        std::fs::create_dir_all(a.path().join("reg.local:5000")).unwrap();
        assert_eq!(
            ensure(&roots, "reg.local:5000", 1).unwrap().0,
            port_dir.join("hosts.toml")
        );
    }

    #[test]
    fn registries_from_allow_refs() {
        assert_eq!(
            registries("docker.io/,nvcr.io/, stg.nvcr.io/nvidia/,library/"),
            vec!["docker.io", "nvcr.io", "stg.nvcr.io"]
        );
        assert_eq!(registries("127.0.0.1:5000/test/"), vec!["127.0.0.1:5000"]);
    }
}
