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

//! Our read-only containers/storage store, listed in CRI-O's storage.conf
//! `additionalimagestores`. It holds layers only, never images:
//!
//! ```text
//! <root>/overlay-layers/layers.json   layer records (we write; CRI-O reads)
//! <root>/overlay-layers/layers.lock   fcntl lock + "last writer" token
//! <root>/overlay/<id>/diff            erofs mount of the layer
//! <root>/overlay/<id>/{link,lower,work,merged[,empty]}
//! <root>/overlay/l/<link> -> ../<id>/diff
//! <root>/overlay-images/images.json   always []
//! ```
//!
//! containers/image, pulling an image, looks up each layer by digest in every
//! store, read-only ones included (5.36 `storage_dest.go`), and takes a layer
//! with the right ID as is: no download, no copy. containers/storage notices a
//! change to `layers.json` by the token in `layers.lock`, which we rewrite on
//! every change, as containers/storage itself does.
//!
//! `<root>/overlay` is a private mount: our erofs mounts don't propagate into
//! other mount namespaces (pods with Bidirectional host mounts would otherwise
//! get a copy of each one).

use super::ids::{chain_id, is_hex64, link_name};
use super::storage::{read_json_list, ImageInfo, PublishedLayer};
use crate::loopdev::LoopDevice;
use crate::peerfetch::sanitize;
use anyhow::{Context, Result};
use nix::mount::{mount, umount2, MntFlags, MsFlags};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tracing::{info, warn};

/// A containers/storage `Layer` record (field names from layers.go).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub created: String,
    #[serde(rename = "compressed-diff-digest", default)]
    pub compressed_digest: String,
    #[serde(rename = "compressed-size", default)]
    pub compressed_size: i64,
    #[serde(rename = "diff-digest", default)]
    pub diff_digest: String,
    #[serde(rename = "diff-size", default, skip_serializing_if = "Option::is_none")]
    pub diff_size: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compression: u8,
}

fn is_zero(v: &u8) -> bool {
    *v == 0
}

pub struct RoStore {
    root: PathBuf,
    erofs_dir: PathBuf,
    /// Serializes our own changes; containers/storage readers are excluded
    /// by the fcntl lock.
    write: Mutex<()>,
}

impl RoStore {
    /// Create the layout if needed and make `<root>/overlay` a private mount.
    pub fn open(root: &Path, erofs_dir: &Path) -> Result<Self> {
        for d in [
            "overlay/l",
            "overlay-layers",
            "overlay-images",
            "overlay-containers",
        ] {
            std::fs::create_dir_all(root.join(d))?;
        }
        for (f, init) in [
            ("overlay-layers/layers.json", "[]"),
            ("overlay-images/images.json", "[]"),
            ("overlay-layers/layers.lock", ""),
            ("overlay-images/images.lock", ""),
            ("storage.lock", ""),
            ("userns.lock", ""),
        ] {
            let p = root.join(f);
            if !p.exists() {
                std::fs::write(&p, init).with_context(|| format!("create {}", p.display()))?;
            }
        }
        make_private_mount(&root.join("overlay"))?;
        Ok(Self {
            root: root.to_path_buf(),
            erofs_dir: erofs_dir.to_path_buf(),
            write: Mutex::new(()),
        })
    }

    fn layers_json(&self) -> PathBuf {
        self.root.join("overlay-layers/layers.json")
    }

    fn layer_dir(&self, id: &str) -> PathBuf {
        self.root.join("overlay").join(id)
    }

    pub fn records(&self) -> Result<Vec<Record>> {
        read_json_list(&self.layers_json())
    }

    /// Published layers by ID, in the form the CRI-O store scan needs.
    pub fn published(&self) -> HashMap<String, PublishedLayer> {
        self.records()
            .unwrap_or_default()
            .into_iter()
            .map(|r| {
                (
                    r.id,
                    PublishedLayer {
                        parent: r.parent,
                        diff_size: r.diff_size,
                    },
                )
            })
            .collect()
    }

    /// Chain ID of every record, derived from DiffIDs along parent links.
    pub fn chain_ids(&self) -> Result<HashMap<String, String>> {
        Ok(chain_ids_of(&self.records()?))
    }

    /// After a start (a reboot empties every `diff` mount point): mount every
    /// recorded layer from its erofs image, and remove layer dirs that have
    /// no record. Returns the chain IDs whose erofs image is missing.
    ///
    /// Such a layer stays recorded (images may reference it; dropping the
    /// record would make containers/storage fail for the whole node), but
    /// its empty `diff` dir is removed: a container created on it then fails
    /// to mount instead of starting on an empty root filesystem.
    pub fn restore(&self) -> Result<Vec<String>> {
        let _w = self.write.lock().unwrap();
        let records = self.records()?;
        let chains = chain_ids_of(&records);
        let mut missing = Vec::new();
        for r in &records {
            let Some(chain) = chains.get(&r.id) else {
                warn!("crio store: layer {} has a broken parent chain", r.id);
                continue;
            };
            let erofs = self.erofs_path(chain);
            let prepared = if erofs.exists() {
                self.prepare_dir(&r.id, &records, &erofs)
                    .inspect_err(|e| warn!("crio store: restore {}: {:#}", r.id, e))
                    .is_ok()
            } else {
                false
            };
            if !prepared {
                missing.push(chain.clone());
                let diff = self.layer_dir(&r.id).join("diff");
                if super::mounts::erofs_loop_device(&diff)?.is_none() {
                    let _ = std::fs::remove_dir(&diff);
                }
            }
        }
        let known: HashSet<&str> = records.iter().map(|r| r.id.as_str()).collect();
        for e in std::fs::read_dir(self.root.join("overlay"))?.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if is_hex64(&name) && !known.contains(name.as_str()) {
                if let Err(e) = self.teardown(&name) {
                    warn!("crio store: remove stray {}: {:#}", name, e);
                }
            }
        }
        Ok(missing)
    }

    pub fn erofs_path(&self, chain: &str) -> PathBuf {
        self.erofs_dir.join(format!("{}.erofs", sanitize(chain)))
    }

    /// Publish the image's layers, bottom up, as far as their erofs images
    /// exist locally. A layer is only usable on top of its parents, so the
    /// first missing image ends the run. Returns how many layers are now
    /// published for this image (already or newly).
    pub fn publish(&self, info: &ImageInfo) -> Result<usize> {
        let _w = self.write.lock().unwrap();
        let mut records = self.records()?;
        let ids = info.storage_ids();
        let mut added = 0;
        let mut ready = 0;
        for (i, (l, id)) in info.layers.iter().zip(&ids).enumerate() {
            if records.iter().any(|r| &r.id == id) {
                ready += 1;
                continue;
            }
            let erofs = self.erofs_path(&l.chain_id);
            if !erofs.exists() {
                break;
            }
            let rec = Record {
                id: id.clone(),
                parent: (i > 0).then(|| ids[i - 1].clone()),
                created: now_rfc3339(),
                compressed_digest: l.compressed_digest.clone(),
                compressed_size: l.compressed_size,
                diff_digest: l.diff_id.clone(),
                diff_size: l.diff_size,
                compression: l.compression,
            };
            let mut with = records.clone();
            with.push(rec.clone());
            if let Err(e) = self.prepare_dir(id, &with, &erofs) {
                warn!("crio store: prepare {}: {:#}", id, e);
                let _ = self.teardown(id);
                break;
            }
            records.push(rec);
            added += 1;
            ready += 1;
        }
        if added > 0 {
            self.write_records(&records)?;
            info!("crio store: published {} layer(s)", added);
        }
        Ok(ready)
    }

    /// Unpublish layers: drop their records first (containers/storage stops
    /// offering them), then unmount lazily (a running container keeps its
    /// own reference) and delete their dirs.
    pub fn remove(&self, ids: &HashSet<String>) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let _w = self.write.lock().unwrap();
        let records: Vec<Record> = self
            .records()?
            .into_iter()
            .filter(|r| !ids.contains(&r.id))
            .collect();
        self.write_records(&records)?;
        for id in ids {
            if let Err(e) = self.teardown(id) {
                warn!("crio store: tear down {}: {:#}", id, e);
            }
        }
        Ok(())
    }

    /// Write `layers.json` atomically under containers/storage's lock, then
    /// record a new last-writer token so readers reload it.
    fn write_records(&self, records: &[Record]) -> Result<()> {
        let lock = lock(&self.root.join("overlay-layers/layers.lock"))?;
        let path = self.layers_json();
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec(records)?)?;
        std::fs::rename(&tmp, &path)?;
        record_write(&lock)?;
        Ok(())
    }

    /// `overlay/<id>/` with `diff` mounted from `erofs`, and the files the
    /// overlay driver reads for a lower layer. Idempotent.
    fn prepare_dir(&self, id: &str, records: &[Record], erofs: &Path) -> Result<()> {
        anyhow::ensure!(is_hex64(id), "invalid layer id {:?}", id);
        let dir = self.layer_dir(id);
        let diff = dir.join("diff");
        for d in ["diff", "work", "merged"] {
            std::fs::create_dir_all(dir.join(d))?;
        }
        let link = link_name(id);
        std::fs::write(dir.join("link"), &link)?;
        let parents = parent_chain(id, records);
        if parents.is_empty() {
            std::fs::create_dir_all(dir.join("empty"))?;
        } else {
            let lower: Vec<String> = parents
                .iter()
                .map(|p| format!("l/{}", link_name(p)))
                .collect();
            std::fs::write(dir.join("lower"), lower.join(":"))?;
        }
        let l = self.root.join("overlay/l").join(&link);
        if std::fs::symlink_metadata(&l).is_err() {
            std::os::unix::fs::symlink(format!("../{id}/diff"), &l)?;
        }
        if super::mounts::erofs_loop_device(&diff)?.is_none() {
            mount_erofs(erofs, &diff)?;
        }
        Ok(())
    }

    fn teardown(&self, id: &str) -> Result<()> {
        anyhow::ensure!(is_hex64(id), "invalid layer id {:?}", id);
        let dir = self.layer_dir(id);
        let diff = dir.join("diff");
        if let Some(dev) = super::mounts::erofs_loop_device(&diff)? {
            umount2(&diff, MntFlags::MNT_DETACH)
                .with_context(|| format!("unmount {}", diff.display()))?;
            if let Some(path) = dev {
                // LOOP_CLR_FD on a device still in use marks it auto-clear.
                if let Err(e) = (LoopDevice { path: path.clone() }).detach() {
                    warn!("detach {} for {}: {:#}", path.display(), id, e);
                }
            }
        }
        let _ = std::fs::remove_file(self.root.join("overlay/l").join(link_name(id)));
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e).with_context(|| format!("remove {}", dir.display())),
        }
    }
}

/// IDs of `id`'s parents, nearest first.
fn parent_chain(id: &str, records: &[Record]) -> Vec<String> {
    let by_id: HashMap<&str, &Record> = records.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut out = Vec::new();
    let mut cur = by_id.get(id).and_then(|r| r.parent.clone());
    while let Some(p) = cur {
        if out.len() > 1000 || out.contains(&p) {
            break;
        }
        cur = by_id.get(p.as_str()).and_then(|r| r.parent.clone());
        out.push(p);
    }
    out
}

fn chain_ids_of(records: &[Record]) -> HashMap<String, String> {
    let by_id: HashMap<&str, &Record> = records.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut out: HashMap<String, String> = HashMap::new();
    for r in records {
        // Walk down to a known chain (or the base), then back up.
        let mut stack: Vec<&Record> = vec![r];
        while let Some(p) = stack.last().unwrap().parent.as_deref() {
            if out.contains_key(p) || stack.len() > 1000 {
                break;
            }
            match by_id.get(p) {
                Some(rec) => stack.push(*rec),
                None => break,
            }
        }
        while let Some(rec) = stack.pop() {
            let parent_chain = match rec.parent.as_deref() {
                None => None,
                Some(p) => match out.get(p) {
                    Some(c) => Some(c.clone()),
                    None => break, // parent unknown: no chain for this branch
                },
            };
            out.insert(
                rec.id.clone(),
                chain_id(parent_chain.as_deref(), &rec.diff_digest),
            );
        }
    }
    out
}

/// Layers in `records` reachable from `roots` along parent links.
pub fn reachable(records: &[Record], roots: &HashSet<String>) -> HashSet<String> {
    let by_id: HashMap<&str, &Record> = records.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut seen = HashSet::new();
    for root in roots {
        let mut cur = Some(root.clone());
        while let Some(id) = cur {
            let Some(r) = by_id.get(id.as_str()) else {
                break;
            };
            if !seen.insert(id) {
                break;
            }
            cur = r.parent.clone();
        }
    }
    seen
}

fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Bind `dir` onto itself if it isn't a mount point, then make it rprivate.
fn make_private_mount(dir: &Path) -> Result<()> {
    if super::mounts::at(dir)?.is_none() {
        mount(Some(dir), dir, None::<&str>, MsFlags::MS_BIND, None::<&str>)
            .with_context(|| format!("bind {} onto itself", dir.display()))?;
    }
    mount(
        None::<&str>,
        dir,
        None::<&str>,
        MsFlags::MS_PRIVATE | MsFlags::MS_REC,
        None::<&str>,
    )
    .with_context(|| format!("make {} rprivate", dir.display()))
}

/// Mount an erofs image read-only at `target` through a loop device
/// (file-backed erofs needs kernel ≥ 6.5 with the legacy mount API).
pub(crate) fn mount_erofs(image: &Path, target: &Path) -> Result<()> {
    let dev = LoopDevice::attach(image)?;
    let mounted = mount(
        Some(dev.path.as_path()),
        target,
        Some("erofs"),
        MsFlags::MS_RDONLY,
        None::<&str>,
    )
    .with_context(|| format!("mount erofs {} at {}", image.display(), target.display()))
    .and_then(|()| {
        // A corrupt image mounts but fails on first read (EUCLEAN).
        std::fs::read_dir(target)
            .map(|_| ())
            .with_context(|| format!("read erofs root {}", target.display()))
            .inspect_err(|_| {
                let _ = umount2(target, MntFlags::MNT_DETACH);
            })
    });
    if mounted.is_err() {
        let _ = dev.detach();
    }
    mounted
}

/// Take a blocking whole-file fcntl write lock (released on close), as
/// containers/storage's lockfile does.
fn lock(path: &Path) -> Result<std::fs::File> {
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    let fl = libc::flock {
        l_type: libc::F_WRLCK as i16,
        l_whence: libc::SEEK_SET as i16,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    // SAFETY: fcntl with a valid fd and a pointer to a properly initialized flock.
    if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_SETLKW, &fl) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("lock {}", path.display()));
    }
    Ok(f)
}

/// Write a new "last writer" token, as containers/storage's `RecordWrite`
/// does: 64 bytes of (time, counter, pid, random), little-endian.
fn record_write(lock: &std::fs::File) -> Result<()> {
    use std::os::unix::fs::FileExt;
    let mut token = [0u8; 64];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    token[0..8].copy_from_slice(&now.to_le_bytes());
    token[8..16].copy_from_slice(&1u64.to_le_bytes());
    token[16..20].copy_from_slice(&std::process::id().to_le_bytes());
    rand::Rng::fill(&mut rand::thread_rng(), &mut token[20..]);
    lock.write_all_at(&token, 0)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crio::ids::tests::CUDA_LAYERS;

    fn rec(id: &str, parent: Option<&str>, diff: &str) -> Record {
        Record {
            id: id.into(),
            parent: parent.map(Into::into),
            created: String::new(),
            compressed_digest: String::new(),
            compressed_size: 0,
            diff_digest: diff.into(),
            diff_size: None,
            compression: 0,
        }
    }

    fn cuda_records() -> Vec<Record> {
        let mut out = Vec::new();
        let mut parent: Option<&str> = None;
        for (diff, id) in CUDA_LAYERS {
            out.push(rec(id, parent, diff));
            parent = Some(id);
        }
        out
    }

    #[test]
    fn chain_ids_follow_diff_ids() {
        let records = cuda_records();
        let chains = chain_ids_of(&records);
        let mut parent: Option<String> = None;
        for (diff, id) in CUDA_LAYERS {
            let c = chain_id(parent.as_deref(), diff);
            assert_eq!(chains[id], c);
            parent = Some(c);
        }
        // Order of records must not matter.
        let mut rev = records.clone();
        rev.reverse();
        assert_eq!(chain_ids_of(&rev), chains);
    }

    #[test]
    fn chain_ids_skip_orphans() {
        let records = vec![rec(
            &"a".repeat(64),
            Some(&"b".repeat(64)),
            CUDA_LAYERS[0].0,
        )];
        assert!(chain_ids_of(&records).is_empty());
    }

    #[test]
    fn parent_chain_is_nearest_first() {
        let records = cuda_records();
        let p = parent_chain(CUDA_LAYERS[4].1, &records);
        let want: Vec<String> = CUDA_LAYERS[..4]
            .iter()
            .rev()
            .map(|(_, id)| id.to_string())
            .collect();
        assert_eq!(p, want);
        assert!(parent_chain(CUDA_LAYERS[0].1, &records).is_empty());
    }

    #[test]
    fn reachable_walks_parents_from_roots() {
        let records = cuda_records();
        let roots = HashSet::from([CUDA_LAYERS[2].1.to_string()]);
        let r = reachable(&records, &roots);
        let want: HashSet<String> = CUDA_LAYERS[..3]
            .iter()
            .map(|(_, id)| id.to_string())
            .collect();
        assert_eq!(r, want);
        assert!(reachable(&records, &HashSet::from(["x".to_string()])).is_empty());
    }

    #[test]
    fn records_serialize_with_containers_storage_names() {
        let mut r = rec(CUDA_LAYERS[1].1, Some(CUDA_LAYERS[0].1), CUDA_LAYERS[1].0);
        r.compression = 2;
        r.diff_size = Some(5);
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["parent"], CUDA_LAYERS[0].1);
        assert_eq!(v["diff-digest"], CUDA_LAYERS[1].0);
        assert_eq!(v["diff-size"], 5);
        assert_eq!(v["compression"], 2);
        assert!(v.get("created").is_none());
        let base = rec(CUDA_LAYERS[0].1, None, CUDA_LAYERS[0].0);
        let v = serde_json::to_value(&base).unwrap();
        assert!(v.get("parent").is_none() && v.get("compression").is_none());
    }

    #[test]
    fn rfc3339_is_well_formed() {
        let s = now_rfc3339();
        assert_eq!(s.len(), 20);
        assert!(s.starts_with("20") && s.ends_with('Z') && &s[10..11] == "T");
    }

    #[test]
    fn write_records_round_trips_and_changes_token() {
        let dir = tempfile::tempdir().unwrap();
        // Layout only: open() also mounts, which needs root; build by hand.
        std::fs::create_dir_all(dir.path().join("overlay-layers")).unwrap();
        let store = RoStore {
            root: dir.path().to_path_buf(),
            erofs_dir: dir.path().join("erofs"),
            write: Mutex::new(()),
        };
        let records = cuda_records();
        store.write_records(&records).unwrap();
        let t1 = std::fs::read(dir.path().join("overlay-layers/layers.lock")).unwrap();
        assert_eq!(t1.len(), 64);
        assert_eq!(store.records().unwrap(), records);
        store.write_records(&records[..2]).unwrap();
        let t2 = std::fs::read(dir.path().join("overlay-layers/layers.lock")).unwrap();
        assert_ne!(t1, t2);
        assert_eq!(store.records().unwrap().len(), 2);
        assert_eq!(store.published().len(), 2);
    }
}
