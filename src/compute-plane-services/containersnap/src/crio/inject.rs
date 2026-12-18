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

//! Injecting erofs layers into CRI-O's own containers/storage store while
//! CRI-O runs, and everything that keeps them right afterwards.
//!
//! **Inject.** For each layer, bottom up, under containers/storage's lock on
//! `overlay-layers/layers.lock`: mount the layer's erofs image under
//! `/run/containersnap/layers/<id>`, create the overlay driver's files for
//! the layer with `diff` a symlink to that mount, then add its record to
//! `overlay-layers/layers.json` and write a new last-writer token. CRI-O
//! notices the token and reloads the file (as it does for any other writer,
//! podman for one); a pull of the image then finds each layer by digest and
//! downloads nothing for it.
//!
//! ```text
//! <graphroot>/overlay-layers/layers.json     + our records (CRI-O's kept byte for byte)
//! <graphroot>/overlay/<id>/diff -> /run/containersnap/layers/<id>   (erofs mount)
//! <graphroot>/overlay/<id>/{link,lower|empty,work,merged}
//! <graphroot>/overlay/l/<link> -> ../<id>/diff
//! ```
//!
//! The layers are CRI-O's from then on: it deletes them with their images as
//! usual (the symlink goes, the mount stays ours to undo). As in containerd
//! mode ([`crate::ctrd::inject`], whose records, restore, repair and revert
//! this reuses), a reboot leaves each link dangling until containersnapd
//! (`Type=notify`, `Before=crio.service`) mounts the layer again, so a
//! container fails to start instead of starting on an empty layer.
//!
//! **Reap.** A layer CRI-O deleted (its directory is gone), or one whose
//! record never reached `layers.json` (we stopped in between): unmount and
//! drop our record.
//!
//! **Release.** A layer we injected that nothing uses (no image, container
//! or other layer refers to it) once no pull has asked for it for a while:
//! a pull that failed after the trigger. Drop its record from `layers.json`
//! and its files, as containers/storage would.

use super::ids::is_hex64;
use super::storage::{read_json_list, ImageInfo};
use crate::ctrd::inject::{
    links_to, mount_at, removed_by_containerd, unmount_at, Mounter, Record as Injected, Records,
};
use crate::loopdev::LoopDevice;
use crate::peerfetch::sanitize;
use anyhow::{Context, Result};
use nix::mount::{mount, umount2, MntFlags, MsFlags};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tracing::{debug, info, warn};

/// The fields of a containers/storage `Layer` record (layers.go) we write.
/// CRI-O's own records are kept as read, unknown fields included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerRecord {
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

/// CRI-O's store, as far as injecting into it goes.
pub struct PrimaryStore {
    graphroot: PathBuf,
    erofs_dir: PathBuf,
    mnt_root: PathBuf,
    records: Records,
    mounter: Box<dyn Mounter>,
    /// Serializes our own changes (the fcntl lock does not exclude threads
    /// of one process).
    write: Mutex<()>,
}

impl PrimaryStore {
    pub fn open(
        graphroot: &Path,
        erofs_dir: &Path,
        mnt_root: &Path,
        records: PathBuf,
        mounter: Box<dyn Mounter>,
    ) -> Result<Self> {
        Ok(Self {
            graphroot: graphroot.to_path_buf(),
            erofs_dir: erofs_dir.to_path_buf(),
            mnt_root: mnt_root.to_path_buf(),
            records: Records::load(records)?,
            mounter,
            write: Mutex::new(()),
        })
    }

    pub fn erofs_path(&self, chain: &str) -> PathBuf {
        self.erofs_dir.join(format!("{}.erofs", sanitize(chain)))
    }

    fn layers_json(&self) -> PathBuf {
        self.graphroot.join("overlay-layers/layers.json")
    }

    fn layer_dir(&self, id: &str) -> PathBuf {
        self.graphroot.join("overlay").join(id)
    }

    /// Chain IDs of the layers we injected.
    pub fn injected_chains(&self) -> HashSet<String> {
        self.records.chains()
    }

    pub fn injected(&self) -> Vec<Injected> {
        self.records.all()
    }

    /// After a start: mount every injected layer again. Returns the chains
    /// left without their erofs image (their links dangle).
    pub fn restore(&self) -> Vec<String> {
        let _w = self.write.lock().unwrap();
        crate::ctrd::inject::restore(&self.records, self.mounter.as_ref())
    }

    /// Mount a layer restore left without its erofs image, now that we have it.
    pub fn repair(&self, chain: &str) -> bool {
        let _w = self.write.lock().unwrap();
        let erofs = self.erofs_path(chain);
        crate::ctrd::inject::repair(&self.records, self.mounter.as_ref(), chain, &erofs)
    }

    /// Inject `info`'s layers that CRI-O does not have and whose erofs image
    /// is on disk, bottom up, stopping at the first that cannot be. Returns
    /// how many layers, from the bottom, CRI-O now has.
    pub fn inject(&self, info: &ImageInfo) -> Result<usize> {
        let _w = self.write.lock().unwrap();
        // containers/storage creates these on first use; until then CRI-O
        // pulls from the registry.
        anyhow::ensure!(
            self.graphroot.join("overlay-layers").is_dir()
                && self.graphroot.join("overlay/l").is_dir(),
            "{} is not set up as an overlay store yet",
            self.graphroot.display()
        );
        let lock = lock(&self.graphroot.join("overlay-layers/layers.lock"))?;
        let mut layers: Vec<Value> = read_json_list(&self.layers_json())?;
        let mut have: HashSet<String> = ids_of(&layers);
        have.extend(ids_of(&read_json_list::<Value>(
            &self.graphroot.join("overlay-layers/volatile-layers.json"),
        )?));
        let ids = info.storage_ids();
        let mut added = 0;
        let mut ready = 0;
        for (i, (l, id)) in info.layers.iter().zip(&ids).enumerate() {
            if have.contains(id) {
                ready += 1;
                continue;
            }
            let erofs = self.erofs_path(&l.chain_id);
            if !erofs.exists() {
                break;
            }
            let parent = (i > 0).then(|| ids[i - 1].as_str());
            let (dir, mnt) = match self.place(id, parent, &erofs) {
                Ok(x) => x,
                Err(e) => {
                    warn!("crio: inject {}: {:#}", l.chain_id, e);
                    self.teardown(id);
                    break;
                }
            };
            // Recorded before CRI-O can see it: if we stop between the two,
            // reap finds a record CRI-O lacks and undoes it.
            self.records.add(Injected {
                chain: l.chain_id.clone(),
                key: id.clone(),
                dir,
                mnt,
                erofs,
                created: now_secs(),
            })?;
            layers.push(serde_json::to_value(LayerRecord {
                id: id.clone(),
                parent: parent.map(String::from),
                created: now_rfc3339(),
                compressed_digest: l.compressed_digest.clone(),
                compressed_size: l.compressed_size,
                diff_digest: l.diff_id.clone(),
                diff_size: l.diff_size,
                compression: l.compression,
            })?);
            have.insert(id.clone());
            added += 1;
            ready += 1;
        }
        if added > 0 {
            self.write_layers(&lock, &layers)?;
            info!(
                "crio: injected {} layer(s) into {}",
                added,
                self.graphroot.display()
            );
        }
        Ok(ready)
    }

    /// The overlay driver's files for layer `id` on `parent`, with `diff` a
    /// symlink to `erofs` mounted under the mount root. Returns the link and
    /// the mount point.
    fn place(&self, id: &str, parent: Option<&str>, erofs: &Path) -> Result<(PathBuf, PathBuf)> {
        anyhow::ensure!(is_hex64(id), "invalid layer id {:?}", id);
        let dir = self.layer_dir(id);
        anyhow::ensure!(
            dir.symlink_metadata().is_err(),
            "{} exists without a record in layers.json",
            dir.display()
        );
        let lower = match parent {
            None => None,
            Some(p) => Some(self.lower_for(p)?),
        };
        std::fs::create_dir_all(dir.join("work"))?;
        std::fs::create_dir_all(dir.join("merged"))?;
        match &lower {
            Some(lower) => std::fs::write(dir.join("lower"), lower)?,
            None => std::fs::create_dir_all(dir.join("empty"))?,
        }
        let link = new_link_name();
        std::fs::write(dir.join("link"), &link)?;
        let mnt = self.mnt_root.join(id);
        mount_at(self.mounter.as_ref(), erofs, &mnt)?;
        let diff = dir.join("diff");
        std::os::unix::fs::symlink(&mnt, &diff)
            .with_context(|| format!("link {} to {}", diff.display(), mnt.display()))?;
        std::os::unix::fs::symlink(
            format!("../{id}/diff"),
            self.graphroot.join("overlay/l").join(&link),
        )?;
        Ok((diff, mnt))
    }

    /// The `lower` file of a layer on `parent`: the parent's link, then the
    /// parent's own lower layers (as the overlay driver writes it).
    fn lower_for(&self, parent: &str) -> Result<String> {
        anyhow::ensure!(is_hex64(parent), "invalid layer id {:?}", parent);
        let pdir = self.layer_dir(parent);
        let link = std::fs::read_to_string(pdir.join("link"))
            .with_context(|| format!("read {}/link", pdir.display()))?;
        let link = link.trim();
        anyhow::ensure!(
            !link.is_empty() && link.bytes().all(|b| b.is_ascii_alphanumeric()),
            "bad link name in {}/link",
            pdir.display()
        );
        Ok(match std::fs::read_to_string(pdir.join("lower")) {
            Ok(l) if !l.trim().is_empty() => format!("l/{link}:{}", l.trim()),
            _ => format!("l/{link}"),
        })
    }

    /// Remove what `place` made for `id` (before CRI-O knew the layer, or
    /// after it dropped it): the `l/` link, the directory (the `diff` link,
    /// not what it points to), the mount.
    fn teardown(&self, id: &str) {
        if !is_hex64(id) {
            return;
        }
        let dir = self.layer_dir(id);
        if let Ok(link) = std::fs::read_to_string(dir.join("link")) {
            let link = link.trim();
            if !link.is_empty() && link.bytes().all(|b| b.is_ascii_alphanumeric()) {
                let _ = std::fs::remove_file(self.graphroot.join("overlay/l").join(link));
            }
        }
        if dir.join("diff").is_symlink() || !dir.join("diff").exists() {
            if let Err(e) = std::fs::remove_dir_all(&dir) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!("crio: remove {}: {}", dir.display(), e);
                }
            }
        }
        if let Err(e) = unmount_at(self.mounter.as_ref(), &self.mnt_root.join(id), true) {
            warn!("crio: unmount layer {}: {:#}", id, e);
        }
    }

    /// Write `layers.json` atomically (lock held), then a new last-writer
    /// token so CRI-O reloads it.
    fn write_layers(&self, lock: &std::fs::File, layers: &[Value]) -> Result<()> {
        let path = self.layers_json();
        let tmp = path.with_extension("json.containersnap");
        let f = std::fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        serde_json::to_writer(&f, layers)?;
        f.sync_all()?;
        std::fs::rename(&tmp, &path).with_context(|| format!("rename to {}", path.display()))?;
        record_write(lock)
    }

    /// Drop our records of layers CRI-O no longer has: deleted with their
    /// image, or never added (we stopped between record and `layers.json`).
    pub fn reap(&self) -> usize {
        let _w = self.write.lock().unwrap();
        let have = match self.layer_ids() {
            Ok(h) => h,
            Err(e) => {
                warn!("crio: reap: {:#}", e);
                return 0;
            }
        };
        let mut n = 0;
        for r in self.records.all() {
            let gone = removed_by_containerd(&r.dir);
            if !gone && have.contains(&r.key) {
                continue;
            }
            if !gone {
                self.teardown(&r.key);
            } else if let Err(e) = unmount_at(self.mounter.as_ref(), &r.mnt, true) {
                warn!("crio: unmount {}: {:#}", r.mnt.display(), e);
                continue;
            }
            if self.records.remove(&r.dir).is_ok() {
                n += 1;
            }
        }
        if n > 0 {
            info!("crio: removed {} layer(s) CRI-O no longer has", n);
        }
        n
    }

    /// Every layer ID in CRI-O's store.
    fn layer_ids(&self) -> Result<HashSet<String>> {
        let mut ids = ids_of(&read_json_list::<Value>(&self.layers_json())?);
        ids.extend(ids_of(&read_json_list::<Value>(
            &self.graphroot.join("overlay-layers/volatile-layers.json"),
        )?));
        Ok(ids)
    }

    /// Remove injected layers nothing in CRI-O's store uses (no image,
    /// container or other layer sits on them) and none of `protected` (asked
    /// for by a recent pull) reaches. Returns how many.
    pub fn release_unused(&self, protected: &HashSet<String>) -> Result<usize> {
        let _w = self.write.lock().unwrap();
        let ours: HashSet<String> = self.records.all().into_iter().map(|r| r.key).collect();
        if ours.is_empty() {
            return Ok(0);
        }
        let lock = lock(&self.graphroot.join("overlay-layers/layers.lock"))?;
        let layers: Vec<Value> = read_json_list(&self.layers_json())?;
        let volatile: Vec<Value> =
            read_json_list(&self.graphroot.join("overlay-layers/volatile-layers.json"))?;
        let images: Vec<Value> =
            read_json_list(&self.graphroot.join("overlay-images/images.json"))?;
        let parents: HashMap<String, Option<String>> = layers
            .iter()
            .chain(&volatile)
            .filter_map(|v| {
                let id = v.get("id")?.as_str()?.to_string();
                let p = v.get("parent").and_then(Value::as_str).map(String::from);
                Some((id, p))
            })
            .collect();
        let mut roots: HashSet<String> = protected.clone();
        roots.extend(
            images
                .iter()
                .filter_map(|i| i.get("layer").and_then(Value::as_str).map(String::from)),
        );
        roots.extend(parents.keys().filter(|id| !ours.contains(*id)).cloned());
        let used = reachable(&parents, &roots);
        let unused: HashSet<String> = ours
            .iter()
            .filter(|id| parents.contains_key(*id) && !used.contains(*id))
            .cloned()
            .collect();
        if unused.is_empty() {
            return Ok(0);
        }
        let kept: Vec<Value> = layers
            .into_iter()
            .filter(|v| {
                v.get("id")
                    .and_then(Value::as_str)
                    .is_none_or(|id| !unused.contains(id))
            })
            .collect();
        self.write_layers(&lock, &kept)?;
        drop(lock);
        for r in self
            .records
            .all()
            .into_iter()
            .filter(|r| unused.contains(&r.key))
        {
            self.teardown(&r.key);
            let _ = self.records.remove(&r.dir);
        }
        Ok(unused.len())
    }
}

fn ids_of(layers: &[Value]) -> HashSet<String> {
    layers
        .iter()
        .filter_map(|v| v.get("id")?.as_str().map(String::from))
        .collect()
}

/// Layers reachable from `roots` along parent links.
fn reachable(
    parents: &HashMap<String, Option<String>>,
    roots: &HashSet<String>,
) -> HashSet<String> {
    let mut seen = HashSet::new();
    for root in roots {
        let mut cur = Some(root.clone());
        while let Some(id) = cur {
            if !parents.contains_key(&id) || !seen.insert(id.clone()) {
                break;
            }
            cur = parents[&id].clone();
        }
    }
    seen
}

/// A fresh overlay link name: 26 characters of base32 (A-Z, 2-7), as the
/// overlay driver makes them.
fn new_link_name() -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    (0..26)
        .map(|_| ALPHABET[rand::random::<usize>() % 32] as char)
        .collect()
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The time now, as containers/storage writes `created`.
fn now_rfc3339() -> String {
    let secs = now_secs() as i64;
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

/// Revert, with containersnapd stopped: copy each injected layer into a
/// plain `diff` directory and swap it in for the link, as containerd mode's
/// revert does. Stops before a copy would cross `floor`. Returns how many
/// injected layers remain.
pub fn revert(store: &PrimaryStore, floor: &crate::disk_pressure::DiskPressureConfig) -> usize {
    let missing = store.restore();
    for chain in &missing {
        warn!(
            "crio: layer {} has no erofs image to copy; remove the images using it \
             (crictl rmi) and run the revert again",
            chain
        );
    }
    store.reap();
    let _w = store.write.lock().unwrap();
    for r in store.records.all() {
        if missing.contains(&r.chain) || !links_to(&r.dir, &r.mnt) {
            continue;
        }
        let need = crate::erofs_budget::tree_bytes(&r.mnt);
        if let Some((free, total)) = r.dir.parent().and_then(crate::erofs_budget::disk_space) {
            if crate::erofs_budget::fits(need, free, total, floor, 0, 0).is_err() {
                warn!(
                    "crio: copying layer {} ({} bytes) would cross the free-space floor; \
                     {} layer(s) stay injected",
                    r.chain,
                    need,
                    store.records.all().len()
                );
                break;
            }
        }
        match crate::ctrd::inject::materialize(&r, store.mounter.as_ref()) {
            Ok(()) => {
                let _ = store.records.remove(&r.dir);
            }
            Err(e) => warn!("crio: revert layer {}: {:#}", r.chain, e),
        }
    }
    let left = store.records.all().len();
    debug!("crio: {} injected layer(s) remain", left);
    left
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crio::ids::{chain_id, tests::digest};
    use crate::crio::storage::LayerMeta;

    /// Records mounts in memory.
    #[derive(Default)]
    struct FakeMounter {
        mounted: Mutex<HashSet<PathBuf>>,
    }

    impl Mounter for FakeMounter {
        fn mount(&self, _: &Path, dir: &Path) -> Result<()> {
            anyhow::ensure!(dir.is_dir(), "no dir {}", dir.display());
            self.mounted.lock().unwrap().insert(dir.to_path_buf());
            Ok(())
        }
        fn unmount(&self, dir: &Path, _: bool) -> Result<()> {
            self.mounted.lock().unwrap().remove(dir);
            Ok(())
        }
        fn is_mounted(&self, dir: &Path) -> bool {
            self.mounted.lock().unwrap().contains(dir)
        }
    }

    struct Fixture {
        _tmp: tempfile::TempDir,
        root: PathBuf,
        erofs: PathBuf,
        run: PathBuf,
        work: PathBuf,
    }

    /// A containers/storage overlay store holding one CRI-O layer `base`
    /// (with fields we do not know, which must survive our writes).
    fn fixture() -> (Fixture, String) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("storage");
        for d in ["overlay/l", "overlay-layers", "overlay-images"] {
            std::fs::create_dir_all(root.join(d)).unwrap();
        }
        let base = "b".repeat(64);
        let bdir = root.join("overlay").join(&base);
        std::fs::create_dir_all(bdir.join("diff")).unwrap();
        std::fs::write(bdir.join("link"), "BASELINKBASELINKBASELINK22").unwrap();
        std::fs::write(
            root.join("overlay-layers/layers.json"),
            format!(
                r#"[{{"id":"{base}","diff-digest":"sha256:{base}","uidset":[0],"flags":{{"x":1}}}}]"#
            ),
        )
        .unwrap();
        std::fs::write(root.join("overlay-layers/layers.lock"), "").unwrap();
        let f = Fixture {
            erofs: tmp.path().join("erofs"),
            run: tmp.path().join("run"),
            work: tmp.path().join("work"),
            root,
            _tmp: tmp,
        };
        for d in [&f.erofs, &f.run, &f.work] {
            std::fs::create_dir_all(d).unwrap();
        }
        (f, base)
    }

    fn open(f: &Fixture) -> PrimaryStore {
        PrimaryStore::open(
            &f.root,
            &f.erofs,
            &f.run,
            f.work.join("injected.json"),
            Box::new(FakeMounter::default()),
        )
        .unwrap()
    }

    /// An image of `n` layers on DiffIDs a, b, c, ...; erofs images exist
    /// for the first `with_erofs`.
    fn image(f: &Fixture, n: usize, with_erofs: usize) -> ImageInfo {
        let mut layers = Vec::new();
        let mut chain: Option<String> = None;
        for i in 0..n {
            let diff = digest((b'1' + i as u8) as char);
            let c = chain_id(chain.as_deref(), &diff);
            if i < with_erofs {
                std::fs::write(f.erofs.join(format!("{}.erofs", sanitize(&c))), b"x").unwrap();
            }
            layers.push(LayerMeta {
                chain_id: c.clone(),
                diff_id: diff,
                diff_size: Some(10),
                compressed_digest: digest('c'),
                compressed_size: 5,
                compression: 2,
            });
            chain = Some(c);
        }
        ImageInfo { layers }
    }

    fn layers(f: &Fixture) -> Vec<Value> {
        read_json_list(&f.root.join("overlay-layers/layers.json")).unwrap()
    }

    #[test]
    fn inject_adds_layers_crio_can_use_and_keeps_its_records() {
        let (f, base) = fixture();
        let s = open(&f);
        let img = image(&f, 2, 2);
        let token_before = std::fs::read(f.root.join("overlay-layers/layers.lock")).unwrap();
        assert_eq!(s.inject(&img).unwrap(), 2);

        let l = layers(&f);
        assert_eq!(l.len(), 3);
        // CRI-O's own record, unknown fields included, as it was.
        assert_eq!(l[0]["id"], base.as_str());
        assert_eq!(l[0]["flags"]["x"], 1);
        assert_eq!(l[0]["uidset"][0], 0);
        let ids = img.storage_ids();
        assert_eq!(l[1]["id"], ids[0].as_str());
        assert!(l[1].get("parent").is_none());
        assert_eq!(l[2]["parent"], ids[0].as_str());
        assert_eq!(l[2]["diff-digest"], img.layers[1].diff_id.as_str());

        for id in &ids {
            let dir = f.root.join("overlay").join(id);
            assert_eq!(
                std::fs::read_link(dir.join("diff")).unwrap(),
                f.run.join(id)
            );
            let link = std::fs::read_to_string(dir.join("link")).unwrap();
            assert_eq!(link.len(), 26);
            assert_eq!(
                std::fs::read_link(f.root.join("overlay/l").join(&link)).unwrap(),
                PathBuf::from(format!("../{id}/diff"))
            );
            assert!(dir.join("work").is_dir() && dir.join("merged").is_dir());
        }
        assert!(f.root.join("overlay").join(&ids[0]).join("empty").is_dir());
        let link0 =
            std::fs::read_to_string(f.root.join("overlay").join(&ids[0]).join("link")).unwrap();
        assert_eq!(
            std::fs::read_to_string(f.root.join("overlay").join(&ids[1]).join("lower")).unwrap(),
            format!("l/{link0}")
        );
        // CRI-O is told to reload.
        assert_ne!(
            std::fs::read(f.root.join("overlay-layers/layers.lock")).unwrap(),
            token_before
        );
        assert_eq!(s.injected_chains().len(), 2);
        // Again: nothing to do.
        assert_eq!(s.inject(&img).unwrap(), 2);
        assert_eq!(layers(&f).len(), 3);
    }

    #[test]
    fn lower_of_a_layer_on_a_crio_layer_uses_its_link_and_lowers() {
        let (f, base) = fixture();
        std::fs::write(
            f.root.join("overlay").join(&base).join("lower"),
            "l/AAA:l/BBB",
        )
        .unwrap();
        let s = open(&f);
        assert_eq!(
            s.lower_for(&base).unwrap(),
            "l/BASELINKBASELINKBASELINK22:l/AAA:l/BBB"
        );
    }

    #[test]
    fn inject_stops_at_the_first_layer_without_an_erofs_image() {
        let (f, _) = fixture();
        let s = open(&f);
        let img = image(&f, 3, 1);
        assert_eq!(s.inject(&img).unwrap(), 1);
        assert_eq!(layers(&f).len(), 2);
        let ids = img.storage_ids();
        assert!(!f.root.join("overlay").join(&ids[1]).exists());
    }

    #[test]
    fn reap_drops_layers_crio_deleted_and_records_it_never_saw() {
        let (f, _) = fixture();
        let s = open(&f);
        let img = image(&f, 2, 2);
        s.inject(&img).unwrap();
        let ids = img.storage_ids();
        // CRI-O deletes the top layer (record, l/ link and directory)...
        let top = f.root.join("overlay").join(&ids[1]);
        let link = std::fs::read_to_string(top.join("link")).unwrap();
        std::fs::remove_file(f.root.join("overlay/l").join(link)).unwrap();
        std::fs::remove_dir_all(top).unwrap();
        let kept: Vec<Value> = layers(&f)
            .into_iter()
            .filter(|v| v["id"] != ids[1].as_str())
            .collect();
        std::fs::write(
            f.root.join("overlay-layers/layers.json"),
            serde_json::to_vec(&kept).unwrap(),
        )
        .unwrap();
        // ...and we stopped after recording the bottom one but before
        // layers.json had it.
        let kept: Vec<Value> = layers(&f)
            .into_iter()
            .filter(|v| v["id"] != ids[0].as_str())
            .collect();
        std::fs::write(
            f.root.join("overlay-layers/layers.json"),
            serde_json::to_vec(&kept).unwrap(),
        )
        .unwrap();
        assert_eq!(s.reap(), 2);
        assert!(s.injected().is_empty());
        assert!(!f.root.join("overlay").join(&ids[0]).exists());
        assert!(std::fs::read_dir(f.root.join("overlay/l"))
            .unwrap()
            .next()
            .is_none());
    }

    #[test]
    fn release_keeps_what_an_image_a_crio_layer_or_a_recent_pull_uses() {
        let (f, base) = fixture();
        let s = open(&f);
        let a = image(&f, 2, 2);
        s.inject(&a).unwrap();
        let ids = a.storage_ids();
        // Nothing uses them, but a pull asked for the top one just now.
        assert_eq!(
            s.release_unused(&HashSet::from([ids[1].clone()])).unwrap(),
            0
        );
        // A CRI-O layer on the bottom one keeps it (and only it).
        let mut l = layers(&f);
        l.push(serde_json::json!({"id": "c".repeat(64), "parent": ids[0]}));
        std::fs::write(
            f.root.join("overlay-layers/layers.json"),
            serde_json::to_vec(&l).unwrap(),
        )
        .unwrap();
        assert_eq!(s.release_unused(&HashSet::new()).unwrap(), 1);
        let left: Vec<String> = layers(&f)
            .iter()
            .map(|v| v["id"].as_str().unwrap().to_string())
            .collect();
        assert!(left.contains(&ids[0]) && !left.contains(&ids[1]) && left.contains(&base));
        assert!(!f.root.join("overlay").join(&ids[1]).exists());
        assert_eq!(s.injected().len(), 1);
        // An image on it keeps it once the CRI-O layer is gone.
        let l: Vec<Value> = layers(&f)
            .into_iter()
            .filter(|v| v["id"] != "c".repeat(64).as_str())
            .collect();
        std::fs::write(
            f.root.join("overlay-layers/layers.json"),
            serde_json::to_vec(&l).unwrap(),
        )
        .unwrap();
        std::fs::write(
            f.root.join("overlay-images/images.json"),
            format!(r#"[{{"id":"{}","layer":"{}"}}]"#, "d".repeat(64), ids[0]),
        )
        .unwrap();
        assert_eq!(s.release_unused(&HashSet::new()).unwrap(), 0);
        // CRI-O's own record is still exactly there.
        assert_eq!(layers(&f)[0]["flags"]["x"], 1);
    }

    #[test]
    fn revert_turns_injected_layers_into_plain_directories() {
        let (f, _) = fixture();
        let s = open(&f);
        let img = image(&f, 1, 1);
        s.inject(&img).unwrap();
        let id = &img.storage_ids()[0];
        // What the erofs image holds, as the fake mount shows it.
        std::fs::write(f.run.join(id).join("hello"), b"world").unwrap();
        let floor = crate::disk_pressure::DiskPressureConfig {
            min_free_bytes: 0,
            min_free_pct: 0.0,
        };
        assert_eq!(revert(&s, &floor), 0);
        let diff = f.root.join("overlay").join(id).join("diff");
        assert!(!diff.is_symlink() && diff.is_dir());
        assert_eq!(std::fs::read(diff.join("hello")).unwrap(), b"world");
        assert!(s.injected().is_empty());
        assert_eq!(layers(&f).len(), 2);
    }
}
