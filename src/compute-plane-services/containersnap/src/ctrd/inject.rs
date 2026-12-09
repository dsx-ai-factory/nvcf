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

//! Injecting erofs layers into the running containerd, and everything that
//! keeps them right afterwards.
//!
//! **Inject.** For each layer, bottom up: Prepare a snapshot on the parent
//! (Snapshots API, overlayfs snapshotter, under a lease that expires by
//! itself), mount the layer's erofs image under `/run/containersnap/layers`,
//! replace the snapshot's empty `fs` directory with a symlink to that mount,
//! record it, and Commit it under the layer's chain ID. A pull of the image
//! then finds the chain committed: containerd's unpacker skips the download
//! and the unpack of that layer (`metadata/snapshot.go`, "target snapshot …
//! already exists"). overlayfs follows the symlink when it mounts a
//! container's root filesystem.
//!
//! **Why a symlink to /run.** /run is emptied by a reboot. Until restore
//! mounts a layer again, its symlink dangles, and a container on it fails to
//! start (the overlay mount finds no lower directory) instead of starting
//! on an empty layer. It also leaves containerd's snapshot directories
//! plain: containerd deletes them as usual, link and all.
//!
//! **Record.** containerd knows these snapshots as ordinary overlayfs
//! snapshots; only our records say an erofs image is behind them. The
//! records file is the source of truth for every mount we own.
//!
//! **Restore** (start, before containerd: the unit is ordered
//! `Before=containerd.service`). Each recorded layer gets its erofs image
//! mounted again; one whose image is gone stays dangling, and is reported.
//!
//! **Reap.** When containerd removes a snapshot (image GC), its directory
//! goes; we unmount the erofs image and drop the record.
//!
//! **Materialize** (revert). Copy each erofs image's files into a new
//! directory beside the symlink and swap the two atomically
//! (`renameat2(RENAME_EXCHANGE)`), then detach the mount: running
//! containers keep the erofs they opened, new ones read the copied files,
//! and nothing of containersnap is left in containerd's snapshots.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};

use super::api::{layer_dir, CommitError, Containerd};
use crate::crio::storage::ImageInfo;

/// How long an injected snapshot lives on its lease alone: the pull that
/// asked for it references it well within this.
pub const LEASE_TTL: Duration = Duration::from_secs(3600);

/// One layer we injected: an erofs image mounted on a containerd snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub chain: String,
    /// The snapshot key it was prepared under (its name once committed is
    /// `chain`).
    pub key: String,
    /// The snapshot's layer directory, `<root>/snapshots/<id>/fs`: a
    /// symlink to `mnt`.
    pub dir: PathBuf,
    /// Where the erofs image is mounted, `/run/containersnap/layers/<id>`.
    pub mnt: PathBuf,
    pub erofs: PathBuf,
    /// Unix seconds.
    pub created: u64,
}

/// The records file, `<work>/injected.json`.
pub struct Records {
    path: PathBuf,
    list: Mutex<Vec<Record>>,
}

impl Records {
    /// Read `path`; a missing file starts empty. An unreadable one is an
    /// error: losing it would orphan mounts we own.
    pub fn load(path: PathBuf) -> Result<Self> {
        let list = match std::fs::read(&path) {
            Ok(b) => {
                serde_json::from_slice(&b).with_context(|| format!("parse {}", path.display()))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        Ok(Self {
            path,
            list: Mutex::new(list),
        })
    }

    pub fn all(&self) -> Vec<Record> {
        self.list.lock().unwrap().clone()
    }

    pub fn chains(&self) -> HashSet<String> {
        self.list
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.chain.clone())
            .collect()
    }

    pub fn add(&self, r: Record) -> Result<()> {
        let mut l = self.list.lock().unwrap();
        l.retain(|x| x.dir != r.dir);
        l.push(r);
        save(&self.path, &l)
    }

    pub fn remove(&self, dir: &Path) -> Result<()> {
        let mut l = self.list.lock().unwrap();
        let before = l.len();
        l.retain(|x| x.dir != dir);
        if l.len() != before {
            save(&self.path, &l)?;
        }
        Ok(())
    }
}

fn save(path: &Path, list: &[Record]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let f = std::fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
    serde_json::to_writer(&f, list)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path).with_context(|| format!("rename to {}", path.display()))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Mounting, as the logic here needs it (a fake one in tests).
pub trait Mounter: Send + Sync {
    fn mount(&self, erofs: &Path, dir: &Path) -> Result<()>;
    /// Unmount and free the loop device. `lazy`: detach while in use.
    fn unmount(&self, dir: &Path, lazy: bool) -> Result<()>;
    fn is_mounted(&self, dir: &Path) -> bool;
}

/// The host's mounts.
pub struct HostMounter;

impl Mounter for HostMounter {
    fn mount(&self, erofs: &Path, dir: &Path) -> Result<()> {
        crate::crio::inject::mount_erofs(erofs, dir)
    }

    fn unmount(&self, dir: &Path, lazy: bool) -> Result<()> {
        use nix::mount::{umount2, MntFlags};
        let dev = crate::crio::mounts::erofs_loop_device(dir)?.flatten();
        let flags = if lazy {
            MntFlags::MNT_DETACH
        } else {
            MntFlags::empty()
        };
        umount2(dir, flags).with_context(|| format!("unmount {}", dir.display()))?;
        if let Some(path) = dev {
            // Busy while a lazily detached mount is still in use; the
            // kernel then keeps it until reboot.
            if let Err(e) = (crate::loopdev::LoopDevice { path: path.clone() }).detach() {
                debug!("containerd: detach {}: {:#}", path.display(), e);
            }
        }
        Ok(())
    }

    fn is_mounted(&self, dir: &Path) -> bool {
        matches!(crate::crio::mounts::erofs_loop_device(dir), Ok(Some(_)))
    }
}

/// A snapshot containerd has removed: its directory is gone (or going:
/// `work` is deleted with it). The same holds for a containers/storage
/// overlay layer, `overlay/<id>/{diff,work}`.
pub(crate) fn removed_by_containerd(dir: &Path) -> bool {
    match dir.parent() {
        Some(p) => !p.join("work").exists(),
        None => false,
    }
}

/// The mount point for snapshot `dir` (`<root>/snapshots/<id>/fs`) under
/// `mnt_root`: `<mnt_root>/<id>`.
pub fn mount_point(mnt_root: &Path, dir: &Path) -> Option<PathBuf> {
    let id = dir.parent()?.file_name()?;
    Some(mnt_root.join(id))
}

/// Whether `dir` is our symlink to `mnt`.
pub(crate) fn links_to(dir: &Path, mnt: &Path) -> bool {
    std::fs::read_link(dir).is_ok_and(|t| t == mnt)
}

/// Mount `erofs` at `mnt`, creating it. On failure `mnt` is removed again:
/// an empty directory there would turn the snapshot's dangling link into a
/// link to an empty layer, and a container would start on it.
pub(crate) fn mount_at(mounter: &dyn Mounter, erofs: &Path, mnt: &Path) -> Result<()> {
    std::fs::create_dir_all(mnt).with_context(|| format!("create {}", mnt.display()))?;
    let mounted = mounter.mount(erofs, mnt);
    if mounted.is_err() {
        let _ = std::fs::remove_dir(mnt);
    }
    mounted
}

/// Unmount `mnt` if mounted and remove it.
pub(crate) fn unmount_at(mounter: &dyn Mounter, mnt: &Path, lazy: bool) -> Result<()> {
    if mounter.is_mounted(mnt) {
        mounter.unmount(mnt, lazy)?;
    }
    match std::fs::remove_dir(mnt) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            debug!("containerd: remove {}: {}", mnt.display(), e)
        }
        _ => {}
    }
    Ok(())
}

/// Inject `info`'s layers that are not committed yet and whose erofs image
/// `erofs_for` finds, bottom up, stopping at the first that cannot be.
/// Returns how many layers, from the bottom, are now committed.
pub async fn inject(
    api: &Containerd,
    records: &Records,
    mounter: &dyn Mounter,
    mnt_root: &Path,
    info: &ImageInfo,
    erofs_for: impl Fn(&str) -> Option<PathBuf>,
) -> Result<usize> {
    let mut lease: Option<String> = None;
    let mut parent = String::new();
    let mut ready = 0;
    for layer in &info.layers {
        let chain = &layer.chain_id;
        if api.exists(chain).await? {
            ready += 1;
            parent = chain.clone();
            continue;
        }
        let Some(erofs) = erofs_for(chain) else {
            break;
        };
        let lease_id = match &lease {
            Some(l) => l.clone(),
            None => {
                let l = api.create_lease(LEASE_TTL).await?;
                lease = Some(l.clone());
                l
            }
        };
        let key = format!("containersnap-inject-{:x}-{}", rand::random::<u64>(), chain);
        let mounts = api.prepare(&key, &parent, &lease_id).await?;
        let placed = layer_dir(&mounts, true)
            .with_context(|| format!("prepare {chain}: no layer directory in {mounts:?}"))
            .and_then(|dir| {
                let mnt = mount_point(mnt_root, &dir)
                    .with_context(|| format!("{} is not a snapshot directory", dir.display()))?;
                place(mounter, &erofs, &dir, &mnt)?;
                Ok((dir, mnt))
            });
        let (dir, mnt) = match placed {
            Ok(x) => x,
            Err(e) => {
                let _ = api.remove(&key).await;
                return Err(e).with_context(|| format!("inject {chain}"));
            }
        };
        records.add(Record {
            chain: chain.clone(),
            key: key.clone(),
            dir: dir.clone(),
            mnt: mnt.clone(),
            erofs: erofs.clone(),
            created: now_secs(),
        })?;
        match api.commit(chain, &key, &lease_id).await {
            Ok(()) => ready += 1,
            Err(e) => {
                // containerd deletes the snapshot, link included; the
                // mount is ours to undo.
                let _ = api.remove(&key).await;
                let _ = unmount_at(mounter, &mnt, false);
                records.remove(&dir)?;
                match e {
                    // Another pull committed the same chain meanwhile.
                    CommitError::AlreadyExists => ready += 1,
                    CommitError::Other(e) => return Err(e),
                }
            }
        }
        parent = chain.clone();
    }
    Ok(ready)
}

/// Mount `erofs` at `mnt` and turn the freshly prepared, empty `dir` into a
/// symlink to it. Undoes the mount if the link cannot be made.
fn place(mounter: &dyn Mounter, erofs: &Path, dir: &Path, mnt: &Path) -> Result<()> {
    mount_at(mounter, erofs, mnt)?;
    let linked = std::fs::remove_dir(dir)
        .with_context(|| format!("{} is not an empty directory", dir.display()))
        .and_then(|()| {
            std::os::unix::fs::symlink(mnt, dir)
                .with_context(|| format!("link {} to {}", dir.display(), mnt.display()))
        });
    if linked.is_err() {
        let _ = unmount_at(mounter, mnt, false);
    }
    linked
}

/// After a start: mount every recorded erofs image again. Records of
/// snapshots containerd removed, or that are plain directories again (a
/// revert that stopped after its swap), are dropped. Returns the chains
/// left without their erofs image: their symlinks dangle, so a container on
/// them fails to start rather than starting on an empty layer.
pub fn restore(records: &Records, mounter: &dyn Mounter) -> Vec<String> {
    let mut missing = Vec::new();
    for r in records.all() {
        if removed_by_containerd(&r.dir) || !links_to(&r.dir, &r.mnt) {
            let _ = unmount_at(mounter, &r.mnt, true);
            let _ = records.remove(&r.dir);
            continue;
        }
        if mounter.is_mounted(&r.mnt) {
            continue;
        }
        if r.erofs.exists() {
            match mount_at(mounter, &r.erofs, &r.mnt) {
                Ok(()) => continue,
                Err(e) => warn!("containerd: remount {}: {:#}", r.mnt.display(), e),
            }
        }
        // Keep the link dangling: no empty directory where the layer was.
        let _ = std::fs::remove_dir(&r.mnt);
        missing.push(r.chain.clone());
    }
    missing
}

/// A layer restore left without its erofs image, now that we have it again:
/// mount it. Returns whether it is mounted.
pub fn repair(records: &Records, mounter: &dyn Mounter, chain: &str, erofs: &Path) -> bool {
    let mut ok = false;
    for r in records.all().into_iter().filter(|r| r.chain == chain) {
        if mounter.is_mounted(&r.mnt) || removed_by_containerd(&r.dir) {
            continue;
        }
        match mount_at(mounter, erofs, &r.mnt) {
            Ok(()) => ok = true,
            Err(e) => warn!("containerd: repair {}: {:#}", r.mnt.display(), e),
        }
    }
    ok
}

/// Drop what containerd no longer uses: snapshots it removed, and injected
/// snapshots never committed whose lease has expired. Returns how many.
pub async fn reap(api: &Containerd, records: &Records, mounter: &dyn Mounter) -> usize {
    let mut n = 0;
    let now = now_secs();
    for r in records.all() {
        let gone = if removed_by_containerd(&r.dir) {
            true
        } else if now.saturating_sub(r.created) > LEASE_TTL.as_secs() {
            // Committed snapshots are named by chain; one never committed
            // is known only by its key.
            matches!(
                (api.exists(&r.chain).await, api.exists(&r.key).await),
                (Ok(false), Ok(false))
            )
        } else {
            false
        };
        if !gone {
            continue;
        }
        if let Err(e) = unmount_at(mounter, &r.mnt, false) {
            warn!("containerd: unmount {}: {:#}", r.mnt.display(), e);
            continue;
        }
        if records.remove(&r.dir).is_ok() {
            n += 1;
        }
    }
    if n > 0 {
        info!(
            "containerd: removed {} layer(s) containerd no longer has",
            n
        );
    }
    n
}

/// Revert one record whose erofs image is mounted: copy its files into a
/// new directory beside the symlink, swap the two in one step, delete the
/// symlink, detach the mount.
pub fn materialize(r: &Record, mounter: &dyn Mounter) -> Result<()> {
    anyhow::ensure!(
        links_to(&r.dir, &r.mnt),
        "{} is not a link to {}",
        r.dir.display(),
        r.mnt.display()
    );
    // Beside the link: `fs.containersnap-new` for containerd,
    // `diff.containersnap-new` for containers/storage.
    let mut name = r.dir.file_name().unwrap_or_default().to_os_string();
    name.push(".containersnap-new");
    let new = r.dir.with_file_name(name);
    if new.symlink_metadata().is_ok() {
        // Left by a revert that stopped part way.
        std::fs::remove_dir_all(&new).with_context(|| format!("clear {}", new.display()))?;
    }
    std::fs::create_dir(&new).with_context(|| format!("create {}", new.display()))?;
    let swapped = (|| -> Result<()> {
        // cp -a keeps owners, modes, times, hard links, device nodes
        // (overlay whiteouts) and xattrs (trusted.overlay.opaque).
        let out = std::process::Command::new("cp")
            .arg("-a")
            .arg("--preserve=all")
            .arg(format!("{}/.", r.mnt.display()))
            .arg(&new)
            .output()
            .context("run cp")?;
        anyhow::ensure!(
            out.status.success(),
            "cp: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
        exchange(&new, &r.dir)
    })();
    if let Err(e) = swapped {
        let _ = std::fs::remove_dir_all(&new);
        return Err(e);
    }
    // `new` is the symlink now.
    std::fs::remove_file(&new).with_context(|| format!("remove {}", new.display()))?;
    unmount_at(mounter, &r.mnt, true)
}

/// Swap two paths in one step (`renameat2(RENAME_EXCHANGE)`; nix wraps it
/// for glibc only, and the release build is musl).
fn exchange(a: &Path, b: &Path) -> Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let ca = CString::new(a.as_os_str().as_bytes())?;
    let cb = CString::new(b.as_os_str().as_bytes())?;
    // SAFETY: two valid NUL-terminated paths; the syscall reads them only.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            ca.as_ptr(),
            libc::AT_FDCWD,
            cb.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("exchange {} and {}", a.display(), b.display()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records mounts in memory.
    #[derive(Default)]
    struct FakeMounter {
        mounted: Mutex<HashSet<PathBuf>>,
        /// Every mount fails (no loop device, bad image).
        fail: bool,
    }

    impl Mounter for FakeMounter {
        fn mount(&self, _: &Path, dir: &Path) -> Result<()> {
            anyhow::ensure!(!self.fail, "mount failed");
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

    /// `<root>/snapshots/<id>/{fs,work}`; returns the fs dir.
    fn snapshot(root: &Path, id: u32, work: bool) -> PathBuf {
        let s = root.join("snapshots").join(id.to_string());
        std::fs::create_dir_all(s.join("fs")).unwrap();
        if work {
            std::fs::create_dir_all(s.join("work")).unwrap();
        }
        s.join("fs")
    }

    /// An injected layer: snapshot `id` linked to its mount under `run`,
    /// mounted (in `m`), recorded.
    fn injected(
        root: &Path,
        run: &Path,
        id: u32,
        chain: &str,
        erofs: &Path,
        m: &FakeMounter,
        records: &Records,
    ) -> Record {
        let dir = snapshot(root, id, true);
        let mnt = mount_point(run, &dir).unwrap();
        place(m, erofs, &dir, &mnt).unwrap();
        let r = rec(chain, &dir, &mnt, erofs);
        records.add(r.clone()).unwrap();
        r
    }

    fn rec(chain: &str, dir: &Path, mnt: &Path, erofs: &Path) -> Record {
        Record {
            chain: chain.into(),
            key: format!("k-{chain}"),
            dir: dir.into(),
            mnt: mnt.into(),
            erofs: erofs.into(),
            created: now_secs(),
        }
    }

    #[test]
    fn records_persist_and_replace_by_dir() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("injected.json");
        let r = Records::load(path.clone()).unwrap();
        let m = Path::new("/run/x");
        r.add(rec("sha256:a", Path::new("/x/1/fs"), m, Path::new("/e/a")))
            .unwrap();
        r.add(rec("sha256:b", Path::new("/x/1/fs"), m, Path::new("/e/b")))
            .unwrap();
        r.add(rec("sha256:c", Path::new("/x/2/fs"), m, Path::new("/e/c")))
            .unwrap();
        let again = Records::load(path.clone()).unwrap();
        assert_eq!(again.all().len(), 2);
        assert_eq!(
            again.chains(),
            ["sha256:b", "sha256:c"]
                .iter()
                .map(|s| s.to_string())
                .collect()
        );
        again.remove(Path::new("/x/2/fs")).unwrap();
        assert_eq!(Records::load(path.clone()).unwrap().all().len(), 1);
        std::fs::write(&path, b"not json").unwrap();
        assert!(Records::load(path).is_err());
    }

    #[test]
    fn place_links_the_snapshot_to_its_mount() {
        let d = tempfile::tempdir().unwrap();
        let (root, run) = (d.path().join("ovl"), d.path().join("run"));
        let erofs = d.path().join("l.erofs");
        let m = FakeMounter::default();
        let dir = snapshot(&root, 4, true);
        let mnt = mount_point(&run, &dir).unwrap();
        assert_eq!(mnt, run.join("4"));
        place(&m, &erofs, &dir, &mnt).unwrap();
        assert!(links_to(&dir, &mnt) && m.is_mounted(&mnt));
        // A directory that is not empty is refused, and the mount undone.
        let full = snapshot(&root, 5, true);
        std::fs::write(full.join("f"), b"x").unwrap();
        let mnt5 = mount_point(&run, &full).unwrap();
        assert!(place(&m, &erofs, &full, &mnt5).is_err());
        assert!(!m.is_mounted(&mnt5) && !mnt5.exists() && full.is_dir());
    }

    #[test]
    fn restore_after_reboot_remounts_drops_and_leaves_missing_dangling() {
        let d = tempfile::tempdir().unwrap();
        let (root, run) = (d.path().join("ovl"), d.path().join("run"));
        let erofs = d.path().join("layer.erofs");
        std::fs::write(&erofs, b"x").unwrap();
        let gone = d.path().join("gone.erofs");
        let m = FakeMounter::default();
        let records = Records::load(d.path().join("injected.json")).unwrap();
        let live = injected(&root, &run, 1, "sha256:a", &erofs, &m, &records);
        let removed = injected(&root, &run, 2, "sha256:b", &erofs, &m, &records);
        let lost = injected(&root, &run, 3, "sha256:c", &gone, &m, &records);
        // containerd removed snapshot 2.
        std::fs::remove_dir_all(root.join("snapshots/2")).unwrap();
        // Reboot: no mounts, /run empty.
        std::fs::remove_dir_all(&run).unwrap();
        let m = FakeMounter::default();
        let missing = restore(&records, &m);
        assert_eq!(missing, vec!["sha256:c".to_string()]);
        assert!(m.is_mounted(&live.mnt) && links_to(&live.dir, &live.mnt));
        assert!(!records.all().iter().any(|r| r.dir == removed.dir));
        // The lost layer's link dangles: nothing to start a container on.
        assert!(links_to(&lost.dir, &lost.mnt) && !lost.dir.exists());
        // The image comes back from a peer: mounted again.
        assert!(repair(&records, &m, "sha256:c", &erofs));
        assert!(m.is_mounted(&lost.mnt) && lost.dir.exists());
        // A second restore changes nothing.
        assert!(restore(&records, &m).is_empty());
        assert_eq!(records.all().len(), 2);
    }

    #[test]
    fn a_failed_remount_leaves_the_link_dangling() {
        // Found on a node: the erofs image was there but the mount failed
        // (no loop device yet). The empty mount point it left made the
        // link resolve, and a container started on an empty layer.
        let d = tempfile::tempdir().unwrap();
        let (root, run) = (d.path().join("ovl"), d.path().join("run"));
        let erofs = d.path().join("layer.erofs");
        std::fs::write(&erofs, b"x").unwrap();
        let records = Records::load(d.path().join("injected.json")).unwrap();
        let r = injected(
            &root,
            &run,
            1,
            "sha256:a",
            &erofs,
            &FakeMounter::default(),
            &records,
        );
        std::fs::remove_dir_all(&run).unwrap();
        let failing = FakeMounter {
            fail: true,
            ..Default::default()
        };
        assert_eq!(restore(&records, &failing), vec!["sha256:a".to_string()]);
        assert!(links_to(&r.dir, &r.mnt) && !r.dir.exists(), "link dangles");
        assert!(!repair(&records, &failing, "sha256:a", &erofs));
        assert!(!r.dir.exists(), "still dangles after a failed repair");
        // A mount point left empty by an earlier run is removed too.
        std::fs::create_dir_all(&r.mnt).unwrap();
        assert_eq!(restore(&records, &failing).len(), 1);
        assert!(!r.mnt.exists());
        // Mounts work again: repaired.
        let m = FakeMounter::default();
        assert!(repair(&records, &m, "sha256:a", &erofs));
        assert!(m.is_mounted(&r.mnt) && r.dir.exists());
    }

    #[test]
    fn materialize_swaps_in_a_copy() {
        let d = tempfile::tempdir().unwrap();
        let (root, run) = (d.path().join("ovl"), d.path().join("run"));
        let m = FakeMounter::default();
        let records = Records::load(d.path().join("injected.json")).unwrap();
        let r = injected(&root, &run, 1, "sha256:a", Path::new("/e"), &m, &records);
        // What the erofs image would show at the mount.
        std::fs::create_dir_all(r.mnt.join("etc")).unwrap();
        std::fs::write(r.mnt.join("etc/os-release"), b"ID=test\n").unwrap();
        materialize(&r, &m).unwrap();
        let meta = std::fs::symlink_metadata(&r.dir).unwrap();
        assert!(meta.is_dir(), "fs is a plain directory again");
        assert_eq!(
            std::fs::read(r.dir.join("etc/os-release")).unwrap(),
            b"ID=test\n"
        );
        assert!(!r.dir.with_file_name("fs.containersnap-new").exists());
        assert!(!m.is_mounted(&r.mnt));
        // Restarted before the record was dropped: restore drops it.
        assert!(restore(&records, &m).is_empty());
        assert!(records.all().is_empty());
        assert!(r.dir.join("etc/os-release").exists());
    }

    #[test]
    fn removed_by_containerd_needs_a_missing_work_dir() {
        let d = tempfile::tempdir().unwrap();
        assert!(!removed_by_containerd(&snapshot(d.path(), 1, true)));
        assert!(removed_by_containerd(&snapshot(d.path(), 2, false)));
        assert!(removed_by_containerd(&d.path().join("snapshots/3/fs")));
    }
}
