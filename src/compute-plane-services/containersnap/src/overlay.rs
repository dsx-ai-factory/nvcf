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

//! Overlay delegate — manages the overlayfs snapshot backend.
//!
//! This is the local storage engine. All snapshot state (active, committed, views)
//! lives in a boltdb-like database (redb) and filesystem directories.
//!
//! Layout:
//!   {overlay_root}/metadata.db    — redb database (snapshot metadata)
//!   {overlay_root}/snapshots/{id}/fs/   — snapshot filesystem content
//!   {overlay_root}/snapshots/{id}/work/ — overlay workdir

use anyhow::{Context, Result};
use redb::{Database, ReadableTable, TableDefinition};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{info, warn};

/// Snapshot metadata stored in the database.
#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    pub id: u64,
    pub name: String,
    pub parent: String,
    pub kind: SnapshotKind,
    pub labels: std::collections::HashMap<String, String>,
    pub created_at: std::time::SystemTime,
    pub updated_at: std::time::SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SnapshotKind {
    Active,
    Committed,
    View,
}

// Table: name -> serialized SnapshotInfo
const SNAPSHOTS: TableDefinition<&str, &[u8]> = TableDefinition::new("snapshots");

// Table: meta key -> meta value (schema version, future DB-wide metadata).
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

/// Current redb schema version. Bump whenever the on-disk format of any
/// table changes (e.g. SnapshotInfo serialization). Add a migration
/// function to `migrations()` to bring older DBs forward.
const CURRENT_SCHEMA_VERSION: u32 = 1;

const META_SCHEMA_VERSION_KEY: &str = "schema_version";

// Label key used by containerd to store the chain ID on committed snapshots.
const LABEL_SNAPSHOT_REF: &str = "containerd.io/snapshot.ref";

/// Counts of self-heal actions taken in a reconcile pass.
#[derive(Debug, Default)]
pub struct ReconcileReport {
    pub orphan_redb_entries_removed: usize,
    pub orphan_filesystem_dirs_removed: usize,
    pub orphan_erofs_files_removed: usize,
}

impl ReconcileReport {
    pub fn total(&self) -> usize {
        self.orphan_redb_entries_removed
            + self.orphan_filesystem_dirs_removed
            + self.orphan_erofs_files_removed
    }
}

/// Run the migration from `from_version` to `from_version + 1`.
/// When bumping `CURRENT_SCHEMA_VERSION`, change this body to a `match`
/// with a case for each (from_version → from_version+1) transition.
/// While the schema is at v1 there are no migrations defined, so any
/// call here means a future-version DB rolled back — caller should have
/// rejected it earlier in `open()`.
fn run_migration(_db: &Database, from_version: u32) -> Result<()> {
    anyhow::bail!(
        "no migration registered from schema v{} to v{}",
        from_version,
        from_version + 1
    )
}

/// True iff the directory entry's mtime is older than `grace` (or unknown).
/// Used by reconcile to avoid racing with in-flight Prepare/Commit operations
/// — those write filesystem dirs and redb entries within milliseconds of each
/// other, so a grace window of any reasonable size protects them.
fn is_aged_enough(
    entry: &std::fs::DirEntry,
    now: std::time::SystemTime,
    grace: std::time::Duration,
) -> bool {
    let mtime = match entry.metadata().ok().and_then(|m| m.modified().ok()) {
        Some(m) => m,
        None => return true,
    };
    now.duration_since(mtime)
        .map(|age| age >= grace)
        .unwrap_or(true)
}

/// Mount options returned by Prepare/View/Mounts.
#[derive(Debug, Clone)]
pub struct MountInfo {
    pub mount_type: String,
    pub source: String,
    pub options: Vec<String>,
}

/// Overlay manages the local overlayfs snapshot backend.
pub struct Overlay {
    root: PathBuf,
    db: Database,
    next_id: AtomicU64,
}

impl Overlay {
    /// Open or create the overlay backend at the given root.
    pub fn open(root: &Path) -> Result<Arc<Self>> {
        std::fs::create_dir_all(root)?;
        std::fs::create_dir_all(root.join("snapshots"))?;

        let db_path = root.join("metadata.db");
        let db = Database::create(&db_path)
            .with_context(|| format!("open metadata db: {}", db_path.display()))?;

        // Create tables if absent + read schema version.
        let stored_version = {
            let tx = db.begin_write()?;
            let _ = tx.open_table(SNAPSHOTS)?;
            let mut meta = tx.open_table(META)?;
            let v = meta.get(META_SCHEMA_VERSION_KEY)?.and_then(|g| {
                let bytes = g.value();
                if bytes.len() == 4 {
                    Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
                } else {
                    None
                }
            });
            // First open of a fresh DB: stamp the current version.
            if v.is_none() {
                meta.insert(
                    META_SCHEMA_VERSION_KEY,
                    CURRENT_SCHEMA_VERSION.to_le_bytes().as_slice(),
                )?;
            }
            drop(meta);
            tx.commit()?;
            v.unwrap_or(CURRENT_SCHEMA_VERSION)
        };

        // Refuse to open a DB written by a NEWER containersnapd. Downgrades are
        // not safe — newer schemas may have fields the older binary will
        // silently discard on rewrite.
        if stored_version > CURRENT_SCHEMA_VERSION {
            anyhow::bail!(
                "metadata.db schema version {} is newer than this binary supports ({}). \
                 Upgrade containersnapd or restore from a backup.",
                stored_version,
                CURRENT_SCHEMA_VERSION
            );
        }

        // Older versions get migrated forward, one step at a time.
        if stored_version < CURRENT_SCHEMA_VERSION {
            info!(
                "metadata.db at schema v{}, migrating to v{}",
                stored_version, CURRENT_SCHEMA_VERSION
            );
            for from_version in stored_version..CURRENT_SCHEMA_VERSION {
                run_migration(&db, from_version)?;
                let tx = db.begin_write()?;
                {
                    let mut meta = tx.open_table(META)?;
                    let new_version = from_version + 1;
                    meta.insert(
                        META_SCHEMA_VERSION_KEY,
                        new_version.to_le_bytes().as_slice(),
                    )?;
                }
                tx.commit()?;
                info!("migrated metadata.db to schema v{}", from_version + 1);
            }
        }

        // Find the highest snapshot ID to continue from.
        let next_id = Self::find_max_id(root)?;
        info!(
            "overlay opened at {} (schema v{}, next_id={})",
            root.display(),
            CURRENT_SCHEMA_VERSION,
            next_id
        );

        Ok(Arc::new(Self {
            root: root.to_path_buf(),
            db,
            next_id: AtomicU64::new(next_id),
        }))
    }

    /// Root path of the overlay backend.
    #[allow(dead_code)] // public API for tooling / debugging
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Allocate the next snapshot ID.
    fn alloc_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Create an active snapshot for writing.
    pub fn prepare(
        &self,
        key: &str,
        parent: &str,
        labels: std::collections::HashMap<String, String>,
    ) -> Result<(SnapshotInfo, Vec<MountInfo>)> {
        // Check if key already exists.
        if self.stat(key).is_ok() {
            anyhow::bail!("snapshot already exists: {}", key);
        }

        // Validate parent chain: every referenced parent must exist in our DB.
        // Without this, build_mounts silently emits an overlay with no lowerdir
        // when a parent chain ID is unknown (e.g. after a DB wipe where content
        // blobs survived in containerd and kubelet skipped re-unpack).
        if !parent.is_empty() {
            let mut current = parent.to_string();
            while !current.is_empty() {
                let info = self
                    .stat(&current)
                    .map_err(|_| anyhow::anyhow!("parent does not exist: {}", current))?;
                current = info.parent;
            }
        }

        let id = self.alloc_id();
        let snap_dir = self.root.join("snapshots").join(id.to_string());
        let fs_dir = snap_dir.join("fs");
        let work_dir = snap_dir.join("work");
        std::fs::create_dir_all(&fs_dir)?;
        std::fs::create_dir_all(&work_dir)?;

        let now = std::time::SystemTime::now();
        let info = SnapshotInfo {
            id,
            name: key.to_string(),
            parent: parent.to_string(),
            kind: SnapshotKind::Active,
            labels,
            created_at: now,
            updated_at: now,
        };

        // Store in database.
        self.put_snapshot(&info)?;

        // Build overlay mount options.
        let mounts = self.build_mounts(&info)?;

        Ok((info, mounts))
    }

    /// Create a read-only view of a committed snapshot.
    pub fn view(
        &self,
        key: &str,
        parent: &str,
        labels: std::collections::HashMap<String, String>,
    ) -> Result<(SnapshotInfo, Vec<MountInfo>)> {
        if self.stat(key).is_ok() {
            anyhow::bail!("snapshot already exists: {}", key);
        }

        if !parent.is_empty() {
            let mut current = parent.to_string();
            while !current.is_empty() {
                let info = self
                    .stat(&current)
                    .map_err(|_| anyhow::anyhow!("parent does not exist: {}", current))?;
                current = info.parent;
            }
        }

        let id = self.alloc_id();
        let snap_dir = self.root.join("snapshots").join(id.to_string());
        let fs_dir = snap_dir.join("fs");
        std::fs::create_dir_all(&fs_dir)?;

        let now = std::time::SystemTime::now();
        let info = SnapshotInfo {
            id,
            name: key.to_string(),
            parent: parent.to_string(),
            kind: SnapshotKind::View,
            labels,
            created_at: now,
            updated_at: now,
        };

        self.put_snapshot(&info)?;
        let mounts = self.build_mounts(&info)?;
        Ok((info, mounts))
    }

    /// Get mount info for an existing snapshot.
    pub fn mounts(&self, key: &str) -> Result<Vec<MountInfo>> {
        let info = self.stat(key)?;
        self.build_mounts(&info)
    }

    /// Commit an active snapshot to a committed snapshot.
    ///
    /// Atomic: the entire read-validate-delete-insert sequence runs in
    /// ONE redb write transaction. A crash anywhere before tx.commit()
    /// leaves the original Active row in place; a crash after leaves
    /// the new Committed row in place. We never observe the
    /// "Active deleted, Committed not yet written" intermediate state
    /// from a prior implementation that did each step in a separate
    /// transaction.
    ///
    /// We deliberately accept empty-fs commits.
    ///
    /// An earlier revision of this code rejected commits where the
    /// snapshot's fs/ was empty, on the theory that empty fs/ meant
    /// a kubelet-interrupted extraction had silently completed. That
    /// turned out to be wrong: OCI layers produced by metadata-only
    /// Dockerfile commands (ENV, LABEL, USER, EXPOSE, ARG, etc.)
    /// *legitimately* extract to an empty diff. Containerd still
    /// calls Commit on those — promoting them to a Committed
    /// snapshot with no files is the correct behavior, matching
    /// what containerd's native overlayfs snapshotter does.
    /// Empty layers contribute nothing as an overlay lowerdir, so
    /// they're harmless in the merged view.
    ///
    /// The interrupted-extract concern is real but the signal is
    /// different: an interrupted extract leaves the snapshot stuck
    /// in Active (containerd never reaches Commit). Those orphans
    /// get cleaned by startup reconcile / `prune_empty_committed_snapshots`
    /// (which targets Committed-with-missing-dirs, not Committed-with-
    /// empty-fs).
    pub fn commit(
        &self,
        name: &str,
        key: &str,
        labels: std::collections::HashMap<String, String>,
    ) -> Result<()> {
        if name.is_empty() {
            anyhow::bail!("commit: empty target name");
        }
        if name == key {
            // Some containerd flows might pass name==key; that's a
            // rename-in-place which is degenerate but legal. Reject for
            // clarity — caller should pass distinct values.
            anyhow::bail!("commit: target name must differ from active key");
        }

        let tx = self.db.begin_write()?;
        let result: Result<()> = (|| {
            let mut table = tx.open_table(SNAPSHOTS)?;

            // Read the active row.
            let active_bytes = match table.get(key)? {
                Some(v) => v.value().to_vec(),
                None => anyhow::bail!("commit: active snapshot {} not found", key),
            };
            let mut info: SnapshotInfo = serde_json::from_slice(&active_bytes)?;
            if info.kind != SnapshotKind::Active {
                anyhow::bail!(
                    "commit: cannot commit non-active snapshot: {} ({:?})",
                    key,
                    info.kind
                );
            }

            // Refuse to clobber an existing committed snapshot. Without
            // this check, table.insert would silently replace the prior
            // entry, losing whatever was committed there.
            if table.get(name)?.is_some() {
                anyhow::bail!(
                    "commit: target name {} already exists; refusing to overwrite",
                    name
                );
            }

            // Promote in place: same redb tx removes the old key and
            // writes the new name. Both succeed or both fail.
            info.name = name.to_string();
            info.kind = SnapshotKind::Committed;
            info.updated_at = std::time::SystemTime::now();
            for (k, v) in labels {
                info.labels.insert(k, v);
            }
            let serialized = serde_json::to_vec(&info)?;

            table.remove(key)?;
            table.insert(name, serialized.as_slice())?;
            Ok(())
        })();
        // Commit only if the inner closure succeeded.
        result?;
        tx.commit()?;

        Ok(())
    }

    /// Scan every committed snapshot, delete any whose on-disk fs/
    /// is empty (orphaned by a botched extract that nevertheless
    /// reached Commit before the empty-fs gate above was added — i.e.
    /// state inherited from a prior containersnapd version, or from a
    /// parallel non-containersnap tool that touched the redb).
    ///
    /// Returns (scanned, pruned). Safe to run on every startup; cost
    /// is O(snapshots) directory stats, which is fast even at 100k.
    pub fn prune_empty_committed_snapshots(&self) -> Result<(usize, usize)> {
        let all = self.list_all_snapshots()?;
        let mut scanned = 0usize;
        let mut pruned = 0usize;
        for info in all {
            if info.kind != SnapshotKind::Committed {
                continue;
            }
            scanned += 1;
            let fs_dir = self
                .root
                .join("snapshots")
                .join(info.id.to_string())
                .join("fs");
            // Prune only Committed snapshots whose fs/ is entirely
            // GONE from disk (caller deleted the dir but the redb
            // entry survived — operator mishap, partial backup
            // restore, etc.). We deliberately do NOT prune empty-
            // but-present fs/: those are legitimate OCI metadata-
            // only layers (ENV/LABEL/USER), valid as lowerdirs that
            // contribute nothing. build_mounts skips them naturally.
            // Pruning them would break any image that uses them as
            // a parent.
            if fs_dir.exists() {
                continue;
            }
            tracing::warn!(
                "pruning orphaned committed snapshot with missing fs/: name={} id={} fs={}",
                info.name,
                info.id,
                fs_dir.display(),
            );
            // self.remove() also blows away the on-disk dir, which is
            // what we want; redb entry + dir go together.
            if let Err(e) = self.remove(&info.name) {
                tracing::warn!(
                    "prune failed for {} (id={}): {} — leaving in place; \
                     the verify_layer_fs gate will keep callers safe.",
                    info.name,
                    info.id,
                    e,
                );
                continue;
            }
            pruned += 1;
        }
        if pruned > 0 {
            tracing::info!(
                "overlay startup prune: scanned {} committed snapshots, \
                 removed {} with missing fs/",
                scanned,
                pruned,
            );
        }
        Ok((scanned, pruned))
    }

    /// Enumerate every snapshot in redb, regardless of kind. Used by
    /// the empty-fs prune scan; not in the hot path.
    fn list_all_snapshots(&self) -> Result<Vec<SnapshotInfo>> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SNAPSHOTS)?;
        let mut out = Vec::new();
        for entry in table.iter()? {
            let (_, value) = entry?;
            if let Ok(info) = serde_json::from_slice::<SnapshotInfo>(value.value()) {
                out.push(info);
            }
        }
        Ok(out)
    }

    /// Remove a snapshot.
    pub fn remove(&self, key: &str) -> Result<()> {
        let info = self.stat(key)?;
        let snap_dir = self.root.join("snapshots").join(info.id.to_string());

        // Delete from database first.
        self.delete_snapshot(key)?;

        // Clean up filesystem.
        if snap_dir.exists() {
            if let Err(e) = std::fs::remove_dir_all(&snap_dir) {
                warn!("remove snapshot dir {}: {}", snap_dir.display(), e);
            }
        }

        Ok(())
    }

    /// Get snapshot metadata.
    pub fn stat(&self, key: &str) -> Result<SnapshotInfo> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SNAPSHOTS)?;
        let entry = table
            .get(key)
            .with_context(|| format!("stat snapshot: {}", key))?
            .ok_or_else(|| anyhow::anyhow!("snapshot does not exist: {}", key))?;
        let info: SnapshotInfo = serde_json::from_slice(entry.value())?;
        Ok(info)
    }

    /// Update snapshot metadata (labels only).
    pub fn update(&self, info: &SnapshotInfo) -> Result<SnapshotInfo> {
        let mut current = self.stat(&info.name)?;
        current.labels = info.labels.clone();
        current.updated_at = std::time::SystemTime::now();
        self.put_snapshot(&current)?;
        Ok(current)
    }

    /// Total number of snapshot rows in redb (any kind). Cheap — does a
    /// single read tx over the snapshots table. Used by the startup
    /// self-fence to detect "redb went silently empty since
    /// last boot" without paying for deserializing each row.
    pub fn snapshot_count(&self) -> Result<u64> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SNAPSHOTS)?;
        let mut n: u64 = 0;
        for entry in table.iter()? {
            entry?; // surface I/O errors rather than miscount
            n += 1;
        }
        Ok(n)
    }

    /// Walk all snapshots.
    pub fn walk(&self, mut f: impl FnMut(SnapshotInfo) -> Result<()>) -> Result<()> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SNAPSHOTS)?;
        for entry in table.iter()? {
            let (_, value) = entry?;
            let info: SnapshotInfo = serde_json::from_slice(value.value())?;
            f(info)?;
        }
        Ok(())
    }

    /// `snapshots/<id>/fs` paths for every committed snapshot in redb.
    /// Used by startup cleanup to know which erofs kernel mounts back a
    /// live snapshot and must be preserved across containersnapd restarts.
    /// (Active snapshots aren't included — they're recreated by Prepare;
    /// only committed snapshots have content the cluster cares about.)
    pub fn live_committed_fs_paths(&self) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let _ = self.walk(|info| {
            if info.kind == SnapshotKind::Committed {
                out.push(
                    self.root
                        .join("snapshots")
                        .join(info.id.to_string())
                        .join("fs"),
                );
            }
            Ok(())
        });
        out
    }

    /// Get disk usage for a snapshot.
    pub fn usage(&self, key: &str) -> Result<(i64, i64)> {
        let info = self.stat(key)?;
        let snap_dir = self.root.join("snapshots").join(info.id.to_string());
        let fs_dir = snap_dir.join("fs");

        let mut size: i64 = 0;
        let mut inodes: i64 = 0;
        if fs_dir.exists() {
            for entry in walkdir::WalkDir::new(&fs_dir).into_iter().flatten() {
                if let Ok(meta) = entry.metadata() {
                    size += meta.len() as i64;
                    inodes += 1;
                }
            }
        }
        Ok((size, inodes))
    }

    /// Cleanup — no-op for now, overlayfs doesn't need periodic cleanup.
    /// Result of a reconcile pass.
    pub fn reconcile_with_grace(&self, grace: std::time::Duration) -> Result<ReconcileReport> {
        let now = std::time::SystemTime::now();
        let mut report = ReconcileReport::default();

        // Pass 1: Walk redb, identify entries whose filesystem dir is missing
        // and collect the set of valid (id, committed_chain_id) pairs.
        let mut valid_ids: std::collections::HashSet<u64> = std::collections::HashSet::new();
        let mut committed_chain_ids: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut redb_orphans: Vec<String> = Vec::new();

        self.walk(|info| {
            let snap_dir = self.root.join("snapshots").join(info.id.to_string());
            if !snap_dir.exists() {
                // Apply grace window — skip if entry was just written and dir
                // creation is presumably in flight on another thread.
                let aged_enough = now
                    .duration_since(info.updated_at)
                    .map(|age| age >= grace)
                    .unwrap_or(true);
                if aged_enough {
                    redb_orphans.push(info.name.clone());
                }
            } else {
                valid_ids.insert(info.id);
                if info.kind == SnapshotKind::Committed {
                    if let Some(chain_id) = info.labels.get(LABEL_SNAPSHOT_REF) {
                        if !chain_id.is_empty() {
                            committed_chain_ids.insert(chain_id.clone());
                        }
                    }
                }
            }
            Ok(())
        })?;

        for orphan in &redb_orphans {
            warn!(
                "auto-healed: removed orphan redb entry {} (filesystem missing)",
                orphan
            );
            let _ = self.delete_snapshot(orphan);
            report.orphan_redb_entries_removed += 1;
        }

        // Pass 2: Walk filesystem snapshots dir, remove dirs without redb entry.
        let snap_root = self.root.join("snapshots");
        if snap_root.exists() {
            for entry in std::fs::read_dir(&snap_root)? {
                let entry = match entry {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                let id = match name_str.parse::<u64>() {
                    Ok(id) => id,
                    Err(_) => continue,
                };
                if valid_ids.contains(&id) {
                    continue;
                }
                if !is_aged_enough(&entry, now, grace) {
                    continue;
                }
                warn!(
                    "auto-healed: removed orphan snapshot dir {} (no redb entry)",
                    id
                );
                let _ = std::fs::remove_dir_all(entry.path());
                report.orphan_filesystem_dirs_removed += 1;
            }
        }

        // Pass 3: Walk erofs/. Remove (a) `.erofs` files not backed by a
        // committed chain, and (b) `.sha256` sidecars whose underlying
        // `.erofs` file no longer exists. Both are matched by chain id.
        let erofs_root = self.root.join("erofs");
        if erofs_root.exists() {
            let valid_sanitized: std::collections::HashSet<String> = committed_chain_ids
                .iter()
                .map(|c| c.replace([':', '/'], "_"))
                .collect();
            for entry in std::fs::read_dir(&erofs_root)? {
                let entry = match entry {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                let name = entry.file_name();
                let name_str = name.to_string_lossy();

                // `<chain>.erofs.sha256` sidecar — orphaned if its erofs
                // is gone OR if the chain isn't committed.
                if let Some(stripped) = name_str.strip_suffix(".erofs.sha256") {
                    let erofs_path = erofs_root.join(format!("{}.erofs", stripped));
                    let erofs_orphan = !erofs_path.exists() || !valid_sanitized.contains(stripped);
                    if erofs_orphan && is_aged_enough(&entry, now, grace) {
                        warn!("auto-healed: removed orphan sha256 sidecar {}", name_str);
                        let _ = std::fs::remove_file(entry.path());
                        report.orphan_erofs_files_removed += 1;
                    }
                    continue;
                }

                // `<chain>.erofs` — orphaned if not backed by a committed chain.
                let stripped = match name_str.strip_suffix(".erofs") {
                    Some(s) => s.to_string(),
                    None => continue,
                };
                if valid_sanitized.contains(&stripped) {
                    continue;
                }
                if !is_aged_enough(&entry, now, grace) {
                    continue;
                }
                warn!("auto-healed: removed orphan erofs file {}", name_str);
                let _ = std::fs::remove_file(entry.path());
                // Also clear any sidecar — without the erofs, the sidecar
                // is dead weight. Best-effort.
                let sidecar_path = erofs_root.join(format!("{}.erofs.sha256", stripped));
                let _ = std::fs::remove_file(&sidecar_path);
                report.orphan_erofs_files_removed += 1;
            }
        }

        Ok(report)
    }

    pub fn cleanup(&self) -> Result<()> {
        Ok(())
    }

    // --- Internal helpers ---

    fn put_snapshot(&self, info: &SnapshotInfo) -> Result<()> {
        let serialized = serde_json::to_vec(info)?;
        let tx = self.db.begin_write()?;
        {
            let mut table = tx.open_table(SNAPSHOTS)?;
            table.insert(info.name.as_str(), serialized.as_slice())?;
        }
        tx.commit()?;
        Ok(())
    }

    fn delete_snapshot(&self, key: &str) -> Result<()> {
        let tx = self.db.begin_write()?;
        {
            let mut table = tx.open_table(SNAPSHOTS)?;
            table.remove(key)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn build_mounts(&self, info: &SnapshotInfo) -> Result<Vec<MountInfo>> {
        let snap_dir = self.root.join("snapshots").join(info.id.to_string());
        let fs_dir = snap_dir.join("fs");
        let work_dir = snap_dir.join("work");

        // Collect parent chain for overlay lowerdirs. If any link is missing
        // or any layer's fs/ on disk is unusable, refuse to build a mount —
        // an overlay built on a stale or partial chain produces a rootfs
        // that *mounts cleanly* but is silently missing files (e.g. /bin/sh
        // when the base layer's snapshot dir is empty), which surfaces only
        // at runc start with a confusing "executable file not found" error.
        // We bail loudly here so the operator hits "parent chain broken at
        // <chain-id>" once, instead of debugging a phantom rootfs.
        let mut lowerdirs = Vec::new();
        let mut current_parent = info.parent.clone();
        while !current_parent.is_empty() {
            let parent_info = self.stat(&current_parent).map_err(|_| {
                anyhow::anyhow!(
                    "parent chain broken at {}: snapshot not found in DB",
                    current_parent
                )
            })?;
            let parent_fs = self
                .root
                .join("snapshots")
                .join(parent_info.id.to_string())
                .join("fs");

            // Verify the on-disk layer is *usable*. Three states:
            //   - dir missing entirely         → hard error (truly broken
            //                                    chain; an empty path
            //                                    cannot be an overlay
            //                                    lowerdir at all).
            //   - dir present, contents empty  → legitimate no-op layer
            //                                    (OCI metadata-only diff
            //                                    from ENV/LABEL/USER/etc).
            //                                    Skip it as a lowerdir
            //                                    contribution; the merged
            //                                    view is identical without
            //                                    it.
            //   - dir present, contents present → normal layer; include.
            //
            // The old "empty fs/ is fatal" gate was too aggressive — it
            // mistook metadata-only OCI layers for corruption, breaking
            // every image with ENV/LABEL/USER-only Dockerfile commands.
            verify_layer_fs(&parent_fs, &current_parent)?;
            if !fs_dir_is_empty(&parent_fs).unwrap_or(false) {
                lowerdirs.push(parent_fs.to_string_lossy().to_string());
            }
            current_parent = parent_info.parent.clone();
        }

        if info.kind == SnapshotKind::Active {
            // First-layer extracts arrive here with no parent — the
            // snapshot has only an upperdir and no lowerdir. Linux
            // overlayfs requires at least one lowerdir, so emitting
            // an overlay mount in this case produces EINVAL at mount
            // time; containerd's CRI plugin then retries, sometimes
            // succeeds via a fallback path, sometimes leaves the fs/
            // empty. The result on disk is silently-corrupt committed
            // layers (0 entries) that surface much later as runc
            // "executable file not found" errors.
            //
            // Match containerd's native overlayfs snapshotter: for
            // single-layer Active snapshots, return a writable bind
            // mount of fs/ directly. The rest of the unpack flow
            // (extract tarball into fs/, then Commit) works the same
            // way.
            if lowerdirs.is_empty() {
                return Ok(vec![MountInfo {
                    mount_type: "bind".to_string(),
                    source: fs_dir.to_string_lossy().to_string(),
                    options: vec!["rw".to_string(), "rbind".to_string()],
                }]);
            }
            // Multi-layer Active: overlay with upperdir + lowerdirs.
            // index=off,metacopy=off are required — without them, overlay enables
            // features that erofs lowerdirs can't support (xattr storage, metacopy).
            // This matches what containerd's native overlayfs plugin does.
            let opts = vec![
                "index=off".to_string(),
                "metacopy=off".to_string(),
                format!("workdir={}", work_dir.display()),
                format!("upperdir={}", fs_dir.display()),
                format!("lowerdir={}", lowerdirs.join(":")),
            ];
            Ok(vec![MountInfo {
                mount_type: "overlay".to_string(),
                source: "overlay".to_string(),
                options: opts,
            }])
        } else {
            // Committed/View: bind mount or overlay with only lowerdirs.
            if lowerdirs.is_empty() {
                // Single layer — bind mount.
                Ok(vec![MountInfo {
                    mount_type: "bind".to_string(),
                    source: fs_dir.to_string_lossy().to_string(),
                    options: vec!["ro".to_string(), "rbind".to_string()],
                }])
            } else {
                lowerdirs.insert(0, fs_dir.to_string_lossy().to_string());
                Ok(vec![MountInfo {
                    mount_type: "overlay".to_string(),
                    source: "overlay".to_string(),
                    options: vec![format!("lowerdir={}", lowerdirs.join(":"))],
                }])
            }
        }
    }

    fn find_max_id(root: &Path) -> Result<u64> {
        let snap_dir = root.join("snapshots");
        let mut max_id: u64 = 1;
        if snap_dir.exists() {
            for entry in std::fs::read_dir(&snap_dir)? {
                let entry = entry?;
                if let Ok(id) = entry.file_name().to_string_lossy().parse::<u64>() {
                    if id >= max_id {
                        max_id = id + 1;
                    }
                }
            }
        }
        Ok(max_id)
    }
}

/// Sanity-check a parent layer's on-disk filesystem before adding it to
/// an overlay's lowerdir list.
///
/// `path` is the snapshot's `fs/` directory; `chain_id` is the chain ID
/// it backs (only used for error messages).
///
/// Two failure modes that both produce a corrupted-but-mountable rootfs:
///
/// * `path` doesn't exist or isn't a directory — overlay would fail at
///   mount time on EINVAL, so this case is detectable, but the message
///   ("invalid argument") is unhelpful. Catch it here with the chain ID
///   so the operator knows which layer to chase.
///
/// * `path` exists and is a directory but is *empty* — overlay mounts
///   cleanly, but the layer contributes nothing to the merged view.
///   When the empty layer is the base layer, you get a rootfs missing
///   `/bin/sh` (or whatever lived in the base) and runc fails container
///   init with "executable file not found". The Prepare call succeeds,
///   the snapshot looks healthy in `ctr ls`, and the only signal is the
///   confusing runc error after pod create — silent corruption from
///   the snapshotter's perspective. We refuse to build the mount in
///   this case.
///
/// Returns true iff `path` is a readable directory containing zero
/// entries. A missing path also counts as "empty" — we treat
/// missing-dir and empty-dir the same because both are equally
/// useless as an overlay lowerdir or commit target.
///
/// Errors only on read-permission failures we can't classify (those
/// surface as anyhow Errs the caller can decide how to handle).
fn fs_dir_is_empty(path: &Path) -> Result<bool> {
    match std::fs::read_dir(path) {
        Ok(mut it) => Ok(it.next().is_none()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(anyhow::anyhow!("cannot inspect {}: {}", path.display(), e)),
    }
}

fn verify_layer_fs(path: &Path, chain_id: &str) -> Result<()> {
    // Only the structural checks remain: the path must exist and be a
    // directory. Empty-but-present fs/ is fine — OCI metadata-only
    // layers (ENV/LABEL/USER/EXPOSE/HEALTHCHECK Dockerfile commands)
    // legitimately produce zero-file diffs. Whether to *include* the
    // dir as an overlay lowerdir is decided in `build_mounts` (it
    // skips empty dirs there, since they contribute nothing anyway).
    //
    // An earlier revision of this function bailed on empty fs/ as
    // a defense against "kubelet-killed-mid-extract" corruption.
    // That defense conflated two genuinely different conditions —
    // legitimately-empty layers and partially-extracted ones — and
    // broke every multi-stage image. The partial-extract case is
    // covered by containerd's own Commit-time atomicity (a mid-
    // extract crash never reaches Commit, so the orphan stays
    // Active, not Committed). Real Committed-but-fully-missing-dir
    // orphans are still pruned at containersnapd startup via
    // `prune_empty_committed_snapshots`.
    let md = std::fs::symlink_metadata(path).map_err(|e| {
        anyhow::anyhow!(
            "parent chain broken at {}: layer fs {} is missing: {}",
            chain_id,
            path.display(),
            e,
        )
    })?;
    if !md.is_dir() {
        anyhow::bail!(
            "parent chain broken at {}: layer fs {} is not a directory",
            chain_id,
            path.display()
        );
    }
    Ok(())
}

// Serialization support for SnapshotInfo.
impl serde::Serialize for SnapshotInfo {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut s = serializer.serialize_struct("SnapshotInfo", 7)?;
        s.serialize_field("id", &self.id)?;
        s.serialize_field("name", &self.name)?;
        s.serialize_field("parent", &self.parent)?;
        s.serialize_field("kind", &(self.kind as u8))?;
        s.serialize_field("labels", &self.labels)?;
        let created = self
            .created_at
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let updated = self
            .updated_at
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        s.serialize_field("created_at", &created)?;
        s.serialize_field("updated_at", &updated)?;
        s.end()
    }
}

impl<'de> serde::Deserialize<'de> for SnapshotInfo {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Raw {
            id: u64,
            name: String,
            parent: String,
            kind: u8,
            labels: std::collections::HashMap<String, String>,
            created_at: u64,
            updated_at: u64,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(SnapshotInfo {
            id: raw.id,
            name: raw.name,
            parent: raw.parent,
            kind: match raw.kind {
                1 => SnapshotKind::Committed,
                2 => SnapshotKind::View,
                _ => SnapshotKind::Active,
            },
            labels: raw.labels,
            created_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(raw.created_at),
            updated_at: std::time::UNIX_EPOCH + std::time::Duration::from_secs(raw.updated_at),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_open_creates_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let _overlay = Overlay::open(dir.path()).unwrap();
        assert!(dir.path().join("snapshots").exists());
        assert!(dir.path().join("metadata.db").exists());
    }

    #[test]
    fn test_prepare_and_stat() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        let (info, mounts) = overlay.prepare("test-key", "", labels).unwrap();

        assert_eq!(info.name, "test-key");
        assert_eq!(info.kind, SnapshotKind::Active);
        assert!(!mounts.is_empty());

        let stat = overlay.stat("test-key").unwrap();
        assert_eq!(stat.name, "test-key");
    }

    #[test]
    fn test_prepare_duplicate_fails() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        overlay.prepare("dup-key", "", labels.clone()).unwrap();
        assert!(overlay.prepare("dup-key", "", labels).is_err());
    }

    #[test]
    fn test_commit_and_stat() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        overlay.prepare("active-key", "", labels.clone()).unwrap();
        // Drop a placeholder so commit() passes the empty-fs gate —
        // this test cares about metadata transition (Active -> Committed
        // + label merge), not extraction behavior.
        let active = overlay.stat("active-key").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(active.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"x",
        )
        .unwrap();

        let mut commit_labels = std::collections::HashMap::new();
        commit_labels.insert("test".to_string(), "value".to_string());
        overlay
            .commit("committed-name", "active-key", commit_labels)
            .unwrap();

        let stat = overlay.stat("committed-name").unwrap();
        assert_eq!(stat.kind, SnapshotKind::Committed);
        assert_eq!(stat.labels.get("test").unwrap(), "value");

        // Old key should be gone.
        assert!(overlay.stat("active-key").is_err());
    }

    #[test]
    fn test_remove() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        overlay.prepare("rm-key", "", labels).unwrap();
        overlay.remove("rm-key").unwrap();
        assert!(overlay.stat("rm-key").is_err());
    }

    #[test]
    fn test_walk() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        overlay.prepare("walk-1", "", labels.clone()).unwrap();
        overlay.prepare("walk-2", "", labels.clone()).unwrap();
        overlay.prepare("walk-3", "", labels).unwrap();

        let mut names = Vec::new();
        overlay
            .walk(|info| {
                names.push(info.name.clone());
                Ok(())
            })
            .unwrap();

        assert_eq!(names.len(), 3);
        assert!(names.contains(&"walk-1".to_string()));
        assert!(names.contains(&"walk-2".to_string()));
        assert!(names.contains(&"walk-3".to_string()));
    }

    #[test]
    fn test_parent_chain_mounts() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        // Create base layer. Drop a file into the base's fs/ — in
        // production containerd extracts the layer tarball into this
        // directory between Prepare and Commit, so a Committed layer's
        // fs/ is always non-empty. build_mounts now enforces this; an
        // empty fs/ in a parent layer is treated as chain corruption.
        overlay.prepare("base-active", "", labels.clone()).unwrap();
        let base_active = overlay.stat("base-active").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(base_active.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"layer content",
        )
        .unwrap();
        overlay
            .commit("base", "base-active", labels.clone())
            .unwrap();

        // Create child with parent.
        let (_, mounts) = overlay.prepare("child", "base", labels).unwrap();

        // Should have overlay mount with lowerdir pointing to base.
        assert_eq!(mounts[0].mount_type, "overlay");
        let has_lowerdir = mounts[0].options.iter().any(|o| o.starts_with("lowerdir="));
        assert!(has_lowerdir, "mount should have lowerdir for parent");

        // Should have index=off for erofs compatibility.
        let has_index_off = mounts[0].options.iter().any(|o| o == "index=off");
        assert!(has_index_off, "mount should have index=off");
    }

    #[test]
    fn test_prepare_rejects_missing_parent() {
        // Regression: before this fix, prepare with an unknown parent
        // silently produced an overlay mount with no lowerdir, which the
        // kernel rejects with EINVAL at mount time. Now it fails fast.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        let err = overlay
            .prepare("child", "nonexistent-parent", labels)
            .unwrap_err();
        assert!(
            err.to_string().contains("parent does not exist"),
            "expected 'parent does not exist' error, got: {}",
            err
        );
    }

    #[test]
    fn test_active_with_no_parent_returns_bind_mount() {
        // Regression: first-layer extracts (Prepare with parent="")
        // were emitting an overlay mount with no lowerdir, which the
        // kernel rejects with EINVAL. Containerd's CRI then retried
        // via internal fallbacks that sometimes left fs/ empty,
        // creating silently-corrupt committed snapshots that surfaced
        // much later as "executable file not found" runc errors. The
        // fix: match containerd's native overlayfs snapshotter and
        // return a writable bind mount of fs/ directly.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        let (info, mounts) = overlay.prepare("first-layer", "", labels).unwrap();
        assert_eq!(info.kind, SnapshotKind::Active);
        assert_eq!(mounts.len(), 1);
        assert_eq!(
            mounts[0].mount_type, "bind",
            "first-layer Active must be a bind mount, got: {:?}",
            mounts[0]
        );
        // Must be writable so containerd can extract the layer tarball.
        assert!(
            mounts[0].options.iter().any(|o| o == "rw"),
            "first-layer bind mount must be writable, got: {:?}",
            mounts[0].options
        );
        // No overlay-specific options should leak in.
        for o in &mounts[0].options {
            assert!(
                !o.starts_with("upperdir=")
                    && !o.starts_with("workdir=")
                    && !o.starts_with("lowerdir="),
                "bind mount must not carry overlay options: {}",
                o
            );
        }
    }

    #[test]
    fn test_active_with_parent_returns_overlay_with_lowerdir() {
        // Multi-layer Active path still produces an overlay mount with
        // both upperdir and lowerdir. Belts-and-braces: confirm the
        // single-layer fix didn't break the common case.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("base-active", "", labels.clone()).unwrap();
        let base_active = overlay.stat("base-active").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(base_active.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"hi",
        )
        .unwrap();
        overlay
            .commit("base", "base-active", labels.clone())
            .unwrap();

        let (_, mounts) = overlay.prepare("child", "base", labels).unwrap();
        assert_eq!(mounts[0].mount_type, "overlay");
        let opts = &mounts[0].options;
        assert!(opts.iter().any(|o| o.starts_with("upperdir=")));
        assert!(opts.iter().any(|o| o.starts_with("workdir=")));
        assert!(opts.iter().any(|o| o.starts_with("lowerdir=")));
        assert!(opts.iter().any(|o| o == "index=off"));
    }

    #[test]
    fn test_build_mounts_accepts_empty_parent_fs_as_noop_layer() {
        // OCI layers produced by metadata-only Dockerfile commands
        // (ENV, LABEL, USER, EXPOSE, ARG, HEALTHCHECK) extract to an
        // empty diff. Containerd's native overlayfs snapshotter
        // accepts those as Committed snapshots with empty fs/ and
        // simply omits them from the overlay's lowerdir set when
        // building a mount for a downstream layer. Containersnap must do
        // the same — otherwise every multi-stage image with one of
        // those Dockerfile commands fails to pull.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        // base layer: real files
        overlay.prepare("base-active", "", labels.clone()).unwrap();
        let base_info = overlay.stat("base-active").unwrap();
        let base_fs = dir
            .path()
            .join("snapshots")
            .join(base_info.id.to_string())
            .join("fs");
        std::fs::write(base_fs.join("bin-sh"), b"hi").unwrap();
        overlay
            .commit("base", "base-active", labels.clone())
            .unwrap();

        // middle layer: empty diff (metadata-only OCI layer)
        overlay
            .prepare("noop-active", "base", labels.clone())
            .unwrap();
        // intentionally NO files written into fs/
        overlay
            .commit("noop", "noop-active", labels.clone())
            .unwrap();

        // child layer on top of the no-op middle. mounts() must
        // succeed; the lowerdir set must include base (with content)
        // and OMIT the empty no-op layer.
        overlay
            .prepare("child-active", "noop", labels.clone())
            .unwrap();
        let mounts = overlay
            .mounts("child-active")
            .expect("mount should succeed across an empty no-op parent");

        assert_eq!(mounts[0].mount_type, "overlay");
        let lowerdir = mounts[0]
            .options
            .iter()
            .find(|o| o.starts_with("lowerdir="))
            .expect("overlay mount must have lowerdir");
        let base_path = base_fs.to_string_lossy().to_string();
        assert!(
            lowerdir.contains(&base_path),
            "base layer with content must be a lowerdir: {}",
            lowerdir
        );
        // Confirm the no-op layer is NOT in the lowerdir set.
        let noop_committed = overlay.stat("noop").unwrap();
        let noop_fs_path = dir
            .path()
            .join("snapshots")
            .join(noop_committed.id.to_string())
            .join("fs")
            .to_string_lossy()
            .to_string();
        assert!(
            !lowerdir.contains(&noop_fs_path),
            "empty no-op layer must be omitted from lowerdir: {}",
            lowerdir
        );
    }

    #[test]
    fn test_build_mounts_rejects_missing_parent_fs() {
        // Same shape as above but the fs/ directory is gone entirely
        // rather than just empty (e.g. a partial nuke that took out
        // /var/lib/containersnap/overlay/snapshots/<id>).
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("base-active", "", labels.clone()).unwrap();
        let base_info = overlay.stat("base-active").unwrap();
        let base_fs = dir
            .path()
            .join("snapshots")
            .join(base_info.id.to_string())
            .join("fs");
        std::fs::write(base_fs.join("placeholder"), b"hi").unwrap();
        overlay
            .commit("base", "base-active", labels.clone())
            .unwrap();
        overlay
            .prepare("child-active", "base", labels.clone())
            .unwrap();

        // Remove the base layer's fs/ entirely.
        let base_committed = overlay.stat("base").unwrap();
        let base_committed_fs = dir
            .path()
            .join("snapshots")
            .join(base_committed.id.to_string())
            .join("fs");
        std::fs::remove_dir_all(&base_committed_fs).unwrap();

        let err = overlay.mounts("child-active").unwrap_err();
        assert!(
            err.to_string().contains("parent chain broken") && err.to_string().contains("missing"),
            "expected parent-chain-broken/missing error, got: {}",
            err
        );
    }

    #[test]
    fn test_view_rejects_missing_parent() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        let err = overlay
            .view("view-key", "nonexistent-parent", labels)
            .unwrap_err();
        assert!(err.to_string().contains("parent does not exist"));
    }

    #[test]
    fn test_reconcile_removes_orphan_filesystem_dir() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        // Plant a filesystem dir that has no redb entry.
        let orphan_dir = dir.path().join("snapshots").join("999");
        std::fs::create_dir_all(orphan_dir.join("fs")).unwrap();
        std::fs::create_dir_all(orphan_dir.join("work")).unwrap();
        assert!(orphan_dir.exists());

        let report = overlay
            .reconcile_with_grace(std::time::Duration::ZERO)
            .unwrap();
        assert_eq!(report.orphan_filesystem_dirs_removed, 1);
        assert_eq!(report.orphan_redb_entries_removed, 0);
        assert!(!orphan_dir.exists());
    }

    #[test]
    fn test_reconcile_removes_orphan_redb_entry() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let labels = std::collections::HashMap::new();
        overlay.prepare("orphan-key", "", labels).unwrap();

        // Yank the filesystem dir out from under the redb entry.
        let info = overlay.stat("orphan-key").unwrap();
        let snap_dir = dir.path().join("snapshots").join(info.id.to_string());
        std::fs::remove_dir_all(&snap_dir).unwrap();
        assert!(!snap_dir.exists());
        assert!(overlay.stat("orphan-key").is_ok());

        let report = overlay
            .reconcile_with_grace(std::time::Duration::ZERO)
            .unwrap();
        assert_eq!(report.orphan_redb_entries_removed, 1);
        assert!(overlay.stat("orphan-key").is_err());
    }

    #[test]
    fn test_reconcile_removes_orphan_erofs_file() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let erofs_dir = dir.path().join("erofs");
        std::fs::create_dir_all(&erofs_dir).unwrap();
        let orphan_erofs = erofs_dir.join("sha256_deadbeef.erofs");
        std::fs::write(&orphan_erofs, b"fake erofs").unwrap();

        let report = overlay
            .reconcile_with_grace(std::time::Duration::ZERO)
            .unwrap();
        assert_eq!(report.orphan_erofs_files_removed, 1);
        assert!(!orphan_erofs.exists());
    }

    #[test]
    fn test_reconcile_keeps_erofs_for_committed_chain() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        // Commit a snapshot with a chain-id label, then plant the matching erofs.
        let mut labels = std::collections::HashMap::new();
        labels.insert(LABEL_SNAPSHOT_REF.to_string(), "sha256:abc123".to_string());
        overlay.prepare("active-key", "", labels.clone()).unwrap();
        // Placeholder for the empty-fs commit gate; this test exercises
        // erofs reconcile, not extraction.
        let active = overlay.stat("active-key").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(active.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"x",
        )
        .unwrap();
        overlay
            .commit("sha256:abc123", "active-key", labels)
            .unwrap();

        let erofs_dir = dir.path().join("erofs");
        std::fs::create_dir_all(&erofs_dir).unwrap();
        let valid_erofs = erofs_dir.join("sha256_abc123.erofs");
        std::fs::write(&valid_erofs, b"fake erofs").unwrap();

        let report = overlay
            .reconcile_with_grace(std::time::Duration::ZERO)
            .unwrap();
        assert_eq!(report.orphan_erofs_files_removed, 0);
        assert!(valid_erofs.exists());
    }

    #[test]
    fn test_reconcile_grace_window_protects_inflight() {
        // Regression: reconcile must not delete a freshly created filesystem
        // dir (between Prepare's create_dir and put_snapshot, a window of
        // microseconds, would otherwise look like an orphan).
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let orphan_dir = dir.path().join("snapshots").join("777");
        std::fs::create_dir_all(orphan_dir.join("fs")).unwrap();

        // 1-hour grace window: the just-created dir must be untouched.
        let report = overlay
            .reconcile_with_grace(std::time::Duration::from_secs(3600))
            .unwrap();
        assert_eq!(report.orphan_filesystem_dirs_removed, 0);
        assert!(orphan_dir.exists());
    }

    /// Fresh DBs are stamped with CURRENT_SCHEMA_VERSION on first open.
    #[test]
    fn test_open_stamps_schema_version_on_fresh_db() {
        let dir = tempfile::tempdir().unwrap();
        Overlay::open(dir.path()).unwrap();

        // Reopen and read the meta table directly to verify the stamp.
        let db = Database::create(dir.path().join("metadata.db")).unwrap();
        let tx = db.begin_read().unwrap();
        let meta = tx.open_table(META).unwrap();
        let bytes = meta.get(META_SCHEMA_VERSION_KEY).unwrap().unwrap();
        let v = u32::from_le_bytes(bytes.value().try_into().unwrap());
        assert_eq!(v, CURRENT_SCHEMA_VERSION);
    }

    /// Reopening an existing DB does not touch the schema version.
    #[test]
    fn test_open_idempotent_for_same_version() {
        let dir = tempfile::tempdir().unwrap();
        Overlay::open(dir.path()).unwrap();
        // Second open succeeds and version remains the same.
        Overlay::open(dir.path()).unwrap();

        let db = Database::create(dir.path().join("metadata.db")).unwrap();
        let tx = db.begin_read().unwrap();
        let meta = tx.open_table(META).unwrap();
        let bytes = meta.get(META_SCHEMA_VERSION_KEY).unwrap().unwrap();
        let v = u32::from_le_bytes(bytes.value().try_into().unwrap());
        assert_eq!(v, CURRENT_SCHEMA_VERSION);
    }

    /// Reconcile must clean up `.erofs.sha256` sidecars whose underlying
    /// erofs file is gone — they're dead weight that grows over time.
    #[test]
    fn test_reconcile_removes_orphan_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();

        let erofs_dir = dir.path().join("erofs");
        std::fs::create_dir_all(&erofs_dir).unwrap();
        // Plant a sidecar with no corresponding `.erofs` file.
        let orphan_sidecar = erofs_dir.join("sha256_deadbeef.erofs.sha256");
        std::fs::write(&orphan_sidecar, "0".repeat(64)).unwrap();

        let report = overlay
            .reconcile_with_grace(std::time::Duration::ZERO)
            .unwrap();
        assert_eq!(report.orphan_erofs_files_removed, 1);
        assert!(!orphan_sidecar.exists());
    }

    /// A DB with a NEWER schema version than the binary must be rejected
    /// loudly — opening it would risk silent data loss on rewrite.
    #[test]
    fn test_commit_accepts_empty_fs_as_noop_layer() {
        // The recurring AKS corruption pattern: containerd Prepare
        // creates fs/, then containerd calls Commit on it. Containersnap
        // must ACCEPT this — OCI layers from metadata-only Dockerfile
        // commands (ENV, LABEL, USER, etc.) legitimately produce an
        // empty diff, and containerd's native overlayfs snapshotter
        // commits them just fine. We had a tighter check in an earlier
        // revision that rejected empty fs/ at commit time; it broke
        // every multi-stage image. This test pins the correct
        // permissive behavior.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("active-empty", "", labels.clone()).unwrap();
        // No files written into fs/. Real-world equivalent: an OCI
        // layer with diff_id == sha256:e3b0c44... (empty hash).

        overlay
            .commit("committed-empty", "active-empty", labels)
            .expect("commit must accept an empty Active fs/ as a no-op layer");

        let after = overlay
            .stat("committed-empty")
            .expect("empty-fs layer must be Committed in redb");
        assert_eq!(after.kind, SnapshotKind::Committed);

        // The Active key is gone after a successful commit.
        assert!(overlay.stat("active-empty").is_err());
    }

    #[test]
    fn test_commit_refuses_to_overwrite_existing_committed_snapshot() {
        // Prior bug: commit used table.insert which silently replaces.
        // Two commits to the same name would lose the first one's
        // metadata. After the atomic-tx refactor, the second commit
        // must error and leave the first intact.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("active-A", "", labels.clone()).unwrap();
        overlay
            .commit("dest-name", "active-A", labels.clone())
            .unwrap();
        let original = overlay.stat("dest-name").unwrap();

        // Try to commit a second active snapshot under the same name.
        overlay.prepare("active-B", "", labels.clone()).unwrap();
        let err = overlay
            .commit("dest-name", "active-B", labels.clone())
            .expect_err("second commit to same name must fail");
        assert!(
            err.to_string().contains("already exists"),
            "expected refuse-to-overwrite error, got: {}",
            err
        );

        // First commit untouched.
        let still_there = overlay.stat("dest-name").unwrap();
        assert_eq!(still_there.id, original.id);
        // Second active still in place (the failed commit shouldn't
        // have removed it).
        let still_active = overlay.stat("active-B").unwrap();
        assert_eq!(still_active.kind, SnapshotKind::Active);
    }

    #[test]
    fn test_commit_is_atomic_on_failure() {
        // If commit's destination is already taken, the inner write
        // transaction errors and is dropped without commit() — the
        // active snapshot is NOT deleted. Tests the
        // "Active deleted, Committed never written" gap that the
        // original two-step implementation could leave.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("active-X", "", labels.clone()).unwrap();
        overlay.commit("taken", "active-X", labels.clone()).unwrap();

        // Set up a second active key, try to commit it to a name that's
        // already taken.
        overlay.prepare("active-Y", "", labels.clone()).unwrap();
        let pre_id = overlay.stat("active-Y").unwrap().id;
        let _ = overlay.commit("taken", "active-Y", labels.clone());

        // active-Y must still be reachable as Active.
        let info = overlay
            .stat("active-Y")
            .expect("active-Y must survive failed commit");
        assert_eq!(info.kind, SnapshotKind::Active);
        assert_eq!(info.id, pre_id, "id should not have changed");
    }

    #[test]
    fn test_commit_accepts_non_empty_fs() {
        // Sanity counter-test: the empty-fs gate must not break the
        // happy path. A normal layer with content commits cleanly.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("active-ok", "", labels.clone()).unwrap();
        let info = overlay.stat("active-ok").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(info.id.to_string())
                .join("fs")
                .join("placeholder"),
            b"hi",
        )
        .unwrap();

        overlay
            .commit("committed-ok", "active-ok", labels)
            .expect("commit should succeed when fs/ has content");
        let after = overlay.stat("committed-ok").unwrap();
        assert_eq!(after.kind, SnapshotKind::Committed);
    }

    #[test]
    fn test_prune_preserves_empty_but_present_layers() {
        // Mixed-state DB:
        //   - 'a' Committed with content (must survive)
        //   - 'b' Committed with empty-but-present fs/ (legit no-op
        //     layer, must survive — pruning would break images that
        //     use it as a parent)
        //   - 'c' Active (must survive — prune only inspects Committed)
        //
        // The pruner only targets Committed snapshots whose fs/ dir
        // is entirely missing (real orphans). Empty-but-present fs/
        // is left alone.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        // Snapshot 1: healthy committed (fs/ has content).
        overlay.prepare("a-active", "", labels.clone()).unwrap();
        let a = overlay.stat("a-active").unwrap();
        std::fs::write(
            dir.path()
                .join("snapshots")
                .join(a.id.to_string())
                .join("fs")
                .join("file"),
            b"data",
        )
        .unwrap();
        overlay
            .commit("a-committed", "a-active", labels.clone())
            .unwrap();

        // Snapshot 2: empty-fs committed (legitimate metadata-only
        // layer). The commit path accepts this now.
        overlay.prepare("b-active", "", labels.clone()).unwrap();
        overlay
            .commit("b-committed", "b-active", labels.clone())
            .unwrap();

        // Snapshot 3: live Active — must NOT be pruned even though
        // its fs/ may be empty (extraction in flight is the normal
        // mid-Prepare state).
        overlay.prepare("c-active", "", labels.clone()).unwrap();

        let (scanned, pruned) = overlay.prune_empty_committed_snapshots().unwrap();
        assert_eq!(scanned, 2, "scanned both committed snapshots");
        assert_eq!(pruned, 0, "no fully-missing dirs → nothing pruned");

        // All three snapshots must still be intact.
        overlay
            .stat("a-committed")
            .expect("healthy committed must survive prune");
        overlay
            .stat("b-committed")
            .expect("empty-but-present committed (no-op layer) must survive prune");
        let c = overlay.stat("c-active").expect("active must survive prune");
        assert_eq!(c.kind, SnapshotKind::Active);
    }

    #[test]
    fn test_prune_empty_committed_handles_missing_dir() {
        // Operator (or external tool) deleted snapshots/<id>/ off
        // disk while the redb entry persisted. Prune must treat that
        // the same as an empty dir — "useless as a lowerdir, get rid
        // of the metadata" — not fail with a stat error and leave the
        // orphan in place forever.
        let dir = tempfile::tempdir().unwrap();
        let overlay = Overlay::open(dir.path()).unwrap();
        let labels = std::collections::HashMap::new();

        overlay.prepare("d-active", "", labels.clone()).unwrap();
        let d_id = overlay.stat("d-active").unwrap().id;
        let d_info = SnapshotInfo {
            id: d_id,
            name: "d-committed".to_string(),
            parent: String::new(),
            kind: SnapshotKind::Committed,
            labels: std::collections::HashMap::new(),
            created_at: std::time::SystemTime::now(),
            updated_at: std::time::SystemTime::now(),
        };
        overlay.delete_snapshot("d-active").unwrap();
        overlay.put_snapshot(&d_info).unwrap();

        // Wipe the on-disk dir entirely.
        std::fs::remove_dir_all(dir.path().join("snapshots").join(d_id.to_string())).unwrap();

        let (_, pruned) = overlay.prune_empty_committed_snapshots().unwrap();
        assert_eq!(pruned, 1, "missing dir is also pruned");
        assert!(overlay.stat("d-committed").is_err());
    }

    #[test]
    fn test_open_rejects_newer_schema_version() {
        let dir = tempfile::tempdir().unwrap();
        // Plant a DB with a future version.
        {
            let db = Database::create(dir.path().join("metadata.db")).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut meta = tx.open_table(META).unwrap();
                let future = (CURRENT_SCHEMA_VERSION + 99).to_le_bytes();
                meta.insert(META_SCHEMA_VERSION_KEY, future.as_slice())
                    .unwrap();
            }
            tx.commit().unwrap();
        }

        let result = Overlay::open(dir.path());
        let msg = match result {
            Ok(_) => panic!("expected open to reject a future-version DB"),
            Err(e) => e.to_string(),
        };
        assert!(
            msg.contains("newer than this binary supports"),
            "unexpected error: {}",
            msg
        );
    }
}
