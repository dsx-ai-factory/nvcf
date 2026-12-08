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

//! containerd mode: containersnapd is a client of the running containerd,
//! which keeps its own config and its overlayfs snapshotter. Nothing in
//! containerd is restarted or reconfigured.
//!
//! - **Trigger.** Each covered registry's hosts.toml lists our 127.0.0.1
//!   endpoint first ([`hosts`]); containerd re-reads those files on every
//!   pull. On a manifest request we inject what we can, then answer 404 and
//!   containerd goes on to the next host.
//! - **Inject.** Layers whose erofs image this node has, or downloads from a
//!   peer, become committed overlayfs snapshots backed by an erofs mount
//!   ([`inject`]). containerd's unpacker then skips their download and
//!   unpack.
//! - **Build.** Layers containerd unpacked itself, of images pulled while we
//!   ran, are packed into erofs images from their snapshot directories (a
//!   View holds each one while it is read), then served and advertised.

pub mod api;
pub mod hosts;
pub mod inject;
pub mod scan;

use crate::cache::ErofsCache;
use crate::chainindex::ChainIndex;
use crate::crio::build::{held_chains, held_keys, Wanted};
use crate::crio::ids::image_key;
use crate::crio::storage::{ImageInfo, Scan};
use crate::discovery::{Advertiser, Discovery};
use crate::disk_pressure::DiskPressureConfig;
use crate::erofs_budget::{self, erofs_on_disk, erofs_path, Candidate};
use crate::metrics::{BuildStop, CtrdLookup, Metrics};
use anyhow::Result;
use api::Containerd;
use inject::{HostMounter, Records};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

const TICK: Duration = Duration::from_secs(30);
/// After a pull's download times out, its layers go to the registry: later
/// requests for the same image (by any reference) skip the wait this long.
const GIVE_UP_FOR: Duration = Duration::from_secs(600);

#[derive(Clone, Debug)]
pub struct Config {
    /// containerd's API socket.
    pub socket: PathBuf,
    /// The CRI plugin's namespace (`k8s.io`).
    pub namespace: String,
    /// The CRI plugin's snapshotter (`overlayfs`).
    pub snapshotter: String,
    /// containerd's content store (`<root>/io.containerd.content.v1.content`).
    pub content_root: PathBuf,
    /// The CRI registry `config_path` directory (`/etc/containerd/certs.d`).
    /// The CRI registry `config_path` roots.
    pub hosts_roots: Vec<PathBuf>,
    /// Where injected erofs images are mounted: on tmpfs, so a reboot
    /// empties it (see [`inject`]).
    pub mnt_root: PathBuf,
    /// Registries whose pulls go through the trigger.
    pub registries: Vec<String>,
    /// `--allow-refs` prefixes: only images under one are provided.
    pub allow_refs: Vec<String>,
    /// Our state: erofs images, records, wanted images.
    pub work: PathBuf,
    pub trigger_port: u16,
    /// How long a pull may wait for peer downloads before containerd is
    /// let through to the registry.
    pub fetch_timeout: Duration,
    pub bt_port: u16,
    pub erofs_cache_cap_bytes: u64,
    pub disk_floor: DiskPressureConfig,
}

struct Ctx {
    cfg: Config,
    erofs_dir: PathBuf,
    api: Containerd,
    records: Records,
    mounter: HostMounter,
    discovery: Arc<dyn Discovery>,
    advertiser: Arc<Advertiser>,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
    /// Images containerd holds whose every layer we serve, by image key.
    local_images: Mutex<HashMap<String, ImageInfo>>,
    /// One trigger at a time per image key.
    key_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Images pulled while we ran: only their layers are built.
    wanted: Wanted,
    /// Injected layers left without their erofs image after a restart.
    missing: Mutex<HashSet<String>>,
    /// Registries whose hosts.toml had our entry at the last check.
    registered: Mutex<HashSet<String>>,
    build_stop: Mutex<Option<BuildStop>>,
    /// Images (by top chain ID) whose download timed out, and when.
    gave_up: Mutex<HashMap<String, Instant>>,
}

impl Ctx {
    fn give_up(&self, top: String) {
        let mut g = self.gave_up.lock().unwrap();
        g.retain(|_, at| at.elapsed() < GIVE_UP_FOR);
        g.insert(top, Instant::now());
    }

    fn gave_up(&self, top: &str) -> bool {
        self.gave_up
            .lock()
            .unwrap()
            .get(top)
            .is_some_and(|at| at.elapsed() < GIVE_UP_FOR)
    }
}

/// Records file of the layers we injected.
pub fn records_path(work: &Path) -> PathBuf {
    work.join("injected.json")
}

/// What [`boot`] restored, handed to [`run`].
pub struct Booted {
    records: Records,
    missing: Vec<String>,
}

/// Put injected layers back after a reboot (mounts do not survive one) and
/// tell systemd we are ready. Runs first, before discovery or anything
/// else that can wait on the network: the unit is `Type=notify` and
/// ordered before containerd, so containerd's start waits on this.
/// Remove downloads and builds a previous run left unfinished (it stopped
/// or crashed mid-way): nothing writes them while we start. Returns how
/// many.
fn sweep_partial(erofs_dir: &Path) -> usize {
    const PARTIAL: [&str; 3] = [".erofs.dl", ".erofs.bt", ".erofs.tmp"];
    let Ok(entries) = std::fs::read_dir(erofs_dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            PARTIAL.iter().any(|x| name.ends_with(x))
        })
        .filter(|e| std::fs::remove_file(e.path()).is_ok())
        .count()
}

pub fn boot(cfg: &Config) -> Result<Booted> {
    std::fs::create_dir_all(cfg.work.join("erofs"))?;
    let swept = sweep_partial(&cfg.work.join("erofs"));
    if swept > 0 {
        info!(
            "containerd: removed {} unfinished download(s) or build(s)",
            swept
        );
    }
    let records = Records::load(records_path(&cfg.work))?;
    let missing = inject::restore(&records, &HostMounter);
    if !missing.is_empty() {
        warn!(
            "containerd: {} injected layer(s) have no erofs image; containers on them \
             fail to start until a peer has it again",
            missing.len()
        );
    }
    crate::crio::sd_notify_ready();
    Ok(Booted { records, missing })
}

pub async fn run(
    cfg: Config,
    booted: Booted,
    chain_index: ChainIndex,
    discovery: Arc<dyn Discovery>,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
) -> Result<()> {
    let erofs_dir = cfg.work.join("erofs");
    let Booted { records, missing } = booted;
    let mounter = HostMounter;
    info!(
        "containerd: {} injected layer(s); trigger 127.0.0.1:{} for {}",
        records.all().len(),
        cfg.trigger_port,
        cfg.registries.join(", ")
    );
    let api = Containerd::connect(cfg.socket.clone(), &cfg.namespace, &cfg.snapshotter)?;
    let ctx = Arc::new(Ctx {
        wanted: Wanted::load(cfg.work.join("wanted.json")),
        erofs_dir,
        api,
        records,
        mounter,
        advertiser: Advertiser::spawn(discovery.clone()),
        discovery,
        metrics,
        erofs_cache,
        local_images: Mutex::new(HashMap::new()),
        key_locks: Mutex::new(HashMap::new()),
        missing: Mutex::new(missing.into_iter().collect()),
        registered: Mutex::new(HashSet::new()),
        build_stop: Mutex::new(None),
        gave_up: Mutex::new(HashMap::new()),
        cfg,
    });
    publish_state(&ctx);

    let t = ctx.clone();
    let port = ctx.cfg.trigger_port;
    tokio::spawn(async move {
        let result = crate::crio::trigger::serve(port, move |reference| {
            let ctx = t.clone();
            async move { on_pull(&ctx, reference).await }
        })
        .await;
        if let Err(e) = result {
            warn!("containerd: pull trigger stopped: {:#}", e);
        }
    });

    let bg = ctx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(TICK);
        loop {
            interval.tick().await;
            background_tick(&bg, &chain_index).await;
        }
    });

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    // Leave every mount and the hosts.toml entries in place: running
    // containers keep their layers, and with the trigger gone containerd
    // goes straight to the next host. Revert removes both.
    info!("containerd: shutting down");
    Ok(())
}

/// Whether `reference` starts with one of `prefixes`.
fn allowed(prefixes: &[String], reference: &str) -> bool {
    prefixes.iter().any(|p| reference.starts_with(p.as_str()))
}

/// A pull of `reference` is starting: inject what we can for it in time.
async fn on_pull(ctx: &Arc<Ctx>, reference: String) {
    if !allowed(&ctx.cfg.allow_refs, &reference) {
        // A registry is listed for its allowed prefixes; other images in
        // it go to the registry untouched.
        debug!("containerd: pull {}: outside --allow-refs", reference);
        return;
    }
    let started = Instant::now();
    let key = image_key(&reference);
    let lock = ctx
        .key_locks
        .lock()
        .unwrap()
        .entry(key.clone())
        .or_default()
        .clone();
    let _guard = lock.lock().await;
    // Pulled here: build its layers once containerd has them, even if this
    // pull goes to the registry.
    if let Err(e) = ctx.wanted.add(&key) {
        warn!("containerd: record pull of {}: {:#}", reference, e);
    }
    let deadline = tokio::time::Instant::now() + ctx.cfg.fetch_timeout;
    let timed_out = || {
        Outcome::Error(anyhow::anyhow!(
            "timed out after {:?}",
            ctx.cfg.fetch_timeout
        ))
    };
    let result = match tokio::time::timeout_at(deadline, resolve(ctx, &key)).await {
        Err(_) => Err(timed_out()),
        Ok(Err(e)) => Err(e),
        Ok(Ok(info)) => {
            let top = info
                .layers
                .last()
                .map(|l| l.chain_id.clone())
                .unwrap_or_default();
            if ctx.gave_up(&top) {
                Err(Outcome::Miss(anyhow::anyhow!(
                    "gave up on its layers less than {:?} ago",
                    GIVE_UP_FOR
                )))
            } else {
                match tokio::time::timeout_at(deadline, provide(ctx, &info)).await {
                    Ok(r) => r,
                    Err(_) => {
                        // containerd asks again for the same image (the
                        // platform manifest after the index); waiting the
                        // whole timeout again could outlast its own pull
                        // timeout with no bytes moving.
                        ctx.give_up(top);
                        Err(timed_out())
                    }
                }
            }
        }
    };
    publish_state(ctx);
    match result {
        Ok((how, ready, total)) => {
            ctx.metrics.inc_ctrd_lookup(how);
            info!(
                "containerd: pull {}: {}/{} layer(s) ready ({:?}, {:?})",
                reference,
                ready,
                total,
                how,
                started.elapsed()
            );
        }
        Err(Outcome::Miss(e)) => {
            ctx.metrics.inc_ctrd_lookup(CtrdLookup::Miss);
            debug!("containerd: pull {}: {:#}; registry pull", reference, e);
        }
        Err(Outcome::Error(e)) => {
            ctx.metrics.inc_ctrd_lookup(CtrdLookup::Error);
            warn!("containerd: pull {}: {:#}; registry pull", reference, e);
        }
    }
}

enum Outcome {
    /// Nobody has the image.
    Miss(anyhow::Error),
    /// Something failed on the way.
    Error(anyhow::Error),
}

impl From<anyhow::Error> for Outcome {
    fn from(e: anyhow::Error) -> Self {
        Outcome::Error(e)
    }
}

/// Get the image's layer list and erofs images, then inject its layers.
/// Returns how, and how many of how many layers are ready.
/// The layers of the image `key` names, from this node or a peer.
async fn resolve(ctx: &Arc<Ctx>, key: &str) -> Result<ImageInfo, Outcome> {
    let local = ctx.local_images.lock().unwrap().get(key).cloned();
    Ok(match local {
        Some(info) => info,
        None => {
            let peers = ctx.discovery.find_peers(key).await.map_err(Outcome::Miss)?;
            let my_addr = crate::detect_local_ip();
            let peer = crate::discovery::select_peer(&peers, my_addr)
                .ok_or_else(|| Outcome::Miss(anyhow::anyhow!("no peer has the image")))?
                .clone();
            crate::crio::fetch_imageinfo(&peer, key).await?
        }
    })
}

/// Download what `info` lacks and inject it.
async fn provide(ctx: &Arc<Ctx>, info: &ImageInfo) -> Result<(CtrdLookup, usize, usize), Outcome> {
    let mut how = CtrdLookup::Local;

    // Download every missing erofs image at once; a layer is injected only
    // on top of its parents, so inject stops at the first one missing.
    let missing: Vec<&str> = info
        .layers
        .iter()
        .map(|l| l.chain_id.as_str())
        .filter(|c| !erofs_path(&ctx.erofs_dir, c).exists())
        .collect();
    if !missing.is_empty() {
        let mut need = 0u64;
        for l in info
            .layers
            .iter()
            .filter(|l| missing.contains(&l.chain_id.as_str()))
        {
            // A layer containerd already has needs no download.
            if !ctx.api.exists(&l.chain_id).await? {
                need += u64::try_from(l.compressed_size).unwrap_or(0);
            }
        }
        if need > 0 {
            if let Some((free, total)) = erofs_budget::disk_space(&ctx.erofs_dir) {
                if erofs_budget::fits(need, free, total, &ctx.cfg.disk_floor, 0, 0).is_err() {
                    return Err(Outcome::Error(anyhow::anyhow!(
                        "{} byte(s) of layers would leave {} below its free-space floor",
                        need,
                        ctx.erofs_dir.display()
                    )));
                }
            }
            how = CtrdLookup::Peer;
            let results =
                futures::future::join_all(missing.iter().map(|c| fetch_layer(ctx, c))).await;
            for (c, r) in missing.iter().zip(results) {
                if let Err(e) = r {
                    debug!("containerd: layer {}: {:#}", c, e);
                }
            }
        }
    }
    let erofs_dir = ctx.erofs_dir.clone();
    let ready = inject::inject(
        &ctx.api,
        &ctx.records,
        &ctx.mounter,
        &ctx.cfg.mnt_root,
        info,
        |c| {
            let p = erofs_path(&erofs_dir, c);
            p.exists().then_some(p)
        },
    )
    .await?;
    for l in &info.layers[..ready] {
        ctx.erofs_cache
            .mark_used(&erofs_path(&ctx.erofs_dir, &l.chain_id));
    }
    if ready == 0 {
        return Err(Outcome::Miss(anyhow::anyhow!("no layer available")));
    }
    Ok((how, ready, info.layers.len()))
}

/// Download one layer's erofs image (key: chain ID) from a peer and verify it.
async fn fetch_layer(ctx: &Ctx, chain: &str) -> Result<()> {
    crate::peerfetch::fetch_erofs(
        ctx.discovery.as_ref(),
        chain,
        &ctx.erofs_dir,
        ctx.cfg.bt_port,
        &ctx.metrics,
        &ctx.erofs_cache,
    )
    .await
    .map(|_| ())
}

/// Hosts entries, scan, build, advertise, collect, reap.
async fn background_tick(ctx: &Arc<Ctx>, chain_index: &ChainIndex) {
    ensure_trigger(ctx);
    repair_missing(ctx).await;
    publish_state(ctx);

    let images = match ctx.api.images().await {
        Ok(i) => i,
        // Expected on the first tick of a boot: containerd starts after us.
        Err(e) if e.is::<api::NotRunning>() => {
            debug!("containerd: {:#}; next tick", e);
            publish_state(ctx);
            return;
        }
        Err(e) => {
            warn!("containerd: {:#}", e);
            return;
        }
    };
    let c = ctx.clone();
    let scan = match tokio::task::spawn_blocking(move || {
        scan::scan(&images, &c.cfg.content_root, scan::oci_arch())
    })
    .await
    {
        Ok(s) => s,
        Err(e) => {
            warn!("containerd: scan task: {}", e);
            return;
        }
    };

    // Every erofs image on disk (built, injected or downloaded) is served.
    let sources: HashMap<String, String> = erofs_on_disk(&ctx.erofs_dir)
        .into_iter()
        .map(|(c, p)| (c, p.to_string_lossy().into_owned()))
        .collect();
    chain_index.replace(sources);
    if let Err(e) = ctx.wanted.prune(&held_keys(&scan)) {
        warn!("containerd: save wanted images: {:#}", e);
    }
    build(ctx, &scan).await;

    // Advertise chains we can serve, and images whose every layer we serve.
    let chains: HashSet<String> = chain_index
        .list_chains()
        .into_iter()
        .filter(|c| c.erofs)
        .map(|c| c.id)
        .collect();
    let mut images = HashMap::new();
    for img in &scan.images {
        if !img.info.layers.iter().all(|l| chains.contains(&l.chain_id)) {
            continue;
        }
        for r in &img.refs {
            images.insert(image_key(r), img.info.clone());
        }
    }
    let c = ctx.clone();
    let docs = images.clone();
    if let Err(e) =
        tokio::task::spawn_blocking(move || crate::crio::write_imageinfo(&c.erofs_dir, &docs))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|r| r)
    {
        warn!("containerd: write imageinfo: {:#}", e);
    }
    let mut keys: Vec<String> = chains.into_iter().collect();
    keys.extend(images.keys().cloned());
    *ctx.local_images.lock().unwrap() = images;
    ctx.advertiser.set(keys);

    inject::reap(&ctx.api, &ctx.records, &ctx.mounter).await;
    let c = ctx.clone();
    let held = held_chains(&scan);
    if let Err(e) = tokio::task::spawn_blocking(move || collect(&c, &held)).await {
        warn!("containerd: gc task: {}", e);
    }
    publish_state(ctx);
}

/// Injected and missing layers and trigger registrations, to the metrics.
/// Called whenever they change, not only at the end of a tick: right after
/// a boot is when layers are most likely missing.
fn publish_state(ctx: &Ctx) {
    let registered = ctx.registered.lock().unwrap().len() as u64;
    let missing = ctx.missing.lock().unwrap().len() as u64;
    ctx.metrics.set_ctrd_state(
        ctx.records.all().len() as u64,
        missing,
        registered,
        ctx.cfg.registries.len() as u64,
    );
}

/// Put our entry first in every covered registry's hosts.toml; log changes.
fn ensure_trigger(ctx: &Ctx) {
    let mut registered = ctx.registered.lock().unwrap();
    for reg in &ctx.cfg.registries {
        match hosts::ensure(&ctx.cfg.hosts_roots, reg, ctx.cfg.trigger_port) {
            Ok((path, changed)) => {
                if registered.insert(reg.clone()) {
                    info!(
                        "containerd: pulls from {} go through the trigger ({})",
                        reg,
                        path.display()
                    );
                } else if changed {
                    warn!(
                        "containerd: {} was rewritten without the trigger; put it back",
                        path.display()
                    );
                }
            }
            Err(e) => {
                if registered.remove(reg) {
                    warn!("containerd: trigger entry for {}: {:#}", reg, e);
                }
            }
        }
    }
}

/// Fetch the erofs images restore found missing, and mount them again.
async fn repair_missing(ctx: &Arc<Ctx>) {
    let todo: Vec<String> = ctx.missing.lock().unwrap().iter().cloned().collect();
    for chain in todo {
        let path = erofs_path(&ctx.erofs_dir, &chain);
        if !path.exists() {
            if let Err(e) = fetch_layer(ctx, &chain).await {
                debug!("containerd: missing layer {}: {:#}", chain, e);
                continue;
            }
        }
        if inject::repair(&ctx.records, &ctx.mounter, &chain, &path) {
            info!(
                "containerd: injected layer {} has its erofs image again",
                chain
            );
            ctx.missing.lock().unwrap().remove(&chain);
        }
    }
}

/// Pack layers containerd unpacked itself, of wanted images, into erofs
/// images. A View holds each snapshot (and so its directory) while it is
/// read; the views go with their lease.
async fn build(ctx: &Arc<Ctx>, scan: &Scan) {
    let injected = ctx.records.chains();
    let mut by_key: HashMap<String, usize> = HashMap::new();
    for (i, img) in scan.images.iter().enumerate() {
        for r in &img.refs {
            by_key.entry(image_key(r)).or_insert(i);
        }
    }
    let mut seen = HashSet::new();
    let mut chains = Vec::new();
    for key in ctx.wanted.newest_first() {
        let Some(&i) = by_key.get(&key) else { continue };
        for l in &scan.images[i].info.layers {
            let c = &l.chain_id;
            if injected.contains(c)
                || erofs_path(&ctx.erofs_dir, c).exists()
                || !seen.insert(c.clone())
            {
                continue;
            }
            chains.push(c.clone());
        }
    }
    if chains.is_empty() {
        update_build_stop(ctx, None);
        return;
    }
    let lease = match ctx.api.create_lease(Duration::from_secs(3600)).await {
        Ok(l) => l,
        Err(e) => {
            warn!("containerd: build: {:#}", e);
            return;
        }
    };
    let mut todo = Vec::new();
    let mut views = Vec::new();
    for chain in chains {
        let key = format!("containersnap-build-{:x}", rand::random::<u64>());
        match ctx.api.view(&key, &chain, &lease).await {
            Ok(mounts) => {
                views.push(key);
                if let Some(src) = api::layer_dir(&mounts, false) {
                    todo.push(Candidate {
                        chain,
                        src,
                        size: None,
                    });
                }
            }
            Err(e) => debug!("containerd: build {}: {:#}", chain, e),
        }
    }
    let c = ctx.clone();
    let stop = tokio::task::spawn_blocking(move || {
        let limits = erofs_budget::Limits {
            floor: c.cfg.disk_floor.clone(),
            cap: c.cfg.erofs_cache_cap_bytes,
        };
        erofs_budget::build_within(&c.erofs_dir, todo, &limits, &c.metrics, &c.erofs_cache).skipped
    })
    .await
    .unwrap_or_else(|e| {
        warn!("containerd: build task: {}", e);
        None
    });
    for v in views {
        let _ = ctx.api.remove(&v).await;
    }
    let _ = ctx.api.delete_lease(&lease).await;
    update_build_stop(ctx, stop);
}

fn update_build_stop(ctx: &Ctx, stop: Option<(BuildStop, usize)>) {
    let mut last = ctx.build_stop.lock().unwrap();
    let now = stop.map(|(s, _)| s);
    if *last != now {
        match stop {
            Some((s, n)) => warn!(
                "containerd: {} layer(s) wait for an erofs image: {}",
                n,
                match s {
                    BuildStop::DiskFloor => "the disk is at its free-space floor",
                    BuildStop::Cap => "the erofs cache is at its cap",
                }
            ),
            None => info!("containerd: every pulled image's layers have an erofs image"),
        }
        *last = now;
    }
}

/// Delete erofs images no image on the node uses and no injected layer has
/// mounted, then keep the erofs cache under its cap (never evicting a
/// mounted one).
fn collect(ctx: &Ctx, held_chains: &HashSet<String>) {
    let records = ctx.records.all();
    let mounted: HashSet<PathBuf> = records.iter().map(|r| r.erofs.clone()).collect();
    let mut keep = held_chains.clone();
    keep.extend(records.iter().map(|r| r.chain.clone()));
    let removed = erofs_budget::remove_unused(&ctx.erofs_dir, &keep, &mounted, &ctx.erofs_cache);
    if removed > 0 {
        info!(
            "containerd: deleted {} erofs image(s) no image uses",
            removed
        );
        ctx.metrics.add_erofs_removed(removed as u64);
    }
    if ctx.cfg.erofs_cache_cap_bytes > 0 {
        let evicted =
            ctx.erofs_cache
                .enforce_cap(&ctx.erofs_dir, ctx.cfg.erofs_cache_cap_bytes, &mounted);
        if evicted > 0 {
            ctx.metrics.add_erofs_evictions(evicted as u64);
        }
    }
}

/// Revert, with containersnapd stopped: take the trigger out of every
/// covered registry's hosts.toml, then turn each injected layer into plain
/// files in its snapshot (see [`inject::materialize`]) so nothing depends on
/// containersnap. Stops before a copy would cross the free-space floor.
/// Returns how many injected layers remain.
pub fn revert(cfg: &Config) -> Result<usize> {
    for reg in &cfg.registries {
        match hosts::remove(&cfg.hosts_roots, reg) {
            Ok(true) => info!("containerd: trigger removed from {}", reg),
            Ok(false) => {}
            Err(e) => warn!("containerd: trigger entry for {}: {:#}", reg, e),
        }
    }
    let records = Records::load(records_path(&cfg.work))?;
    let mounter = HostMounter;
    // Drops records of snapshots containerd removed, and mounts the rest
    // (after a reboot with containersnapd stopped, nothing is mounted).
    let missing = inject::restore(&records, &mounter);
    for chain in &missing {
        warn!(
            "containerd: layer {} has no erofs image to copy; remove the images \
             using it (crictl rmi) and run revert again",
            chain
        );
    }
    let mut done = 0;
    for r in records.all() {
        if missing.contains(&r.chain) {
            continue;
        }
        let need = erofs_budget::tree_bytes(&r.mnt);
        if let Some((free, total)) = r.dir.parent().and_then(erofs_budget::disk_space) {
            if erofs_budget::fits(need, free, total, &cfg.disk_floor, 0, 0).is_err() {
                warn!(
                    "containerd: copying layer {} ({} bytes) would cross the free-space floor; \
                     {} layer(s) stay injected",
                    r.chain,
                    need,
                    records.all().len()
                );
                break;
            }
        }
        match inject::materialize(&r, &mounter) {
            Ok(()) => {
                records.remove(&r.dir)?;
                done += 1;
            }
            Err(e) => warn!("containerd: revert layer {}: {:#}", r.chain, e),
        }
    }
    let left = records.all().len();
    info!(
        "containerd: reverted {} injected layer(s) to plain files; {} remain",
        done, left
    );
    Ok(left)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_partial_removes_only_unfinished_files() {
        let d = tempfile::tempdir().unwrap();
        for f in [
            "sha256_a.erofs",
            "sha256_a.erofs.sha256",
            "sha256_b.erofs.dl",
            "sha256_c.erofs.bt",
            "sha256_d.erofs.tmp",
            "sha256_e.imageinfo.json",
        ] {
            std::fs::write(d.path().join(f), b"x").unwrap();
        }
        assert_eq!(sweep_partial(d.path()), 3);
        let mut left: Vec<String> = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "sha256_a.erofs",
                "sha256_a.erofs.sha256",
                "sha256_e.imageinfo.json"
            ]
        );
    }

    #[test]
    fn allow_refs_prefixes_match_the_reference_the_trigger_sees() {
        let p: Vec<String> = ["docker.io/", "registry.example.com/team/"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        // As crio::trigger::reference_from_uri builds them from
        // `/v2/<repo>/manifests/<ref>?ns=<registry>`.
        let docker = crate::crio::trigger::reference_from_uri(
            "/v2/library/nginx/manifests/1.27",
            Some("ns=docker.io"),
        )
        .unwrap();
        assert!(allowed(&p, &docker), "{docker}");
        assert!(allowed(&p, "registry.example.com/team/cuda:12"));
        assert!(!allowed(&p, "registry.example.com/other/cuda:12"));
        assert!(!allowed(&[], "docker.io/library/nginx:1"));
    }
}
