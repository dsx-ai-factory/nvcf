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

//! CRI-O mode: serve image layers to CRI-O as erofs mounts, for images exactly
//! as pushed (gzip included).
//!
//! containers/image (as vendored by CRI-O) reuses a layer it finds by digest
//! in any containers/storage store, read-only stores included, instead of
//! downloading it. We keep such a store ([`rostore`]) whose layers are erofs
//! mounts, and fill it just in time: CRI-O asks our pull trigger
//! ([`trigger`], its first registry mirror) for the manifest, we publish the
//! image's layers, answer 404, and CRI-O continues to the registry for the
//! manifest and config only.
//!
//! ```text
//! CRI-O pull registry.example.com/x:1 ─▶ trigger GET /v2/registry.example.com/x/manifests/1
//!     peers advertise image key(registry.example.com/x:1)?  /imageinfo/<key>.json
//!     each layer's erofs (key: OCI chain ID, as containerd mode):
//!         on disk already, or download from a peer + verify
//!     publish layers (bottom up) in the read-only store
//!   ◀─ 404 ─ CRI-O asks the registry: manifest + config; every published
//!            layer is reused, the rest is downloaded as usual
//! ```
//!
//! In the background, layers CRI-O unpacked itself for images pulled while
//! containersnapd ran are built into erofs images ([`build`]: images already
//! on the node are left alone, and building stops at the disk floor and the
//! erofs cap) and advertised by chain ID; every image whose layers all have
//! an erofs image is advertised by image key, so the next node finds both.
//! erofs images of layers no image uses any more are deleted.
//!
//! CRI-O reads its store list only when it starts. Until the running CRI-O
//! has loaded our store ([`criosock`]), the trigger publishes nothing and
//! answers 404 at once; building and serving erofs images to peers goes on.

pub mod build;
pub mod criosock;
pub mod ids;
pub mod mounts;
pub mod rostore;
pub mod storage;
pub mod trigger;

use crate::cache::ErofsCache;
use crate::chainindex::ChainIndex;
use crate::discovery::{Advertiser, Discovery, PeerInfo};
use crate::disk_pressure::DiskPressureConfig;
use crate::erofs_budget::{self, erofs_on_disk};
use crate::metrics::{BuildStop, CrioLookup, Metrics};
use crate::peerfetch::sanitize;
use anyhow::{Context, Result};
use ids::image_key;
use rostore::RoStore;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use storage::ImageInfo;
use tracing::{debug, info, warn};

/// How often layers are scanned, built, advertised and collected.
const TICK: Duration = Duration::from_secs(30);
/// A published layer is kept at least this long after a pull asked for it,
/// even if CRI-O does not reference it yet: a pull holds a layer between the
/// trigger and the moment containers/storage records the image.
const GC_GRACE: Duration = erofs_budget::GC_GRACE;
/// Bound on the `/imageinfo/` request to a peer (a few KiB).
const IMAGEINFO_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Config {
    /// CRI-O's containers/storage graph root.
    pub graphroot: PathBuf,
    /// Our read-only store, listed in CRI-O's storage.conf
    /// `additionalimagestores`.
    pub store: PathBuf,
    /// Our working dir: `erofs/` (images + `.imageinfo.json` documents).
    pub work: PathBuf,
    /// Port of the pull trigger on 127.0.0.1.
    pub trigger_port: u16,
    /// CRI-O's API socket, asked whether CRI-O loaded our store.
    pub crio_socket: PathBuf,
    /// Bound on one pull trigger (peer lookups + downloads).
    pub fetch_timeout: Duration,
    pub bt_port: u16,
    pub erofs_cache_cap_bytes: u64,
    /// Free space to leave on the work dir's filesystem when building or
    /// downloading erofs images.
    pub disk_floor: DiskPressureConfig,
}

struct Ctx {
    cfg: Config,
    erofs_dir: PathBuf,
    store: RoStore,
    discovery: Arc<dyn Discovery>,
    /// Re-sends what this node serves, independent of build passes.
    advertiser: Arc<Advertiser>,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
    /// Images CRI-O holds here, by image key.
    local_images: Mutex<HashMap<String, ImageInfo>>,
    /// Layer IDs a pull asked for, with when: kept through [`GC_GRACE`].
    requested: Mutex<HashMap<String, Instant>>,
    /// One trigger at a time per image key.
    key_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Whether the running CRI-O had loaded our store when last asked.
    loaded: Mutex<Option<bool>>,
    /// Images pulled while we ran: only their layers are built.
    wanted: build::Wanted,
    /// Why the last build pass stopped early, to log changes only.
    build_stop: Mutex<Option<BuildStop>>,
}

pub async fn run(
    cfg: Config,
    chain_index: ChainIndex,
    discovery: Arc<dyn Discovery>,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
) -> Result<()> {
    let erofs_dir = cfg.work.join("erofs");
    std::fs::create_dir_all(&erofs_dir)?;
    let store = RoStore::open(&cfg.store, &erofs_dir)?;
    let missing = store.restore()?;
    if !missing.is_empty() {
        // Recorded layers whose erofs is gone: images using them fail to
        // start containers until we have it again. Fetch from peers now.
        warn!(
            "crio: {} published layer(s) have no erofs image; fetching from peers",
            missing.len()
        );
    }
    // Published layers are mounted again: CRI-O may start (systemd orders
    // it after us, Type=notify).
    sd_notify_ready();
    info!(
        "crio: read-only store {}, graphroot {}, trigger 127.0.0.1:{}",
        cfg.store.display(),
        cfg.graphroot.display(),
        cfg.trigger_port
    );
    let wanted = build::Wanted::load(cfg.work.join("wanted.json"));
    let ctx = Arc::new(Ctx {
        wanted,
        build_stop: Mutex::new(None),
        erofs_dir,
        store,
        advertiser: Advertiser::spawn(discovery.clone()),
        discovery,
        metrics,
        erofs_cache,
        local_images: Mutex::new(HashMap::new()),
        requested: Mutex::new(HashMap::new()),
        key_locks: Mutex::new(HashMap::new()),
        loaded: Mutex::new(None),
        cfg,
    });
    for chain in missing {
        let c = ctx.clone();
        tokio::spawn(async move {
            match fetch_layer(&c, &chain).await {
                Ok(()) => {
                    let r = c.clone();
                    match tokio::task::spawn_blocking(move || r.store.restore()).await {
                        Ok(Ok(_)) => info!("crio: published layer {} restored from a peer", chain),
                        Ok(Err(e)) => warn!("crio: restore after fetching {}: {:#}", chain, e),
                        Err(e) => warn!("crio: restore task: {}", e),
                    }
                }
                Err(e) => warn!(
                    "crio: published layer {} still has no erofs: {:#}",
                    chain, e
                ),
            }
        });
    }

    let t = ctx.clone();
    let port = ctx.cfg.trigger_port;
    tokio::spawn(async move {
        let result = trigger::serve(port, move |reference| {
            let ctx = t.clone();
            async move { on_pull(&ctx, reference).await }
        })
        .await;
        if let Err(e) = result {
            warn!("crio: pull trigger stopped: {:#}", e);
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

    tokio::signal::ctrl_c().await?;
    // Leave every mount in place: running containers keep their layers.
    // CRI-O finds the trigger gone and pulls from the registry until we start.
    info!("crio: shutting down");
    Ok(())
}

/// Tell systemd we are ready (`Type=notify`), if it asked.
pub(crate) fn sd_notify_ready() {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else {
        return;
    };
    let sent = (|| -> std::io::Result<()> {
        let sock = std::os::unix::net::UnixDatagram::unbound()?;
        let bytes = path.as_encoded_bytes();
        if let Some(name) = bytes.strip_prefix(b"@") {
            // Abstract socket.
            use std::os::linux::net::SocketAddrExt;
            let addr = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
            sock.send_to_addr(b"READY=1", &addr)?;
        } else {
            sock.send_to(b"READY=1", &path)?;
        }
        Ok(())
    })();
    if let Err(e) = sent {
        warn!("crio: sd_notify: {}", e);
    }
}

/// A pull of `reference` is starting: publish what we can for it in time.
async fn on_pull(ctx: &Arc<Ctx>, reference: String) {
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
    // Pulled here: build its layers once CRI-O has them, even if this pull
    // goes to the registry.
    if let Err(e) = ctx.wanted.add(&key) {
        warn!("crio: record pull of {}: {:#}", reference, e);
    }
    if !crio_loaded_store(ctx).await {
        ctx.metrics.inc_crio_lookup(CrioLookup::Inactive);
        debug!(
            "crio: pull {}: CRI-O has not loaded {} yet; registry pull",
            reference,
            ctx.cfg.store.display()
        );
        return;
    }
    let result = match tokio::time::timeout(ctx.cfg.fetch_timeout, provide(ctx, &key)).await {
        Ok(r) => r,
        Err(_) => Err(Outcome::Error(anyhow::anyhow!(
            "timed out after {:?}",
            ctx.cfg.fetch_timeout
        ))),
    };
    match result {
        Ok((how, ready, total)) => {
            ctx.metrics.inc_crio_lookup(how);
            info!(
                "crio: pull {}: {}/{} layer(s) ready ({:?}, {:?})",
                reference,
                ready,
                total,
                how,
                started.elapsed()
            );
        }
        Err(Outcome::Miss(e)) => {
            ctx.metrics.inc_crio_lookup(CrioLookup::Miss);
            debug!("crio: pull {}: {:#}; registry pull", reference, e);
        }
        Err(Outcome::Error(e)) => {
            ctx.metrics.inc_crio_lookup(CrioLookup::Error);
            warn!("crio: pull {}: {:#}; registry pull", reference, e);
        }
    }
}

/// Ask CRI-O whether it loaded our store; log when that changes. If CRI-O
/// cannot be asked, assume it did: publishing is harmless either way.
async fn crio_loaded_store(ctx: &Arc<Ctx>) -> bool {
    let c = ctx.clone();
    let asked = tokio::task::spawn_blocking(move || {
        criosock::store_loaded(&c.cfg.crio_socket, &c.cfg.store)
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(|r| r);
    let now = match asked {
        Ok(v) => v,
        Err(e) => {
            debug!("crio: ask CRI-O for its config: {:#}", e);
            return true;
        }
    };
    let mut last = ctx.loaded.lock().unwrap();
    if *last != Some(now) {
        if now {
            info!(
                "crio: CRI-O has loaded store {}; pulls use it",
                ctx.cfg.store.display()
            );
        } else {
            warn!(
                "crio: CRI-O has not loaded store {}: it takes effect at CRI-O's next start; \
                 pulls go to the registry until then",
                ctx.cfg.store.display()
            );
        }
        *last = Some(now);
    }
    now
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

/// Get the image's layer list and erofs images, then publish its layers.
/// Returns how, and how many of how many layers are ready.
async fn provide(ctx: &Arc<Ctx>, key: &str) -> Result<(CrioLookup, usize, usize), Outcome> {
    let local = ctx.local_images.lock().unwrap().get(key).cloned();
    let (info, mut how) = match local {
        Some(info) => (info, CrioLookup::Local),
        None => {
            let peers = ctx.discovery.find_peers(key).await.map_err(Outcome::Miss)?;
            let my_addr = crate::detect_local_ip();
            let peer = crate::discovery::select_peer(&peers, my_addr)
                .ok_or_else(|| Outcome::Miss(anyhow::anyhow!("no peer has the image")))?
                .clone();
            (fetch_imageinfo(&peer, key).await?, CrioLookup::Local)
        }
    };
    let ids = info.storage_ids();
    {
        let now = Instant::now();
        let mut req = ctx.requested.lock().unwrap();
        for id in &ids {
            req.insert(id.clone(), now);
        }
    }

    // Download every missing erofs image at once; a layer is published only
    // on top of its parents, so stop counting at the first failure.
    let missing: Vec<&str> = info
        .layers
        .iter()
        .map(|l| l.chain_id.as_str())
        .filter(|c| !ctx.store.erofs_path(c).exists())
        .collect();
    if !missing.is_empty() {
        let need: u64 = info
            .layers
            .iter()
            .filter(|l| missing.contains(&l.chain_id.as_str()))
            .map(|l| l.diff_size.and_then(|s| u64::try_from(s).ok()).unwrap_or(0))
            .sum();
        if let Some((free, total)) = erofs_budget::disk_space(&ctx.erofs_dir) {
            if erofs_budget::fits(need, free, total, &ctx.cfg.disk_floor, 0, 0).is_err() {
                return Err(Outcome::Error(anyhow::anyhow!(
                    "{} byte(s) of layers would leave {} below its free-space floor",
                    need,
                    ctx.erofs_dir.display()
                )));
            }
        }
        how = CrioLookup::Peer;
        let results = futures::future::join_all(missing.iter().map(|c| fetch_layer(ctx, c))).await;
        for (c, r) in missing.iter().zip(results) {
            if let Err(e) = r {
                debug!("crio: layer {}: {:#}", c, e);
            }
        }
    }
    let i = info.clone();
    let c = ctx.clone();
    let ready = tokio::task::spawn_blocking(move || c.store.publish(&i))
        .await
        .map_err(|e| anyhow::anyhow!("publish task: {e}"))??;
    for l in &info.layers[..ready] {
        ctx.erofs_cache
            .mark_used(&ctx.store.erofs_path(&l.chain_id));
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

/// GET `/imageinfo/<stem>.json` from a peer that advertises the image.
pub(crate) async fn fetch_imageinfo(peer: &PeerInfo, key: &str) -> Result<ImageInfo> {
    let url = format!(
        "http://{}:{}/imageinfo/{}.json",
        peer.addr,
        peer.port,
        sanitize(key)
    );
    let client = reqwest::Client::builder()
        .timeout(IMAGEINFO_TIMEOUT)
        .build()?;
    let resp = client.get(&url).send().await?.error_for_status()?;
    let info: ImageInfo = resp.json().await.with_context(|| format!("parse {url}"))?;
    info.validate().with_context(|| format!("invalid {url}"))?;
    Ok(info)
}

fn write_json_atomic<T: serde::Serialize>(path: &Path, v: &T) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(v)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Scan, build, advertise, collect.
async fn background_tick(ctx: &Arc<Ctx>, chain_index: &ChainIndex) {
    ctx.metrics
        .set_crio_store_loaded(crio_loaded_store(ctx).await);
    let c = ctx.clone();
    let scanned = tokio::task::spawn_blocking(move || {
        let published = c.store.published();
        storage::scan(&c.cfg.graphroot, &published)
    })
    .await;
    let scan = match scanned {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            warn!("crio: scan {}: {:#}", ctx.cfg.graphroot.display(), e);
            return;
        }
        Err(e) => {
            warn!("crio: scan task: {}", e);
            return;
        }
    };

    // Every layer CRI-O unpacked itself is indexed, but only those with an
    // erofs image on disk are served and advertised. Every erofs image on
    // disk (built, published or downloaded) is served.
    let mut sources: HashMap<String, String> = scan
        .sources
        .iter()
        .map(|(c, p)| (c.clone(), p.to_string_lossy().into_owned()))
        .collect();
    for (chain, erofs) in erofs_on_disk(&ctx.erofs_dir) {
        sources
            .entry(chain)
            .or_insert_with(|| erofs.to_string_lossy().into_owned());
    }
    chain_index.replace(sources);
    if let Err(e) = ctx.wanted.prune(&build::held_keys(&scan)) {
        warn!("crio: save wanted images: {:#}", e);
    }
    let todo = build::candidates(&scan, &ctx.wanted.newest_first(), |c| {
        ctx.store.erofs_path(c).exists()
    });
    let c = ctx.clone();
    let stop = tokio::task::spawn_blocking(move || build_layers(&c, todo))
        .await
        .unwrap_or_else(|e| {
            warn!("crio: build task: {}", e);
            None
        });
    {
        let mut last = ctx.build_stop.lock().unwrap();
        let now = stop.map(|(s, _)| s);
        if *last != now {
            match stop {
                Some((s, n)) => warn!(
                    "crio: {} layer(s) wait for an erofs image: {}",
                    n,
                    match s {
                        BuildStop::DiskFloor => "the disk is at its free-space floor",
                        BuildStop::Cap => "the erofs cache is at its cap",
                    }
                ),
                None => info!("crio: every pulled image's layers have an erofs image"),
            }
            *last = now;
        }
    }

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
    if let Err(e) = tokio::task::spawn_blocking(move || write_imageinfo(&c.erofs_dir, &docs))
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r)
    {
        warn!("crio: write imageinfo: {:#}", e);
    }
    let mut keys: Vec<String> = chains.into_iter().collect();
    keys.extend(images.keys().cloned());
    *ctx.local_images.lock().unwrap() = images;
    ctx.advertiser.set(keys);

    let c = ctx.clone();
    let held = build::held_chains(&scan);
    if let Err(e) =
        tokio::task::spawn_blocking(move || collect(&c, &scan.external_refs, &held)).await
    {
        warn!("crio: gc task: {}", e);
    }
}

/// Build erofs images for `todo` within the disk floor and the cap. Returns
/// why layers were skipped (the first reason) and how many, if any were.
fn build_layers(ctx: &Ctx, todo: Vec<build::Candidate>) -> Option<(BuildStop, usize)> {
    let limits = erofs_budget::Limits {
        floor: ctx.cfg.disk_floor.clone(),
        cap: ctx.cfg.erofs_cache_cap_bytes,
    };
    erofs_budget::build_within(
        &ctx.erofs_dir,
        todo,
        &limits,
        &ctx.metrics,
        &ctx.erofs_cache,
    )
    .skipped
}

/// Write one `<stem>.imageinfo.json` per image key, and delete the ones for
/// images that are gone.
pub(crate) fn write_imageinfo(erofs_dir: &Path, images: &HashMap<String, ImageInfo>) -> Result<()> {
    let wanted: HashSet<String> = images
        .keys()
        .map(|k| format!("{}.imageinfo.json", sanitize(k)))
        .collect();
    for (key, info) in images {
        let path = erofs_dir.join(format!("{}.imageinfo.json", sanitize(key)));
        let body = serde_json::to_vec(info)?;
        if std::fs::read(&path).ok().as_deref() != Some(body.as_slice()) {
            write_json_atomic(&path, info)?;
        }
    }
    for e in std::fs::read_dir(erofs_dir)?.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name.ends_with(".imageinfo.json") && !wanted.contains(&name) {
            let _ = std::fs::remove_file(e.path());
        }
    }
    Ok(())
}

/// Unpublish layers nothing references and no recent pull asked for, delete
/// erofs images no image on the node uses, then keep the erofs cache under
/// its cap (never evicting a published layer's).
fn collect(ctx: &Ctx, external_refs: &HashSet<String>, held_chains: &HashSet<String>) {
    let now = Instant::now();
    let mut roots = external_refs.clone();
    ctx.requested.lock().unwrap().retain(|id, at| {
        let keep = now.duration_since(*at) < GC_GRACE;
        if keep {
            roots.insert(id.clone());
        }
        keep
    });
    match release_unreachable(&ctx.store, &roots) {
        Ok((0, _)) => {}
        Ok((n, _)) => info!("crio: released {} unused layer(s)", n),
        Err(e) => warn!("crio: gc: {:#}", e),
    }
    // Published layers' erofs images are mounted and must stay: if we cannot
    // tell which they are, delete nothing this pass.
    let published: HashSet<String> = match ctx.store.chain_ids() {
        Ok(m) => m.into_values().collect(),
        Err(e) => {
            warn!("crio: gc: read store: {:#}", e);
            return;
        }
    };
    let keep: HashSet<String> = held_chains.union(&published).cloned().collect();
    let removed =
        erofs_budget::remove_unused(&ctx.erofs_dir, &keep, &HashSet::new(), &ctx.erofs_cache);
    if removed > 0 {
        info!("crio: deleted {} erofs image(s) no image uses", removed);
        ctx.metrics.add_erofs_removed(removed as u64);
    }
    if ctx.cfg.erofs_cache_cap_bytes > 0 {
        let mounted: HashSet<PathBuf> = published.iter().map(|c| ctx.store.erofs_path(c)).collect();
        let evicted =
            ctx.erofs_cache
                .enforce_cap(&ctx.erofs_dir, ctx.cfg.erofs_cache_cap_bytes, &mounted);
        if evicted > 0 {
            ctx.metrics.add_erofs_evictions(evicted as u64);
        }
    }
}

/// Unpublish every layer not reachable from `roots`. Returns how many were
/// released and how many remain.
fn release_unreachable(store: &RoStore, roots: &HashSet<String>) -> Result<(usize, usize)> {
    let records = store.records().context("read store")?;
    let keep = rostore::reachable(&records, roots);
    let drop: HashSet<String> = records
        .iter()
        .map(|r| r.id.clone())
        .filter(|id| !keep.contains(id))
        .collect();
    store.remove(&drop)?;
    Ok((drop.len(), records.len() - drop.len()))
}

/// For rollback, with containersnapd stopped: unpublish every layer no image
/// or container in `graphroot` uses. Returns how many remain published (in
/// use). CRI-O keeps the store listed, now empty, until its next start.
pub fn unpublish_unused(graphroot: &Path, store: &Path, work: &Path) -> Result<usize> {
    let store = RoStore::open(store, &work.join("erofs"))?;
    let scan = storage::scan(graphroot, &store.published())
        .with_context(|| format!("scan {}", graphroot.display()))?;
    let (released, remaining) = release_unreachable(&store, &scan.external_refs)?;
    info!("crio: released {} layer(s); {} in use", released, remaining);
    Ok(remaining)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crio::ids::tests::digest;

    #[test]
    fn write_imageinfo_writes_wanted_and_prunes_stale() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let stale = d.join(format!("{}.imageinfo.json", sanitize(&digest('s'))));
        std::fs::write(&stale, b"{}").unwrap();
        let info = ImageInfo {
            layers: vec![storage::LayerMeta {
                chain_id: digest('a'),
                diff_id: digest('a'),
                diff_size: Some(1),
                compressed_digest: digest('c'),
                compressed_size: 2,
                compression: 2,
            }],
        };
        let key = image_key("nvcr.io/x:1");
        write_imageinfo(d, &HashMap::from([(key.clone(), info.clone())])).unwrap();
        assert!(!stale.exists());
        let p = d.join(format!("{}.imageinfo.json", sanitize(&key)));
        let back: ImageInfo = serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap();
        assert_eq!(back, info);
    }
}
