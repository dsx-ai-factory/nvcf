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

//! Peer discovery — pluggable backend for finding which nodes have which chains.
//!
//! The discovery trait defines the interface. Backends implement it:
//! - StaticPeer: single --peer flag (current, for testing)
//! - HttpRegistry: lightweight HTTP-based registry (built-in)
//! - EtcdDiscovery: etcd v3 (gRPC; battle-tested for production use)
//!
//! Each node:
//! 1. Registers its available chains after building erofs images
//! 2. Queries for peers when a pull needs a chain it does not have
//! 3. Heartbeats to keep registrations alive (lease/TTL)
//!
//! MeshDiscovery (src/mesh) needs no external service; EtcdDiscovery keeps
//! lease-attached self-keys and a watch-driven cache in etcd.

use anyhow::Result;
use std::net::IpAddr;
use std::sync::Arc;

/// A peer that has a chain available.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    /// IP address of the peer.
    pub addr: IpAddr,
    /// HTTP port for erofs downloads.
    pub port: u16,
    /// Number of active transfers this peer is serving (for load balancing).
    pub load: u32,
}

/// Discovery backend trait. All backends must implement this.
#[async_trait::async_trait]
pub trait Discovery: Send + Sync {
    /// Register that this node has a chain available.
    async fn register_chain(&self, chain_id: &str) -> Result<()>;

    /// Unregister a chain (e.g., on Remove).
    async fn unregister_chain(&self, chain_id: &str) -> Result<()>;

    /// Register all chains at once (bulk, called after chain-index rebuild).
    async fn register_chains(&self, chain_ids: &[String]) -> Result<()>;

    /// Find peers that have a specific chain.
    async fn find_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>>;

    /// Update this node's load counter.
    async fn update_load(&self, load: u32) -> Result<()>;

    /// Heartbeat — keep registrations alive. Called periodically.
    async fn heartbeat(&self) -> Result<()>;

    /// Pending-advertisement support — used to prevent the cold-start
    /// unpack stampede. When this node decides to fetch a chain
    /// that no peer has yet, it advertises Pending first so concurrent
    /// fetchers on other nodes see "someone is pulling, wait."
    ///
    /// Default no-op for backends without Pending support (etcd,
    /// registry, static peer, no-peer). With the default impl,
    /// the snapshotter's wait-or-pull state machine falls through to
    /// ordinary pull behavior — equivalent to pre-stampede-fix
    /// semantics for those backends.
    async fn advertise_pending(&self, _chain_id: &str) -> Result<()> {
        Ok(())
    }

    /// Peers currently in Pending state for a chain. Counterpart of
    /// `find_peers` (Live). The snapshotter uses an empty `find_peers`
    /// + non-empty `find_pending_peers` as the "wait, don't initiate
    /// a competing pull" signal.
    ///
    /// Default returns empty — backends without Pending support never
    /// trigger the wait branch in the snapshotter state machine.
    async fn find_pending_peers(&self, _chain_id: &str) -> Result<Vec<PeerInfo>> {
        Ok(Vec::new())
    }

    /// Given the set of OTHER nodes (excluding self) that have claimed
    /// Pending on this chain, return true if THIS node is the
    /// deterministically-selected puller — the one that should fetch
    /// from upstream while the others wait and adopt.
    ///
    /// The snapshotter calls this AFTER advertising Pending itself
    /// and AFTER a small settle period during which other concurrent
    /// claimants land their advertisements. At that point the
    /// candidate set is well-defined cluster-wide (eventual
    /// consistency within ~1 RTT), and the trait impl picks the
    /// winner among (self ∪ other_claimants) via a chain-id-keyed
    /// rule.
    ///
    /// Default returns true: backends without a coordination story
    /// (etcd, registry, peer, no-peer) always pull. In
    /// those backends `other_pending_claimants` is always empty
    /// because their `find_pending_peers` is also default no-op.
    ///
    /// Mesh implements this via HRW over the candidate node-id set —
    /// chain-id-keyed so puller duty spreads across pullers when
    /// many chains are being fetched concurrently.
    async fn am_i_designated_puller(
        &self,
        _chain_id: &str,
        _other_pending_claimants: &[PeerInfo],
    ) -> Result<bool> {
        Ok(true)
    }
}

/// Select the best peer from a list using subnet affinity + load balancing.
pub fn select_peer(peers: &[PeerInfo], my_addr: IpAddr) -> Option<&PeerInfo> {
    if peers.is_empty() {
        return None;
    }
    if peers.len() == 1 {
        return Some(&peers[0]);
    }

    // Score each peer: subnet affinity bonus - load penalty.
    peers.iter().max_by_key(|p| {
        let subnet_score = subnet_affinity(my_addr, p.addr);
        let load_penalty = p.load as i64 * 10;
        subnet_score - load_penalty
    })
}

/// Score subnet affinity between two IPs. Higher = closer.
fn subnet_affinity(a: IpAddr, b: IpAddr) -> i64 {
    match (a, b) {
        (IpAddr::V4(a), IpAddr::V4(b)) => {
            let a = a.octets();
            let b = b.octets();
            if a[0] == b[0] && a[1] == b[1] && a[2] == b[2] {
                100 // Same /24 — same rack/ToR switch
            } else if a[0] == b[0] && a[1] == b[1] {
                50 // Same /16 — same pod
            } else {
                10 // Different subnet
            }
        }
        _ => 10,
    }
}

// --- NoPeer backend (source node, no discovery needed) ---

/// No peer discovery. Used on source nodes that only serve, never pull from peers.
pub struct NoPeer;

#[async_trait::async_trait]
impl Discovery for NoPeer {
    async fn register_chain(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn unregister_chain(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn register_chains(&self, _: &[String]) -> Result<()> {
        Ok(())
    }
    async fn find_peers(&self, _: &str) -> Result<Vec<PeerInfo>> {
        Ok(vec![])
    }
    async fn update_load(&self, _: u32) -> Result<()> {
        Ok(())
    }
    async fn heartbeat(&self) -> Result<()> {
        Ok(())
    }
}

// --- StaticPeer backend (current --peer flag) ---

/// Static single-peer discovery. No registration, no heartbeat.
/// Used for testing and small clusters.
pub struct StaticPeer {
    peer_addr: IpAddr,
    peer_port: u16,
}

impl StaticPeer {
    pub fn new(addr: IpAddr, port: u16) -> Self {
        Self {
            peer_addr: addr,
            peer_port: port,
        }
    }
}

#[async_trait::async_trait]
impl Discovery for StaticPeer {
    async fn register_chain(&self, _chain_id: &str) -> Result<()> {
        Ok(()) // No-op for static peer.
    }

    async fn unregister_chain(&self, _chain_id: &str) -> Result<()> {
        Ok(())
    }

    async fn register_chains(&self, _chain_ids: &[String]) -> Result<()> {
        Ok(())
    }

    async fn find_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>> {
        // Check if the static peer has this chain via HTTP: in its chain
        // list, or (CRI-O mode image keys) as an image document.
        let base = format!("http://{}:{}", self.peer_addr, self.peer_port);
        let me = vec![PeerInfo {
            addr: self.peer_addr,
            port: self.peer_port,
            load: 0,
        }];

        if let Ok(resp) = reqwest::get(format!("{base}/chains")).await {
            if resp.status().is_success() {
                #[derive(serde::Deserialize)]
                struct Chain {
                    id: String,
                }
                let chains: Vec<Chain> = resp.json().await.unwrap_or_default();
                if chains.iter().any(|c| c.id == chain_id) {
                    return Ok(me);
                }
            }
        }
        let doc = format!(
            "{base}/imageinfo/{}.json",
            crate::peerfetch::sanitize(chain_id)
        );
        match reqwest::get(doc).await {
            Ok(resp) if resp.status().is_success() => Ok(me),
            _ => Ok(vec![]),
        }
    }

    async fn update_load(&self, _load: u32) -> Result<()> {
        Ok(())
    }

    async fn heartbeat(&self) -> Result<()> {
        Ok(())
    }
}

// --- HttpRegistry backend ---

/// HTTP-based peer registry. One node acts as the registry server.
/// Other nodes register and query via HTTP.
///
/// Endpoints (on the registry node):
///   POST /registry/register   — register chains for a node
///   POST /registry/heartbeat  — keep registrations alive
///   GET  /registry/peers/<chain_id> — find peers for a chain
///
/// Simple, no external dependencies, good for clusters up to ~50 nodes.
/// For larger clusters, use mesh discovery or etcd.
pub struct HttpRegistry {
    /// URL of the registry node (e.g., "http://192.0.2.1:9881").
    registry_url: String,
    /// This node's address.
    my_addr: IpAddr,
    /// This node's HTTP port.
    my_port: u16,
}

impl HttpRegistry {
    pub fn new(registry_url: String, my_addr: IpAddr, my_port: u16) -> Self {
        Self {
            registry_url,
            my_addr,
            my_port,
        }
    }
}

#[async_trait::async_trait]
impl Discovery for HttpRegistry {
    async fn register_chain(&self, chain_id: &str) -> Result<()> {
        let url = format!("{}/registry/register", self.registry_url);
        let body = serde_json::json!({
            "node": self.my_addr.to_string(),
            "port": self.my_port,
            "chains": [chain_id],
        });
        reqwest::Client::new().post(&url).json(&body).send().await?;
        Ok(())
    }

    async fn unregister_chain(&self, chain_id: &str) -> Result<()> {
        let url = format!("{}/registry/unregister", self.registry_url);
        let body = serde_json::json!({
            "node": self.my_addr.to_string(),
            "chains": [chain_id],
        });
        reqwest::Client::new().post(&url).json(&body).send().await?;
        Ok(())
    }

    async fn register_chains(&self, chain_ids: &[String]) -> Result<()> {
        let url = format!("{}/registry/register", self.registry_url);
        let body = serde_json::json!({
            "node": self.my_addr.to_string(),
            "port": self.my_port,
            "chains": chain_ids,
        });
        reqwest::Client::new().post(&url).json(&body).send().await?;
        Ok(())
    }

    async fn find_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>> {
        let url = format!(
            "{}/registry/peers/{}",
            self.registry_url,
            urlencoding::encode(chain_id)
        );
        let resp = reqwest::get(&url).await?;
        if !resp.status().is_success() {
            return Ok(vec![]);
        }

        #[derive(serde::Deserialize)]
        struct PeerResp {
            addr: String,
            port: u16,
            load: u32,
        }
        let peers: Vec<PeerResp> = resp.json().await.unwrap_or_default();
        Ok(peers
            .into_iter()
            .filter_map(|p| {
                p.addr.parse::<IpAddr>().ok().map(|addr| PeerInfo {
                    addr,
                    port: p.port,
                    load: p.load,
                })
            })
            .collect())
    }

    async fn update_load(&self, load: u32) -> Result<()> {
        let url = format!("{}/registry/load", self.registry_url);
        let body = serde_json::json!({
            "node": self.my_addr.to_string(),
            "load": load,
        });
        reqwest::Client::new().post(&url).json(&body).send().await?;
        Ok(())
    }

    async fn heartbeat(&self) -> Result<()> {
        let url = format!("{}/registry/heartbeat", self.registry_url);
        let body = serde_json::json!({
            "node": self.my_addr.to_string(),
        });
        reqwest::Client::new().post(&url).json(&body).send().await?;
        Ok(())
    }
}

/// `chain_id → (node_id → (addr, port))`. Inner map is keyed by
/// node_id (the last path segment of the watch event key) rather than
/// (addr,port) because DELETE events carry empty values — without the
/// node_id we couldn't identify which peer is being removed.
type PeersByChain =
    std::collections::HashMap<String, std::collections::HashMap<String, (IpAddr, u16)>>;

/// Parse "<addr>:<port>" → (IpAddr, u16). Returns None on garbage.
fn parse_peer_value(value: &str) -> Option<(IpAddr, u16)> {
    let (addr_s, port_s) = value.rsplit_once(':')?;
    let addr: IpAddr = addr_s.parse().ok()?;
    let port: u16 = port_s.parse().ok()?;
    Some((addr, port))
}

// --- Etcd backend (gRPC + lease + prefix watch) ----------------------
//
// Key layout: `/peers/<chain_id>/<node_id> = "<addr>:<port>"`, each key
// attached to a 30 s lease that a LeaseKeeper stream renews. A prefix
// watch on `/peers/` keeps a local cache fresh, so `find_peers` is an
// in-memory read with no per-pull RPC.
//
// Etcd's gRPC client is cheap to clone (it's an Arc<Channel> internally)
// so we hand a fresh clone to each tokio task rather than serializing
// behind a Mutex.

/// Etcd v3 discovery backend.
pub struct EtcdDiscovery {
    /// Shared client. Cheap to clone for use in spawned tasks.
    client: etcd_client::Client,
    my_addr: IpAddr,
    my_port: u16,
    my_node_id: String,
    peers_by_chain: Arc<std::sync::RwLock<PeersByChain>>,
    /// Lease attached to all self-keys. None until grant succeeds.
    lease_id: Arc<tokio::sync::Mutex<Option<i64>>>,
}

impl EtcdDiscovery {
    /// Build a new etcd-backed discovery layer and spawn its watch +
    /// keepalive tasks. `endpoints` is the list of etcd addresses
    /// (`host:port`); `auth` is an optional `(user, password)` pair
    /// for clusters with auth enabled.
    pub async fn new(
        endpoints: Vec<String>,
        auth: Option<(String, String)>,
        my_addr: IpAddr,
        my_port: u16,
    ) -> Result<Self> {
        let mut connect_opts = etcd_client::ConnectOptions::new();
        if let Some((user, password)) = auth {
            connect_opts = connect_opts.with_user(user, password);
        }
        // 3s connect timeout: long enough to cope with brief leader-election
        // gaps, short enough that a misconfigured endpoint surfaces fast.
        connect_opts = connect_opts.with_connect_timeout(std::time::Duration::from_secs(3));

        let client = etcd_client::Client::connect(endpoints.clone(), Some(connect_opts))
            .await
            .map_err(|e| {
                anyhow::anyhow!("etcd connect failed (endpoints={:?}): {}", endpoints, e)
            })?;

        let me = EtcdDiscovery {
            client,
            my_addr,
            my_port,
            my_node_id: my_addr.to_string(),
            peers_by_chain: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            lease_id: Arc::new(tokio::sync::Mutex::new(None)),
        };

        // Grant the lease *first* so register_chain has something to attach
        // to as soon as the caller is ready.
        me.grant_lease(30).await?;

        // Bootstrap: snapshot existing /peers/ entries before starting
        // the watch. Etcd's watch only delivers events from the start
        // revision forward, so without this a fresh follower would see
        // an empty peer set until the next PUT.
        if let Err(e) = me.bootstrap_peers().await {
            tracing::warn!(
                "etcd initial peer snapshot failed: {} (will rely on watch only)",
                e
            );
        }

        // Spawn the prefix watcher — long-lived; reconnects on disconnect.
        let watcher = me.clone_for_task();
        tokio::spawn(async move { watcher.watch_loop().await });

        // Spawn the lease keepalive task.
        let pinger = me.clone_for_task();
        tokio::spawn(async move { pinger.keepalive_loop().await });

        Ok(me)
    }

    fn clone_for_task(&self) -> EtcdDiscovery {
        EtcdDiscovery {
            client: self.client.clone(),
            my_addr: self.my_addr,
            my_port: self.my_port,
            my_node_id: self.my_node_id.clone(),
            peers_by_chain: self.peers_by_chain.clone(),
            lease_id: self.lease_id.clone(),
        }
    }

    fn key_for(&self, chain_id: &str) -> String {
        format!("/peers/{}/{}", chain_id, self.my_node_id)
    }

    async fn grant_lease(&self, ttl: i64) -> Result<()> {
        let mut client = self.client.clone();
        let resp = client
            .lease_grant(ttl, None)
            .await
            .map_err(|e| anyhow::anyhow!("etcd lease_grant: {}", e))?;
        *self.lease_id.lock().await = Some(resp.id());
        Ok(())
    }

    async fn bootstrap_peers(&self) -> Result<()> {
        let mut client = self.client.clone();
        let resp = client
            .get(
                "/peers/",
                Some(etcd_client::GetOptions::new().with_prefix()),
            )
            .await
            .map_err(|e| anyhow::anyhow!("etcd range /peers/: {}", e))?;

        let mut count = 0usize;
        for kv in resp.kvs() {
            let key = match std::str::from_utf8(kv.key()) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let value = match std::str::from_utf8(kv.value()) {
                Ok(s) => s,
                Err(_) => continue,
            };
            apply_peers_event(&self.peers_by_chain, EtcdKvEvent::Put { key, value });
            count += 1;
        }
        tracing::info!("etcd bootstrap: loaded {} peer entries", count);
        Ok(())
    }

    async fn keepalive_loop(self) {
        // The lease starts at TTL=30s; keepalive every 10s gives 3×
        // safety margin against transient delivery delays.
        loop {
            let lease = match *self.lease_id.lock().await {
                Some(id) => id,
                None => {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    continue;
                }
            };
            let mut client = self.client.clone();
            let (mut keeper, mut stream) = match client.lease_keep_alive(lease).await {
                Ok(pair) => pair,
                Err(e) => {
                    tracing::warn!("etcd lease_keep_alive open: {}", e);
                    if let Err(e) = self.grant_lease(30).await {
                        tracing::warn!("etcd re-grant lease: {}", e);
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    continue;
                }
            };
            // Inner loop: keep this keeper alive until something fails.
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                if let Err(e) = keeper.keep_alive().await {
                    tracing::warn!("etcd keep_alive send: {}", e);
                    break;
                }
                match stream.message().await {
                    Ok(Some(resp)) if resp.ttl() <= 0 => {
                        // Server says the lease is gone — re-grant.
                        tracing::warn!("etcd lease expired (ttl=0); re-granting");
                        if let Err(e) = self.grant_lease(30).await {
                            tracing::warn!("etcd re-grant lease: {}", e);
                        }
                        break;
                    }
                    Ok(Some(_)) => {} // keepalive ack with positive TTL
                    Ok(None) => {
                        tracing::warn!("etcd keep_alive stream closed");
                        break;
                    }
                    Err(e) => {
                        tracing::warn!("etcd keep_alive recv: {}", e);
                        break;
                    }
                }
            }
        }
    }

    async fn watch_loop(self) {
        loop {
            let mut client = self.client.clone();
            let watch_resp = client
                .watch(
                    "/peers/",
                    Some(etcd_client::WatchOptions::new().with_prefix()),
                )
                .await;
            match watch_resp {
                Ok((_watcher, mut stream)) => {
                    tracing::info!("etcd watch connected (prefix=/peers/)");
                    loop {
                        match stream.message().await {
                            Ok(Some(resp)) => {
                                for event in resp.events() {
                                    self.apply_etcd_event(event);
                                }
                            }
                            Ok(None) => {
                                tracing::warn!("etcd watch stream ended");
                                break;
                            }
                            Err(e) => {
                                tracing::warn!("etcd watch recv: {}", e);
                                break;
                            }
                        }
                    }
                }
                Err(e) => tracing::warn!("etcd watch dial: {}", e),
            }
            // Backoff before reconnect.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
    }

    fn apply_etcd_event(&self, event: &etcd_client::Event) {
        let kv = match event.kv() {
            Some(kv) => kv,
            None => return,
        };
        let key = match std::str::from_utf8(kv.key()) {
            Ok(s) => s,
            Err(_) => return,
        };
        match event.event_type() {
            etcd_client::EventType::Put => {
                let value = match std::str::from_utf8(kv.value()) {
                    Ok(s) => s,
                    Err(_) => return,
                };
                apply_peers_event(&self.peers_by_chain, EtcdKvEvent::Put { key, value });
            }
            etcd_client::EventType::Delete => {
                apply_peers_event(&self.peers_by_chain, EtcdKvEvent::Delete { key });
            }
        }
    }
}

/// Internal event wrapper so bootstrap (range) and live (watch) paths
/// share a single decode+apply implementation.
enum EtcdKvEvent<'a> {
    Put { key: &'a str, value: &'a str },
    Delete { key: &'a str },
}

/// Free-function event applier. Decodes the `/peers/<chain>/<node>`
/// key shape and updates the cache. Lives outside `EtcdDiscovery` so
/// unit tests can exercise it without standing up an etcd client.
fn apply_peers_event(cache: &Arc<std::sync::RwLock<PeersByChain>>, event: EtcdKvEvent<'_>) {
    let (key, is_put, value): (&str, bool, Option<&str>) = match event {
        EtcdKvEvent::Put { key, value } => (key, true, Some(value)),
        EtcdKvEvent::Delete { key } => (key, false, None),
    };
    // Key shape: /peers/<chain_id>/<node_id>
    let parts: Vec<&str> = key.trim_start_matches('/').splitn(3, '/').collect();
    if parts.len() != 3 || parts[0] != "peers" {
        return;
    }
    let chain_id = parts[1].to_string();
    let node_id = parts[2].to_string();

    let mut guard = match cache.write() {
        Ok(g) => g,
        Err(_) => return,
    };
    if is_put {
        let peer = match value.and_then(parse_peer_value) {
            Some(p) => p,
            None => return,
        };
        guard.entry(chain_id).or_default().insert(node_id, peer);
    } else {
        let became_empty = if let Some(map) = guard.get_mut(&chain_id) {
            map.remove(&node_id);
            map.is_empty()
        } else {
            false
        };
        if became_empty {
            guard.remove(&chain_id);
        }
    }
}

#[async_trait::async_trait]
impl Discovery for EtcdDiscovery {
    async fn register_chain(&self, chain_id: &str) -> Result<()> {
        let lease = match *self.lease_id.lock().await {
            Some(id) => id,
            None => return Ok(()), // No lease yet; keepalive will retry shortly.
        };
        let key = self.key_for(chain_id);
        let value = format!("{}:{}", self.my_addr, self.my_port);
        let mut client = self.client.clone();
        client
            .put(
                key,
                value,
                Some(etcd_client::PutOptions::new().with_lease(lease)),
            )
            .await
            .map_err(|e| anyhow::anyhow!("etcd put: {}", e))?;
        Ok(())
    }

    async fn unregister_chain(&self, chain_id: &str) -> Result<()> {
        let key = self.key_for(chain_id);
        let mut client = self.client.clone();
        if let Err(e) = client.delete(key, None).await {
            // Best effort — lease will expire and clean up regardless.
            tracing::warn!("etcd delete unregister: {}", e);
        }
        Ok(())
    }

    async fn register_chains(&self, chain_ids: &[String]) -> Result<()> {
        // No batch-PUT; do them sequentially. Each is a single RTT to
        // the leader and the lease grant is already done.
        for c in chain_ids {
            if let Err(e) = self.register_chain(c).await {
                tracing::warn!("etcd register_chain {}: {}", c, e);
            }
        }
        Ok(())
    }

    async fn find_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>> {
        let guard = self
            .peers_by_chain
            .read()
            .map_err(|_| anyhow::anyhow!("peers_by_chain lock poisoned"))?;
        let peers = guard
            .get(chain_id)
            .map(|nodes| {
                nodes
                    .iter()
                    .filter(|(node_id, _)| *node_id != &self.my_node_id)
                    .map(|(_, (addr, port))| PeerInfo {
                        addr: *addr,
                        port: *port,
                        load: 0,
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(peers)
    }

    async fn update_load(&self, _load: u32) -> Result<()> {
        // No server-side load metric channel yet.
        Ok(())
    }

    async fn heartbeat(&self) -> Result<()> {
        // Lease keepalive runs in its own background task.
        Ok(())
    }
}

/// How often [`Advertiser`] re-sends this node's advertisements: three
/// times per mesh advertisement TTL (45 s), so one lost round does not drop
/// a chain from peers' views.
pub const ADVERTISE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);

/// Keeps this node's advertisements fresh, on its own schedule.
///
/// The build loops used to advertise only after each erofs build pass, and
/// mkfs.erofs can take tens of seconds per large layer: a long pass let
/// the advertisements lapse, and peers stopped finding this node. A build
/// loop now hands its latest set to [`Advertiser::set`]; a separate task
/// sends it at once and then every [`ADVERTISE_INTERVAL`], whatever the
/// build loop is doing.
pub struct Advertiser {
    keys: std::sync::Mutex<Vec<String>>,
    changed: tokio::sync::Notify,
}

impl Advertiser {
    /// Start the advertising task.
    pub fn spawn(discovery: Arc<dyn Discovery>) -> Arc<Self> {
        Self::spawn_every(discovery, ADVERTISE_INTERVAL)
    }

    fn spawn_every(discovery: Arc<dyn Discovery>, every: std::time::Duration) -> Arc<Self> {
        let me = Arc::new(Advertiser {
            keys: std::sync::Mutex::new(Vec::new()),
            changed: tokio::sync::Notify::new(),
        });
        let task = me.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = tick.tick() => {},
                    _ = task.changed.notified() => {},
                }
                let keys = task.keys.lock().unwrap().clone();
                if !keys.is_empty() {
                    if let Err(e) = discovery.register_chains(&keys).await {
                        tracing::warn!("discovery register_chains: {}", e);
                    }
                }
            }
        });
        me
    }

    /// Replace the set to advertise, and advertise it now.
    pub fn set(&self, keys: Vec<String>) {
        *self.keys.lock().unwrap() = keys;
        self.changed.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_subnet_affinity_same_rack() {
        let a: IpAddr = "10.1.1.2".parse().unwrap();
        let b: IpAddr = "10.1.1.4".parse().unwrap();
        assert_eq!(subnet_affinity(a, b), 100);
    }

    #[test]
    fn test_subnet_affinity_same_pod() {
        let a: IpAddr = "10.1.1.2".parse().unwrap();
        let b: IpAddr = "10.1.2.3".parse().unwrap();
        assert_eq!(subnet_affinity(a, b), 50);
    }

    #[test]
    fn test_subnet_affinity_different() {
        let a: IpAddr = "10.1.1.2".parse().unwrap();
        let b: IpAddr = "10.2.1.1".parse().unwrap();
        assert_eq!(subnet_affinity(a, b), 10);
    }

    #[test]
    fn test_select_peer_prefers_same_subnet() {
        let my_addr: IpAddr = "10.1.1.100".parse().unwrap();
        let peers = vec![
            PeerInfo {
                addr: "10.2.1.1".parse().unwrap(),
                port: 9880,
                load: 0,
            },
            PeerInfo {
                addr: "10.1.1.2".parse().unwrap(),
                port: 9880,
                load: 0,
            },
        ];
        let best = select_peer(&peers, my_addr).unwrap();
        assert_eq!(best.addr.to_string(), "10.1.1.2");
    }

    #[test]
    fn test_select_peer_considers_load() {
        let my_addr: IpAddr = "10.1.1.100".parse().unwrap();
        let peers = vec![
            PeerInfo {
                addr: "10.1.1.2".parse().unwrap(),
                port: 9880,
                load: 20, // Heavy load
            },
            PeerInfo {
                addr: "10.1.2.3".parse().unwrap(),
                port: 9880,
                load: 0, // Idle
            },
        ];
        let best = select_peer(&peers, my_addr).unwrap();
        // Same /24 has +100 affinity but -200 load penalty → net -100
        // Same /16 has +50 affinity and 0 load penalty → net +50
        assert_eq!(best.addr.to_string(), "10.1.2.3");
    }

    #[test]
    fn test_parse_peer_value_ok() {
        let (a, p) = parse_peer_value("10.1.1.2:9880").unwrap();
        assert_eq!(a.to_string(), "10.1.1.2");
        assert_eq!(p, 9880);
    }

    #[test]
    fn test_parse_peer_value_garbage() {
        assert!(parse_peer_value("garbage").is_none());
        assert!(parse_peer_value("10.1.1.2:notaport").is_none());
        assert!(parse_peer_value("notanip:9880").is_none());
    }

    // --- Etcd cache-update unit tests (no network) ---
    //
    // The transport bits (lease_grant, watch stream, keepalive stream)
    // require a live etcd; covered by integration tests in the deploy
    // harness. The unit tests below pin the in-memory event-apply path
    // (key parsing, caching, self-filtering) by going through the standalone
    // `apply_peers_event` function.

    fn fresh_cache() -> Arc<std::sync::RwLock<PeersByChain>> {
        Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()))
    }

    #[test]
    fn test_etcd_apply_put_then_delete_round_trip() {
        let cache = fresh_cache();
        apply_peers_event(
            &cache,
            EtcdKvEvent::Put {
                key: "/peers/sha256:abc/10.0.0.2",
                value: "10.0.0.2:9880",
            },
        );
        assert_eq!(cache.read().unwrap().get("sha256:abc").unwrap().len(), 1);

        apply_peers_event(
            &cache,
            EtcdKvEvent::Delete {
                key: "/peers/sha256:abc/10.0.0.2",
            },
        );
        assert!(
            cache.read().unwrap().get("sha256:abc").is_none(),
            "chain should be removed when last peer is deleted"
        );
    }

    #[test]
    fn test_etcd_apply_ignores_unrelated_keys() {
        let cache = fresh_cache();
        apply_peers_event(
            &cache,
            EtcdKvEvent::Put {
                key: "/some-other-prefix/x",
                value: "10.0.0.2:9880",
            },
        );
        assert!(cache.read().unwrap().is_empty());
    }

    #[test]
    fn test_etcd_apply_rejects_garbage_value() {
        let cache = fresh_cache();
        apply_peers_event(
            &cache,
            EtcdKvEvent::Put {
                key: "/peers/sha256:abc/10.0.0.2",
                value: "not-a-host-port",
            },
        );
        // Bad value is silently dropped — no insertion.
        assert!(cache.read().unwrap().is_empty());
    }

    #[test]
    fn test_etcd_apply_two_peers_then_delete_one() {
        // Cache must keep the surviving peer when only one of two is
        // removed.
        let cache = fresh_cache();
        apply_peers_event(
            &cache,
            EtcdKvEvent::Put {
                key: "/peers/sha256:abc/10.0.0.2",
                value: "10.0.0.2:9880",
            },
        );
        apply_peers_event(
            &cache,
            EtcdKvEvent::Put {
                key: "/peers/sha256:abc/10.0.0.3",
                value: "10.0.0.3:9880",
            },
        );
        apply_peers_event(
            &cache,
            EtcdKvEvent::Delete {
                key: "/peers/sha256:abc/10.0.0.2",
            },
        );
        let g = cache.read().unwrap();
        let nodes = g.get("sha256:abc").expect("chain should still exist");
        assert_eq!(nodes.len(), 1);
        assert!(nodes.contains_key("10.0.0.3"));
    }

    /// Counts register_chains calls; everything else is a no-op.
    #[derive(Default)]
    struct Counting(std::sync::Mutex<Vec<Vec<String>>>);

    #[async_trait::async_trait]
    impl Discovery for Counting {
        async fn register_chain(&self, _: &str) -> Result<()> {
            Ok(())
        }
        async fn unregister_chain(&self, _: &str) -> Result<()> {
            Ok(())
        }
        async fn register_chains(&self, ids: &[String]) -> Result<()> {
            self.0.lock().unwrap().push(ids.to_vec());
            Ok(())
        }
        async fn find_peers(&self, _: &str) -> Result<Vec<PeerInfo>> {
            Ok(vec![])
        }
        async fn update_load(&self, _: u32) -> Result<()> {
            Ok(())
        }
        async fn heartbeat(&self) -> Result<()> {
            Ok(())
        }
    }

    // The interval is shortened to 50 ms; the logic is the same at 15 s.
    const EVERY: std::time::Duration = std::time::Duration::from_millis(50);

    #[tokio::test]
    async fn advertiser_refreshes_while_no_new_set_arrives() {
        // A build pass that runs long hands over no new set; the
        // advertisements must still be re-sent every interval.
        let d = Arc::new(Counting::default());
        let adv = Advertiser::spawn_every(d.clone(), EVERY);
        adv.set(vec!["sha256:a".into()]);
        tokio::time::sleep(EVERY * 10).await;
        let calls = d.0.lock().unwrap().clone();
        assert!(
            calls.len() >= 5,
            "only {} rounds in 10 intervals",
            calls.len()
        );
        assert!(calls.iter().all(|c| c == &vec!["sha256:a".to_string()]));
    }

    #[tokio::test]
    async fn advertiser_sends_a_new_set_at_once_and_nothing_when_empty() {
        let d = Arc::new(Counting::default());
        let adv = Advertiser::spawn_every(d.clone(), std::time::Duration::from_secs(3600));
        tokio::time::sleep(EVERY * 4).await;
        assert!(d.0.lock().unwrap().is_empty(), "advertised an empty set");
        adv.set(vec!["sha256:b".into()]);
        tokio::time::sleep(EVERY).await;
        // Sent on set(), not on the hour-long interval.
        assert_eq!(
            d.0.lock().unwrap().last(),
            Some(&vec!["sha256:b".to_string()])
        );
    }
}
