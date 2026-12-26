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

//! `Discovery` trait impl over the mesh.
//!
//! `register_chain` → HRW pick k=3 trackers → fan out `Advertise`
//! to each. `find_peers` → HRW pick the same k=3 → race `Lookup`
//! to all, union the results. Both paths read `Membership` for
//! HRW input; no central authority involved.
//!
//! Failures are tolerated: an Advertise to a momentarily-down
//! tracker is a logged warning, not an error — k=3 means we keep
//! at least k-1 trackers alive in any reasonable failure scenario,
//! and the next heartbeat tick refreshes the missing slot. Same
//! for Lookup — we race the k requests and return whatever any
//! one of them gives us first.

use std::net::IpAddr;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use tracing::{debug, warn};

use super::membership::{owners_for, MemberInfo, NodeId};
use super::proto::containersnap_mesh_client::ContainersnapMeshClient;
use super::proto::{AdvertiseReq, LookupReq, PeerInfo as ProtoPeer};
use super::state::MeshState;
use crate::discovery::{Discovery, PeerInfo};

/// Replication factor for advertisement routing — how many tracker
/// nodes hold a copy of each (chain, advertiser) tuple. k=3 means
/// 2 of 3 trackers can be unreachable before a chain is invisible
/// to Lookup. Hard-coded for v1; a knob lives on the design doc's
/// open-questions list.
pub const REPLICATION_K: usize = 3;

/// TTL the advertiser asks each tracker to hold the entry for.
/// Should be a comfortable multiple of the heartbeat interval so
/// transient packet loss between a single refresh and the next
/// doesn't cause a chain to disappear from peer lists.
/// `crate::discovery::Advertiser` re-sends every
/// `ADVERTISE_INTERVAL` (15 s): three rounds per TTL.
pub const ADVERTISEMENT_TTL: Duration = Duration::from_secs(45);

/// Chains `register_chains` advertises at once. A refresh of N chains then
/// takes at most about ceil(N / 64) x 2 x RPC_TIMEOUT (connect, then the
/// call), even with a tracker that never answers.
pub const REGISTER_CONCURRENCY: usize = 64;

/// Per-RPC deadline. Generous enough for a healthy LAN RTT (1ms)
/// plus tracker-side mutex contention, short enough that a dead
/// tracker doesn't block `find_peers` from taking the others'
/// answers.
pub const RPC_TIMEOUT: Duration = Duration::from_secs(2);

/// TTL for Pending advertisements. Bounded so a crashed puller's
/// "I'm fetching" claim auto-expires within a reasonable window and
/// other waiters can retry. Sized to cover the slow end of typical
/// container-image fetches (multi-GB images on cross-zone networks
/// can take ~3min). A future slice will add a heartbeat refresh
/// during the pull so the TTL only limits the post-crash recovery
/// window — for now the longer TTL covers most pulls without
/// requiring the refresh machinery.
pub const PENDING_ADVERTISEMENT_TTL: Duration = Duration::from_secs(300);

pub struct MeshDiscovery {
    state: MeshState,
}

impl MeshDiscovery {
    pub fn new(state: MeshState) -> Self {
        Self { state }
    }

    /// Snapshot HRW owners for a chain. Returned as full
    /// (NodeId, addr, port) tuples so callers can dial without
    /// re-acquiring the membership lock.
    fn owners_with_addr(&self, chain_id: &str) -> Vec<(NodeId, IpAddr, u16)> {
        let members = match self.state.members.read() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        owners_for(chain_id, &members, REPLICATION_K)
            .into_iter()
            .filter_map(|id| {
                members
                    .get(&id)
                    .map(|info: &MemberInfo| (id, info.addr, info.port))
            })
            .collect()
    }

    fn me_as_proto(&self) -> ProtoPeer {
        ProtoPeer {
            addr: self.state.me.addr.to_string(),
            port: self.state.me.http_port as u32,
            load: 0, // load reporting is TBD; same shape as etcd
        }
    }

    /// Shared dispatcher for both Live and Pending advertisements.
    /// Same shape as the original register_chain body — fan-out to
    /// k=3 HRW-selected trackers in parallel, log a warn! if every
    /// tracker errors. The advertisement state and TTL are the only
    /// two differences between the two callers.
    async fn advertise_with_state(
        &self,
        chain_id: &str,
        state: super::proto::AdvertisementState,
        ttl: Duration,
    ) -> Result<()> {
        let owners = self.owners_with_addr(chain_id);
        if owners.is_empty() {
            // Cluster is just-us — no peers to advertise to yet.
            // Bootstrap will populate `members` shortly; the next
            // call (heartbeat or wait-or-pull retry) will succeed.
            debug!(
                "mesh advertise({:?})({}): no owners yet (cluster size 1?)",
                state, chain_id
            );
            return Ok(());
        }

        let req = AdvertiseReq {
            chain_id: chain_id.to_string(),
            advertiser: Some(self.me_as_proto()),
            ttl_ms: ttl.as_millis() as u32,
            state: state as i32,
        };

        let mut handles = Vec::with_capacity(owners.len());
        for (id, addr, port) in owners {
            let req = req.clone();
            let me = id.clone();
            if let Some(m) = self.state.metrics.as_ref() {
                m.inc_mesh_advertise_rpc_out();
            }
            handles.push(tokio::spawn(async move {
                let endpoint = format!("http://{}:{}", addr, port);
                let mut client = match tokio::time::timeout(
                    RPC_TIMEOUT,
                    ContainersnapMeshClient::connect(endpoint),
                )
                .await
                {
                    Ok(Ok(c)) => c,
                    Ok(Err(e)) => {
                        debug!("mesh Advertise dial {}: {}", me, e);
                        return false;
                    }
                    Err(_) => {
                        debug!("mesh Advertise dial {} timed out", me);
                        return false;
                    }
                };
                let r = tokio::time::timeout(RPC_TIMEOUT, client.advertise(req)).await;
                match r {
                    Ok(Ok(_)) => true,
                    Ok(Err(e)) => {
                        debug!("mesh Advertise rpc {}: {}", me, e);
                        false
                    }
                    Err(_) => {
                        debug!("mesh Advertise rpc {} timed out", me);
                        false
                    }
                }
            }));
        }

        let mut ok = 0usize;
        for h in handles {
            if h.await.unwrap_or(false) {
                ok += 1;
            }
        }
        if ok == 0 {
            warn!(
                "mesh advertise({:?})({}): all {} trackers failed",
                state, chain_id, REPLICATION_K
            );
        }
        Ok(())
    }

    /// Race a Lookup to the k=3 HRW-selected trackers for a chain
    /// and union the Live + Pending peer lists from each response.
    /// Same fan-out shape as the old find_peers; the only change is
    /// returning BOTH lists so the trait impls can present whichever
    /// the caller wants.
    ///
    /// Self is filtered from both lists — we never want to fetch from
    /// (or wait for) our own HTTP server.
    async fn union_lookups(&self, chain_id: &str) -> (Vec<PeerInfo>, Vec<PeerInfo>) {
        let owners = self.owners_with_addr(chain_id);
        if owners.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let req = LookupReq {
            chain_id: chain_id.to_string(),
        };
        let me_addr = self.state.me.addr;

        let mut handles = Vec::with_capacity(owners.len());
        for (id, addr, port) in owners {
            let req = req.clone();
            let me = id.clone();
            if let Some(m) = self.state.metrics.as_ref() {
                m.inc_mesh_lookup_rpc_out();
            }
            handles.push(tokio::spawn(async move {
                let endpoint = format!("http://{}:{}", addr, port);
                let mut client = match tokio::time::timeout(
                    RPC_TIMEOUT,
                    ContainersnapMeshClient::connect(endpoint),
                )
                .await
                {
                    Ok(Ok(c)) => c,
                    Ok(Err(e)) => {
                        debug!("mesh Lookup dial {}: {}", me, e);
                        return (Vec::new(), Vec::new());
                    }
                    Err(_) => {
                        debug!("mesh Lookup dial {} timed out", me);
                        return (Vec::new(), Vec::new());
                    }
                };
                match tokio::time::timeout(RPC_TIMEOUT, client.lookup(req)).await {
                    Ok(Ok(resp)) => {
                        let r = resp.into_inner();
                        (r.peers, r.pending_peers)
                    }
                    Ok(Err(e)) => {
                        debug!("mesh Lookup rpc {}: {}", me, e);
                        (Vec::new(), Vec::new())
                    }
                    Err(_) => {
                        debug!("mesh Lookup rpc {} timed out", me);
                        (Vec::new(), Vec::new())
                    }
                }
            }));
        }

        let mut seen_live = std::collections::HashSet::new();
        let mut seen_pending = std::collections::HashSet::new();
        let mut live_out = Vec::new();
        let mut pending_out = Vec::new();

        // Translate a proto PeerInfo into the discovery shape,
        // filtering self and garbage entries. Dedup by (addr, port).
        let collect = |peers: Vec<super::proto::PeerInfo>,
                       seen: &mut std::collections::HashSet<(IpAddr, u16)>,
                       out: &mut Vec<PeerInfo>| {
            for p in peers {
                let addr = match IpAddr::from_str(&p.addr) {
                    Ok(a) => a,
                    Err(_) => continue,
                };
                if addr == me_addr {
                    continue;
                }
                let port = match u16::try_from(p.port) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let key = (addr, port);
                if seen.insert(key) {
                    out.push(PeerInfo {
                        addr,
                        port,
                        load: p.load,
                    });
                }
            }
        };

        for h in handles {
            let (live, pending) = h.await.unwrap_or_default();
            collect(live, &mut seen_live, &mut live_out);
            collect(pending, &mut seen_pending, &mut pending_out);
        }

        (live_out, pending_out)
    }
}

#[async_trait::async_trait]
impl Discovery for MeshDiscovery {
    async fn register_chain(&self, chain_id: &str) -> Result<()> {
        // register_chain is called after a successful Commit, so the
        // advertisement is Live and uses the standard TTL.
        self.advertise_with_state(
            chain_id,
            super::proto::AdvertisementState::Live,
            ADVERTISEMENT_TTL,
        )
        .await
    }

    async fn advertise_pending(&self, chain_id: &str) -> Result<()> {
        // Pending advertisement: emitted by the snapshotter when it
        // decides to fetch a chain nobody has yet, so concurrent
        // would-be fetchers on other nodes see "someone is pulling,
        // wait." Shorter TTL than Live so a crashed puller frees up
        // the slot quickly; refreshed by the snapshotter's heartbeat
        // while the pull is in progress.
        self.advertise_with_state(
            chain_id,
            super::proto::AdvertisementState::Pending,
            PENDING_ADVERTISEMENT_TTL,
        )
        .await
    }

    async fn unregister_chain(&self, _chain_id: &str) -> Result<()> {
        // Trackers age advertisements out via TTL. We don't issue
        // an explicit delete: the cost of building + invoking a
        // separate RPC is more than the few-seconds-stale window
        // of a TTL expiry. If we ever care about that latency
        // (e.g. for security-sensitive chain removal), add a
        // `Forget` RPC and call it here. Currently no caller in
        // containersnap's hot path needs it.
        Ok(())
    }

    async fn register_chains(&self, chain_ids: &[String]) -> Result<()> {
        // Up to REGISTER_CONCURRENCY chains at once. One at a time, a slow
        // or unreachable tracker cost up to RPC_TIMEOUT per chain, and a
        // node with a few dozen chains took longer than ADVERTISEMENT_TTL
        // to refresh them all: they expired on the healthy trackers too.
        use futures::stream::StreamExt;
        // The futures are built first: a closure in .map() over borrowed
        // chain ids does not satisfy the Send bound async_trait requires.
        let each: Vec<_> = chain_ids
            .iter()
            .map(|c| async move {
                if let Err(e) = self.register_chain(c).await {
                    warn!("mesh register_chain {}: {}", c, e);
                }
            })
            .collect();
        futures::stream::iter(each)
            .buffer_unordered(REGISTER_CONCURRENCY)
            .collect::<()>()
            .await;
        Ok(())
    }

    async fn find_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>> {
        let (live, _pending) = self.union_lookups(chain_id).await;
        Ok(live)
    }

    async fn find_pending_peers(&self, chain_id: &str) -> Result<Vec<PeerInfo>> {
        let (_live, pending) = self.union_lookups(chain_id).await;
        Ok(pending)
    }

    async fn am_i_designated_puller(
        &self,
        chain_id: &str,
        other_pending_claimants: &[PeerInfo],
    ) -> Result<bool> {
        // One puller per image, not HRW-spread per chain: spreading
        // chains across nodes was measured slower on single-image
        // stampedes.
        //
        // Short version: containerd's chain extraction within a
        // single image is inherently serial (chain N+1 has a parent
        // dependency on chain N). A single puller has
        // ZERO adoption overhead between chains because it already
        // has chain N locally before starting chain N+1. HRW-spread
        // breaks this — every chain transition forces the next
        // designated puller to first ADOPT the parent chain over
        // the network before pulling. That handoff adds ~2s × N
        // chains of overhead that more than wipes the imagined
        // parallelism win (which never existed for single-image
        // workloads because the chain DAG is linear).
        //
        // HRW-first remains a defensible design for MULTI-image
        // workloads (different pods needing different images, real
        // chain-DAG parallelism). If we ever ship that as a
        // distinct mode, it should be an opt-in flag, not the
        // default for the production single-image stampede case.
        //
        // Trade-off accepted: one node builds most chains during a
        // stampede; that's fine because (a) the followers still
        // adopt over LAN (bandwidth saved), (b) the puller's
        // serialized build time IS the cluster wall-clock, and
        // there's no obvious way to do better without changing
        // containerd.
        if other_pending_claimants.is_empty() {
            return Ok(true);
        }
        let me_id = self.state.me.node_id.clone();
        let mut candidates: Vec<super::membership::NodeId> = other_pending_claimants
            .iter()
            .map(|p| super::membership::NodeId::from_addr(p.addr))
            .collect();
        candidates.push(me_id.clone());
        let winner = super::membership::hrw_top_of(chain_id, &candidates)
            .ok_or_else(|| anyhow::anyhow!("HRW candidate set empty"))?;
        Ok(winner == me_id)
    }

    async fn update_load(&self, _load: u32) -> Result<()> {
        // Same as etcd: load reporting is TBD; the
        // PeerInfo carries a load field that all current callers
        // see as 0.
        Ok(())
    }

    async fn heartbeat(&self) -> Result<()> {
        // No-op for mesh: there's no central lease to renew.
        // `crate::discovery::Advertiser` re-sends every served
        // chain every 15 s, which bumps each tracker's TTL.
        Ok(())
    }
}
