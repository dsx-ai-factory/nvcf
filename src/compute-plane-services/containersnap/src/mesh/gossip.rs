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

//! Random-pair gossip loop + member merge logic.
//!
//! Every `interval`, this task picks one random non-self peer from
//! the membership table and calls `Sync` on it, exchanging full
//! member lists. v1 is plain random-pair sync; SWIM-style indirect
//! probing is a follow-up. At our scale (≤1000 nodes) plain
//! random-pair converges any update in O(log N) rounds — about 7
//! ticks for 100 nodes, ~10 for 1000 — so a 1s interval gives ≤10s
//! convergence, which is well inside our ~30s advertisement TTL.
//!
//! `merge_member` is the merge function used by both the gossip
//! loop's outbound path AND the Sync RPC handler on the receive
//! side; same function on both sides means the two paths can't
//! disagree on how to combine views.

use std::net::IpAddr;
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use rand::seq::SliceRandom;
use tracing::{debug, warn};

use super::membership::{MemberInfo, MemberState, Membership, NodeId};
use super::proto::containersnap_mesh_client::ContainersnapMeshClient;
use super::proto::{MemberEntry, SyncReq};
use super::state::MeshState;

/// Default gossip period. Empirically 1s is a fine sweet-spot
/// between convergence speed and background traffic.
pub const DEFAULT_GOSSIP_INTERVAL: Duration = Duration::from_secs(1);

/// Max age a member can have without being seen before we mark it
/// Dead and start excluding it from HRW. Should be several gossip
/// intervals to absorb transient packet loss without false-positive
/// removals.
pub const DEFAULT_DEAD_THRESHOLD: Duration = Duration::from_secs(15);

/// A Dead member is removed this long after it was last seen, so the
/// table does not keep every node that ever left. Long enough for the
/// Dead state to reach every node first.
pub const DEFAULT_EVICT_AFTER: Duration = Duration::from_secs(10 * 60);

/// One gossip round in this many goes to a Dead member or a seed peer
/// instead of a live member (every round, when no member is live). Without
/// these probes a node that lost every peer for DEFAULT_DEAD_THRESHOLD (a
/// network blip) never gossiped again: it skipped its Dead peers, they
/// skipped it, and it stayed out of the mesh until containersnapd
/// restarted.
pub const PROBE_EVERY: u64 = 10;

/// Initial restart backoff. Doubles each restart up to MAX_RESTART_BACKOFF.
const INITIAL_RESTART_BACKOFF: Duration = Duration::from_secs(1);
/// Ceiling on the supervisor's backoff between gossip-loop restarts.
/// Bounded so a crash-looping mesh recovers quickly when the underlying
/// fault clears (e.g., DNS came back, network healed).
const MAX_RESTART_BACKOFF: Duration = Duration::from_secs(30);

/// Spawn the supervised gossip task. Returns immediately; the
/// supervisor restarts `gossip_loop` with bounded exponential backoff
/// if it panics. Without this, a panic deep inside merge_member or a
/// tonic client call would silently kill gossip — the process keeps
/// running, no alert fires, and the membership table freezes while
/// `find_peers` continues serving a stale snapshot view.
///
/// A `containersnap_mesh_gossip_restarts_total` counter increments on each
/// restart; sustained motion in /metrics indicates a real bug, not a
/// one-off blip.
pub fn spawn(state: MeshState) {
    tokio::spawn(async move {
        let mut backoff = INITIAL_RESTART_BACKOFF;
        loop {
            let inner = state.clone();
            let handle = tokio::spawn(async move { gossip_loop(inner).await });
            match handle.await {
                Ok(()) => {
                    // gossip_loop is an infinite loop; a clean return is
                    // unexpected (channel closed? runtime shutting down?).
                    // Treat as a bug-or-shutdown and back off the same way.
                    warn!(
                        "gossip: loop returned without panic; restarting after {:?}",
                        backoff
                    );
                }
                Err(join_err) if join_err.is_panic() => {
                    if let Some(m) = state.metrics.as_ref() {
                        m.inc_mesh_gossip_restart();
                    }
                    warn!(
                        "gossip: loop panicked ({}); restarting after {:?}",
                        join_err, backoff
                    );
                }
                Err(join_err) => {
                    // Cancellation — treat like a clean exit. Should be
                    // rare since the supervisor never cancels its child.
                    warn!(
                        "gossip: loop task ended unexpectedly ({}); restarting after {:?}",
                        join_err, backoff
                    );
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = next_restart_backoff(backoff);
        }
    });
}

/// Pure: next backoff value. Extracted from the supervisor so its
/// doubling+cap behavior is unit-testable.
pub(crate) fn next_restart_backoff(prev: Duration) -> Duration {
    std::cmp::min(prev.saturating_mul(2), MAX_RESTART_BACKOFF)
}

/// The actual gossip loop body. Extracted so the supervisor can spawn
/// it inside a `JoinHandle` and observe panics.
async fn gossip_loop(state: MeshState) {
    let mut interval = tokio::time::interval(DEFAULT_GOSSIP_INTERVAL);
    // Seed gauges from the initial table (self only on first
    // boot, or self + bootstrap seeds) so /metrics isn't blank
    // during the first gossip interval.
    sample_mesh_gauges(&state);
    // Skip the first tick that fires immediately — first sync
    // would race with bootstrap establishment.
    interval.tick().await;
    let mut round: u64 = 0;
    loop {
        interval.tick().await;
        round = round.wrapping_add(1);
        if let Some(m) = state.metrics.as_ref() {
            m.inc_mesh_gossip_tick();
        }
        if let Err(e) = gossip_round(&state, round.is_multiple_of(PROBE_EVERY)).await {
            if let Some(m) = state.metrics.as_ref() {
                m.inc_mesh_gossip_error();
            }
            debug!("gossip tick: {}", e);
        }
        // Promote stale members to Dead. Their tracker slots
        // become available for the next live member down the
        // HRW score list.
        let evicted = match state.members.write() {
            Ok(mut m) => m.mark_stale_dead(&state.me.node_id, DEFAULT_DEAD_THRESHOLD),
            Err(_) => 0,
        };
        if evicted > 0 {
            if let Some(m) = state.metrics.as_ref() {
                m.add_mesh_marked_dead(evicted as u64);
            }
            warn!("gossip: marked {} stale members Dead", evicted);
        }
        let removed = match state.members.write() {
            Ok(mut m) => m.evict_dead(&state.me.node_id, DEFAULT_EVICT_AFTER),
            Err(_) => 0,
        };
        if removed > 0 {
            if let Some(m) = state.metrics.as_ref() {
                m.add_mesh_evicted(removed as u64);
            }
            warn!(
                "gossip: removed {} members Dead for {:?}",
                removed, DEFAULT_EVICT_AFTER
            );
        }
        // Refresh mesh gauges so /metrics shows current cluster
        // shape. Cheap (two read locks + six atomic stores) and
        // running it once per gossip tick gives ≤1s freshness,
        // well inside any Prometheus scrape interval.
        sample_mesh_gauges(&state);
    }
}

/// Snapshot membership-by-state and advertisement table counts into
/// the metrics sink. Cheap; called once per gossip tick. No-op if no
/// metrics sink is attached (tests, embedded uses).
pub(crate) fn sample_mesh_gauges(state: &MeshState) {
    let metrics = match state.metrics.as_ref() {
        Some(m) => m,
        None => return,
    };
    let (alive, suspect, dead, epoch) = match state.members.read() {
        Ok(m) => {
            let (a, s, d) = m.count_by_state();
            (a as u64, s as u64, d as u64, m.epoch())
        }
        Err(_) => return,
    };
    let (chains, entries) = match state.ads.lock() {
        Ok(a) => (a.chain_count() as u64, a.entry_count() as u64),
        Err(_) => return,
    };
    metrics.set_mesh_gauges(alive, suspect, dead, chains, entries, epoch);
}

/// One tick: pick a random non-self peer, Sync with them, merge
/// their reply.
///
/// Exposed as `pub(crate)` (not `pub`) so the integration tests can
/// drive convergence deterministically without waiting on the 1s
/// background timer. Production code never calls this directly —
/// it goes through `spawn()` and lets the timer fire.
/// Bounded deadline for one round of dial+Sync. Without this the
/// gossip loop can stall on a hung peer (TCP open, no FIN, no
/// response) and mark_stale_dead never runs. Matches the discovery
/// RPC_TIMEOUT shape.
pub(crate) const GOSSIP_RPC_TIMEOUT: Duration = Duration::from_secs(2);

#[cfg(test)]
pub(crate) async fn gossip_tick(state: &MeshState) -> Result<(), anyhow::Error> {
    gossip_round(state, false).await
}

/// One round with a peer from pick_peer (`probe`: a Dead member or seed).
pub(crate) async fn gossip_round(state: &MeshState, probe: bool) -> Result<(), anyhow::Error> {
    let target = pick_peer(state, probe)?;
    let endpoint = format!("http://{}:{}", target.addr, target.port);
    let mut client = tokio::time::timeout(
        GOSSIP_RPC_TIMEOUT,
        ContainersnapMeshClient::connect(endpoint.clone()),
    )
    .await
    .map_err(|_| anyhow::anyhow!("dial {} timed out", endpoint))?
    .map_err(|e| anyhow::anyhow!("dial {}: {}", endpoint, e))?;

    let (req_members, epoch) = snapshot_request(state)?;
    let resp = tokio::time::timeout(
        GOSSIP_RPC_TIMEOUT,
        client.sync(SyncReq {
            members: req_members,
            epoch,
        }),
    )
    .await
    .map_err(|_| anyhow::anyhow!("Sync rpc to {} timed out", endpoint))?
    .map_err(|e| anyhow::anyhow!("Sync rpc to {}: {}", endpoint, e))?
    .into_inner();

    let self_id = state.me.node_id.clone();
    // The target's own incarnation, for reviving or adding it below.
    let target_incarnation = resp
        .members
        .iter()
        .find(|e| e.node_id == target.node_id.as_str())
        .map(|e| e.incarnation);
    // Per-member lock cycling: same correctness as one big write
    // (any individual merge is independent), but a concurrent
    // find_peers / gossip_tick / Sync handler can interleave
    // between merges instead of blocking for the full N-element
    // payload. See merge_member docs for the four rules; rule 1
    // (self-impersonation) is enforced inside merge_member using
    // the self_id we pass.
    for incoming in resp.members {
        let mut members = state
            .members
            .write()
            .map_err(|_| anyhow::anyhow!("members lock poisoned"))?;
        merge_member(&mut members, &self_id, incoming);
    }
    // We just heard from the target directly: it is Alive, whatever our
    // table said (Dead included), and a seed not yet in the table joins it.
    let mut members = state
        .members
        .write()
        .map_err(|_| anyhow::anyhow!("members lock poisoned"))?;
    let mut info = members.get(&target.node_id).cloned().unwrap_or_else(|| {
        MemberInfo::alive(target.addr, target.port, target_incarnation.unwrap_or(0))
    });
    info.last_seen = SystemTime::now();
    info.state = MemberState::Alive;
    if let Some(inc) = target_incarnation {
        info.incarnation = info.incarnation.max(inc);
    }
    members.upsert(target.node_id, info);
    Ok(())
}

/// Build the SyncReq payload from the current membership view.
fn snapshot_request(state: &MeshState) -> Result<(Vec<MemberEntry>, u64), anyhow::Error> {
    let members = state
        .members
        .read()
        .map_err(|_| anyhow::anyhow!("members lock poisoned"))?;
    let now = SystemTime::now();
    let entries = members
        .iter()
        .map(|(id, info)| super::server::member_entry_for_wire(id, info, now))
        .collect();
    Ok((entries, members.epoch()))
}

/// One random non-self peer to gossip with.
///
/// "Non-self" because gossiping with ourselves is a no-op and would
/// pin the only-self case in an infinite retry loop. If the cluster
/// is just us (fresh bootstrap), returns an error and the caller
/// silently skips this tick.
pub(crate) struct GossipTarget {
    pub(crate) node_id: NodeId,
    pub(crate) addr: IpAddr,
    pub(crate) port: u16,
}

/// A random live member; with `probe`, or when no member is live, a
/// random Dead member or seed peer instead (PROBE_EVERY).
pub(crate) fn pick_peer(state: &MeshState, probe: bool) -> Result<GossipTarget, anyhow::Error> {
    let members = state
        .members
        .read()
        .map_err(|_| anyhow::anyhow!("members lock poisoned"))?;
    let me = &state.me.node_id;
    let live: Vec<(NodeId, IpAddr, u16)> = members
        .iter()
        .filter(|(id, info)| *id != me && info.state != MemberState::Dead)
        .map(|(id, info)| (id.clone(), info.addr, info.port))
        .collect();
    let mut fallback: Vec<(NodeId, IpAddr, u16)> = members
        .iter()
        .filter(|(id, info)| *id != me && info.state == MemberState::Dead)
        .map(|(id, info)| (id.clone(), info.addr, info.port))
        .collect();
    for (addr, port) in state.seeds.iter() {
        let id = NodeId::from_addr(*addr);
        if &id != me && !live.iter().chain(fallback.iter()).any(|(i, _, _)| *i == id) {
            fallback.push((id, *addr, *port));
        }
    }
    let pool = if live.is_empty() || (probe && !fallback.is_empty()) {
        &fallback
    } else {
        &live
    };
    let choice = pool
        .choose(&mut rand::thread_rng())
        .ok_or_else(|| anyhow::anyhow!("no non-self peers to gossip with"))?
        .clone();
    Ok(GossipTarget {
        node_id: choice.0,
        addr: choice.1,
        port: choice.2,
    })
}

/// Merge one incoming `MemberEntry` from a peer's Sync payload into
/// our local Membership. The same function services both sides of a
/// Sync exchange — the gossip loop's reply-merge AND the server's
/// request-merge — so the cluster can't drift due to asymmetric
/// merge rules.
///
/// `self_id` is the receiver's own NodeId, passed in so we can
/// enforce rule 1 here at the source — a peer that names our id in
/// their MemberEntry list is either confused or hostile; either way
/// their claim about us must not overwrite our SelfIdentity row.
///
/// Rules, in order:
///  1. Self: drop on the floor. A peer can't tell us what state
///     we're in — including a peer that has spoofed our node_id.
///     (Without this, a malicious peer could send `{node_id:me,
///     state:Dead}` and HRW would route around us.)
///  2. Unknown node_id: insert.
///  3. Higher incarnation wins: a node bumps its own incarnation
///     on every clean restart, so a recent rejoin should overwrite
///     stale "you're dead" claims.
///  4. Same incarnation, newest last_seen wins. The peer with the
///     more recent direct observation has the more accurate state.
pub fn merge_member(members: &mut Membership, self_id: &NodeId, incoming: MemberEntry) {
    let id = NodeId(incoming.node_id.clone());

    // Rule 1: never let a peer's entry mutate our own row. node_id
    // equality is the only check we can do — a hostile peer could
    // forge any other field.
    if &id == self_id {
        return;
    }

    // Implied wall-clock time the sender directly saw this member:
    //   sender_now − last_seen_ms_ago. The sender hasn't told us
    //   its `sender_now`, but we approximate with our own clock:
    //   the message just arrived, so sender_now ≈ now() − wire RTT,
    //   and at our scale wire RTT ≈ 1ms which is fine to ignore.
    let now = SystemTime::now();
    let implied_seen = now
        .checked_sub(Duration::from_millis(incoming.last_seen_ms_ago))
        .unwrap_or(now);

    let addr = match IpAddr::from_str(&incoming.addr) {
        Ok(a) => a,
        Err(_) => return, // skip garbage entries silently
    };
    let port = match u16::try_from(incoming.port) {
        Ok(p) => p,
        Err(_) => return,
    };
    let state = super::server::state_from_proto(incoming.state);

    let new_info = MemberInfo {
        addr,
        port,
        incarnation: incoming.incarnation,
        state,
        last_seen: implied_seen,
    };

    match members.get(&id) {
        // Rule 2: unknown → insert, unless the sender itself has not
        // seen it for DEFAULT_DEAD_THRESHOLD or holds it Dead: a member we
        // evicted must not come back from a peer's stale row.
        None => {
            let stale = now.duration_since(implied_seen).unwrap_or(Duration::ZERO)
                >= DEFAULT_DEAD_THRESHOLD;
            if new_info.state != MemberState::Dead && !stale {
                members.upsert(id, new_info);
            }
        }
        Some(existing) => {
            // Rule 3: higher incarnation wins outright.
            if new_info.incarnation > existing.incarnation {
                members.upsert(id, new_info);
                return;
            }
            if new_info.incarnation < existing.incarnation {
                return; // our record is fresher
            }
            // Rule 4: same incarnation — newest last_seen wins.
            // (A peer that saw the member more recently has a more
            // accurate state.)
            if new_info.last_seen > existing.last_seen {
                members.upsert(id, new_info);
            }
        }
    }
}
