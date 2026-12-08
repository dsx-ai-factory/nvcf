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

//! Cluster membership table + HRW routing.
//!
//! The membership table is the only piece of shared state in the
//! mesh design. Every node maintains its own copy, keeps it
//! current via gossip, and reads from it to answer "who tracks
//! chain X right now."
//!
//! Identity: a stable `NodeId` per containersnapd instance. Today the ID
//! is the advertise-address string — addresses are stable per node
//! in our deployments (k8s pod IPs are stable for a hostNetwork
//! daemon; bare-metal hosts have fixed IPs). If we ever want to
//! decouple from address we can introduce a UUID and a separate
//! addr field; the type makes that swap one struct field change.
//!
//! HRW (rendezvous hashing): for each `chain_id`, score every member
//! with siphash(node_id, chain_id), take the top-k. Deterministic
//! given (chain_id, membership, k). Add/remove a node and only
//! ~k/N of chains' owner-sets shift, which is the property that
//! makes membership churn cheap.

use serde::{Deserialize, Serialize};
use std::collections::{hash_map::DefaultHasher, HashMap};
use std::hash::{Hash, Hasher};
use std::net::IpAddr;
use std::time::{Duration, SystemTime};

/// Stable identity for one containersnapd instance.
///
/// `String`-shaped today (= advertise address). Wrap-typed instead
/// of a bare `String` so we can swap the underlying representation
/// without touching every call site.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub String);

impl NodeId {
    pub fn from_addr(addr: IpAddr) -> Self {
        Self(addr.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemberState {
    Alive,
    Suspect,
    Dead,
}

#[derive(Clone, Debug)]
pub struct MemberInfo {
    pub addr: IpAddr,
    pub port: u16,
    /// Bumped on every clean restart of containersnapd. Lets a fast-
    /// rejoining node outweigh stale "you're dead" claims from
    /// peers that haven't caught up yet.
    pub incarnation: u64,
    pub state: MemberState,
    /// When this node last directly observed the member (gossip
    /// ack, RPC response). Used as a freshness signal during
    /// merge — the receiver with the more recent `last_seen`
    /// wins ties.
    pub last_seen: SystemTime,
}

impl MemberInfo {
    pub fn alive(addr: IpAddr, port: u16, incarnation: u64) -> Self {
        Self {
            addr,
            port,
            incarnation,
            state: MemberState::Alive,
            last_seen: SystemTime::now(),
        }
    }
}

/// Per-node membership view. Cheap to clone the snapshot for an
/// HRW computation; mutation is gated by a single lock at the
/// owning struct.
#[derive(Clone, Debug, Default)]
pub struct Membership {
    members: HashMap<NodeId, MemberInfo>,
    /// Local monotonic counter, bumped on any local mutation.
    /// Sync RPCs carry this so a receiver can detect "their view
    /// is newer than mine, accept theirs."
    epoch: u64,
}

impl Membership {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    #[allow(dead_code)] // public-API surface for future callers + tests
    pub fn len(&self) -> usize {
        self.members.len()
    }

    #[allow(dead_code)] // public-API surface for future callers + tests
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&NodeId, &MemberInfo)> {
        self.members.iter()
    }

    pub fn get(&self, id: &NodeId) -> Option<&MemberInfo> {
        self.members.get(id)
    }

    /// Insert or replace a member. Bumps epoch.
    pub fn upsert(&mut self, id: NodeId, info: MemberInfo) {
        self.members.insert(id, info);
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// Remove a member by id. No-op if absent. Bumps epoch if a
    /// member was actually removed.
    pub fn remove(&mut self, id: &NodeId) -> Option<MemberInfo> {
        let removed = self.members.remove(id);
        if removed.is_some() {
            self.epoch = self.epoch.wrapping_add(1);
        }
        removed
    }

    /// Mark members not seen for at least `expiry` as Dead, and refresh
    /// our own row: a node always sees itself now, so the row it sends
    /// in each Sync is its heartbeat. Without that refresh our row's
    /// last_seen stayed at startup, liveness spread only by direct
    /// contact, and peers could mark a live node Dead.
    /// Returns the count of state transitions for metrics.
    pub fn mark_stale_dead(&mut self, self_id: &NodeId, expiry: Duration) -> usize {
        let now = SystemTime::now();
        let mut transitioned = 0usize;
        for (id, info) in self.members.iter_mut() {
            if id == self_id {
                info.last_seen = now;
                info.state = MemberState::Alive;
                continue;
            }
            if info.state == MemberState::Dead {
                continue;
            }
            let age = now.duration_since(info.last_seen).unwrap_or(Duration::ZERO);
            if age >= expiry {
                info.state = MemberState::Dead;
                transitioned += 1;
            }
        }
        if transitioned > 0 {
            self.epoch = self.epoch.wrapping_add(1);
        }
        transitioned
    }

    /// Remove members Dead and not seen for at least `older_than`. Our own
    /// row is never removed. Without this the table kept every node that
    /// ever left the cluster. Returns the count removed.
    pub fn evict_dead(&mut self, self_id: &NodeId, older_than: Duration) -> usize {
        let now = SystemTime::now();
        let gone: Vec<NodeId> = self
            .members
            .iter()
            .filter(|(id, info)| {
                *id != self_id
                    && info.state == MemberState::Dead
                    && now.duration_since(info.last_seen).unwrap_or(Duration::ZERO) >= older_than
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in &gone {
            self.remove(id);
        }
        gone.len()
    }

    /// Count members bucketed by state — (alive, suspect, dead).
    /// Used by the metrics emitter as a periodic gauge sample so
    /// operators can see "is the cluster stable, are nodes flapping,
    /// are we losing peers?" from a Prometheus dashboard.
    pub fn count_by_state(&self) -> (usize, usize, usize) {
        let mut alive = 0usize;
        let mut suspect = 0usize;
        let mut dead = 0usize;
        for info in self.members.values() {
            match info.state {
                MemberState::Alive => alive += 1,
                MemberState::Suspect => suspect += 1,
                MemberState::Dead => dead += 1,
            }
        }
        (alive, suspect, dead)
    }

    /// Live members (Alive or Suspect — Suspect is "probably still
    /// reachable, in failure-detection limbo"). HRW routes only
    /// across these; Dead members are excluded.
    fn live_iter(&self) -> impl Iterator<Item = (&NodeId, &MemberInfo)> {
        self.members
            .iter()
            .filter(|(_, info)| info.state != MemberState::Dead)
    }
}

/// HRW score: siphash(node_id, chain_id) → u64. The standard library's
/// DefaultHasher is SipHash-1-3, which is fast and good enough for
/// this — we just need uniform distribution, not cryptographic
/// strength. Output is deterministic across processes given the
/// same input (DefaultHasher uses a fixed seed pre-1.81; we'll
/// audit if we upgrade past that).
fn score(node_id: &NodeId, chain_id: &str) -> u64 {
    // Hashing both as a tuple is equivalent to feeding them into the
    // same Hasher sequentially, which is what we want — two
    // independent dimensions combining into a single rank value.
    let mut h = DefaultHasher::new();
    node_id.hash(&mut h);
    chain_id.hash(&mut h);
    h.finish()
}

/// Return the single highest-HRW-score NodeId from an explicit
/// candidate list. Used by the puller-arbitration path where
/// the candidate set is "nodes that have claimed Pending for this
/// chain" — a typically-small set drawn from the Advertisements
/// table, not from the full membership view.
///
/// Returns None on an empty candidate list. Otherwise deterministic:
/// any two callers with the same (chain_id, candidate set) get the
/// same winner.
pub fn hrw_top_of(chain_id: &str, candidates: &[NodeId]) -> Option<NodeId> {
    candidates
        .iter()
        .max_by_key(|id| score(id, chain_id))
        .cloned()
}

/// Return the `k` live members with the highest HRW score for
/// `chain_id`. Deterministic given the same (chain_id, membership
/// state, k); two nodes with the same membership view will pick the
/// same owners.
///
/// If the cluster has fewer than `k` live members, returns all of
/// them — caller (`MeshDiscovery::register_chain`) is responsible
/// for being OK with the smaller fan-out.
pub fn owners_for(chain_id: &str, m: &Membership, k: usize) -> Vec<NodeId> {
    if k == 0 {
        return Vec::new();
    }
    let mut scored: Vec<(u64, &NodeId)> = m
        .live_iter()
        .map(|(id, _)| (score(id, chain_id), id))
        .collect();
    // Top-k: full sort is O(N log N), which is fine at our scale
    // (≤1000 nodes). select_nth_unstable + sort-of-top-k would be
    // slightly faster but the constant matters more than the
    // asymptotic at these sizes.
    scored.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
    scored
        .into_iter()
        .take(k)
        .map(|(_, id)| id.clone())
        .collect()
}
