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

//! Shared mesh state — handed to the gRPC server, the gossip loop,
//! and `MeshDiscovery`.
//!
//! Two locks rather than one. Read paths on the cluster's largest
//! tables (`Membership` for HRW routing, `Advertisements` for
//! Lookup) are hot; mutations happen on the slower paths (gossip
//! merge, Advertise RPC). Splitting the lock keeps an Advertise
//! RPC from blocking an in-flight Lookup, and a gossip tick from
//! blocking a Discovery::find_peers.
//!
//! `Membership` lives behind a `RwLock` because reads dominate
//! (every Advertise/Lookup/find_peers reads it once for HRW).
//! `Advertisements` lives behind a plain `Mutex` because every
//! read is also a write (read-time GC sweeps expired entries),
//! so the rwlock fairness isn't useful — and write contention
//! is fine at our scale.

use std::net::IpAddr;
use std::sync::{Arc, Mutex, RwLock};

use super::advertisements::Advertisements;
use super::membership::{MemberInfo, Membership, NodeId};
use crate::metrics::Metrics;

/// This containersnapd instance's stable identity. Captured once at
/// process start; never changes for the life of the process.
#[derive(Clone, Debug)]
pub struct SelfIdentity {
    pub node_id: NodeId,
    pub addr: IpAddr,
    /// Port the mesh gRPC server listens on.
    pub mesh_port: u16,
    /// Port the HTTP file transfer server listens on (advertised to
    /// peers so they fetch erofs files from the right port).
    pub http_port: u16,
    /// Monotonic on every clean restart of containersnapd. We start at
    /// `now_unix_ms()` so a fast restart always exceeds any
    /// incarnation a peer remembers from us. Reading the system
    /// clock once at startup is precise enough for this; the
    /// counter only has to be locally-monotonic for clean
    /// restarts, not globally so.
    pub incarnation: u64,
}

impl SelfIdentity {
    pub fn new(addr: IpAddr, mesh_port: u16, http_port: u16) -> Self {
        let incarnation = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            node_id: NodeId::from_addr(addr),
            addr,
            mesh_port,
            http_port,
            incarnation,
        }
    }
}

/// Shared, clone-able handle to the mesh's runtime state.
#[derive(Clone)]
pub struct MeshState {
    pub me: Arc<SelfIdentity>,
    pub members: Arc<RwLock<Membership>>,
    pub ads: Arc<Mutex<Advertisements>>,
    /// The --seed-peer addresses. Gossip probes them, as it does Dead
    /// members, so a node that lost every peer can join again.
    pub seeds: Arc<Vec<(IpAddr, u16)>>,
    /// Optional process-wide metrics sink. `None` keeps tests and any
    /// non-containersnapd use of MeshState free of a metrics dependency;
    /// production wires this from `main.rs`.
    pub metrics: Option<Arc<Metrics>>,
}

impl MeshState {
    pub fn new(me: SelfIdentity) -> Self {
        let me = Arc::new(me);
        let mut members = Membership::new();
        // Always include self in the membership table from t=0 so
        // HRW computations on a fresh process include us as a
        // potential tracker. Otherwise an early register_chain
        // before the first gossip tick would route to a non-self
        // subset of the cluster and we'd never serve our own
        // tracker slot.
        members.upsert(
            me.node_id.clone(),
            MemberInfo::alive(me.addr, me.mesh_port, me.incarnation),
        );
        Self {
            me,
            members: Arc::new(RwLock::new(members)),
            ads: Arc::new(Mutex::new(Advertisements::new())),
            seeds: Arc::new(Vec::new()),
            metrics: None,
        }
    }

    /// Set the seed peers gossip probes (see `seeds`).
    pub fn with_seeds(mut self, seeds: Vec<(IpAddr, u16)>) -> Self {
        self.seeds = Arc::new(seeds);
        self
    }

    /// Attach a process-wide metrics sink so server/gossip/discovery
    /// can record counter motion. Builder-style to keep `new()`
    /// usable in tests that don't care about metrics.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
}
