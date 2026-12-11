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

//! gRPC server hosting the three mesh RPCs.
//!
//! Wire shape comes from proto/mesh.proto. All three handlers are
//! state-only — no further RPCs out from inside a handler — so
//! they never deadlock against the gossip loop or Discovery
//! callers that share the same `MeshState`.

use std::net::IpAddr;
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use tonic::{Request, Response, Status};

use super::advertisements::{AdvertisementState, Advertiser};
use super::membership::{MemberInfo, MemberState, NodeId};
use super::proto::containersnap_mesh_server::ContainersnapMesh;
use super::proto::{
    AdvertiseReq, AdvertiseResp, AdvertisementState as ProtoAdState, LookupReq, LookupResp,
    MemberEntry, MemberState as ProtoState, PeerInfo as ProtoPeer, SyncReq, SyncResp,
};
use super::state::MeshState;

/// Hard cap on incoming Sync member-list length. At ≤1000 nodes the
/// real payload is at most a few hundred entries; 10k is comfortable
/// headroom for forward compatibility. Anything beyond is either a
/// misconfiguration or an attacker trying to exhaust our merge-loop
/// time / lock window. Defense in depth alongside tonic's
/// `max_decoding_message_size`.
pub const MAX_SYNC_MEMBERS: usize = 10_000;

pub struct MeshServer {
    pub state: MeshState,
}

impl MeshServer {
    pub fn new(state: MeshState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl ContainersnapMesh for MeshServer {
    async fn advertise(
        &self,
        req: Request<AdvertiseReq>,
    ) -> Result<Response<AdvertiseResp>, Status> {
        if let Some(m) = self.state.metrics.as_ref() {
            m.inc_mesh_advertise_rpc_in();
        }
        let req = req.into_inner();
        let advertiser_proto = req
            .advertiser
            .ok_or_else(|| Status::invalid_argument("Advertise: missing advertiser PeerInfo"))?;
        let addr = IpAddr::from_str(&advertiser_proto.addr).map_err(|e| {
            Status::invalid_argument(format!("Advertise: bad advertiser addr: {}", e))
        })?;
        let port: u16 = u16::try_from(advertiser_proto.port)
            .map_err(|_| Status::invalid_argument("Advertise: advertiser port out of range"))?;
        if req.chain_id.is_empty() {
            return Err(Status::invalid_argument("Advertise: empty chain_id"));
        }
        if req.ttl_ms == 0 {
            return Err(Status::invalid_argument("Advertise: ttl_ms must be > 0"));
        }

        let mut ads = self
            .state
            .ads
            .lock()
            .map_err(|_| Status::internal("ads lock poisoned"))?;
        // Translate the proto state field. Unknown / out-of-range
        // values get the v1 default (Live), preserving compatibility
        // with v1 clients that never set the field.
        let state = match ProtoAdState::try_from(req.state).unwrap_or(ProtoAdState::Live) {
            ProtoAdState::Live => AdvertisementState::Live,
            ProtoAdState::Pending => AdvertisementState::Pending,
        };
        ads.put(
            &req.chain_id,
            Advertiser { addr, port },
            state,
            Duration::from_millis(req.ttl_ms as u64),
        );
        Ok(Response::new(AdvertiseResp { stored: true }))
    }

    async fn lookup(&self, req: Request<LookupReq>) -> Result<Response<LookupResp>, Status> {
        if let Some(m) = self.state.metrics.as_ref() {
            m.inc_mesh_lookup_rpc_in();
        }
        let chain_id = req.into_inner().chain_id;
        if chain_id.is_empty() {
            return Err(Status::invalid_argument("Lookup: empty chain_id"));
        }
        let mut ads = self
            .state
            .ads
            .lock()
            .map_err(|_| Status::internal("ads lock poisoned"))?;
        let to_proto = |a: Advertiser| ProtoPeer {
            addr: a.addr.to_string(),
            port: a.port as u32,
            load: 0,
        };
        let peers: Vec<ProtoPeer> = ads
            .live_advertisers(&chain_id)
            .into_iter()
            .map(to_proto)
            .collect();
        let pending_peers: Vec<ProtoPeer> = ads
            .pending_advertisers(&chain_id)
            .into_iter()
            .map(to_proto)
            .collect();
        Ok(Response::new(LookupResp {
            peers,
            pending_peers,
        }))
    }

    async fn sync(&self, req: Request<SyncReq>) -> Result<Response<SyncResp>, Status> {
        if let Some(m) = self.state.metrics.as_ref() {
            m.inc_mesh_sync_rpc_in();
        }
        let req = req.into_inner();

        // Reject oversized Sync payloads at the application layer
        // (tonic's max_decoding_message_size is the wire-level cap;
        // this is defense in depth in case the server builder is
        // ever misconfigured). 10k is comfortable headroom for our
        // 1k-node target.
        if req.members.len() > MAX_SYNC_MEMBERS {
            return Err(Status::resource_exhausted(format!(
                "Sync: too many members ({}, cap {})",
                req.members.len(),
                MAX_SYNC_MEMBERS
            )));
        }

        // Merge their view into ours. Standard "newest-incarnation wins,
        // tiebreak on last_seen" semantics. Same merge function used by
        // the gossip loop's outbound path; see crate::mesh::gossip::merge_member.
        //
        // Lock-per-merge: re-acquiring the write lock inside the loop
        // gives concurrent readers (find_peers, Lookup, gossip_tick)
        // a chance to interleave between each individual entry,
        // instead of blocking for the full N-element payload. The
        // self_id guard inside merge_member rejects spoofed entries
        // before they reach the table.
        let self_id = self.state.me.node_id.clone();
        for incoming in req.members {
            let mut members = self
                .state
                .members
                .write()
                .map_err(|_| Status::internal("members lock poisoned"))?;
            super::gossip::merge_member(&mut members, &self_id, incoming);
        }

        // Snapshot our (post-merge) view to return. We send everything
        // we know — at our scale (≤1000 nodes) each MemberEntry is a
        // few dozen bytes, so the full table is well under 100KB and
        // the wire cost is negligible. SWIM-style delta-encoding can
        // come later; not on the v1 critical path.
        let members = self
            .state
            .members
            .read()
            .map_err(|_| Status::internal("members lock poisoned"))?;
        let now = SystemTime::now();
        let snapshot: Vec<MemberEntry> = members
            .iter()
            .map(|(id, info)| member_entry_for_wire(id, info, now))
            .collect();
        let epoch = members.epoch();

        Ok(Response::new(SyncResp {
            members: snapshot,
            epoch,
        }))
    }
}

/// Encode one (NodeId, MemberInfo) as a proto MemberEntry from the
/// perspective of "I'm sending this; here's when I last saw them."
pub(super) fn member_entry_for_wire(
    id: &NodeId,
    info: &MemberInfo,
    now: SystemTime,
) -> MemberEntry {
    let last_seen_ms_ago = now
        .duration_since(info.last_seen)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64;
    MemberEntry {
        node_id: id.as_str().to_string(),
        addr: info.addr.to_string(),
        port: info.port as u32,
        incarnation: info.incarnation,
        state: state_to_proto(info.state) as i32,
        last_seen_ms_ago,
    }
}

pub(super) fn state_to_proto(s: MemberState) -> ProtoState {
    match s {
        MemberState::Alive => ProtoState::Alive,
        MemberState::Suspect => ProtoState::Suspect,
        MemberState::Dead => ProtoState::Dead,
    }
}

pub(super) fn state_from_proto(p: i32) -> MemberState {
    match ProtoState::try_from(p).unwrap_or(ProtoState::Alive) {
        ProtoState::Alive => MemberState::Alive,
        ProtoState::Suspect => MemberState::Suspect,
        ProtoState::Dead => MemberState::Dead,
    }
}
