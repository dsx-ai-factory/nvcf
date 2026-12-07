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

//! Mesh discovery — DB-less peer discovery via HRW + gossip.
//!
//! See `docs/discovery-without-db.md` for the algorithm and
//! its trade-offs. In one line: each chain-id deterministically maps
//! to k=3 "tracker" nodes via rendezvous hashing; advertisements PUT
//! to those trackers, lookups GET from them, and a tiny gossip layer
//! keeps every node's membership view current so HRW returns the
//! same set everywhere.
//!
//! Module layout:
//!   membership.rs     — `Membership` table + `owners_for` (HRW)
//!   advertisements.rs — `Advertisements` table + TTL GC
//!   discovery.rs      — `MeshDiscovery` impl of the `Discovery` trait
//!   server.rs         — tonic gRPC server hosting the three RPCs
//!   gossip.rs         — random-pair-sync background task
//!
//! Generated bindings from `proto/mesh.proto` live in the inline
//! `proto` submodule below.

// Generated code: tonic returns Result<_, Status>, which newer clippy
// flags as a large Err variant.
#[allow(clippy::tabs_in_doc_comments, clippy::result_large_err)]
pub mod proto {
    tonic::include_proto!("containersnap.mesh.v1");
}

pub mod advertisements;
pub mod discovery;
pub mod gossip;
pub mod membership;
pub mod server;
pub mod state;

pub use discovery::MeshDiscovery;
pub use server::MeshServer;
pub use state::{MeshState, SelfIdentity};

#[cfg(test)]
mod tests;
