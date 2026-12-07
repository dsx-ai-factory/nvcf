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

//! Per-tracker advertisement store.
//!
//! When HRW picks node N as one of the k=3 trackers for chain X,
//! advertisers (nodes that have a local copy of X's erofs) send
//! `Advertise` RPCs to N saying "I have X, hold this for ttl_ms."
//! N stores those claims here and answers `Lookup` queries from
//! the same store.
//!
//! Each entry has a TTL: if the advertiser stops refreshing
//! (process died, network partition, etc.) the entry expires and
//! is dropped on the next read or GC tick. Read-time GC keeps the
//! store self-cleaning even without a periodic sweeper, but we
//! also run one to bound memory in steady state.

use std::collections::HashMap;
use std::hash::Hash;
use std::net::IpAddr;
use std::time::{Duration, Instant};

/// One advertiser's claim about one chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Advertiser {
    pub addr: IpAddr,
    pub port: u16,
}

/// Whether the advertiser has the chain already (Live) or is in the
/// middle of fetching it (Pending). Lookups distinguish the two:
/// Live entries are fetch destinations; Pending entries tell a
/// would-be puller to wait instead of starting its own fetch. See
/// docs/discovery-without-db.md.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvertisementState {
    Live,
    Pending,
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    advertiser: Advertiser,
    state: AdvertisementState,
    /// When this entry expires. Compared against `Instant::now()`
    /// on read and GC; entries past expiry are dropped.
    expires_at: Instant,
}

#[derive(Default)]
pub struct Advertisements {
    /// chain_id → (advertiser → entry). Inner map keyed by
    /// Advertiser (not Entry) so a refresh from the same
    /// advertiser updates the existing entry's expiry rather
    /// than appending duplicates.
    by_chain: HashMap<String, HashMap<Advertiser, Entry>>,
}

impl Advertisements {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or refresh an advertisement.
    ///
    /// State transition policy for the SAME advertiser on the same chain:
    /// - Pending → Pending: refresh TTL (heartbeat).
    /// - Pending → Live: promote, refresh TTL (commit succeeded).
    /// - Live → Live: refresh TTL (subsequent register_chains tick).
    /// - Live → Pending: **no-op**. Refuse the downgrade.
    ///
    /// The last rule closes a race the external review caught: the
    /// puller's heartbeat task can have a Pending advertise RPC
    /// in-flight to a tracker AT THE SAME TIME register_chains is
    /// sending a Live advertise. If the Live RPC lands first and the
    /// stale Pending RPC arrives second, the old code's blind
    /// `insert` would downgrade Live back to Pending — making
    /// waiters think the puller hadn't finished and they should keep
    /// waiting. Once a chain is Live for an advertiser, it stays
    /// Live until TTL expiry; a Pending advertise from the same
    /// advertiser is treated as a stale duplicate and dropped.
    pub fn put(
        &mut self,
        chain_id: &str,
        advertiser: Advertiser,
        state: AdvertisementState,
        ttl: Duration,
    ) {
        let inner = self.by_chain.entry(chain_id.to_string()).or_default();
        if let Some(existing) = inner.get(&advertiser) {
            if existing.state == AdvertisementState::Live && state == AdvertisementState::Pending {
                // Stale heartbeat — keep Live, drop the Pending write.
                // We deliberately don't refresh the TTL either: the
                // Live TTL is what register_chains set, and the
                // BG-builder loop will refresh it on its own cadence.
                return;
            }
        }
        let expires_at = Instant::now() + ttl;
        inner.insert(
            advertiser,
            Entry {
                advertiser,
                state,
                expires_at,
            },
        );
    }

    /// Return live (non-expired) advertisers for a chain — the fetch
    /// destinations. Pending advertisers are EXCLUDED; they're not
    /// ready to serve yet. Expired entries discovered during the
    /// read are removed in place, so the store self-cleans on every
    /// query.
    pub fn live_advertisers(&mut self, chain_id: &str) -> Vec<Advertiser> {
        self.advertisers_by_state(chain_id, AdvertisementState::Live)
    }

    /// Return advertisers in Pending state (currently fetching the
    /// chain from upstream). A waiter sees these and knows another
    /// node is already pulling; it should wait rather than start its
    /// own pull.
    pub fn pending_advertisers(&mut self, chain_id: &str) -> Vec<Advertiser> {
        self.advertisers_by_state(chain_id, AdvertisementState::Pending)
    }

    /// Shared helper used by both `live_advertisers` and
    /// `pending_advertisers`. Read-time cleanup runs once per call
    /// regardless of which state is being requested — expired
    /// entries get dropped either way.
    fn advertisers_by_state(
        &mut self,
        chain_id: &str,
        state: AdvertisementState,
    ) -> Vec<Advertiser> {
        let now = Instant::now();
        let Some(map) = self.by_chain.get_mut(chain_id) else {
            return Vec::new();
        };
        map.retain(|_, e| e.expires_at > now);
        let result: Vec<Advertiser> = map
            .values()
            .filter(|e| e.state == state)
            .map(|e| e.advertiser)
            .collect();
        if map.is_empty() {
            self.by_chain.remove(chain_id);
        }
        result
    }

    /// Sweep every chain and drop expired entries. Bounds the
    /// stored set's size in steady state; the per-read cleanup
    /// in `live_advertisers` handles the hot path so this can
    /// run on a slow timer (every ~10s).
    ///
    /// Returns (entries_swept, chains_removed) for metrics.
    #[allow(dead_code)] // wired in a future GC-tick PR; kept public for that caller
    pub fn gc_expired(&mut self) -> (usize, usize) {
        let now = Instant::now();
        let mut entries_swept = 0usize;
        let mut chains_removed = 0usize;
        self.by_chain.retain(|_chain, map| {
            let before = map.len();
            map.retain(|_, e| e.expires_at > now);
            entries_swept += before - map.len();
            if map.is_empty() {
                chains_removed += 1;
                false
            } else {
                true
            }
        });
        (entries_swept, chains_removed)
    }

    /// Total chain count (after GC). Mostly for metrics.
    pub fn chain_count(&self) -> usize {
        self.by_chain.len()
    }

    /// Total advertisement entry count. Mostly for metrics.
    pub fn entry_count(&self) -> usize {
        self.by_chain.values().map(|m| m.len()).sum()
    }
}
