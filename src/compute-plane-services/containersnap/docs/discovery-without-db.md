<!--
  SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Discovery without a DB

*Mesh discovery via HRW routing + gossip membership (`--db-backend mesh`).*

## The goal

Discovery answers one question: "given a chain ID, which nodes have it?"
The etcd backend answers it with an external Raft-backed KV cluster (several
pods, leader election, WAL on disk). The mesh backend, `MeshDiscovery`,
answers it with no external service:

- Every containersnapd instance carries its share of peer discovery.
- Node failures need no quorum; membership is implicit.
- It sits behind the same `Discovery` trait as etcd, so the backend is a
  deploy-time choice.

## Design choice

Three designs were considered:

- **A. Rendezvous hashing (HRW) + gossip for membership.** For each chain
  ID, every node deterministically picks the same k nodes ("trackers") to
  hold advertisements for it. Every node needs the full membership list,
  which is small for clusters under ~1000 nodes. Lookups are one hop. Adding
  or removing a node moves at most `k/N` of the chains.
- **B. Gossip the full chain index.** Every node keeps the whole
  chain → nodes table. Lookups are local, but state is O(N) per node.
- **C. Kademlia DHT.** Scales to millions of nodes, but needs k-buckets,
  iterative routing and refresh timers, and lookups take O(log N) hops.

containersnap uses **A**. Typical clusters are tens to hundreds of nodes, so
B and C cost more than they return. Membership is the only shared state, and
it is small.

## Wire protocol

containersnapd runs a gRPC service, `ContainersnapMesh`, on `--mesh-port`
(default 9881, next to the HTTP port 9880). See `proto/mesh.proto`.

```proto
service ContainersnapMesh {
  // HRW-routed write: "I have chain X (Live) / I am fetching it (Pending)."
  rpc Advertise(AdvertiseReq) returns (AdvertiseResp);
  // HRW-routed read: "Who has chain X?" Returns Live and Pending peers.
  rpc Lookup(LookupReq) returns (LookupResp);
  // Gossip: exchange membership tables.
  rpc Sync(SyncReq) returns (SyncResp);
}
```

A `MemberEntry` carries the node ID, address, port, incarnation (bumped on
rejoin so it outweighs stale entries), state (`ALIVE`, `SUSPECT`, `DEAD`)
and time since last seen. An `AdvertiseReq` carries the chain ID, the
advertiser, a TTL and a state (`LIVE` or `PENDING`).

The server caps a `Sync` at 10,000 members and an inbound message at 4 MiB.

## State per node

Two in-memory tables:

- **Advertisements**: chain ID → set of (advertiser, expiry), for the chains
  HRW routed to this node.
- **Membership**: node ID → member entry, the input to HRW.

Nothing is persisted. After a restart both refill from gossip and
re-advertisement.

## HRW routing

```rust
pub fn owners_for(chain_id: &str, m: &Membership, k: usize) -> Vec<NodeId> {
    let mut scored: Vec<(u64, &NodeId)> = m
        .live_iter()
        .map(|(id, _)| (score(id, chain_id), id))
        .collect();
    scored.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
    scored.into_iter().take(k).map(|(_, id)| id.clone()).collect()
}
```

The result depends only on (chain ID, live members, k). k is 3. With fewer
than 3 live members, all of them are used.

- `register_chain`: pick the 3 trackers and send `Advertise` to each. A
  failed `Advertise` is logged, not an error; the next heartbeat retries.
- `find_peers`: send `Lookup` to the same 3 trackers in parallel and take
  the union of their answers. Each RPC has a 2 s deadline. The node filters
  itself out.
- `heartbeat`: re-advertise every local chain. The snapshotter calls it
  every 10 s.

Note the "owner" or "tracker" of a chain only holds advertisements about
who has it. The erofs file lives on whichever nodes pulled the chain.

## Timers

| Setting | Value | Effect |
|---|---|---|
| Gossip interval | 1 s | One `Sync` with a random peer per tick, exchanging full member lists. Members are Alive, Suspect or Dead (SWIM-style states; no indirect probing). |
| Dead threshold | 15 s | A member not seen for this long is marked Dead and leaves HRW. |
| Heartbeat (re-advertise) | 10 s | Refreshes every advertisement this node made. |
| Live advertisement TTL | 45 s | Survives at least 3 missed heartbeats. |
| Pending advertisement TTL | 300 s | A crashed puller's "I'm fetching" claim expires within this window. |
| RPC deadline | 2 s | A dead tracker cannot stall `find_peers`. |

A gossip loop that panics is restarted by a supervisor with backoff from 1 s
up to 30 s (`containersnap_mesh_gossip_restarts_total`).

## Bootstrap

A new node needs one other node to join. Pass one or more seeds with
`--seed-peer host:port[,...]` (port is the peer's mesh port). In the Helm
chart this is `discovery.mesh.seedPeers`.

containersnapd adds each seed to its membership table and starts gossiping.
It does not block startup on the seeds; the gossip loop keeps trying. Once
the node has synced with any seed, it learns the rest of the cluster, and
the seeds are no longer special: if every original seed dies, the cluster
keeps running.

containersnapd runs as a host systemd service, below containerd, with no
Kubernetes API client. Membership is therefore pure peer-to-peer and works
the same on Kubernetes or bare metal.

## Failure modes

| Scenario | Behavior |
|---|---|
| A node goes down | It stops answering gossip and is marked Dead after 15 s. HRW moves its tracker slots to the next nodes; the next heartbeat (≤10 s) re-advertises there. |
| Node added | Some chains gain a new tracker; redundancy is briefly above 3. No functional impact. |
| Two trackers of a chain die | The chain is still found through the third. The next heartbeat restores 3 trackers. |
| All 3 trackers of a chain die at once | The chain is not discoverable until the advertiser's next heartbeat (≤10 s) re-advertises it to a new tracker set. |
| Network partition | Each side runs HRW on its own membership view; lookups work within a side. Gossip reconciles after the partition heals. |
| Stale advertisement | Trackers drop entries past their TTL; an advertiser must refresh to keep an entry alive. |

Compared with etcd, the per-write fan-out moves from Raft replication inside
the DB cluster to the client: each `register_chain` sends 3 small RPCs in
parallel. There is no leader election to wait on.

## Non-goal: replicating erofs files

The mesh does not push erofs files to the k trackers. In a busy cluster,
scheduling already spreads popular chains: every node that pulls a chain
becomes another advertiser. Rare chains are not worth a 3× storage cost; if
every holder dies, the next pull falls back to the registry, as a cold pull
does. The discovery layer finds whoever advertises a chain; it does not
decide who holds it. Files never move when membership changes; only
advertisements do.

## Metrics

See [OPERATIONAL.md](../OPERATIONAL.md) §9.4 for the `containersnap_mesh_*`
gauges and counters.
