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

use std::net::IpAddr;
use std::time::Duration;

use super::advertisements::{AdvertisementState, Advertisements, Advertiser};
use super::gossip::next_restart_backoff;
use super::membership::{owners_for, MemberInfo, MemberState, Membership, NodeId};

// ----- HRW routing ---------------------------------------------------

fn nid(s: &str) -> NodeId {
    NodeId(s.to_string())
}
fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

fn membership_of(addrs: &[&str]) -> Membership {
    let mut m = Membership::new();
    for (i, a) in addrs.iter().enumerate() {
        m.upsert(nid(a), MemberInfo::alive(ip(a), 9880, (i + 1) as u64));
    }
    m
}

#[test]
fn hrw_deterministic_for_same_view() {
    // Same membership, same chain_id, called twice → identical output.
    // This is the entire correctness story for "any two nodes that
    // agree on membership will route to the same set."
    let m = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"]);
    let a = owners_for("sha256:abc", &m, 3);
    let b = owners_for("sha256:abc", &m, 3);
    assert_eq!(a, b);
    assert_eq!(a.len(), 3);
}

#[test]
fn hrw_returns_at_most_k() {
    // 5 members, ask for 3 → exactly 3. Ask for more than we have →
    // return everything live (caller decides what to do with the
    // smaller fan-out).
    let m = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3"]);
    assert_eq!(owners_for("x", &m, 3).len(), 3);
    assert_eq!(owners_for("x", &m, 10).len(), 3);
}

#[test]
fn hrw_k_zero_returns_empty() {
    let m = membership_of(&["10.0.0.1"]);
    assert!(owners_for("x", &m, 0).is_empty());
}

#[test]
fn hrw_skips_dead_members() {
    // HRW must only consider Alive/Suspect members. A node marked
    // Dead never wins a slot — otherwise we'd advertise to a
    // tracker we know isn't there.
    let mut m = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3"]);

    // Pick up the dead member's identity *before* we mutate, so the
    // mut-borrow on `m` doesn't overlap the immutable iterator.
    let dead_target: (NodeId, MemberInfo) = {
        let (id, info) = m
            .iter()
            .find(|(_, i)| i.addr == ip("10.0.0.2"))
            .expect("seeded member is present");
        (id.clone(), info.clone())
    };
    let (id, mut new_info) = dead_target;
    new_info.state = MemberState::Dead;
    m.upsert(id, new_info);

    let owners = owners_for("x", &m, 3);
    assert_eq!(owners.len(), 2, "Dead member must not occupy a slot");
    assert!(!owners.iter().any(|n| n.as_str() == "10.0.0.2"));
}

#[test]
fn count_by_state_buckets_all_three() {
    // Three members, transition them to Alive / Suspect / Dead one
    // each, confirm count_by_state buckets them correctly. This is
    // the input the gossip tick feeds to set_mesh_gauges, so the
    // gauge values an operator sees on /metrics rely on it.
    let mut m = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3"]);

    let mutate = |m: &mut Membership, addr: &str, st: MemberState| {
        let (id, info) = m
            .iter()
            .find(|(_, i)| i.addr == ip(addr))
            .map(|(i, info)| (i.clone(), info.clone()))
            .expect("seeded");
        let mut new_info = info;
        new_info.state = st;
        m.upsert(id, new_info);
    };
    mutate(&mut m, "10.0.0.1", MemberState::Alive);
    mutate(&mut m, "10.0.0.2", MemberState::Suspect);
    mutate(&mut m, "10.0.0.3", MemberState::Dead);

    assert_eq!(m.count_by_state(), (1, 1, 1));
}

#[test]
fn mark_stale_dead_excludes_self() {
    // Self never gets bumped via gossip (the loop only bumps the
    // target it just synced with, and pick_random_peer filters
    // self). So sweeping self for staleness would Dead-mark us
    // 15s into the process — and the spoofed "I'm dead" entry
    // would then propagate outward. Excluding self is the fix.
    let me = self_nid();
    let mut m = Membership::new();
    // Self row, last_seen far in the past — would be evicted if
    // the sweep didn't exclude self.
    m.upsert(
        me.clone(),
        MemberInfo {
            addr: ip("10.0.0.1"),
            port: 9881,
            incarnation: 100,
            state: MemberState::Alive,
            last_seen: SystemTime::now() - Duration::from_secs(60),
        },
    );
    // Peer row, equally stale — should be evicted.
    m.upsert(
        nid("10.0.0.2"),
        MemberInfo {
            addr: ip("10.0.0.2"),
            port: 9881,
            incarnation: 1,
            state: MemberState::Alive,
            last_seen: SystemTime::now() - Duration::from_secs(60),
        },
    );

    let evicted = m.mark_stale_dead(&me, Duration::from_secs(15));
    assert_eq!(evicted, 1, "exactly the peer (not self) is marked Dead");
    assert_eq!(m.get(&me).unwrap().state, MemberState::Alive);
    assert_eq!(m.get(&nid("10.0.0.2")).unwrap().state, MemberState::Dead);
}

// ----- supervisor backoff ------------------------------------------

#[test]
fn supervisor_backoff_doubles_then_caps() {
    // Verifies the supervisor doesn't busy-loop on a flapping panic
    // (initial 1s → 2 → 4 → ... → cap), and that the cap is at
    // most 30s so we recover quickly when the fault clears.
    let b1 = Duration::from_secs(1);
    let b2 = next_restart_backoff(b1);
    let b3 = next_restart_backoff(b2);
    let b4 = next_restart_backoff(b3);
    assert_eq!(b2, Duration::from_secs(2));
    assert_eq!(b3, Duration::from_secs(4));
    assert_eq!(b4, Duration::from_secs(8));
    // Eventually caps. Iterate until fixed point.
    let mut b = b4;
    for _ in 0..16 {
        b = next_restart_backoff(b);
    }
    assert_eq!(b, Duration::from_secs(30));
    // saturating_mul guards against overflow at the cap.
    assert_eq!(next_restart_backoff(b), Duration::from_secs(30));
}

#[test]
fn hrw_distribution_roughly_uniform() {
    // Across many chain_ids, each member should appear in roughly
    // 3*N_chains/N_members slots. Sloppy bound: every member
    // should win at least 1 slot across 1000 chains with 5 members,
    // k=3. (If HRW were broken — e.g. always picking the first
    // member — only some members would have non-zero counts.)
    let m = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"]);
    let mut counts = std::collections::HashMap::<NodeId, usize>::new();
    for i in 0..1000 {
        for n in owners_for(&format!("sha256:{}", i), &m, 3) {
            *counts.entry(n).or_default() += 1;
        }
    }
    assert_eq!(counts.len(), 5, "every member should appear somewhere");
    // Each member's share of 3000 total slots should be 600 ± significant.
    // Generous bound: 300–1200, which gives lots of room for the
    // siphash-1-3 finite-sample noise but still catches a broken impl.
    for (id, c) in &counts {
        assert!(
            (300..=1200).contains(c),
            "{} got {} slots, expected ~600",
            id,
            c
        );
    }
}

#[test]
fn hrw_shifts_kn_chains_on_membership_change() {
    // The whole point of HRW: adding or removing one node moves
    // ~k/N of chains' owner-sets. We don't want every chain's
    // routing to scramble. Sample 1000 chain_ids, count how many
    // owner-sets differ after adding a member; should be roughly
    // k/N ≈ 0.6 for k=3, N=5 → 600/1000. Allow generous slack.
    let m_before = membership_of(&["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5"]);
    let mut m_after = m_before.clone();
    m_after.upsert(nid("10.0.0.6"), MemberInfo::alive(ip("10.0.0.6"), 9880, 6));

    let mut differs = 0usize;
    for i in 0..1000 {
        let chain = format!("sha256:{}", i);
        let a = owners_for(&chain, &m_before, 3);
        let b = owners_for(&chain, &m_after, 3);
        if a != b {
            differs += 1;
        }
    }
    // Expected ~500; bound at 200–700 to absorb sampling noise.
    assert!(
        (200..=700).contains(&differs),
        "{} of 1000 chains shifted, expected ~500",
        differs
    );
}

// ----- Advertisements TTL --------------------------------------------

fn adv(s: &str, port: u16) -> Advertiser {
    Advertiser { addr: ip(s), port }
}

#[test]
fn ads_put_and_read_live() {
    let mut a = Advertisements::new();
    a.put(
        "sha256:abc",
        adv("10.0.0.2", 9880),
        AdvertisementState::Live,
        Duration::from_secs(30),
    );
    a.put(
        "sha256:abc",
        adv("10.0.0.3", 9880),
        AdvertisementState::Live,
        Duration::from_secs(30),
    );
    let v = a.live_advertisers("sha256:abc");
    assert_eq!(v.len(), 2);
}

#[test]
fn ads_refresh_does_not_duplicate() {
    // Same advertiser issuing repeat Advertise calls should
    // produce a single entry whose expiry slides forward, not a
    // growing pile.
    let mut a = Advertisements::new();
    for _ in 0..5 {
        a.put(
            "c",
            adv("10.0.0.2", 9880),
            AdvertisementState::Live,
            Duration::from_secs(30),
        );
    }
    assert_eq!(a.live_advertisers("c").len(), 1);
}

#[test]
fn ads_expired_entries_self_clean_on_read() {
    // Sub-microsecond TTL so the entry is expired by the time
    // we read it.
    let mut a = Advertisements::new();
    a.put(
        "c",
        adv("10.0.0.2", 9880),
        AdvertisementState::Live,
        Duration::from_nanos(1),
    );
    std::thread::sleep(Duration::from_millis(2));
    assert!(a.live_advertisers("c").is_empty());
    // After read, the chain key itself is gone — we shouldn't
    // accumulate empty inner maps.
    assert_eq!(a.chain_count(), 0);
}

#[test]
fn ads_gc_removes_expired() {
    let mut a = Advertisements::new();
    a.put(
        "c1",
        adv("10.0.0.2", 9880),
        AdvertisementState::Live,
        Duration::from_nanos(1),
    );
    a.put(
        "c2",
        adv("10.0.0.3", 9880),
        AdvertisementState::Live,
        Duration::from_secs(60),
    );
    std::thread::sleep(Duration::from_millis(2));

    let (entries, chains) = a.gc_expired();
    assert_eq!(entries, 1, "swept the expired c1 entry");
    assert_eq!(chains, 1, "c1 chain key removed");

    // c2 survives.
    assert_eq!(a.live_advertisers("c2").len(), 1);
}

#[test]
fn ads_live_and_pending_are_separate_buckets() {
    // The stampede-prevention design hinges on Lookup distinguishing
    // "peers that have the chain ready to serve" (Live) from "peers
    // that are mid-fetch" (Pending). Both states are stored in the
    // same table; live_advertisers / pending_advertisers must
    // partition cleanly.
    let mut a = Advertisements::new();
    a.put(
        "sha256:c",
        adv("10.0.0.2", 9880),
        AdvertisementState::Live,
        Duration::from_secs(30),
    );
    a.put(
        "sha256:c",
        adv("10.0.0.3", 9880),
        AdvertisementState::Pending,
        Duration::from_secs(30),
    );
    a.put(
        "sha256:c",
        adv("10.0.0.4", 9880),
        AdvertisementState::Live,
        Duration::from_secs(30),
    );

    let live: std::collections::HashSet<_> = a.live_advertisers("sha256:c").into_iter().collect();
    let pending: std::collections::HashSet<_> =
        a.pending_advertisers("sha256:c").into_iter().collect();

    assert_eq!(live.len(), 2);
    assert!(live.contains(&adv("10.0.0.2", 9880)));
    assert!(live.contains(&adv("10.0.0.4", 9880)));
    assert_eq!(pending.len(), 1);
    assert!(pending.contains(&adv("10.0.0.3", 9880)));
}

#[test]
fn ads_live_does_not_downgrade_to_pending_from_same_advertiser() {
    // Heartbeat race fix: once an advertiser's entry is Live, a
    // subsequent Pending put from the SAME advertiser must not
    // downgrade it. Real scenario: puller's heartbeat task has a
    // Pending RPC in flight while BG-builder's register_chains
    // also sends a Live RPC. If the Pending one arrives second
    // (heartbeat-fired-just-before-erofs-built), the tracker should
    // KEEP Live, not flip back to Pending.
    let mut a = Advertisements::new();
    let adv1 = adv("10.0.0.2", 9880);

    // First: promote to Live (the register_chains write).
    a.put(
        "sha256:c",
        adv1,
        AdvertisementState::Live,
        Duration::from_secs(45),
    );
    assert_eq!(a.live_advertisers("sha256:c").len(), 1);

    // Then a stale Pending arrives from the same advertiser.
    a.put(
        "sha256:c",
        adv1,
        AdvertisementState::Pending,
        Duration::from_secs(90),
    );

    // Live must remain; Pending must NOT appear for this advertiser.
    assert_eq!(a.live_advertisers("sha256:c").len(), 1);
    assert_eq!(a.pending_advertisers("sha256:c").len(), 0);
}

#[test]
fn ads_pending_promotes_to_live_on_repeat_put() {
    // When the puller commits successfully and re-advertises as
    // Live (same advertiser), the existing Pending entry must be
    // replaced — not duplicated. Lookup should see one Live entry
    // and zero Pending.
    let mut a = Advertisements::new();
    a.put(
        "sha256:c",
        adv("10.0.0.2", 9880),
        AdvertisementState::Pending,
        Duration::from_secs(30),
    );
    assert_eq!(a.pending_advertisers("sha256:c").len(), 1);
    assert_eq!(a.live_advertisers("sha256:c").len(), 0);

    a.put(
        "sha256:c",
        adv("10.0.0.2", 9880),
        AdvertisementState::Live,
        Duration::from_secs(30),
    );
    assert_eq!(a.pending_advertisers("sha256:c").len(), 0);
    assert_eq!(a.live_advertisers("sha256:c").len(), 1);
}

#[test]
fn ads_unknown_chain_returns_empty() {
    let mut a = Advertisements::new();
    assert!(a.live_advertisers("never-advertised").is_empty());
}

// ----- gossip::merge_member -----------------------------------------
//
// The cluster's convergence rests on these four rules; getting any
// one of them wrong leads to "states never agree" or "dead nodes
// keep coming back."

use super::gossip::merge_member;
use super::proto::{MemberEntry, MemberState as ProtoState};
use std::time::SystemTime;

fn mk_proto_entry(
    node_id: &str,
    addr: &str,
    port: u16,
    incarnation: u64,
    state: ProtoState,
    last_seen_ms_ago: u64,
) -> MemberEntry {
    MemberEntry {
        node_id: node_id.to_string(),
        addr: addr.to_string(),
        port: port as u32,
        incarnation,
        state: state as i32,
        last_seen_ms_ago,
    }
}

// All merge tests use this fixed sentinel as the "receiver" node id.
// merge_member's rule-1 self-check rejects any incoming entry that
// matches this — so test fixtures must avoid colliding with it.
fn self_nid() -> NodeId {
    nid("test-self")
}

#[test]
fn merge_rule2_unknown_inserts() {
    // First time we hear about a node — straightforward insert.
    let mut m = Membership::new();
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 42, ProtoState::Alive, 0),
    );
    let info = m.get(&nid("10.0.0.7")).expect("inserted");
    assert_eq!(info.incarnation, 42);
    assert_eq!(info.state, MemberState::Alive);
}

#[test]
fn merge_rule3_higher_incarnation_wins() {
    // Local thinks the node is Dead at incarnation=10. Peer reports
    // the node back at incarnation=11 (clean restart bumped it).
    // Higher incarnation wins outright — we adopt Alive at i=11,
    // overwriting our "you're dead" claim.
    let mut m = membership_of(&["10.0.0.1"]);
    m.upsert(
        nid("10.0.0.7"),
        MemberInfo {
            addr: ip("10.0.0.7"),
            port: 9881,
            incarnation: 10,
            state: MemberState::Dead,
            last_seen: SystemTime::now() - Duration::from_secs(60),
        },
    );

    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 11, ProtoState::Alive, 100),
    );

    let info = m.get(&nid("10.0.0.7")).unwrap();
    assert_eq!(info.incarnation, 11, "higher incarnation must win");
    assert_eq!(info.state, MemberState::Alive);
}

#[test]
fn merge_rule3_lower_incarnation_loses() {
    // Local has i=11. Peer reports an older i=10 (peer is stale).
    // Our record must NOT regress.
    let mut m = Membership::new();
    let original = MemberInfo {
        addr: ip("10.0.0.7"),
        port: 9881,
        incarnation: 11,
        state: MemberState::Alive,
        last_seen: SystemTime::now(),
    };
    m.upsert(nid("10.0.0.7"), original);

    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 10, ProtoState::Dead, 100),
    );

    let info = m.get(&nid("10.0.0.7")).unwrap();
    assert_eq!(info.incarnation, 11, "older incarnation cannot win");
    assert_eq!(info.state, MemberState::Alive);
}

#[test]
fn merge_rule4_same_incarnation_newer_last_seen_wins() {
    // Both at incarnation=5. Our record was last_seen 60s ago and
    // is in Suspect state. Peer just saw the node 100ms ago and
    // reports Alive. Peer is more current → we adopt their view.
    let mut m = Membership::new();
    m.upsert(
        nid("10.0.0.7"),
        MemberInfo {
            addr: ip("10.0.0.7"),
            port: 9881,
            incarnation: 5,
            state: MemberState::Suspect,
            last_seen: SystemTime::now() - Duration::from_secs(60),
        },
    );

    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 5, ProtoState::Alive, 100),
    );

    let info = m.get(&nid("10.0.0.7")).unwrap();
    assert_eq!(info.state, MemberState::Alive, "newer last_seen wins");
}

#[test]
fn merge_rule4_same_incarnation_older_last_seen_loses() {
    // Inverse of the above. Peer's last_seen is older than ours
    // — they're behind, our view stands.
    let mut m = Membership::new();
    let now = SystemTime::now();
    m.upsert(
        nid("10.0.0.7"),
        MemberInfo {
            addr: ip("10.0.0.7"),
            port: 9881,
            incarnation: 5,
            state: MemberState::Alive,
            last_seen: now - Duration::from_millis(100),
        },
    );

    // Peer says last_seen_ms_ago=60000 → 60s old; ours is 100ms.
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 5, ProtoState::Dead, 60_000),
    );

    let info = m.get(&nid("10.0.0.7")).unwrap();
    assert_eq!(
        info.state,
        MemberState::Alive,
        "older peer view must not overwrite fresher local view"
    );
}

#[test]
fn merge_rejects_garbage_addr() {
    let mut m = Membership::new();
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("node-x", "not-an-ip", 9881, 1, ProtoState::Alive, 0),
    );
    assert!(m.is_empty(), "garbage addr must be silently dropped");
}

#[test]
fn merge_rejects_oversized_port() {
    // proto port is u32 but our MemberInfo port is u16. Anything
    // above 65535 must be dropped.
    let mut m = Membership::new();
    merge_member(
        &mut m,
        &self_nid(),
        MemberEntry {
            node_id: "node-x".to_string(),
            addr: "10.0.0.7".to_string(),
            port: 70_000,
            incarnation: 1,
            state: ProtoState::Alive as i32,
            last_seen_ms_ago: 0,
        },
    );
    assert!(m.is_empty(), "out-of-range port must be silently dropped");
}

#[test]
fn merge_convergence_two_views_meet_in_middle() {
    // Realistic shape: node A knows {A=alive, B=alive}; node B knows
    // {B=alive, C=alive}. After a Sync from B to A's merge, A should
    // know all three.
    let mut a_view = Membership::new();
    a_view.upsert(nid("10.0.0.1"), MemberInfo::alive(ip("10.0.0.1"), 9881, 1));
    a_view.upsert(nid("10.0.0.2"), MemberInfo::alive(ip("10.0.0.2"), 9881, 2));

    let b_payload = vec![
        mk_proto_entry("10.0.0.2", "10.0.0.2", 9881, 2, ProtoState::Alive, 50),
        mk_proto_entry("10.0.0.3", "10.0.0.3", 9881, 3, ProtoState::Alive, 50),
    ];
    for entry in b_payload {
        merge_member(&mut a_view, &self_nid(), entry);
    }
    assert_eq!(a_view.len(), 3, "A learns about C");
    assert!(a_view.get(&nid("10.0.0.3")).is_some());
}

#[test]
fn merge_rejects_self_impersonation() {
    // Rule 1: a peer sends a MemberEntry whose node_id matches our
    // own SelfIdentity. Without this guard, a misbehaving or
    // malicious peer could declare us Dead and HRW would route
    // around us. Our local self row must remain untouched.
    let mut m = Membership::new();
    let me = self_nid();
    // Seed our SelfIdentity row (matches what MeshState::new does
    // in production).
    m.upsert(me.clone(), MemberInfo::alive(ip("10.0.0.1"), 9881, 100));
    let local_before = m.get(&me).cloned().unwrap();

    // Peer sends an entry claiming WE are at incarnation 999 (way
    // higher than ours), Dead, on a different addr. Even though
    // incarnation outranks ours under rule 3, rule 1 wins and
    // nothing changes.
    merge_member(
        &mut m,
        &me,
        mk_proto_entry(me.as_str(), "10.0.0.99", 9999, 999, ProtoState::Dead, 0),
    );

    let local_after = m.get(&me).expect("self row still present");
    assert_eq!(local_after.incarnation, local_before.incarnation);
    assert_eq!(local_after.addr, local_before.addr);
    assert_eq!(local_after.state, MemberState::Alive);
    assert_eq!(m.len(), 1, "no new row should be created either");
}

#[tokio::test]
async fn lookup_returns_live_and_pending_separately() {
    // The server's Lookup handler must populate both `peers` (Live)
    // and `pending_peers` from the same Advertisements table. A
    // fetcher uses the first list to choose a fetch destination and
    // the second to decide whether to wait.
    use super::proto::containersnap_mesh_server::ContainersnapMesh;
    use super::proto::{AdvertiseReq, AdvertisementState as ProtoAdState, LookupReq, PeerInfo};
    use super::server::MeshServer;
    use super::state::{MeshState, SelfIdentity};

    let me = SelfIdentity::new(ip("10.0.0.1"), 9881, 9880);
    let state = MeshState::new(me);
    let server = MeshServer::new(state);

    // One Live, one Pending — different advertisers on the same chain.
    for (addr, st) in [
        ("10.0.0.2", ProtoAdState::Live),
        ("10.0.0.3", ProtoAdState::Pending),
    ] {
        server
            .advertise(tonic::Request::new(AdvertiseReq {
                chain_id: "sha256:c".to_string(),
                advertiser: Some(PeerInfo {
                    addr: addr.to_string(),
                    port: 9880,
                    load: 0,
                }),
                ttl_ms: 30_000,
                state: st as i32,
            }))
            .await
            .expect("Advertise should accept both Live and Pending");
    }

    let resp = server
        .lookup(tonic::Request::new(LookupReq {
            chain_id: "sha256:c".to_string(),
        }))
        .await
        .expect("Lookup should succeed")
        .into_inner();

    assert_eq!(resp.peers.len(), 1, "exactly the Live advertiser");
    assert_eq!(resp.peers[0].addr, "10.0.0.2");
    assert_eq!(
        resp.pending_peers.len(),
        1,
        "exactly the Pending advertiser"
    );
    assert_eq!(resp.pending_peers[0].addr, "10.0.0.3");
}

#[tokio::test]
async fn sync_handler_rejects_oversized_member_list() {
    // The handler enforces MAX_SYNC_MEMBERS at the application layer
    // (defense in depth — tonic's max_decoding_message_size is the
    // wire-level cap). Build a SyncReq with one entry over the cap
    // and confirm we get RESOURCE_EXHAUSTED back instead of
    // ingesting any of it.
    use super::proto::containersnap_mesh_server::ContainersnapMesh;
    use super::proto::{MemberState as ProtoState, SyncReq};
    use super::server::{MeshServer, MAX_SYNC_MEMBERS};
    use super::state::{MeshState, SelfIdentity};

    let me = SelfIdentity::new(ip("10.0.0.1"), 9881, 9880);
    let state = MeshState::new(me);
    let server = MeshServer::new(state.clone());

    let overflow = MAX_SYNC_MEMBERS + 1;
    let req = SyncReq {
        members: (0..overflow)
            .map(|i| {
                mk_proto_entry(
                    &format!("10.0.{}.{}", (i / 256) % 256, i % 256),
                    &format!("10.0.{}.{}", (i / 256) % 256, i % 256),
                    9881,
                    1,
                    ProtoState::Alive,
                    0,
                )
            })
            .collect(),
        epoch: 0,
    };

    let resp = server.sync(tonic::Request::new(req)).await;
    let err = resp.expect_err("oversized Sync must be rejected");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted, "got {:?}", err);

    // None of the entries should have landed in the table.
    let m = state.members.read().unwrap();
    assert_eq!(
        m.len(),
        1,
        "only self should remain — oversized Sync was rejected before merging"
    );
}

// ----- 3-node in-process integration test ---------------------------
//
// Stand up three full MeshState + tonic-server tasks on 127.0.0.1
// ephemeral ports, cross-seed them as if they'd just been started
// by the install script, drive gossip to convergence, and verify
// that an Advertise on one node is findable via a Lookup from
// another. This exercises the actual gRPC wire format, the
// ServerImpl handlers, the gossip merge path, and MeshDiscovery's
// HRW-driven fan-out — none of which the pure data-structure
// tests above cover.
//
// Test is async (uses tokio) and dials real TCP, so it's marked
// #[tokio::test]. To keep it deterministic we drive `gossip_tick`
// explicitly rather than waiting on the 1s background timer.

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use super::proto::containersnap_mesh_server::ContainersnapMeshServer;
use super::state::{MeshState, SelfIdentity};
use super::{gossip, MeshDiscovery, MeshServer};
use crate::discovery::Discovery;

/// Bind a tonic Server on 127.0.0.1:0 (kernel picks port) and
/// spawn it. Returns the actual port the kernel chose so the
/// caller can dial. Run-until-cancel via tokio's runtime shutdown.
async fn spawn_mesh_node(state: MeshState, bind_addr: &str) -> u16 {
    // Bind explicitly so we can read the picked port. tonic's
    // serve(SocketAddr) doesn't expose the bound port back.
    let listener = TcpListener::bind(format!("{}:0", bind_addr))
        .await
        .expect("bind ephemeral");
    let port = listener.local_addr().expect("local_addr").port();

    let server = MeshServer::new(state);
    let svc = ContainersnapMeshServer::new(server);
    tokio::spawn(async move {
        Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .ok();
    });
    // Tiny delay so the listener starts accepting before the test
    // tries to dial it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    port
}

#[tokio::test]
async fn three_node_mesh_register_and_find() {
    // Each node binds a distinct loopback alias (127.0.0.{1,2,3}).
    // Linux loops back all of 127/8, so three "nodes" can exist on
    // a single dev box without colliding. We need distinct addrs
    // (not just distinct ports) because find_peers' self-filter
    // is addr-based — which is correct in production (one
    // containersnapd per host IP) but conflates loopback-shared
    // processes if we'd reused 127.0.0.1 three times.
    let addrs = [ip("127.0.0.1"), ip("127.0.0.2"), ip("127.0.0.3")];
    let states: Vec<MeshState> = addrs
        .iter()
        .enumerate()
        .map(|(i, &a)| {
            // mesh_port is patched below once we know the
            // kernel-picked port. http_port stays distinct per
            // node so the self-filter (addr-based) and load
            // assignment work as in production.
            MeshState::new(SelfIdentity::new(a, 0, 19880 + i as u16))
        })
        .collect();

    // Spawn each server bound to its loopback alias on an
    // ephemeral port.
    let mut ports = Vec::with_capacity(3);
    for (i, state) in states.iter().enumerate() {
        let port = spawn_mesh_node(state.clone(), &addrs[i].to_string()).await;
        ports.push(port);
    }

    // Patch each membership table to reflect the *actual* picked
    // ports. The self-row was inserted by MeshState::new with
    // mesh_port=0; replace it. And cross-seed each node with the
    // other two's (addr, mesh-port).
    for (i, state) in states.iter().enumerate() {
        let mut g = state.members.write().unwrap();
        // Replace stale self-row.
        let self_id = super::membership::NodeId::from_addr(addrs[i]);
        g.upsert(self_id, MemberInfo::alive(addrs[i], ports[i], 1));
        // Seed the other two.
        for (j, &other_addr) in addrs.iter().enumerate() {
            if i == j {
                continue;
            }
            let id = super::membership::NodeId::from_addr(other_addr);
            g.upsert(id, MemberInfo::alive(other_addr, ports[j], 1));
        }
    }

    // Drive a few gossip ticks for full convergence. With three
    // nodes ≥3 ticks always converges; 4 leaves slack.
    for _ in 0..4 {
        for state in &states {
            let _ = gossip::gossip_tick(state).await;
        }
    }
    for state in &states {
        let n = state.members.read().unwrap().len();
        assert!(n >= 3, "node sees {} members, expected ≥3", n);
    }

    // Register a chain from node 0. HRW with cluster size 3 and
    // k=3 means all three nodes are trackers — so any of the
    // others can answer the Lookup.
    let disc0: Arc<dyn Discovery> = Arc::new(MeshDiscovery::new(states[0].clone()));
    disc0
        .register_chain("sha256:bench")
        .await
        .expect("register_chain");

    // The Advertise fan-out spawns parallel tasks; give them a
    // moment to land.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Lookup from node 1. Must see node 0 (the only real
    // advertiser; the addr-based self-filter excludes node 1
    // itself if it somehow re-advertised).
    let disc1: Arc<dyn Discovery> = Arc::new(MeshDiscovery::new(states[1].clone()));
    let peers = disc1.find_peers("sha256:bench").await.expect("find_peers");
    assert!(
        !peers.is_empty(),
        "find_peers must return at least one peer (node 0)"
    );
    assert!(
        peers.iter().all(|p| p.addr != addrs[1]),
        "find_peers must not include self (addr-based filter)"
    );
    // The advertiser is node 0 — confirm we got the right peer.
    assert!(
        peers.iter().any(|p| p.addr == addrs[0]),
        "expected node 0 as an advertiser; got {:?}",
        peers.iter().map(|p| p.addr).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn three_node_mesh_designated_puller_is_unique_per_chain() {
    // The cold-start stampede fix depends on every node agreeing,
    // for a given chain, on EXACTLY one designated puller. HRW with
    // k=1 over the same membership view is deterministic, so all
    // three nodes should compute the same node_id as the puller.
    let addrs = [ip("127.0.0.1"), ip("127.0.0.2"), ip("127.0.0.3")];
    let states: Vec<MeshState> = addrs
        .iter()
        .enumerate()
        .map(|(i, &a)| MeshState::new(SelfIdentity::new(a, 0, 19880 + i as u16)))
        .collect();

    let mut ports = Vec::with_capacity(3);
    for (i, state) in states.iter().enumerate() {
        let port = spawn_mesh_node(state.clone(), &addrs[i].to_string()).await;
        ports.push(port);
    }
    for (i, state) in states.iter().enumerate() {
        let mut g = state.members.write().unwrap();
        let self_id = super::membership::NodeId::from_addr(addrs[i]);
        g.upsert(self_id, MemberInfo::alive(addrs[i], ports[i], 1));
        for (j, &other_addr) in addrs.iter().enumerate() {
            if i == j {
                continue;
            }
            let id = super::membership::NodeId::from_addr(other_addr);
            g.upsert(id, MemberInfo::alive(other_addr, ports[j], 1));
        }
    }
    for _ in 0..4 {
        for state in &states {
            let _ = gossip::gossip_tick(state).await;
        }
    }

    // Pick a chain and ask each node "am I the puller?". Exactly
    // one must say yes.
    let discs: Vec<Arc<dyn Discovery>> = states
        .iter()
        .map(|s| Arc::new(MeshDiscovery::new(s.clone())) as Arc<dyn Discovery>)
        .collect();

    // Each node calls am_i_designated_puller with the OTHER nodes as
    // the candidate Pending-claimant set. This mirrors what the
    // snapshotter does after the settle period: every attempting node
    // has claimed Pending, every other attempting node shows up via
    // find_pending_peers (which filters self). HRW over (self ∪ others)
    // = same answer on every node. Exactly one wins.
    use crate::discovery::PeerInfo;
    let pinfo_for = |idx: usize| PeerInfo {
        addr: addrs[idx],
        port: 19880 + idx as u16,
        load: 0,
    };
    let mut yes_count = 0usize;
    for i in 0..discs.len() {
        let others: Vec<PeerInfo> = (0..discs.len())
            .filter(|&j| j != i)
            .map(pinfo_for)
            .collect();
        let yes = discs[i]
            .am_i_designated_puller("sha256:contended", &others)
            .await
            .expect("am_i_designated_puller");
        if yes {
            yes_count += 1;
        }
        println!("  node {} ({}): am_puller={}", i, addrs[i], yes);
    }
    assert_eq!(
        yes_count, 1,
        "exactly one node must be the HRW-designated puller among the claimant set"
    );

    // Determinism check: same answer on every call.
    let others: Vec<PeerInfo> = vec![pinfo_for(1), pinfo_for(2)];
    let first = discs[0]
        .am_i_designated_puller("sha256:contended", &others)
        .await
        .unwrap();
    for _ in 0..5 {
        assert_eq!(
            discs[0]
                .am_i_designated_puller("sha256:contended", &others)
                .await
                .unwrap(),
            first
        );
    }
}

#[tokio::test]
async fn three_node_mesh_pending_advertisement_visible_to_waiter() {
    // The pending-advertisement primitive end-to-end: node 0 calls
    // advertise_pending(); node 1's find_pending_peers() must see it,
    // while find_peers() (Live only) returns empty. After node 0
    // promotes to Live via register_chain(), the roles swap.
    let addrs = [ip("127.0.0.1"), ip("127.0.0.2"), ip("127.0.0.3")];
    let states: Vec<MeshState> = addrs
        .iter()
        .enumerate()
        .map(|(i, &a)| MeshState::new(SelfIdentity::new(a, 0, 19880 + i as u16)))
        .collect();

    let mut ports = Vec::with_capacity(3);
    for (i, state) in states.iter().enumerate() {
        let port = spawn_mesh_node(state.clone(), &addrs[i].to_string()).await;
        ports.push(port);
    }

    for (i, state) in states.iter().enumerate() {
        let mut g = state.members.write().unwrap();
        let self_id = super::membership::NodeId::from_addr(addrs[i]);
        g.upsert(self_id, MemberInfo::alive(addrs[i], ports[i], 1));
        for (j, &other_addr) in addrs.iter().enumerate() {
            if i == j {
                continue;
            }
            let id = super::membership::NodeId::from_addr(other_addr);
            g.upsert(id, MemberInfo::alive(other_addr, ports[j], 1));
        }
    }

    for _ in 0..4 {
        for state in &states {
            let _ = gossip::gossip_tick(state).await;
        }
    }

    let disc0: Arc<dyn Discovery> = Arc::new(MeshDiscovery::new(states[0].clone()));
    let disc1: Arc<dyn Discovery> = Arc::new(MeshDiscovery::new(states[1].clone()));

    // Node 0 declares intent to fetch the chain.
    disc0
        .advertise_pending("sha256:contended")
        .await
        .expect("advertise_pending");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Node 1's view: pending sees node 0; live sees no one.
    let live = disc1
        .find_peers("sha256:contended")
        .await
        .expect("find_peers");
    let pending = disc1
        .find_pending_peers("sha256:contended")
        .await
        .expect("find_pending_peers");
    assert!(
        live.is_empty(),
        "no Live advertisers yet; got {:?}",
        live.iter().map(|p| p.addr).collect::<Vec<_>>()
    );
    assert!(
        pending.iter().any(|p| p.addr == addrs[0]),
        "node 0 must appear as Pending; got {:?}",
        pending.iter().map(|p| p.addr).collect::<Vec<_>>()
    );

    // Node 0's "Commit succeeded" → promote to Live.
    disc0
        .register_chain("sha256:contended")
        .await
        .expect("register_chain");
    tokio::time::sleep(Duration::from_millis(150)).await;

    let live = disc1
        .find_peers("sha256:contended")
        .await
        .expect("find_peers");
    let pending = disc1
        .find_pending_peers("sha256:contended")
        .await
        .expect("find_pending_peers");
    assert!(
        live.iter().any(|p| p.addr == addrs[0]),
        "node 0 must now appear as Live; got {:?}",
        live.iter().map(|p| p.addr).collect::<Vec<_>>()
    );
    assert!(
        pending.is_empty(),
        "Pending must be cleared after promote-to-Live; got {:?}",
        pending.iter().map(|p| p.addr).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn register_chains_is_not_serialised_behind_a_slow_tracker() {
    // A tracker that accepts connections and never answers: every RPC to
    // it runs to RPC_TIMEOUT. Registered one chain at a time, 40 chains
    // took at least 80 s, longer than ADVERTISEMENT_TTL, so a node's
    // advertisements expired between refreshes.
    use super::discovery::MeshDiscovery;
    use super::state::{MeshState, SelfIdentity};
    use crate::discovery::Discovery;

    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = silent.accept().await {
            held.push(sock);
        }
    });

    let me = ip("127.0.0.1");
    let state = MeshState::new(SelfIdentity::new(me, port, 19990));
    {
        let mut g = state.members.write().unwrap();
        g.upsert(NodeId::from_addr(me), MemberInfo::alive(me, port, 1));
        let other = ip("127.0.0.2");
        g.upsert(
            NodeId::from_addr(other),
            MemberInfo::alive(ip("127.0.0.1"), port, 1),
        );
    }
    let disc = MeshDiscovery::new(state);
    let chains: Vec<String> = (0..40).map(|i| format!("sha256:{i:064}")).collect();

    let start = std::time::Instant::now();
    disc.register_chains(&chains).await.unwrap();
    let took = start.elapsed();
    assert!(
        took < Duration::from_secs(15),
        "40 chains took {took:?} against one silent tracker"
    );
}

fn dead_member(addr: &str, seen_ago: Duration) -> MemberInfo {
    MemberInfo {
        addr: ip(addr),
        port: 9881,
        incarnation: 1,
        state: MemberState::Dead,
        last_seen: std::time::SystemTime::now() - seen_ago,
    }
}

#[test]
fn evict_dead_removes_only_long_dead_members() {
    let mut m = membership_of(&["10.0.0.1", "10.0.0.2"]);
    m.upsert(
        nid("10.0.0.3"),
        dead_member("10.0.0.3", Duration::from_secs(700)),
    );
    m.upsert(
        nid("10.0.0.4"),
        dead_member("10.0.0.4", Duration::from_secs(30)),
    );
    let removed = m.evict_dead(&nid("10.0.0.1"), Duration::from_secs(600));
    assert_eq!(removed, 1);
    assert!(m.get(&nid("10.0.0.3")).is_none(), "long-dead member stays");
    assert!(
        m.get(&nid("10.0.0.4")).is_some(),
        "recently dead member removed"
    );
    assert!(m.get(&nid("10.0.0.2")).is_some(), "alive member removed");
}

#[test]
fn evict_dead_never_removes_self() {
    let mut m = Membership::new();
    m.upsert(
        nid("10.0.0.1"),
        dead_member("10.0.0.1", Duration::from_secs(3600)),
    );
    assert_eq!(m.evict_dead(&nid("10.0.0.1"), Duration::from_secs(600)), 0);
    assert!(m.get(&nid("10.0.0.1")).is_some());
}

#[test]
fn mark_stale_dead_refreshes_our_own_row() {
    // Our row is our heartbeat in every Sync: it must not age.
    let mut m = Membership::new();
    let mut me = MemberInfo::alive(ip("10.0.0.1"), 9881, 1);
    me.last_seen = std::time::SystemTime::now() - Duration::from_secs(3600);
    m.upsert(nid("10.0.0.1"), me);
    m.mark_stale_dead(&nid("10.0.0.1"), Duration::from_secs(15));
    let age = std::time::SystemTime::now()
        .duration_since(m.get(&nid("10.0.0.1")).unwrap().last_seen)
        .unwrap();
    assert!(age < Duration::from_secs(1), "own row is {age:?} old");
}

#[test]
fn merge_does_not_resurrect_a_stale_or_dead_unknown_member() {
    let mut m = Membership::new();
    // The sender last saw it 20 s ago: past the 15 s Dead threshold.
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.7", "10.0.0.7", 9881, 1, ProtoState::Alive, 20_000),
    );
    // The sender holds it Dead.
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.8", "10.0.0.8", 9881, 1, ProtoState::Dead, 0),
    );
    // Fresh and alive: inserted.
    merge_member(
        &mut m,
        &self_nid(),
        mk_proto_entry("10.0.0.9", "10.0.0.9", 9881, 1, ProtoState::Alive, 500),
    );
    assert!(m.get(&nid("10.0.0.7")).is_none());
    assert!(m.get(&nid("10.0.0.8")).is_none());
    assert!(m.get(&nid("10.0.0.9")).is_some());
}

#[test]
fn pick_peer_probes_dead_members_and_seeds() {
    use super::gossip::pick_peer;
    let me = ip("10.0.0.1");
    let state = MeshState::new(SelfIdentity::new(me, 9881, 9880))
        .with_seeds(vec![(ip("10.0.0.5"), 9881), (me, 9881)]);
    // Only a Dead member and a seed: every round goes to one of them.
    state.members.write().unwrap().upsert(
        nid("10.0.0.3"),
        dead_member("10.0.0.3", Duration::from_secs(30)),
    );
    let mut seen = std::collections::HashSet::new();
    for _ in 0..200 {
        seen.insert(pick_peer(&state, false).unwrap().node_id);
    }
    assert_eq!(
        seen,
        [nid("10.0.0.3"), nid("10.0.0.5")].into_iter().collect(),
        "self must never be picked"
    );

    // With a live member: ordinary rounds go to it, probe rounds do not.
    state
        .members
        .write()
        .unwrap()
        .upsert(nid("10.0.0.2"), MemberInfo::alive(ip("10.0.0.2"), 9881, 1));
    for _ in 0..50 {
        assert_eq!(pick_peer(&state, false).unwrap().node_id, nid("10.0.0.2"));
        assert_ne!(pick_peer(&state, true).unwrap().node_id, nid("10.0.0.2"));
    }
}

#[tokio::test]
async fn nodes_that_marked_each_other_dead_rejoin() {
    // A network blip of more than the Dead threshold: each node holds the
    // other Dead. Before, neither gossiped with a Dead member again, and
    // they stayed apart until containersnapd restarted.
    let (a, b) = (ip("127.0.0.21"), ip("127.0.0.22"));
    let sa = MeshState::new(SelfIdentity::new(a, 0, 19921));
    let sb = MeshState::new(SelfIdentity::new(b, 0, 19922));
    let pa = spawn_mesh_node(sa.clone(), "127.0.0.21").await;
    let pb = spawn_mesh_node(sb.clone(), "127.0.0.22").await;
    let mut dead_b = dead_member("127.0.0.22", Duration::from_secs(30));
    dead_b.port = pb;
    let mut dead_a = dead_member("127.0.0.21", Duration::from_secs(30));
    dead_a.port = pa;
    {
        let mut g = sa.members.write().unwrap();
        g.upsert(NodeId::from_addr(a), MemberInfo::alive(a, pa, 1));
        g.upsert(NodeId::from_addr(b), dead_b);
    }
    {
        let mut g = sb.members.write().unwrap();
        g.upsert(NodeId::from_addr(b), MemberInfo::alive(b, pb, 1));
        g.upsert(NodeId::from_addr(a), dead_a);
    }

    gossip::gossip_tick(&sb).await.expect("b reaches a");

    let state_of = |s: &MeshState, id: IpAddr| {
        s.members
            .read()
            .unwrap()
            .get(&NodeId::from_addr(id))
            .unwrap()
            .state
    };
    assert_eq!(
        state_of(&sb, a),
        MemberState::Alive,
        "b revives a after reaching it"
    );
    assert_eq!(
        state_of(&sa, b),
        MemberState::Alive,
        "a revives b from b's own fresh row"
    );
}
