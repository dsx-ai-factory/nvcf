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

# containersnap Performance Benchmark

## Summary

containersnap shares unpacked image layers between nodes, so one node pulls
from the registry and the others get the layers from that peer. Two metrics
matter:

- **Per-pod speedup** (sequential): how much faster does *one* follower start
  than a registry pull?
- **Cluster-aggregate unpack work** (fleet rollout): when N pods land on N
  nodes at once, how many unpack operations does the cluster do? Ideal =
  O(layers). Naive = O(layers × N).

The scenarios used below:

| Scenario | What's measured |
|---|---|
| **S1** cold pull, no peer | 1 pod, 1 node. containersnap delegates to a plain containerd registry pull. |
| **S2** cache hit, same node | Second pod, same node. Mount the existing snapshot. |
| **S3** P2P from peer, different node | Second pod on a different node. Adopt the erofs images from the peer over HTTP. |
| **S4** N=8 stampede, fresh image | 8 pods at once, one per node, image not on any node. |

## GKE, 8x H100, containerd 2.1.5

Cluster: 8 GKE nodes of type a3-megagpu-8g (8x H100 80GB each), GKE 1.35.5,
containerd 2.1.5, Ubuntu 24.04, kernel 6.8. containersnap data root on local
NVMe RAID. Images: `vllm/vllm-openai:v0.10.0` for S1–S3,
`vllm/vllm-openai:v0.9.0` for S4. Single run.

| Scenario | Wall-clock |
|---|---:|
| **S1** cold pull (registry baseline) | 176s |
| **S2** cache hit | 1s |
| **S3** P2P from peer | 20s |
| **S4** N=8 stampede | 151s |

Per-pod S4 times across the 8 stampede pods: 120–139s, σ≈6s.

### Per-node S4 breakdown (counters after the run, includes S1–S3)

| Node | erofs_builds | p2p_adopted | wait_for_pending_sum |
|---|---:|---:|---:|
| S1 puller | 29 | 15 | 132s |
| **S4 puller** | **16** | 28 | **0s** |
| 4 followers | 1 each | 27 each | ~122s |
| follower | 2 | 26 | 123s |
| follower | 3 | 25 | 28s |

S4 had one puller and 7 followers. On containerd 2.x the puller downloads
several layers at once while it extracts the ones whose parents are ready,
so it commits chains faster than on containerd 1.7 (below), where followers'
`wait_for_pending_sum` was ~195s.

### How the stampede plays out (chain by chain)

| Metric | Value | What it means |
|---|---:|---|
| **Cluster-total adoption events** (S1+S3+S4 combined) | **202** | Each one = a chain that landed on a follower via P2P instead of from docker.io |
| **Per-follower adoptions in S4** | **~24-27 chains each** (out of ~25 in v0.9.0) | Followers adopted almost every chain; 1-3 per follower were built locally |
| **Cluster-aggregate bytes adopted over LAN** | **~108 GB** | ~7 × 14 GB = ~100 GB of registry egress that did not happen |
| **`p2p_adopt_seconds` per chain (avg)** | **~0.7s** | HTTP fetch + SHA verify + loop mount per chain over LAN |
| **`wait_for_pending_seconds_count` per follower** | **2 events** | Only 2 chains per follower took the full "wait for the puller's Pending advertisement" path |
| **`wait_for_pending_seconds_sum` per follower** | **~122s** | All in those 2 events: chain 0 (everyone races, only the HRW winner pulls) and one mid-stream catch-up |
| **`p2p_adopt_seconds_sum` per follower** | **~18-19s** | Total active fetch + verify + mount work across ~25 chains |

`wait_for_pending` fires only twice per follower because the puller stays
ahead chain by chain. When a follower asks for chain N, the puller has
usually committed it and advertised it Live already, so the follower adopts
it without entering the wait path (which is what the counter counts).

Decomposing the 151s S4 wall-clock:

```text
Wall-clock = puller's serial chain extract + tail follower catch-up
           ≈ 135s (puller's work)        +   ~16s (last adoption + mount)
           ≈ 151s
```

Each follower processed ~25 chains in 137s (median per-pod time) with ~18s
of active P2P work: ~88% of its wall-clock was waiting for the puller's
commits and 12% was fetch and mount.

After the run, `containersnap_startup_drift_detected_total` was 0 on every
node.

## GKE, 8x H100, containerd 1.7.26

The same 8 nodes before an upgrade, on GKE 1.31, containerd 1.7.26,
Ubuntu 22.04, kernel 5.15. containerd 1.7 pulls layers one at a time;
containerd 2.x pulls them in parallel. Three runs, each with different vLLM
versions to force a cold cache (S1–S3 image / S4 image):

| Scenario | Run 1 (v0.7.0/v0.7.3) | Run 2 (v0.5.5/v0.6.6) | Run 3 (v0.4.3/v0.5.0.post1) | Median | Range |
|---|---:|---:|---:|---:|---:|
| **S1** cold pull (registry baseline) | 299s | 303s | 273s | **299s** | 273–303s |
| **S2** cache hit | 1s | 2s | 2s | **2s** | 1–2s |
| **S3** P2P from peer | 18s | 16s | 16s | **16s** | 16–18s |
| **S4** N=8 stampede | 386s | 307s | 462s | **386s** | 307–462s |

Compared with containerd 2.1.5 (same containersnap binary and chart):

| Scenario | containerd 1.7 (median) | containerd 2.1.5 | Delta |
|---|---:|---:|---|
| **S1** cold pull | 299s | 176s | −123s, −41% |
| **S2** cache hit | 2s | 1s | within noise |
| **S3** P2P from peer | 16s | 20s | within noise |
| **S4** N=8 stampede | 386s | 151s | −235s, −61% |

What the variance shows:

- **S3 (P2P from peer)** stayed at 16-18s across every image tested.
- **S2 (warm cache)** is 1-2s every time; it is a mount only.
- **S1 (cold registry)** varies by about ±15s, mostly from docker.io.
- **S4 (stampede)** varies by about ±78s (~25% of the mean), mostly from
  image size and chain count differences between vLLM releases.

`containersnap_startup_drift_detected_total` was 0 on every node in every
run.

### Work avoided in the N=8 stampede

| Resource | Per follower | Cluster total (7 followers) |
|---|---:|---:|
| Registry egress (gzip layer download) | ~10-14 GB | ~70-100 GB |
| gzip decompression CPU | ~30-60s | ~7× |
| tar extraction + random disk writes | ~30-60s | ~7× |

The cluster wall-clock equals one node's serial extract (containerd's layer
chain is linear); seven of the eight nodes do no extraction.

### Multi-image workload (containerd 1.7.26)

8 pods across **4 vLLM versions**, 2 pods per image, each pair pinned to two
nodes. The two pods of an image share layer chains; different images share
none.

| Image | Node 1 | Node 2 | Roles |
|---|---:|---:|---|
| v0.5.3 | 291s | 591s | node 2 pulled, node 1 adopted via P2P |
| v0.8.4 | 305s | 610s | node 2 pulled, node 1 adopted via P2P |
| v0.21.0 | 315s | 317s | roughly balanced; both did some pulling |
| v0.6.1 | 311s | 288s | node 2 did more building |

Cluster wall-clock: 623s. P2P worked within each pair. The pullers took ~590-610s, about twice the
~290-300s single-node cold pull, because 4 nodes pulled from docker.io at
once:

1. Docker Hub rate-limits per anonymous source (here the cluster's NAT IP).
2. The 4 nodes shared the cluster's NAT egress: 4 × 14 GB = 56 GB of WAN
   traffic through one egress.

Stampede coordination did not engage (`containersnap_coordination_skipped_size_total`
and `coordination_engaged_size_total` were 0): per image,
`N × image_size = 2 × 14 GB = 28 GB`, below the 100 GiB
`COORDINATION_PAYOFF_BYTES` threshold.

### Where containersnap helps

| Workload | Wall-clock | containersnap benefit |
|---|---|---|
| **Single image, large N (high `N × image_size`)** | Bounded by one node's serial extract | Yes: 7× registry egress and unpack work avoided at N=8. |
| **Single image, small N or small image (low `N × image_size`)** | Roughly parallel cold pulls | Coordination skipped (size threshold). No benefit, no harm. |
| **Multi-image, low per-image N** | Bounded by registry contention | P2P works per image (S3 holds inside each pair), but the cluster total is bounded by registry egress. |
| **Multi-image, high per-image N** | Not measured | |

## AKS, 7 nodes, mesh discovery

AKS nodes of size Standard_D4s_v3, mesh discovery, stampede threshold 2.

Per-pod speedup (sequential):

| Image | Registry Pull | containersnap (P2P) | Speedup |
|---|---|---|---|
| pytorch 2.4.1-cuda12.4-cudnn9-runtime | 3m 26.8s | 1m 0.7s | **3.41×** |

Cluster-aggregate unpack work (stampede, N=35 pods on 7 nodes):

| Image | Σ erofs builds | Σ P2P adoptions | adopt/build ratio | pend_init | heartbeat | Cluster E2E |
|---|---:|---:|---:|---:|---:|---|
| pytorch 2.1.2-cuda12.1-cudnn8-runtime (fresh tag, ~7 layers) | **6** | 27 | **4.5×** | 11 | 93 | 536s |

If each node unpacked each layer itself, that would be ~49 unpacks (7 nodes
× 7 layers). The cluster did 6, fewer than the 7-layer optimum, because some
layers matched chain-index entries from earlier runs.
`pending_advertise_initial_total=11` counts puller designations;
`pending_heartbeat_refresh_total=93` counts heartbeats that kept puller
claims alive during pulls. Each unpack served on average 4.5 P2P mounts.

## 3-node bare metal, containerd 2.2.1

| Component | Details |
|-----------|---------|
| Cluster | 3-node bare metal K8s 1.31.14 (kubeadm) |
| Network | 10GbE between worker nodes |
| Nodes | node-a (source, control plane), node-b and node-c (followers) |
| containerd | 2.2.1 |
| Calico CNI | v3.31.4 |
| Test runner | `deploy/bench-vllm.sh` (fails if P2P does not trigger) |

These are "second pod on a fresh node" numbers (the S3 case).

| Image | Size | Layers | Registry Pull | containersnap (P2P) | Speedup |
|-------|------|--------|---------------|--------------|---------|
| vLLM v0.19.1 | 9.0 GB | 27 | 3m 23.9s | 10.9s | **18.7x** |
| SGLang v0.5.10.post1-cu130 | — | 47 | 5m 22.1s | 16.8s | **19.1x** |
| NGC PyTorch 26.03-py3 | — | 127 | 3m 22.1s | 13.6s | **14.8x** |

All three: every layer adopted via P2P (27/27, 47/47, 127/127), none fell
back to the registry, and the container started. Pull times are the
"Pulled" duration from `kubectl describe pod`. The vLLM image is
9,612,695,005 bytes.

## Test protocol

`deploy/bench-vllm.sh <image> <source-node> <follower-node>` runs one
benchmark:

1. Wipe the image and containersnap state on the source and follower.
2. Schedule a baseline pod on the source: registry pull; read
   `kubectl describe` "Pulled in".
3. Wait until the source's chain index stops growing (erofs builds run every
   30s in the background).
4. Schedule the P2P pod on the follower.
5. Check the follower's containersnapd journal for `P2P ADOPTED`; zero
   adoptions fails the test.
6. Print `baseline / p2p / speedup / adopted`.

For a true cold pull, the content store must be empty too; see
[OPERATIONAL.md](OPERATIONAL.md) §2.2.
