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

# containersnap Design: Local Registry Mirror for P2P Layer Distribution

> **Not built.** This is an earlier proposal, kept for its reasoning. CRI-O
> mode uses a local registry mirror only as a pull signal and serves layers
> through a read-only containers/storage store instead: see
> [deploy/CRIO-SETUP.md](deploy/CRIO-SETUP.md). The zero-copy principle
> below applies to the code as built.

## Problem

Container runtimes (containerd, CRI-O) pull images from remote registries. In
a GPU cluster with hundreds of nodes, every node pulls the same multi-GB image
independently, which wastes bandwidth, time and registry capacity.

The proposal was P2P layer distribution that works with **both containerd and
CRI-O** without:

- Restarting the container runtime
- Modifying runtime internals
- Installing custom snapshotter plugins (containerd-only)
- Modifying storage.conf (requires CRI-O restart)

## Proposal: containersnapd as a local registry mirror

containersnapd runs on every node as a **local OCI registry mirror**. Both
containerd and CRI-O support registry mirrors natively.

```text
┌─────────────────────────────────────────────────┐
│ Node                                            │
│                                                 │
│  kubelet → CRI-O/containerd                     │
│               │                                 │
│               │ pull docker.io/vllm/vllm:v0.11  │
│               │                                 │
│               ▼                                 │
│     ┌ registries.conf.d/containersnap.conf ┐    │
│     │  mirror: localhost:9880              │    │
│     │  fallback: docker.io                 │    │
│     └─────────────────┬────────────────────┘    │
│                       │                         │
│         ┌─────────────▼───────────────┐         │
│         │  containersnapd             │         │
│         │  (localhost:9880)           │         │
│         │  OCI Distribution API       │         │
│         │                             │         │
│         │  Has blob from peer? ──YES──┼─► serve │
│         │         │                   │         │
│         │         NO                  │         │
│         │         │                   │         │
│         │    return 404               │         │
│         │    (runtime falls through   │         │
│         │     to real registry)       │         │
│         └─────────────────────────────┘         │
│                       │                         │
│              peer discovery                     │
│                       │                         │
│         ┌─────────────▼───────────────┐         │
│         │  Other nodes (HTTP :9880)   │         │
│         │  Download erofs images      │         │
│         │  from peers                 │         │
│         └─────────────────────────────┘         │
└─────────────────────────────────────────────────┘
```

### First node pulls from the registry (source)

```text
CRI-O: pull docker.io/vllm/vllm:v0.11
  → tries mirror localhost:9880
  → containersnapd: no peers, no layers → 404
  → CRI-O: falls through to docker.io
  → normal registry pull

After pull:
  → containersnapd: background builder detects new layers
  → converts to erofs images (compressed)
  → registers chains with discovery backend
  → serves via OCI Distribution API on :9880
```

### Later nodes pull via P2P (followers)

```text
CRI-O: pull docker.io/vllm/vllm:v0.11
  → tries mirror localhost:9880
  → containersnapd: check manifest → have it from peer → serve it
  → containersnapd: check blob sha256:abc → download from peer → serve it
  → CRI-O: got all layers from mirror
  → no registry traffic
```

After a follower completes its pull, its containersnapd also serves the
layers, so the number of sources grows as the image spreads.

### OCI Distribution API (minimal subset)

```text
GET /v2/                              → 200 {}  (API version check)
HEAD /v2/<name>/manifests/<reference> → manifest or 404
GET  /v2/<name>/manifests/<reference> → manifest content
HEAD /v2/<name>/blobs/<digest>        → blob exists? content-length or 404
GET  /v2/<name>/blobs/<digest>        → blob content (streamed)
```

No push, no catalog, no tags list.

Manifests: check the local cache, then peers; if no peer has it, return 404
so the runtime falls through to the registry.

Blobs: the runtime expects standard OCI layer tarballs, not erofs. So
containersnapd would keep both formats: erofs images for P2P transfer, and
OCI tarballs to serve to the local runtime (cached from the original pull, or
generated by tarring the mounted erofs image). If no peer has the blob,
return 404.

### Runtime configuration

CRI-O: a drop-in in `/etc/containers/registries.conf.d/containersnap.conf`:

```toml
[[registry]]
location = "docker.io"
[[registry.mirror]]
location = "localhost:9880"
insecure = true

[[registry]]
location = "nvcr.io"
[[registry.mirror]]
location = "localhost:9880"
insecure = true
```

CRI-O picks it up with `auto_reload_registries = true` or
`kill -HUP $(pgrep crio)`; no restart.

containerd: `/etc/containerd/certs.d/docker.io/hosts.toml`:

```toml
[host."http://localhost:9880"]
  capabilities = ["pull"]
  skip_verify = true
```

containerd reads `certs.d/` changes without a restart.

### Comparison

| | Proxy Snapshotter | Additional Layer Store | Registry Mirror |
|---|---|---|---|
| containerd | ✅ Works | N/A | ✅ Works |
| CRI-O | ❌ Not supported | ⚠️ Needs restart | ✅ Works |
| Runtime restart | ❌ Needed (meta.db) | ❌ Needed | ✅ SIGHUP only |
| Runtime coupling | Tight (gRPC) | Medium (storage) | Loose (HTTP) |
| Standard protocol | No (custom gRPC) | No (custom dirs) | Yes (OCI Distribution) |
| Works with any runtime | No | No | **Yes** |

### Open questions

1. **Capturing OCI tarballs from the first pull.** The first node pulls
   through the runtime, so containersnapd does not see those layers. Options:
   scan the runtime's storage after the pull, read its blob storage, or proxy
   every request and cache as it passes.
2. **Manifest resolution.** Tag-based manifests change; cached manifests need
   a TTL and validation against the registry.
3. **Authentication.** A mirror must handle registry auth for manifests;
   blobs are content-addressed.

## Design principle: zero-copy on the data path

containersnap moves bytes between machines and into pods. Every userspace
copy of those bytes costs CPU, memory bandwidth and latency, so zero-copy is
a design constraint, not an optimization to add later. Fixing one syscall at
a time does not compound: the constraint moves (for example to serve
concurrency), so the data path has to be designed as a whole.

For every byte that goes through containersnap, the goal is:

- Read from disk → write to network without entering userspace
- Receive from network → write to disk without an intermediate buffer
- erofs → kernel mount (zero-copy by construction)

### Current state

| Path | Zero-copy? | Notes |
|---|---|---|
| HTTP `/erofs/*` serve (puller → follower) | ✅ Yes | `sendfile(2)` in `spawn_blocking` |
| erofs file → loop device → kernel mount | ✅ Yes | Native kernel block mount; no copy |
| Receiver: HTTP body → disk file | ❌ No | reqwest buffers chunks in userspace, then writes |
| mkfs.erofs invocation | ⚠️ subprocess | Reads the snapshot tree and writes the image: two passes through page cache |
| containerd extract to overlayfs (delegate path) | ⚠️ containerd's path | Out of our control |

### Rules for data-path code

1. New code on the data path must justify its copies. A new buffer needs an
   explicit reason (for example, a checksum that has to pass through
   userspace).
2. An optimization that does not reduce the number of byte copies is a
   band-aid, not a fix.

Known remaining copies:

- **Receiver side:** a `splice(2)` from socket to file would skip the
  userspace buffer in the parallel download workers.
- **erofs build:** a native erofs writer that streams from the snapshot
  would avoid materializing the image through `mkfs.erofs`.
- **Fan-out serving:** serving N followers reads the same pages N times
  unless they stay in page cache, which is not guaranteed at large cache
  sizes.
