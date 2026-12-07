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

# containersnap on CRI-O

*Peers serve image layers to CRI-O as erofs mounts, for images exactly as
pushed (plain gzip included).*

## How it works

containers/image (as vendored by CRI-O) looks up every layer by digest in
all containers/storage stores before downloading it, read-only stores
included, and reuses a layer it finds there as is. containersnapd keeps such
a read-only store, listed in CRI-O's `storage.conf` `additionalimagestores`,
whose layers are erofs mounts.

It fills the store just in time. A registry mirror on `127.0.0.1:19890`,
listed first for each covered registry, is where CRI-O asks for the manifest
first. containersnapd uses that request only as a signal:

```mermaid
sequenceDiagram
    participant C as CRI-O (pull registry.example.com/x:1)
    participant T as containersnapd trigger<br/>127.0.0.1:19890
    participant P as peer containersnapd
    participant R as next mirror / registry
    C->>T: GET /v2/registry.example.com/x/manifests/1
    alt image on this node (local erofs)
        T->>T: publish its layers in the read-only store
    else a peer advertises the image
        T->>P: GET /imageinfo/<image key>.json (layer list)
        T->>P: GET /erofs/<chain ID>.erofs for each missing layer
        T->>T: verify SHA-256, publish layers
    else nobody has it, or anything fails
        T->>T: publish nothing
    end
    T-->>C: 404
    C->>R: manifest + config
    C->>C: reuse every published layer; download the rest as usual
```

Layers are published bottom up, as far as their erofs images are available;
the rest of the image is downloaded from the registry as without containersnap.

In the background (every 30 s) containersnapd builds an erofs image of each
layer of the images pulled while it ran, once CRI-O has unpacked them, and
advertises it under its OCI chain ID, the same key and file format containerd
mode uses. Images already on the node at install are left alone. It also
advertises every image whose layers all have an erofs image, under an image
key (a hash of the reference, by tag and by digest).

Building stops before a layer (counted at its uncompressed size) would leave
less free space than the floor (`--disk-min-free-bytes`, default 1 GiB, and
`--disk-min-free-pct`, default 5%) on the data root's filesystem, or take the
erofs images over `--erofs-cache-cap-bytes`; it resumes when there is room.
A peer download is refused at the floor too (the pull then goes to the
registry). An erofs image of a layer no image on the node uses any more is
deleted at the next pass (one written in the last 10 minutes is kept, as a
pull may be about to use it).

```mermaid
flowchart LR
    R[(registry)] -->|first pull| A[CRI-O node A<br/>/var/lib/containers/storage]
    A -->|scan + mkfs.erofs| E[node A<br/>crio/erofs/<chain ID>.erofs<br/>+ <image key>.imageinfo.json]
    E -->|register chain IDs + image keys| DB[(discovery)]
    B[containersnapd node B] -->|find_peers| DB
    E -->|HTTP or BT| B
    B -->|erofs mount, publish| BS[CRI-O node B]
```

## Requirements

| Need | Why |
|---|---|
| CRI-O 1.34 (tested) | Earlier versions are untested. |
| Kernel with `erofs` | `crio-install.sh` loads it and checks `/proc/filesystems`. |
| `mkfs.erofs` | Installed from the installer image when the host has none. |
| Python ≥ 3.11 on the host | `update_crio_config.py` uses `tomllib`. |
| Port 19890 free on 127.0.0.1 | The pull trigger. `crio-install.sh` checks it. |

No image format, registry or push-side change.

## Install (one node)

```bash
# On the node, as root, with the kit from the installer image
# (/opt/containersnap/crio/ and /opt/containersnap/bin/):
bash crio/crio-install.sh                                   # no peers yet: a source node
bash crio/crio-install.sh -- --db-url http://etcd:2379 --db-backend etcd   # any discovery flags
bash crio/crio-install.sh --registry ghcr.io                # cover another registry
bash crio/crio-install.sh --data-root /var/lib/containers/containersnap   # erofs on the data disk
```

erofs images take about as much space as the images pulled here, unpacked.
The default data root, `/var/lib/containersnap`, is often on the root disk:
where images live on a separate data disk, put the data root there.

```mermaid
flowchart TD
    A[install containersnapd.service<br/>Type=notify, Before=crio.service; start it] --> B
    B[storage.conf: add our store to<br/>additionalimagestores] --> C
    C[write registries.conf drop-in<br/>+ path unit that keeps it current;<br/>systemctl reload crio] --> D
    D{running CRI-O<br/>loaded the store?}
    D -->|yes| E[active now]
    D -->|no| F[active at CRI-O's next start]
```

Install never restarts CRI-O; no cordon or drain needed. It does not need
CRI-O to be running either.

### When it takes effect

CRI-O reads `additionalimagestores` only when it starts: its reload (SIGHUP)
covers registries, the pause image, pinned images, seccomp/AppArmor, blockio,
RDT, runtimes and CDI, not storage (CRI-O 1.34.0, `pkg/config/reload.go`).
So:

- **New nodes:** run `crio-install.sh` in node bootstrap, before CRI-O's
  first start. It is active from the start.
- **Running nodes:** containersnap is active from CRI-O's next start: a
  reboot, a CRI-O upgrade, or a deliberate `systemctl restart crio`. On OKE
  nodes a CRI-O restart also restarts kubelet (`Requires=crio.service`): the
  node is NotReady for about 2 minutes; running containers keep running.
  Until then, pulls go to the registry exactly as before.

containersnapd asks the running CRI-O whether it loaded the store
(`GET /config` on CRI-O's socket, what `crio status config` prints:
`storage_option` lists `overlay.imagestore=<store>`). Until it has, the
trigger answers 404 at once and publishes nothing.

Covered registries: `docker.io`, `nvcr.io`, every registry that already has
mirrors configured, and any `--registry`. Pulls from other registries are not
affected.

Files it writes:

| Path | What |
|---|---|
| `/usr/local/bin/containersnapd` | the daemon |
| `/usr/local/bin/mkfs.erofs` | only if the host had none |
| `/etc/systemd/system/containersnapd.service` | `--mode crio` |
| `/etc/systemd/system/containersnap-registries.{path,service}` | rewrite the drop-in when any registries.conf file changes, then `systemctl reload crio` |
| `/etc/containers/storage.conf` | `"/var/lib/containersnap/crio/store", ` inserted in `additionalimagestores` |
| `/root/.config/containers/registries.conf.d/zz-containersnap.conf` | the trigger as first mirror of each covered registry |
| `/var/lib/containersnap/crio/` | `store` (read-only store), `erofs` (erofs images + image documents) |
| `/var/lib/containersnap/crio-rollback.sh` | the rollback |

### Where the registries drop-in goes

containers/image merges `[[registry]]` entries by prefix, last file wins. The
drop-in therefore restates each covered registry's merged entry, with the
trigger first and every other setting and mirror kept (for example an
existing pull-through cache mirror). It goes in root's
`~/.config/containers/registries.conf.d/`, which containers/image reads last
whether or not `~/.config/containers/registries.conf` exists. When that file
exists (it does on some OKE nodes), CRI-O ignores
`/etc/containers/registries.conf*` entirely.

## Rollback

```bash
bash /var/lib/containersnap/crio-rollback.sh       # --keep-data keeps /var/lib/containersnap/crio
```

Rollback never restarts CRI-O either.

1. Removes the drop-in and its path unit, reloads CRI-O: no pull uses the
   store from then on.
2. Removes the images CRI-O built on our layers (kubelet pulls them from the
   registry again when needed). If a container still uses one, it stops and
   says so, with containersnapd still serving those layers: delete those pods
   or drain the node, then run it again. Without this step, containers/storage
   would fail for the whole node once the store is unlisted ("layer not
   known").
3. Stops containersnapd and unpublishes every layer
   (`containersnapd --mode crio-unpublish`), so the store is empty. If a pull
   raced the script and uses a layer again, it restarts containersnapd and
   stops.
4. Removes our store from `storage.conf` (byte-identical to before when
   nothing else changed it). The running CRI-O keeps the empty store listed
   until its next start.
5. Removes containersnapd, detaches mounts, deletes data. While the running
   CRI-O still lists the store, its empty skeleton
   (`/var/lib/containersnap/crio/store`, a few KiB) stays; delete
   `/var/lib/containersnap` after CRI-O's next start, or let a reinstall reuse
   it.

## Operate

| Signal | Where |
|---|---|
| `containersnap_crio_lookups_total{result="local\|peer\|miss\|error\|inactive"}` | `:9880/metrics`, one per pull the trigger saw. `miss` and `error` mean CRI-O pulled every layer from the registry; `inactive` means the running CRI-O has not loaded the store yet. |
| `containersnap_crio_store_loaded` | `:9880/metrics`, 1 when the running CRI-O has loaded the store (checked every 30 s). |
| `containersnap_erofs_builds_deferred{reason="disk_floor\|cap"}` | `:9880/metrics`, layers of pulled images left without an erofs image by the last build pass, and what stopped it. Non-zero for long means the node serves less to peers; a warning is logged when it starts. |
| `containersnap_erofs_removed_total` | `:9880/metrics`, erofs images deleted because no image on the node uses them. |
| `containersnap_p2p_adopted_total`, `containersnap_p2p_checksum_mismatches_total` | `:9880/metrics`, peer downloads |
| One line per pull | `journalctl -u containersnapd` (`crio: pull registry.example.com/x:1: 5/5 layer(s) ready (Local, 239µs)`) |
| Published layers | `<data root>/crio/store/overlay-layers/layers.json` |
| Images whose layers get built | `<data root>/crio/wanted.json` (image keys of pulls the trigger saw; forgotten a day after the image leaves the node) |

| Flag (`containersnapd.service`) | Default | Effect |
|---|---|---|
| `--crio-trigger-port` | `19890` | Must match the drop-in (`crio-install.sh` sets both). |
| `--crio-socket` | `/var/run/crio/crio.sock` | Asked whether CRI-O loaded the store. |
| `--crio-fetch-timeout-secs` | `300` | How long one pull may wait for peer downloads. CRI-O waits meanwhile. |
| `--erofs-cache-cap-bytes` | `0` (no cap) | Cap on `crio/erofs/`. A build that would exceed it waits; a download that exceeds it evicts the least recently used images. Published layers' images are never evicted. |
| `--disk-min-free-bytes`, `--disk-min-free-pct` | `1073741824`, `0.05` | Free space to leave on the data root's filesystem; both must hold. Builds wait and peer downloads are refused below it. |
| `--data-root` | `/var/lib/containersnap` | Set by `crio-install.sh --data-root`. |
| `--layer-store`, `--crio-storage` | `<data root>/crio/store`, `/var/lib/containers/storage` | Must match storage.conf. |
| discovery flags (`--db-backend mesh --seed-peer`, `--db-url`, `--registry`, `--peer`, `--bt-port`) | none | As in containerd mode. |

A published layer no image or container references is unpublished 10 minutes
after the last pull that asked for it.

If containersnapd is down, CRI-O finds the trigger port closed and goes
straight to the next mirror or the registry. Published layers stay mounted.
At boot containersnapd mounts them again before CRI-O starts (`Type=notify`,
`Before=crio.service`). A layer whose erofs image is missing loses its `diff`
directory, so a container on it fails to start instead of starting empty.

## Known limitations

- `crictl rmi` (and kubelet image GC) of an image built on our layers removes
  the image but reports "layer not known": containers/storage's
  `DeleteImage` also tries to delete the image's top layer, which is in our
  read-only store. A retry succeeds (the image is gone).
- `podman push`/`save` of such an image fails: we don't ship the layers'
  `tar-split` data. Pull and run don't need it.
- Images pulled as zstd:chunked partial pulls get TOC-based layer IDs; we
  only serve images whose layer IDs follow from their DiffIDs.

## Trust

A layer from a peer is checked only against the SHA-256 that the peer
advertises for its erofs image, as in containerd mode. The image's layer list
comes from a peer too; its chain IDs are checked against its DiffIDs, and
CRI-O checks the manifest and config it gets from the registry, but nothing
checks that a peer's erofs content matches the DiffID. Every node must trust
every peer it is configured with.

## Tested

On one node: Ubuntu 24.04.2, kernel 6.8.0, CRI-O 1.34.0, 219 images, a
registry mirror already configured. Test image:
`nvcr.io/nvidia/cuda:12.4.1-base-ubuntu22.04` as published (gzip, 5 layers).

| Test | Result |
|---|---|
| First pull, no peers | Trigger asked first (2 ms), then the pull went through the existing mirror as before: 11.6 s, 5 new layers. |
| Re-pull after `crictl rmi` | 5/5 layers published from local erofs; main store layers 1,533 → 1,533 (none downloaded); pull 3.9 s end to end. |
| Pod from that image | Root filesystem has 4,351 entries, as from a registry pull; writable. |
| containersnapd restart | 5.9 s; published layers stayed mounted; `crictl images` OK. |
| Unused-layer cleanup | 5 layers released by the next 30 s pass after `crictl rmi`; their mounts gone. |
| Peer download | Node's own erofs for the image deleted, `--peer` a second containersnapd: 5/5 layers from the peer in 502 ms, 0 checksum mismatches, no layer from the registry. |
| CRI-O restart, container running on our layers | Container kept running (same start time, 0 restarts, writable); image still listed. Node NotReady while kubelet restarted with CRI-O. |
| Rollback, container still on our layers | Stopped with exit 1, naming the image; containersnapd kept running; container untouched. |
| Rollback, 5 layers published, no container | All 5 unpublished, 0 mounts or loop devices left, store line removed from `storage.conf`; empty store kept (still in the running CRI-O's config). 114 s, nearly all one `systemctl daemon-reload`. CRI-O not restarted (same PID throughout), node Ready throughout. |
| Reinstall while the running CRI-O still lists the store | Active at once; registries applied by reload; next pull 5/5 from the peer in 371 ms. 115 s. CRI-O not restarted. |
| Activation: install, pod on locally published layers, then `systemctl restart crio` | The new CRI-O loaded the store from `storage.conf` (`crio status config`, `containersnap_crio_store_loaded 1`); the pod kept running (same start time, 0 restarts, writable). Rollback afterwards: 130 s, no CRI-O restart. |
| Store not loaded by CRI-O (second instance, store CRI-O does not list) | Trigger answered 404 in 0.8 ms, `result="inactive"`, `containersnap_crio_store_loaded 0`, warning logged. |

Not tested: install in node bootstrap; a node reboot (published layers
mounted again before CRI-O starts); CRI-O crash; peer discovery other than
`--peer`; more than one node; other CRI-O versions. Not tested on a node
(unit tests only): building only pulled images' layers, the disk floor and
cap on builds, deleting unused erofs images, `--data-root`.

On hosts with very large mount tables, reading `/proc/self/mountinfo` is slow
(3.3 s for 33,371 mounts on the test node), so containersnapd checks mounts
with `statfs`/`stat` instead; `systemctl daemon-reload` took about 90 s there,
which is why install and rollback reload systemd once (and pass
`--no-reload` to `systemctl enable`/`disable`, which otherwise reload too).
