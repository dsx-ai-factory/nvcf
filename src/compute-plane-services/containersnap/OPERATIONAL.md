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

# containersnap Operational Guide

This document describes the **state**, **invariants**, **interface contracts**,
and **lifecycle** of containersnapd as it integrates with containerd. It is the
contract between the snapshotter, the container runtime, and the operator.
CRI-O mode is covered in [deploy/CRIO-SETUP.md](deploy/CRIO-SETUP.md).

## 1. State stores

containersnap is a thin coordinator over several state stores. Knowing what each
one owns is the prerequisite for every operational decision.

| # | Store | Path | Owner | Survives | Notes |
|---|---|---|---|---|---|
| 1 | containersnapd metadata.db (redb) | `/var/lib/containersnap/overlay/metadata.db` | containersnapd | containersnapd restart | Snapshot tree: id, name, parent, kind, labels |
| 2 | containersnapd snapshot fs | `/var/lib/containersnap/overlay/snapshots/<id>/` | containersnapd | containersnapd restart | Per-snapshot `fs/` and `work/` directories |
| 3 | containersnapd erofs images | `/var/lib/containersnap/overlay/erofs/<chain-id>.erofs` | containersnapd | containersnapd restart | Compressed images served over HTTP for P2P |
| 3a | erofs sha256 sidecars | `/var/lib/containersnap/overlay/erofs/<chain-id>.erofs.sha256` | containersnapd | containersnapd restart | Cached sha256 of the matching `.erofs` file; emitted as `X-Containersnap-SHA256` header on `/erofs/*` responses; receiver verifies before mount |
| 4 | containersnapd chain-index | in-memory, refreshed every 30s | containersnapd | process lifetime | Maps chain IDs → erofs file metadata |
| 5 | containerd meta.db | `/var/lib/containerd/io.containerd.metadata.v1.bolt/meta.db` | containerd | containerd restart | Image refs, content refs, **per-snapshotter snapshot refs** |
| 6 | containerd content store | `/var/lib/containerd/io.containerd.content.v1.content/` | containerd | meta.db wipe | Content-addressed blobs (the actual layer data) |
| 7 | containerd snapshotter dir | `/var/lib/containerd/io.containerd.snapshotter.v1.containersnap/` | containerd | snapshotter swap | Containerd's per-snapshotter accounting |
| 8 | containerd config | `/etc/containerd/config.toml` | operator | reinstall | `proxy_plugins.containersnap`, snapshotter defaults, `unpack_config` |
| 9 | systemd unit | `/etc/systemd/system/containersnapd.service` | operator | reinstall | `Requires=containerd.service` |
| 10 | gRPC socket | `/run/containersnap/snapshotter.sock` | containersnapd | containersnapd restart | Recreated on start; old socket removed by startup cleanup |

## 2. Invariants

Each rule below maps to a failure mode and to a check in the code or
scripts. Don't break one without deciding to.

### 2.1 meta.db ↔ containersnapd metadata.db must stay coupled

For every snapshot in containerd's meta.db (under the `containersnap` namespace),
there must be a corresponding entry in containersnapd's redb. If they drift, the
next pull fails with:

```text
unable to prepare extraction snapshot:
  target snapshot "sha256:cfaaf...": already exists
```

containerd's metadata layer sees the snapshot ref in meta.db, returns
`AlreadyExists` from `Prepare()` without ever calling containersnapd. containersnapd
can't fulfill the subsequent Mount because it doesn't know the snapshot.

**Maintenance protocol:**

| Operation | Required action |
|---|---|
| Wipe containersnapd metadata.db | Also wipe `meta.db` AND the `io.containerd.snapshotter.v1.containersnap/` directory in the same atomic step (services down for both). |
| Wipe containerd meta.db | Also wipe containersnapd metadata.db. The reverse drift produces orphan refs in containersnapd that are harmless but waste disk. |
| Reset containersnapd state for a benchmark | Use the coupled wipe (§4.3); `bench-vllm.sh` step 1 does it. |

**Do NOT** stop only containersnapd, wipe its DB, and restart. That guarantees drift.

### 2.2 Content store survives meta.db wipes

Wiping containerd's `meta.db` removes image **references** but leaves
content-addressed blobs in `io.containerd.content.v1.content/`. After wipe:

- `crictl images` → empty
- Re-pull → "fast" because blobs exist locally; download phase ≈ 0s
- Kubelet may report `"already present on machine"` and bypass the unpack
  path entirely → measurements look like P2P but aren't

For a true cold-pull benchmark, run `ctr content prune references` after
the meta.db wipe; otherwise later runs are warm-cache.

### 2.3 Parent chain integrity in `Prepare()`

When containerd calls `containersnapd.Prepare(key, parent, opts)`:

- If `parent == ""`, no constraint. Snapshot has no lower layer.
- If `parent != ""`, **the parent and every transitive parent** must already
  exist in containersnapd's metadata.db.

Violating this previously produced an overlay mount with no `lowerdir`,
which the Linux kernel rejects with cryptic `EINVAL`:

```text
mount source: "overlay", ..., data: "index=off,metacopy=off,workdir=...,upperdir=...",
err: invalid argument
```

Now enforced in code (`overlay.rs::prepare()` and `view()` walk the chain
up-front and return `ErrNotFound` if any link is missing). `build_mounts()`
also refuses to emit a lowerdir-less overlay as a defense-in-depth.

When containersnapd returns `ErrNotFound`, containerd should re-unpack the missing
chain. If that doesn't recover (e.g. content store has the blobs but
containerd's meta.db says they're already unpacked under a different
snapshotter), the operator must do a coupled wipe (§2.1).

### 2.4 erofs/chain-index consistency

The HTTP-served chain-index at `GET /chains` advertises which chain IDs
this node can serve via `GET /erofs/<chain-id>.erofs`. The two must match:

- Erofs file present, chain-index entry missing → peers can't discover, dead weight on disk
- Chain-index entry present, erofs file missing → peers get 404, fall back to registry
- Both present, chain-id doesn't match the file content → peers consume corrupt data

Today the chain-index is rebuilt from `ls /var/lib/containersnap/overlay/erofs/`
every 30s, so missing files heal on their own within a window. **Do not**
delete erofs files without also bumping the chain-index — and never edit
the index without owning the corresponding files.

### 2.5 containersnapd lifecycle is coupled to containerd

containersnapd's systemd unit declares `Requires=containerd.service`. Consequence:
restarting containerd restarts containersnapd. After a containerd restart, the
containersnapd socket disappears for ~1–3s while containersnapd reinitializes.

**Verification protocol** (used in `install.sh`):

```text
restart containerd → wait crictl info responsive → wait containersnapd active → wait socket exists
```

**Do NOT** verify containersnapd state immediately after `systemctl restart containerd`.
You will catch the brief window where the socket is gone and conclude the
install failed.

### 2.6 containersnapd allow-list is for safety, not membership

The `--allow-refs` list (default: `docker.io/,nvcr.io/`) gates which images
go through P2P optimization. It's a safety filter — system pods (pause,
calico, kube-proxy) skip P2P and use overlayfs delegation directly.

It is **not** the membership check for "is this chain in our peer's
index". The peer's index is the authoritative gate: a chain only appears
there if the peer pulled it through a containersnapd that allowed it. Don't try
to enforce allow-list logic on the consumer side: containerd 2.2+ doesn't
always pass `cri.image-ref`. See §3.1.

## 3. containerd interface contracts

These are the labels and config fields containersnap depends on. If containerd
changes any of them across versions (and 2.2 already changed one),
containersnap needs explicit code changes.

### 3.1 Labels containersnapd reads from `Prepare()`

| Label | Purpose | Set by | Required? | Behavior if missing |
|---|---|---|---|---|
| `containerd.io/snapshot.ref` | Chain ID being committed | containerd unpacker | Effectively yes | No P2P attempt; pure delegate |
| `containerd.io/snapshot/cri.image-ref` | Image reference (e.g. `docker.io/vllm/vllm-openai:v0.19.1`) | containerd CRI plugin | **No (broken in 2.2+)** | Fall back to attempting P2P regardless of allow-list |

**Container runtime version sensitivity:** containerd 2.0.4 set
`cri.image-ref` reliably; containerd 2.2.1 does not. We log every Prepare
with both labels — if you see `image=` empty in logs and P2P isn't
triggering, it's the 2.2 regression. The fallback (attempt P2P even with
empty `image_ref`) is in `snapshotter.rs::prepare()`.

### 3.2 Config fields containersnapd writes to `/etc/containerd/config.toml`

Driven by `deploy/update_containerd_config.py`. All idempotent.

| Field | Purpose | Required since |
|---|---|---|
| `[proxy_plugins.containersnap].type = "snapshot"` | Register containersnapd as a proxy plugin | 1.x |
| `[proxy_plugins.containersnap].address` | Path to containersnapd's gRPC socket | 1.x |
| `[proxy_plugins.containersnap].platforms` | List of platforms (e.g. `["linux/amd64"]`) | **2.0.2** (mandatory) |
| `[plugins."io.containerd.grpc.v1.cri".containerd].snapshotter = "containersnap"` | Default snapshotter for CRI pulls (1.x path) | 1.x |
| `[plugins."io.containerd.grpc.v1.cri"].disable_snapshot_annotations = false` | Pass snapshot labels (incl. chain ID) to Prepare; **default is true on 1.7** so this must be set explicitly | **1.7** (mandatory for P2P) |
| `[plugins."io.containerd.cri.v1.images"].snapshotter = "containersnap"` | Default snapshotter for CRI pulls (2.x path) | 2.x |
| `[plugins."io.containerd.cri.v1.images"].disable_snapshot_annotations = false` | Same as above on the 2.x schema | 2.x |
| `[[plugins."io.containerd.transfer.v1.local".unpack_config]]` with `platform` + `snapshotter = "containersnap"` | Tells the transfer service how to unpack each platform | **2.x** (mandatory) |

If `unpack_config` is missing on containerd 2.x, every pull fails with
`no unpack platforms defined: invalid argument`.

If `disable_snapshot_annotations` is left at its 1.7 default of `true`,
every Prepare arrives without a chain-ID label and containersnap unconditionally
delegates to overlayfs — **P2P adoption never fires.** No error, just
silent fall-through to registry pulls. `update_containerd_config.py` sets
it to `false` on both the v2 and v3 schemas.

### Containerd version compatibility

| containerd | Status |
|---|---|
| 1.7.x | Supported (deploy script writes both v2 and v3 schema keys; benchmarked on 1.7.26) |
| 2.0+   | Supported (benchmarked on 2.1.5 and 2.2.1) |

For 1.7.x, `containerd config default` produces a v2 schema (`version = 2`)
config with `[plugins."io.containerd.grpc.v1.cri"]`. The deploy script
writes both v2 and v3 plugin paths plus `disable_snapshot_annotations =
false`, so a single config works across the version boundary.

### 3.3 What we do NOT depend on

- Any internal containerd metadata format
- containerd-specific image media types
- CRI annotations beyond the two labels above
- Specific CRI plugin version (we work with both `grpc.v1.cri` and `cri.v1.images`)

## 4. Lifecycle protocols

### 4.1 Install (fresh node, never had containersnapd)

```text
1. Stop existing containersnapd (idempotent; safe if absent)
2. Install binary, mkdir state, write systemd unit
3. Run update_containerd_config.py (idempotent TOML edit; pristine .bak on first run)
4. systemctl start containersnapd; wait socket
5. systemctl restart containerd; wait crictl info; wait containersnapd back up; wait socket
6. Verify: crictl info reports `"snapshotter": "containersnap"`
```

The install does NOT wipe meta.db. Existing snapshots under overlayfs
keep working; only NEW pulls go through containersnap. This is intentional —
running clusters survive the install.

### 4.2 Binary upgrade (state preserved)

```text
1. systemctl stop containersnapd
2. cp <new-binary> /usr/local/bin/containersnapd
3. systemctl start containersnapd
```

No containerd restart, no config change, no state wipe. The redb schema
must be backward-compatible across upgrades. It has no version field, so a
schema change needs a migration.

### 4.3 State reset (debugging / benchmark)

Always couple meta.db and containersnapd metadata.db wipes (§2.1):

```text
systemctl stop kubelet containersnapd containerd
pkill -9 -f containerd-shim
rm -f /var/lib/containerd/io.containerd.metadata.v1.bolt/meta.db
rm -rf /var/lib/containerd/io.containerd.snapshotter.v1.containersnap/*
rm -rf /var/lib/containersnap/overlay/{metadata.db,snapshots/*,erofs/*,nfs-mounts/*}
systemctl start containerd; wait
systemctl start containersnapd; wait
systemctl start kubelet; wait
```

Used by `bench-vllm.sh` and explicitly **not** by `install.sh` (which
preserves state for running clusters).

### 4.4 Uninstall (revert to overlayfs)

The chart's revert mode (`helm upgrade ... --set mode=revert`, which sets
`CONTAINERSNAP_MODE=revert` for the installer) runs
`deploy/installer/uninstall-on-host.sh` on each node:

```text
0. Drain containersnap-namespace snapshots from containerd's meta.db via
   ctr, while containersnapd is STILL serving so the Remove RPCs route
   through the proxy plugin and clear both sides atomically.
1. systemctl stop containersnapd
2. systemctl disable containersnapd
3. python3 update_containerd_config.py --revert (restores .bak)
4. systemctl restart containerd
5. rm -rf /var/lib/containersnap /run/containersnap /usr/local/bin/containersnapd
6. crictl rmi any cached containersnap-installer images
```

**Why step 0 matters**: if containersnapd stops before containerd drops its
snapshot refs in the containersnap namespace, those orphan refs stay in
containerd's meta.db. The next containersnap install (or a switch to another
snapshotter) then hits the startup self-fence (§7.1) or cluster-wide
`parent does not exist` failures.

**Operator tunable**: the `CONTAINERSNAP_DRAIN_TIMEOUT` environment variable
of `uninstall-on-host.sh` caps the drain wall-clock. Defaults to 60s. Set to 0 to skip the
drain entirely (revert-force mode — appropriate when containersnapd is
already wedged and orphan refs are an acceptable cost vs. waiting).

**Snapshots in use by running containers**: containerd refuses to
remove these and step 0 logs them as "skipped". They will be
GC'd naturally when the pods exit. For a guaranteed clean revert,
`kubectl drain` the node first, then re-run revert.

After uninstall, images pulled previously through containersnap are unreachable
to containerd (their refs lived in the `containersnap` snapshotter namespace,
which is now drained). They will be re-pulled under overlayfs on next
use. This is by design.

## 5. Failure modes & recovery

### "target snapshot already exists" at sandbox create

→ §2.1 violation. meta.db has refs whose containersnapd snapshots are gone.

Recovery: coupled wipe (§4.3). This is destructive: every image must be
unpacked again.

### "no unpack platforms defined: invalid argument" on every pull

→ §3.2: `unpack_config` is missing in `/etc/containerd/config.toml`.

Recovery: re-run `update_containerd_config.py`. It's idempotent and
will add the entry.

### "operation not supported" overlay mount

→ Missing `index=off,metacopy=off`. erofs lowerdirs trigger overlay
features that erofs can't support.

Recovery: enforce the mount options in `overlay.rs::build_mounts()`
(already done; covered by `test_parent_chain_mounts` regression test).

### Sandbox stuck `ContainerCreating`, `mount: invalid argument`

→ §2.3: parent chain broken. The mount string has no `lowerdir`.

Recovery: containersnapd now returns `ErrNotFound` from Prepare on missing
parent (regression-tested in `test_prepare_rejects_missing_parent`).
containerd should re-unpack. If it doesn't, the content store may be
caching blobs whose chain refs are gone — coupled wipe (§4.3).

### Pod scheduled on follower, P2P never triggers

Check follower's `journalctl -u containersnapd | grep "P2P"`. Expect either
`TRYING P2P` followed by `P2P ADOPTED` (success) or `P2P FAILED`
(legitimate miss). If you see neither, the gate is short-circuiting
before the P2P code path.

Likely causes:

1. `cri.image-ref` label is empty AND the fallback is disabled (shouldn't
   be — it's permanent in `snapshotter.rs`).
2. `chain_id` (snapshot.ref label) is empty — containerd isn't asking
   for a target ref. This is normal for non-extraction Prepare calls
   (active container snapshots), not for layer unpacks.
3. Peer's chain-index is empty (peer never built erofs images for that
   image). Verify with `curl http://<peer>:9880/chains`.

### containersnapd crash-loop wedges containerd CRI on a node ("catch-22")

→ containersnapd exits at startup (for example on a configuration error),
systemd restarts it, and it fails again. While containersnapd is down, the
gRPC socket at `/run/containersnap/snapshotter.sock` is absent, and
containerd's CRI plugin times out every `CreateContainer` on the node. **No
new pod can start there, including the containersnap installer pod you would
use to push a fix.**

Symptom in `kubectl describe pod`:

```text
Warning  FailedCreatePodSandBox  Nm  kubelet  Failed to create pod
sandbox: rpc error: code = Unavailable desc = failed to create
containerd container: connection error: ... dial unix:///run/containersnap/
snapshotter.sock: timeout: unavailable
```

Symptom on the host (`systemctl status containersnapd`): a high restart
counter, for example `Scheduled restart job, restart counter is at 253.`

An unreachable discovery backend does not cause this: containersnapd
continues without P2P (§8). Recovery: see §10.

### Calico CrashLoopBackOff after a wipe

CNI binaries in `/opt/cni/bin` may be missing. Calico's init container
re-installs them, but this is order-sensitive and slow. If kube-system
takes >5 min to recover after a wipe, restart kubelet on the affected
node.

## 6. What this document is NOT

- **Not architecture docs.** See `DESIGN.md` for the registry-mirror
  proposal and the snapshotter rationale. This document is about
  operating the system as it exists.
- **Not API reference.** See `proto/snapshots.proto` for the gRPC contract
  and `src/snapshotter.rs` for the implementation.
- **Not a benchmark guide.** See `BENCHMARK.md` for the protocol and
  `deploy/bench-vllm.sh` for the runner.

## 7. Self-healing

containersnapd auto-heals drift across its three local stores
(redb metadata, snapshot filesystem dirs, erofs files) without operator
involvement. The healing runs in two places:

| Trigger | Grace window | What it does |
|---|---|---|
| **Startup**, right after `Overlay::open()` | 0 (nothing in flight before gRPC server is up) | One-shot scrub of all orphans. |
| **Background loop**, every ~60s (every other tick of the existing 30s rebuild loop) | 60 seconds | Removes orphans whose mtime / `updated_at` is older than the grace window. |

The grace window prevents reconciliation from racing with in-flight
`Prepare`/`Commit` operations. `Prepare` creates the filesystem dir and
writes the redb entry within milliseconds of each other; a 60s window is
many orders of magnitude larger than that gap, so legitimately in-flight
work is never disturbed.

What gets healed:

| Drift case | Auto-heal action | Log |
|---|---|---|
| Redb entry exists, snapshot fs dir missing | Remove the redb entry | `auto-healed: removed orphan redb entry <name> (filesystem missing)` |
| Snapshot fs dir exists, no redb entry | Remove the dir | `auto-healed: removed orphan snapshot dir <id> (no redb entry)` |
| Erofs file exists, no committed redb entry whose chain-id matches | Remove the file | `auto-healed: removed orphan erofs file <name>` |
| Erofs file missing for a committed entry | Built on the next tick of the existing erofs-build loop | (built lazily by `chain_index.build_erofs_images()`) |
| Chain-index entry mismatched with disk | Rebuilt from disk every 30s | (existing `chain_index.rebuild()`) |

**What this does NOT auto-heal**:

- containerd's `meta.db` having containersnap-namespace snapshot refs we don't
  know about — handled instead by returning `ErrNotFound` from `Prepare`,
  which prompts containerd to re-unpack.
- Drift between containersnapd and containerd image refs — outside our
  control; handled by coupled-wipe in §4.3 when needed.

If the operator sees `auto-healed: ...` log lines, the system has
already recovered — no action required. If the same drift keeps
re-appearing every reconcile cycle, something is producing orphans faster
than they are cleaned; that is a bug to investigate.

### 7.1 Startup self-fence

A second layer of drift defense catches this failure mode: containersnapd's
`--data-root` is switched on a running cluster, the new path has an empty
redb, and every new pod extract fails cluster-wide with `parent does not
exist`.

**What it does**: containersnapd writes a persistent JSON marker at
`/var/lib/containersnap/.state-marker.json` recording the `--data-root` it
was last running with and the snapshot count it last saw. On boot,
containersnapd compares the marker against the current state. Two
conditions raise a fence:

| Drift case | Detection | Operator-facing log |
|---|---|---|
| `--data-root` changed AND new redb is empty AND marker recorded > 0 snapshots | "Path drift" | `STARTUP DRIFT DETECTED (path): previous data_root=... current data_root=... current redb empty` |
| `--data-root` unchanged, marker recorded > 0 snapshots, current redb has 0 (out-of-band wipe) | "Count drift" | `STARTUP DRIFT DETECTED (count): marker recorded N snapshots, redb has 0` |

**What "raising the fence" means**: containersnapd still starts. The
gRPC socket is bound. Existing in-kernel erofs mounts continue
serving their running containers. `/metrics` is reachable so
operators see `containersnap_startup_drift_detected_total > 0`. But every
new `Prepare` RPC returns `FailedPrecondition` with the diagnostic
above. Kubelet surfaces it on every new pod create as a
`CreateContainerError` with the containersnap message.

**Recovery procedure**:

1. Read `/var/lib/containersnap/.state-marker.json` to see what state
   containersnapd thinks it lost. The `data_root` and `snapshot_count`
   fields tell you what the previous run had.
2. Decide whether the divergence is intentional (you deliberately
   migrated to a new path or wiped state) or accidental:
   - **Intentional**: also wipe containerd's `meta.db` per §4.3
     coupled-wipe so containerd's view matches the new empty
     containersnap state. Then proceed with step 3.
   - **Accidental**: investigate before clearing — the marker is
     pointing at the state you may want to recover. Restoring the
     old data_root is usually the right move.
3. Once reconciled, set `CONTAINERSNAP_ACK_DRIFT=1` on the systemd unit
   (e.g. via `systemctl edit containersnapd`) and restart containersnapd. On
   the next boot, containersnapd refreshes the marker to reflect the
   acknowledged state and clears the fence.
4. Remove `CONTAINERSNAP_ACK_DRIFT=1` after the successful boot so the
   next legitimate drift event isn't accidentally suppressed.

**Why a marker file, not parsing containerd's meta.db**: parsing
bolt directly would be the architecturally cleaner detection (compare
containerd's view of containersnap-namespace snapshots against ours), but
requires a bolt parser dependency, depends on containerd's internal
schema, and is more code. The marker needs no new dependencies and catches
the failure class above.

## 8. Discovery backends

containersnapd picks one Discovery backend from its flags, in this order:

| Flag | Backend | When to use |
|---|---|---|
| `--db-backend mesh --seed-peer <host:port>[,...]` | Mesh (gossip membership + HRW, gRPC on `--mesh-port`, default 9881) | No external service. See [docs/discovery-without-db.md](docs/discovery-without-db.md). |
| `--db-url <endpoints>` (`--db-backend etcd`, the default) | etcd v3 (gRPC + lease + prefix watch) | The cluster already operates an etcd. |
| `--registry <url>` | HTTP registry (built in) | Small clusters without a separate KV. |
| `--peer <ip>` | Static single peer | Two-node testing. |
| (none) | NoPeer | Node only serves; never pulls from peers. |

### Graceful degradation

If etcd can't be reached at startup (connection refused, timeout, error
response), containersnapd does **not** exit. It logs a warning with the
reason and falls back to `NoPeer` for the life of the process. The node loses
P2P (all pulls go to the registry) but containersnapd keeps serving as an
overlayfs pass-through. Restart containersnapd
(`systemctl restart containersnapd`) once etcd is reachable to re-enable P2P.

The init call is wrapped in a 20s timeout, so a server that accepts the
connection but never answers cannot hang startup. 20s is below the install
script's 60s socket-wait window.

To confirm the fallback fired, look for
`discovery backend ... failed to initialize` in `journalctl -u containersnapd`.
`reconcile_heals` does not count discovery-init failures.

An empty `--db-url` endpoint list is a configuration error: containersnapd
exits.

Mesh discovery does not block startup on its seeds; the gossip loop retries.

### etcd specifics

- Key layout: `/peers/<chain_id>/<node_id> = <addr>:<port>`
- Each key is attached to a 30-second lease; containersnapd sends a
  keepalive every 10 seconds and re-grants the lease if it expired.
- `find_peers` reads an in-memory cache kept current by a prefix watch on
  `/peers/`. No per-pull RPC.
- On startup, containersnapd reads all `/peers/` keys to seed the cache, then
  starts the watch. etcd's watch does not replay history, so the list is
  needed to avoid an empty cache after a restart.
- Self is filtered out of `find_peers` results.
- Auth: optional `--db-token user:password`.

## 9. Metrics & observability

containersnapd exposes Prometheus metrics on the same HTTP server that serves
erofs images. No separate port, no separate process. This section
covers the counters that matter to an operator and how to use them.

### 9.1 Endpoint

```text
http://<node-ip>:9880/metrics
```

Scrape interval: 30s is plenty (counters are monotonic and the gauges
that exist are slow-moving). Prometheus scrape config:

```yaml
- job_name: containersnap
  scrape_interval: 30s
  kubernetes_sd_configs:
    - role: pod
  relabel_configs:
    - source_labels: [__meta_kubernetes_pod_label_app]
      action: keep
      regex: containersnap
    - source_labels: [__address__]
      action: replace
      regex: '(.+):.*'
      replacement: '$1:9880'
      target_label: __address__
```

### 9.2 P2P efficacy — "is the optimization working?"

These five counters answer the operator's first question: are pulls
being shared between peers, or is every node still pulling from the
registry?

| Counter | What it means | What to watch for |
|---|---|---|
| `containersnap_p2p_attempts_total` | Discovery returned at least one peer for a chain; containersnapd tried to adopt | Rises with every Prepare on a non-source node |
| `containersnap_p2p_adopted_total` | Adoption succeeded; erofs downloaded + mounted + chain committed | Should track attempts within ~1–2 minutes |
| `containersnap_p2p_failed_total` | Attempt fell through (peer 404, checksum mismatch, mount failure) → delegated to overlayfs | Steady non-zero rate is a smell; investigate the logs |
| `containersnap_p2p_bytes_in_total` | Bytes received from peer HTTP streams | Compare to `bytes_out` cluster-wide; should roughly balance |
| `containersnap_prepare_delegated_total` | Prepare went straight to overlayfs without trying P2P (allow-list miss, no peer, source role) | Sanity check: should be ~0 for allow-listed images on follower nodes after warm-up |

**Adoption rate** (the headline metric): `sum(rate(containersnap_p2p_adopted_total[5m])) / sum(rate(containersnap_p2p_attempts_total[5m]))`.
Healthy: > 0.95.

**Cluster-aggregate unpack work**:
`sum(containersnap_erofs_builds_total)`. This is the total number of times
any node in the cluster has built an erofs image since the start of
the measurement window. Compare against `layers × nodes` for the
baseline; should approach `layers × 1`.

### 9.3 Stampede coordination — "is the decentralized coord working?"

These tell you whether the wait-or-pull arbitration engages on workloads
that need it.

| Counter | What it means | Healthy reading |
|---|---|---|
| `containersnap_pending_advertise_initial_total` | First-time Pending advertisement (a Prepare entered the wait path and announced itself as a claimant) | Rises during rollouts of allow-listed images at N ≥ 2 |
| `containersnap_pending_heartbeat_refresh_total` | Pending advertisement refresh from the elected puller during settle period | Roughly `pending_advertise_initial × (settle_period / heartbeat_interval)` |
| `containersnap_pending_small_n_skipped_total` | Coordination skipped because total claimants < STAMPEDE_THRESHOLD (2). Single-pod pulls take this path. | Dominant on N=1 workloads; effectively 0 on real fleet rollouts |
| `containersnap_coordination_skipped_size_total` | Skipped because `aggregate_bytes (= claimants × image_size) < COORDINATION_PAYOFF_BYTES (100 GiB)`. Many small pods of a tiny image. | Rises when small images stampede; this is the "let it parallelize naturally" path |
| `containersnap_coordination_engaged_size_total` | Engaged because aggregate was large enough to be worth coordinating | Rises on large-image stampedes; this is where containersnap saves real work |
| `containersnap_wait_for_pending_started_total` | A non-elected claimant began waiting for the elected puller to produce the erofs | Should track `engaged_size − 1` per claimant batch |
| `containersnap_wait_for_pending_adopted_total` | Waiter eventually received and adopted the erofs | Should track `wait_started` |
| `containersnap_wait_for_pending_timed_out_total` | Waiter gave up after WAIT_TIMEOUT and went its own way | Steady > 0 means the puller is slow or dying mid-pull; check puller logs |
| `containersnap_wait_for_pending_puller_died_total` | Waiter detected the elected puller dropped its Pending heartbeat and re-arbitrated | Some > 0 is normal (pod restarts happen); persistent > 0 is a smell |

**To tell at a glance whether coordination is engaging:**

```promql
# Fraction of multi-claimant cases where we engaged coordination
sum(rate(containersnap_coordination_engaged_size_total[5m]))
/
sum(rate(containersnap_coordination_engaged_size_total[5m])
    + rate(containersnap_coordination_skipped_size_total[5m]))
```

Closer to 1 = mostly large-image stampedes. Closer to 0 = mostly small-
image stampedes (which is fine — we deliberately skip those).

### 9.4 Mesh discovery (only when using the mesh backend)

With `--db-backend mesh` (chart: `discovery.mesh.seedPeers` set), these
gauges and counters show gossip health.

| Metric | Type | Meaning |
|---|---|---|
| `containersnap_mesh_members_alive` | gauge | Members this node currently considers Alive. Should equal cluster size − 1 after convergence. |
| `containersnap_mesh_members_suspect` | gauge | Members marked Suspect (one missed sync round). Brief spikes during rolling restarts are fine. |
| `containersnap_mesh_members_dead` | gauge | Members marked Dead. Should be 0 on a healthy cluster. |
| `containersnap_mesh_membership_epoch` | gauge | Local incarnation of this node's membership snapshot. Monotonically increasing. |
| `containersnap_mesh_gossip_ticks_total` | counter | Periodic gossip rounds completed. Rate should match GOSSIP_INTERVAL (~1/s). |
| `containersnap_mesh_gossip_errors_total` | counter | Sync RPCs that failed (timeout, transport error, refused). Steady > 0 means a peer is unreachable. |
| `containersnap_mesh_gossip_restarts_total` | counter | Supervisor restarted a panicked gossip loop. **> 0 means a real bug** — investigate logs immediately. |
| `containersnap_mesh_marked_dead_total` | counter | Members transitioned to Dead during this process lifetime. Rises during fleet restarts; should otherwise be quiet. |
| `containersnap_mesh_advertisement_chains` | gauge | Distinct chain-ids this node has advertisements for (live OR pending). |
| `containersnap_mesh_advertisement_entries` | gauge | Total advertisement entries (sum over chains of how many advertisers per chain). |

### 9.5 Self-heal

| Metric | What it means |
|---|---|
| `containersnap_reconcile_heals_total` | Auto-heal removed at least one drift case (orphan redb entry, orphan snapshot dir, orphan erofs file). See §7. |

A non-zero baseline rate is normal for a busy cluster — Prepare and
Commit are not atomic across stores, so the 60-second reconcile loop
will occasionally see a transient orphan that's just outside the grace
window. **A sustained climb** (heals/sec persistently > 0.1) signals
that something is producing drift faster than it can be cleaned — that
class of bug needs investigation.

### 9.5a erofs disk use

An erofs image is a second, compressed copy of a layer this node unpacked
(a layer adopted from a peer has only the erofs copy). Before each build,
containersnapd checks the layer's size against the free-space floor
(`--disk-min-free-bytes`, default 1 GiB, and `--disk-min-free-pct`,
default 5%, on the filesystem holding `--overlay-root`) and against
`--erofs-cache-cap-bytes` (default 0: no cap). A layer that does not fit is
skipped, not built, so a pass never overshoots either; it is built later
when there is room. erofs images of layers no committed snapshot has are
deleted by the self-heal (§7) after its 60-second grace.

| Metric | What it means |
|---|---|
| `containersnap_erofs_builds_deferred{reason="disk_floor\|cap"}` | Layers the last build pass skipped, by the first reason. Non-zero for long means this node serves fewer layers to peers; a warning is logged when it starts. |
| `containersnap_erofs_removed_total` | CRI-O mode: erofs images deleted because no image uses them (containerd mode counts these in `containersnap_reconcile_heals_total`). |
| `containersnap_erofs_evictions_total` | erofs images the cap evicted (least recently used first; mounted ones never). |

### 9.6 Recommended Prometheus alert rules

```yaml
groups:
- name: containersnap
  rules:
  - alert: ContainersnapP2POverallFailureRate
    expr: |
      sum(rate(containersnap_p2p_failed_total[10m]))
      / sum(rate(containersnap_p2p_attempts_total[10m])) > 0.10
    for: 15m
    annotations:
      summary: ">10% of containersnap P2P adoptions failed (over 10m). Check peer health and erofs serving."

  - alert: ContainersnapGossipLoopRestarted
    expr: increase(containersnap_mesh_gossip_restarts_total[5m]) > 0
    annotations:
      summary: "containersnap mesh gossip loop panicked and was restarted by the supervisor."

  - alert: ContainersnapNoP2POnFollower
    expr: |
      rate(containersnap_p2p_adopted_total[15m]) == 0
        and rate(containersnap_prepare_delegated_total[15m]) > 0.1
        and on(instance) containersnap_chain_index_entries > 0
    for: 30m
    annotations:
      summary: "Follower has been delegating to overlayfs for 30m without a single P2P adoption — discovery may be misconfigured."

  - alert: ContainersnapWaitTimeoutsHigh
    expr: |
      sum(rate(containersnap_wait_for_pending_timed_out_total[10m]))
      / sum(rate(containersnap_wait_for_pending_started_total[10m])) > 0.10
    for: 15m
    annotations:
      summary: ">10% of stampede coordination waits timed out. Puller is slow or dying mid-pull."
```

The alerts above are deliberately conservative — they need to fire
loud only when something is genuinely broken, not on every cluster
quirk. Tune thresholds to your environment after a week of baseline
data.

### 9.7 Sample queries

```promql
# Cluster-aggregate unpack work since process start
sum(containersnap_erofs_builds_total)

# Total bytes saved (estimate): bytes-in from peer × (1 - adopt-rate would-have-been)
sum(rate(containersnap_p2p_bytes_in_total[1h]))

# Average adoption time per chain (proxy: bytes/sec on the receive side)
rate(containersnap_p2p_bytes_in_total[5m]) / rate(containersnap_p2p_adopted_total[5m])

# Pending advertisement effectiveness — fraction of stampedes where coordination saved an unpack
sum(rate(containersnap_wait_for_pending_adopted_total[1h]))
/ sum(rate(containersnap_pending_advertise_initial_total[1h]))
```

## 10. Emergency recovery: catch-22 on a wedged node

### When to use this

Use when containersnapd is in a crash-loop on one or more nodes, its gRPC
socket is absent, and containerd's CRI plugin therefore times out every
`CreateContainer` (including the next containersnap installer pod).
Symptoms:

- `kubectl get pods -n containersnap`: containersnap DS pods stuck in
  `Init:CreateContainerError` or `Init:CrashLoopBackOff`.
- `kubectl describe`: `FailedCreatePodSandBox ... dial unix:///run/
  containersnap/snapshotter.sock: timeout`.
- On the host: `systemctl status containersnapd` shows a high restart
  counter and `Main process exited, code=exited, status=1/FAILURE`.

### Why you need a jump host

containersnapd runs as a host systemd service, not a pod. Once its socket is
down, you cannot:

- `kubectl exec` into a containersnap DS pod (it's stuck initializing).
- Start a debug pod with `kubectl run` (its image unpack goes through
  containersnap and times out).
- Use `kubectl debug node/...` (same problem).

The way in is **a privileged pod with `hostPID: true` that was already
running** on the node before the crash-loop started, for example a CSI node
plugin, `node-exporter` or the GPU operator's DCGM exporter.

### Procedure

1. **Find the privileged pod on the broken node:**

   ```bash
   kubectl get pods -A -o wide --field-selector spec.nodeName=<node>
   ```

2. **Inspect the host state:**

   ```bash
   cat deploy/recovery/inspect-containersnapd-host-state.sh \
     | kubectl exec -i <pod> -c <container> -n <namespace> -- \
       nsenter -t 1 -m -u -i -n -p -- bash
   ```

   This prints the systemd unit's ExecStart line, the binary mtime and the
   restart counter. `journalctl -u containersnapd` (run the same way) shows
   why it exits.

3. **Fix the cause on the host** through the same `nsenter` shell: correct
   the flag in `/etc/systemd/system/containersnapd.service`, or put back the
   previous binary, then
   `systemctl daemon-reload && systemctl restart containersnapd`. The socket
   comes back at `/run/containersnap/snapshotter.sock`.

4. **Validate from the cluster:** the stuck DS pods on the node leave
   `Init:CreateContainerError` and the install init container runs.

5. **Fix the Helm values too.** The install init container rewrites the
   systemd unit from the chart values, so a bad value comes back unless the
   values are corrected.

Repeat for each broken node.
