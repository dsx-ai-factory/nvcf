# Cross-cluster / cross-cloud checkpoint replication

**Status:** partly built, for cachedir captures only. Built: the GCS provider
(`internal/objectstore`; `s3` returns "not yet implemented"), the push of a
committed cachedir capture to the home bucket (`internal/agent/replication.go`
`postCaptureCommit`), the pull into a local L2 volume (`POST
/v1/replicate/{hash}`, `internal/agent/replication_pull.go`) and requested
L1 imports (`replication_poll.go`). Not built: S3, replication of CRIU
checkpoints, and a pull from the restore fetch order (`EnsureLocal` tries L1
to L3 only).

**Bucket format and upgrades.** Each push stores the tree under
`<hash>/<generation>/tree/` and publishes `<hash>/replica-v1.json` last.
The record contains the manifest and a list of paths, sizes and SHA-256
digests. Readers verify the listed generation before installing or copying
it to another bucket. Upgrade participating clusters together and re-upload
legacy captures from a verified local copy. A legacy bucket manifest alone
cannot prove the tree finished uploading. Old and failed generations stay
in the bucket. When reclaiming space, preserve the generation named by each
commit and allow outstanding reads and writes to finish.

**Import authorization.** Limit bucket writes to trusted replication agents.
A remote manifest must record its namespace UID and the platform identity at
capture time. The destination must have the same configured tenant label.
When neither side has a tenant label, both must have the same nonempty
function version. Supply `?namespace=<destination>` on the import POST to
choose a deployment explicitly. Otherwise the importer prefers an authorized
namespace with the original name, then looks for a unique authorized match
by function version or, for tenant-only records, by tenant. Ambiguous
matches require an explicit destination. The chart grants the agent namespace
listing only when object store replication is configured.
The importer keeps the source
identity for audit and re-export, binds the local copy to the live namespace
UID, and registers the importing node for cleanup.

**Automatic pulls are off by default.** Use manual pulls for production
and for all L2 imports. The poller refuses L2 because a ConfigMap update
cannot fence a separate volume promotion. Disable polling on all older
agents before upgrading or rolling back. Older agents scan the bucket.

For an isolated test, set `agent.replication.objectStore.autoPull=true`
with a provider and home bucket. The nested `pollInterval` then defaults
to 30 seconds. A prior release's nested interval alone never enables polling.
The legacy `agent.replication.pollInterval` takes precedence over both
settings. Set that legacy key to zero to stop an existing poller.
Use a Go duration of at least one second, such as `30s` or `1m30s`.
Helm treats a null interval as disabled. The chart, explicit CLI flag
and tagged environment setting reject malformed or subsecond intervals.
For positive values, Helm prefixes the environment value with `request-v1:`.
An older image treats this as disabled. Use a plain duration in chart
values and flags. Plain legacy environment values get a migration warning.
A malformed or subsecond legacy value leaves the agent running with polling
disabled. A positive interval of at least one second processes requests only.
With an older image, the same plain duration can start the old bucket scan.
See `deploy/helm/nvsnap/templates/agent-daemonset.yaml` and
`internal/agent/replication_poll.go` (`replicationPollTick`).

**Request one generation.** Only allow trusted operators and agents to
write ConfigMaps in the agent namespace. Use this namespace for the
capture registry. Copy the hash and generation from the home bucket's
`<hash>/replica-v1.json` and the namespace UID from the destination cluster.
Use `kubectl create` once, without owner references or finalizers. The
same object may later hold a live registration. A controller that continually
recreates the request would authorize another import after every deletion.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  namespace: nvsnap-system
  name: nvsnap-capture-<first 32 hex digits of hash>
  labels:
    nvsnap.io/kind: replica-request
  annotations:
    nvsnap.io/capture-hash: "<64 hex digits>"
data:
  generation: "<generation>"
  namespace: "<destination namespace>"
  namespaceUID: "<destination namespace UID>"
```

Keep at most eight active requests. The agent labels exhausted requests
with `nvsnap.io/replica-exhausted: "true"` to exclude them from the queue.
An active fifth attempt still occupies a slot. If old exhausted requests
fill the queue, the agent labels one per tick until polling can resume.
Each enabled agent considers at most one transfer per tick. Size the
interval for the node count and API capacity. It checks the destination's live UID and the same
tenant or function rules as a manual import. It reserves the files before
downloading their contents and verifies every digest. It requires 20%
disk headroom and a filesystem that supports preallocation. Staging and
the final tree share one filesystem and one copy.

**A native capture can replace a request.** An ordinary capture of the
same hash uses a conditional update even if polling is off, the destination
namespace changed or an import is running. The first successful publication
turns the request into a capture registration. A worker holding an earlier
version cannot overwrite it. Retiring the registration leaves no request,
even if the bucket still holds the data.

**Retries.** The request has a shared budget of five automatic attempts.
Each claim records `nvsnap.io/replica-attempts` before bucket access.
Malformed inventories, failed downloads, lost claims and crashes count.
The agent renews
`nvsnap.io/replica-owner` every 20 seconds. Renewal and publication check
the exact resource version. Failed renewal cancels the transfer and costs
an attempt because the worker may already have downloaded data. An attempt
times out after two hours, even if renewals succeed.

After failure, `nvsnap.io/replica-failure` records the failed phase. Before
retrying, each agent must observe the same request version for at least
30 seconds, one minute, two minutes or four minutes, in that order. Taking
over a claim also requires at least a minute without renewal. Restarting
an agent restarts its observation period.

A node that cannot place the capture locally, for example because of a
driver mismatch or insufficient space, can return its attempt before it
reads any data files. It must still own the exact claim. The release
records `placement` and restores the prior count. An unused budget has
no count annotation. Peers can try immediately. The refusing node waits
at least a minute and skips two eligible ticks before trying again.
If no node fits, the agents keep checking the manifest until the request
is cancelled or a native capture takes its place.

Five attempts with no active owner means automatic retries have stopped.
Inspect the failure and correct the cause. To cancel or replace a request,
read it again, verify the `replica-request` label and delete with both UID
and resource version preconditions. A blind delete by name can remove a
new registration. Create a fresh request only if the name is free again.
An L1 manual pull of the same home generation into the same namespace
can satisfy the request. Cancel the request before publishing a different
generation or importing from a peer or into L2.

Manual imports check the registry before downloading files. A conflicting
or retiring generation causes an error. A matching registration can gain
a holder only while that generation remains live. The importer commits L1
before promoting to L2, and checks the registration under the promotion
lease. A failed promotion keeps the existing holders registered. A manual
retry can complete the missing tier.

On restart the agent reclaims abandoned downloads under the host lock,
even with polling disabled. If the API is unavailable after publication,
the agent keeps one pending copy and blocks new automatic transfers on
the node until it can confirm or fence the update. Keep polling enabled
in the original registry namespace during recovery. An older receipt
without a registry name requires an exact match on the original request
UID and full hash. If identity cannot be verified, or the named registry
has changed, inspect the original registry before resuming imports.

If an interrupted manual import left a pending copy, a newer import in the same
scope can retire it after checking for users. When the registration is
missing, the agent first reserves its ConfigMap name against delayed
writes. This record has no manifest and cannot serve restores. A manual
retry can finish the import. After two hours a fresh authorized import
can take over an abandoned reservation by updating its exact version.
See `RetireStalePendingReplica` and `ReplicaReservationAllows` in
`internal/checkpointstore/cmregistry.go`.

The rest of this note is the proposal as written.
**Supersedes:** the custom `nvsnap-blobstore` CAS service (L4) as the durability/reach tier.
**Related:** #18 (S3/GCS store), #46 (cross-cluster mobility), #163 (multi-zone L2), #171 (L2 too GCP-specific).

<!-- toc: generated by scripts/docs/docs-toc.py; edit the headings, not this list -->
**Contents**

- [Motivation](#motivation)
- [Identity is already global](#identity-is-already-global)
- [Design](#design)
  - [Tiers (restore cascade)](#tiers-restore-cascade)
  - [Components](#components)
  - [Discovery (control plane)](#discovery-control-plane)
  - [Worked example — capture in asia, restore in usw2](#worked-example--capture-in-asia-restore-in-usw2)
- [Decisions (ratified)](#decisions-ratified)
- [What this removes](#what-this-removes)
- [Non-goals](#non-goals)
- [Phasing](#phasing)
<!-- /toc -->

## Motivation

A capture taken on one cluster should be restorable on another — e.g. capture on
**GCP asia**, restore on **AWS us-west-2**, both H100 with the same driver major.

Within a cluster we already have a fast tier: the **L2 per-capture PVC**
(`PerCapturePVCBackend`, Hyperdisk-ML rox on GCP). One capture,
N restore pods mount the same ReadOnlyMany volume and fan out at storage-tier
bandwidth. But L2 **cannot leave its zone, let alone its cluster or cloud**:

1. A PVC/PV is a binding in *one* cluster's API server to *one* CSI-provisioned
   disk; another cluster cannot reference it.
2. The backing disk (Hyperdisk-ML, EBS) is zonal — even a second zone in the same
   cluster cannot mount it.
3. The only K8s-native cross-disk move is snapshot → export → import: slow,
   cloud-specific, and still "copy the bytes."

So crossing a zone (and therefore a cluster/cloud) **requires copying the bytes
through a neutral store both sides reach.** Managed object storage (GCS/S3) is
that store.

Today's `nvsnap-blobstore` is a custom stateful HTTP CAS holding a *second copy* of
every capture on a 1 TiB balanced-PD disk (`standard-rwo`, not Hyperdisk-ML) plus
a service we operate (GC, retention, orphan sweeps). It works as a single-cluster
backstop but does not solve cross-cluster, and its custom-store design is the
wrong shape for it.

## Identity is already global

A capture's content hash (`checkpointstore.HashInput`) is:

```text
imageDigest + modelID + engineCompatFlags + cudaDriverMajor
            + gpuComputeCapability + captureFormatVersion
```

None of that is cloud- or cluster-specific. An H100 (`sm_90`) / driver-550 capture
has the **identical hash** in asia-GCP and usw2-AWS, so by identity it is already a
valid restore source there. `gpuComputeCapability` in the hash is what *guarantees*
this: a capture only matches a target with a compatible GPU arch; mismatched GPUs
produce different hashes and are correctly refused. **Cross-cluster is therefore a
data-movement + discovery problem, not a correctness one.**

## Design

Replace the custom CAS with **object storage as the canonical durable tier** and a
**stateless replicator** that moves bytes between object storage and the local L2
PVC. L2 remains the universal *local* read/fan-out tier on every cluster.

### Tiers (restore cascade)

```text
L1  same-node hostPath cache
L2  local-zone per-capture PVC (ROX fan-out)         <- unchanged, the speed tier
L3  same-cluster peer agent (HTTP)                    <- unchanged
L4  object storage (GCS/S3) via the replicator        <- REPLACES custom nvsnap-blobstore
```

### Components

- **Per-cluster home bucket**, in that cluster's own cloud:
  `gs://nvsnap-asia/<hash>/…`, `s3://nvsnap-usw2/<hash>/…`. Writes stay local + cheap.
- **Replicator** — a stateless per-cluster service (or an agent subcommand), two verbs:
  - **push**: on capture-commit, upload the capture artifact to the home bucket.
  - **pull-through**: on a restore that misses L1/L2/L3, GET `<hash>` from the home
    bucket; on miss, GET from a configured **remote** bucket (cross-cloud HTTPS);
    stream into a **local L2 PVC** via the existing `PerCapturePVCBackend` writer
    Job; then fan out. The pulled bytes are also written to the **local** bucket so
    the *next* restore in that cluster reads local object storage, never cross-cloud
    (**pull-through cache**).

### Discovery (control plane)

Because the object key *is* the content hash, no federated database is needed for
the data path:

- NVCA / operator stamps `nvsnap.io/restore-from=<hash>` on the target pod — the same
  hash it would use anywhere.
- The replicator probes a configured **bucket list** (home + known peers) with a
  HEAD on `<hash>`; first hit wins.
- The per-cluster catalog (SQLite in nvsnap-server) stays for UI only. A thin global
  index (`hash → buckets`) is a later optional optimization, not required for a
  handful of clusters.

### Worked example — capture in asia, restore in usw2

1. Capture commits on asia-GCP → replicator pushes artifact to `gs://nvsnap-asia/<hash>`;
   catalog row written in asia nvsnap-server.
2. A usw2-AWS pod needs `<hash>` (stamped `nvsnap.io/restore-from`). usw2 has no
   L1/L2/L3 copy and no local-bucket copy.
3. usw2 replicator: HEAD `s3://nvsnap-usw2/<hash>` (miss) → GET `gs://nvsnap-asia/<hash>`
   (cross-cloud, **first time only**) → writer Job lands it in a usw2 L2 PVC →
   also caches to `s3://nvsnap-usw2/<hash>`.
4. usw2 restore fans out from its local L2 PVC. Every subsequent usw2 restore of
   this hash is fully local.

## Decisions (ratified)

1. **Per-cluster home buckets + lazy pull-through cache** — not one canonical bucket.
   Keeps writes/reads local; cross-cloud egress is paid once, on the first remote
   restore.
2. **Discovery by content-addressed bucket-probe** — not a federated catalog. The
   per-cluster catalog stays for UI.
3. **Lazy pull-through by default; eager-mirror as a per-policy DR knob** — eager
   gives warm cross-region standby at the cost of always-on replication egress.
4. **One packed artifact per hash** (tar / EROFS) in the bucket — simple, fast
   PUT/GET for rootfs trees. Content-defined chunking for cross-capture dedup is a
   later layer.
5. **Cross-cloud auth** via per-cloud workload identity so each cluster's replicator
   can read the peer cloud's bucket. Concrete cred/trust wiring is per-deployment.

## What this removes

- The custom `nvsnap-blobstore` HTTP CAS service and its 1 TiB balanced-PD `standard-rwo`
  disk (no second persistent copy of every capture; no GC/retention/orphan service).
- The HTTP-CAS serve path and the tier-3 peer-cascade-to-blobstore in the restore
  cascade, replaced by "object storage + local L2 materialization."

Hyperdisk-ML cost stays where it earns its keep — the L2 read tier.

## Non-goals

- Cross-**GPU-arch** restore (different `sm_*`): out of scope by design — the hash
  segments these and they must re-capture.
- Live cross-cluster migration of a *running* process: this is checkpoint/restore
  replication, not live migration.
- A global control plane / federated catalog: deferred; bucket-probe suffices for
  the near-term cluster count.

## Phasing

1. **Replicator push/pull + object-storage backend** (GCS + S3 clients behind one
   interface); wire pull-through into the existing restore cascade in place of the
   tier-3 blobstore fetch. Single-cluster first (push to bucket, pull from bucket).
2. **Cross-cloud probe + pull-through cache** (peer bucket list, cross-cloud creds).
3. **Eager-mirror DR policy** + retention on object storage (lifecycle rules instead
   of our own GC).
4. Retire `nvsnap-blobstore`.

Migration: run object-storage L4 alongside the existing blobstore behind a flag;
cut the cascade over once pull-through is validated, then delete the blobstore.
