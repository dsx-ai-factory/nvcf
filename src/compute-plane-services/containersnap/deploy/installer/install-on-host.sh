#!/bin/bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# install-on-host.sh — runs INSIDE the installer DaemonSet's init
# container. Mutates the host (binary, systemd unit, containerd config)
# via hostPath mounts and triggers a host-side containerd restart via
# nsenter into PID 1.
#
# Inputs come from environment variables (set by the DaemonSet template):
#   CONTAINERSNAP_PEER          — optional --peer arg
#   CONTAINERSNAP_REGISTRY      — optional --registry arg
#   CONTAINERSNAP_DB_URL        — optional --db-url arg (etcd endpoints)
#   CONTAINERSNAP_DB_TOKEN      — optional etcd user:password
#   CONTAINERSNAP_DB_BACKEND    — DB backend (default etcd)
#   CONTAINERSNAP_SEED_PEER     — optional mesh seed peer(s). Non-empty selects
#                           --db-backend mesh and overrides CONTAINERSNAP_DB_*.
#   CONTAINERSNAP_MESH_PORT     — mesh gRPC listen port (default 9881)
#   CONTAINERSNAP_ALLOW_REFS    — comma-separated allow-list (default docker.io/,nvcr.io/)
#   CONTAINERSNAP_HTTP_PORT     — HTTP transfer port (default 9880)
#   CONTAINERSNAP_BT_PORT       — BitTorrent peer-wire port for erofs swarming,
#                           0 = disabled (default 0)
#   CONTAINERSNAP_EROFS_CACHE_CAP_BYTES — disk cap, 0 = unlimited (default 0)
#   CONTAINERSNAP_RESTART_CONTAINERD — "true" to restart containerd after install (default true)
#
# Required hostPath mounts (configured by the DaemonSet manifest):
#   /host/usr/local/bin              ← bin install dir
#   /host/etc/systemd/system         ← service unit
#   /host/etc/containerd             ← containerd config dir (config.toml, conf.d/)
#   /host/var/lib/containersnap            ← state dir (created if missing)
#   /host/run/containersnap                ← socket dir (created if missing)
#
# nsenter requires `hostPID: true` and `securityContext.privileged: true`
# on the pod.

set -euo pipefail

log()  { echo "[containersnap-installer] $*"; }
warn() { echo "[containersnap-installer] WARN: $*" >&2; }
die()  { echo "[containersnap-installer] FATAL: $*" >&2; exit 1; }

# Defined globally early so drop_all_cached_images() and the per-section
# install steps can both use it.
HOST_NS_FLAGS="--target 1 --mount --uts --ipc --net --pid"

# True when the running containerd has loaded the containersnap plugin.
plugin_registered() {
    nsenter $HOST_NS_FLAGS -- ctr plugins ls 2>/dev/null \
        | grep -E 'containersnap[[:space:]].*[[:space:]]ok([[:space:]]|$)' >/dev/null
}

# --- Snapshotter-switch race mitigation (generalized) ----------
#
# When installation changes the default snapshotter from overlayfs to
# containersnap, ANY image that was already cached on the host becomes a
# landmine: containerd applied those layers under overlayfs and computed
# uncompressed-tar SHAs on the fly without persisting them to the
# content store. The next time something triggers re-extraction (pod
# replacement, kubelet restart, garbage collection retry under containersnap),
# containerd looks up the uncompressed-tar digest, misses, and fails
# with `failed to extract layer ...: content digest sha256:...: not
# found`. This breaks not just containersnap's own installer image (the
# original case) but ANY pre-existing cached image — gpu-operator,
# konnectivity-agent, system DaemonSets, anything kubelet brought up
# before containersnap became default.
#
# Mitigation: at install end, after containersnap is registered as the default
# snapshotter, drop EVERY cached image reference via `ctr -n k8s.io
# images rm`. containerd ref-counts blob content via container
# references, so currently-running pods stay alive (their snapshots
# remain mounted). Future pod creates re-pull from registry and extract
# cleanly under containersnap — typically a few seconds extra per fresh
# extract, paid once at first scheduling after install.
#
# Why ctr not crictl: GKE COS doesn't ship crictl. ctr is bundled with
# containerd itself and is always present where containerd runs. The
# original mitigation used crictl and silently failed on GKE, where
# gpu-operator nfd and konnectivity-agent pods then broke on a
# populated install.
drop_all_cached_images() {
    log "[snapshotter-switch race] dropping ALL cached image refs so future"
    log "                          pod creates re-extract cleanly under containersnap."
    log "                          Running containers unaffected (containerd"
    log "                          ref-counts blobs via container references)."

    # Bail loudly if ctr isn't on the host — every supported containerd
    # install ships it, so its absence indicates a deeper environmental
    # problem the operator needs to fix before we proceed.
    if ! nsenter $HOST_NS_FLAGS -- /usr/bin/ctr --version >/dev/null 2>&1; then
        warn "ctr not found on host; cannot drop cached image refs."
        warn "Future pod creates may hit the snapshotter-switch race. Operator"
        warn "must manually 'ctr -n k8s.io images rm' affected images after"
        warn "scheduling failures with 'content digest ... not found'."
        return 0
    fi

    local images dropped=0 skipped=0
    images=$(nsenter $HOST_NS_FLAGS -- /usr/bin/ctr -n k8s.io images ls -q 2>/dev/null || true)
    if [ -z "$images" ]; then
        log "  no cached images to drop"
        return 0
    fi

    while IFS= read -r img; do
        [ -z "$img" ] && continue
        if nsenter $HOST_NS_FLAGS -- /usr/bin/ctr -n k8s.io images rm "$img" >/dev/null 2>&1; then
            dropped=$((dropped + 1))
        else
            skipped=$((skipped + 1))
        fi
    done <<< "$images"

    log "  dropped=$dropped skipped=$skipped (running containers' snapshots stay"
    log "  alive via containerd's blob refcount; first new pod create per image"
    log "  re-pulls from registry and extracts under containersnap)"
}

# --- Mount-point pre-flight ------------------------------------------
require() {
    local what="$1"
    if [ ! -e "$what" ]; then
        die "$what is not mounted; check DaemonSet hostPath volumes"
    fi
}
require /host/usr/local/bin
require /host/etc/systemd/system
require /host/etc/containerd
# /host/etc/containerd/config.toml may not exist on a fresh node; that's
# OK — containerd creates one on first start. The Python editor handles
# the missing-file case by writing a complete config from scratch.

# --- Idempotence / half-state detection ------------------------------
# Detect what state the host is currently in and decide whether to do
# a full fresh install, an upgrade-in-place, a no-op, or a fail-fast.
#
# Signals examined:
#   binary_present       : /usr/local/bin/containersnapd exists
#   binary_matches_image : sha256 of host binary == sha256 of binary in this image
#   unit_present         : /etc/systemd/system/containersnapd.service exists
#   edits_present        : /etc/containerd/containersnap-edits.json exists
#                          (update_containerd_config.py's record of its edits;
#                          or, from an earlier editor that kept no record,
#                          config.toml.bak beside a config.toml that names
#                          containersnap: the editor rebuilds the record from it;
#                          a config.toml.bak alone proves nothing, other tools
#                          make one)
#   config_has_containersnap   : "containersnap" appears anywhere in /etc/containerd/config.toml
#
# Resulting state classification:
#   FRESH       : none of binary/unit/edits/config_has_containersnap — proceed full install
#   INSTALLED_SAME_VERSION   : all 4 present and binary sha matches — no-op (idempotent)
#   INSTALLED_DIFFERENT_VERSION : all 4 present, binary sha differs — upgrade in place
#   HALF_STATE  : an inconsistent subset is present — refuse, point at revert mode

bin_host=/host/usr/local/bin/containersnapd
bin_image=/opt/containersnap/bin/containersnapd
unit_host=/host/etc/systemd/system/containersnapd.service
edits_host=/host/etc/containerd/containersnap-edits.json
config_host=/host/etc/containerd/config.toml
# Present from just before the containerd edits until cached images are
# dropped after the switch, so a run that dies in between (pod evicted,
# node rebooted) still drops them on retry, when it finds the node
# installed at the same version.
drop_pending_host=/host/etc/containerd/containersnap-drop-pending

binary_present=false
unit_present=false
edits_present=false
config_has_containersnap=false
binary_matches_image=false

[ -f "$bin_host"   ] && binary_present=true
[ -f "$unit_host"  ] && unit_present=true
[ -f "$edits_host" ] && edits_present=true
if [ -f "$config_host" ] && grep -q containersnap "$config_host" 2>/dev/null \
        && [ -f "$config_host.bak" ]; then
    edits_present=true
fi
if [ -f "$config_host" ] && grep -q containersnap "$config_host" 2>/dev/null; then
    config_has_containersnap=true
fi

if $binary_present; then
    new_sha=$(sha256sum "$bin_image"  2>/dev/null | awk '{print $1}')
    cur_sha=$(sha256sum "$bin_host"   2>/dev/null | awk '{print $1}')
    if [ -n "$new_sha" ] && [ "$new_sha" = "$cur_sha" ]; then
        binary_matches_image=true
    fi
fi

log "pre-flight state on $(hostname):"
log "  binary_present=$binary_present"
log "  binary_matches_image=$binary_matches_image"
log "  unit_present=$unit_present"
log "  edits_present=$edits_present"
log "  config_has_containersnap=$config_has_containersnap"

# --- Data-root migration detection -----------------------------------
# If a containersnapd.service already exists, extract its --data-root from
# ExecStart and compare with the requested CONTAINERSNAP_DATA_ROOT. A change
# on a populated host triggers cross-store drift with containerd's
# meta.db (which still has snapshot refs pointing at the old root).
#
# We default the *requested* root to /var/lib/containersnap to match what
# install-on-host.sh assigns later if CONTAINERSNAP_DATA_ROOT is empty.
# We default the *existing* root to /var/lib/containersnap only when the
# unit file is missing — that branch is moot anyway because then
# there's no existing install to migrate.
requested_data_root="${CONTAINERSNAP_DATA_ROOT:-/var/lib/containersnap}"
existing_data_root=""
if $unit_present; then
    # ExecStart line in our unit always contains "--data-root <path>".
    # Grab the token after --data-root. Be tolerant of leading "=", any
    # whitespace, and trailing args.
    existing_data_root=$(awk '
        /^ExecStart=/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "--data-root" && (i+1) <= NF) {
                    print $(i+1)
                    exit
                }
            }
        }' "$unit_host")
fi

log "  existing_data_root=${existing_data_root:-<none>}"
log "  requested_data_root=${requested_data_root}"

if [ -n "$existing_data_root" ] && [ "$existing_data_root" != "$requested_data_root" ]; then
    # Path mismatch — check whether the existing root has live state
    # by looking for the overlay redb on the host. nsenter into PID 1's
    # mount namespace so we can see paths outside the chart-mounted
    # containersnapState hostPath (which only exposes the *new* path).
    existing_redb="${existing_data_root}/overlay/metadata.db"
    if nsenter $HOST_NS_FLAGS -- test -f "$existing_redb"; then
        warn ""
        warn "Refusing to change containersnap's --data-root on a populated host."
        warn "  existing root:  $existing_data_root  (has live redb at $existing_redb)"
        warn "  requested root: $requested_data_root"
        warn ""
        warn "Silently switching --data-root would orphan the redb at the old"
        warn "path while containerd's meta.db still references chains containersnap"
        warn "no longer knows about. New pod extracts would fail cluster-wide"
        warn "with 'parent does not exist' errors. See docs/operate/troubleshoot.md."
        warn ""
        warn "To migrate the data root safely:"
        warn "  1. helm upgrade containersnap chart -n containersnap --reuse-values --set mode=revert"
        warn "     kubectl rollout status ds/containersnap -n containersnap --timeout=10m"
        warn "  2. After revert completes on all nodes, redeploy with the new path:"
        warn "     helm upgrade containersnap chart -n containersnap --set hostPaths.containersnapState=$requested_data_root [...]"
        warn ""
        warn "On a fresh node (no existing redb), this check passes and the"
        warn "new path is used directly."
        die "data-root migration on populated host requires explicit revert"
    else
        log "existing root has no redb — treating as orphan, allowing new root"
    fi
fi

# Classify.
state=""
if ! $binary_present && ! $unit_present && ! $edits_present && ! $config_has_containersnap; then
    state=FRESH
elif $binary_present && $unit_present && $edits_present && $config_has_containersnap; then
    if $binary_matches_image; then
        state=INSTALLED_SAME_VERSION
    else
        state=INSTALLED_DIFFERENT_VERSION
    fi
else
    state=HALF_STATE
fi
# An install whose containerd settings were reset since (a GPU operator
# rewriting its drop-in, say) is re-applied, not left as a no-op.
if [ "$state" = INSTALLED_SAME_VERSION ] && ! nsenter $HOST_NS_FLAGS -- containerd config dump 2>/dev/null \
        | python3 /opt/containersnap/update_containerd_config.py --check-dump - >/dev/null; then
    log "containerd's merged configuration no longer uses containersnap; re-applying"
    state=INSTALLED_DIFFERENT_VERSION
fi
# An install whose run stopped after the edits but before containerd was
# reloaded: the files are in place, the running containerd does not use them.
if [ "$state" = INSTALLED_SAME_VERSION ] && [ "${CONTAINERSNAP_RESTART_CONTAINERD:-true}" = true ] \
        && ! plugin_registered; then
    log "the running containerd has not loaded containersnap; re-applying"
    state=INSTALLED_DIFFERENT_VERSION
fi
log "classified state: $state"

case "$state" in
INSTALLED_SAME_VERSION)
    # No snapshotter switch happens here, so cached images are left alone:
    # they were pulled under containersnap. (A node whose containerd went
    # back to overlayfs is classified for re-apply above, and drops them.)
    # The exception is an earlier run that switched and died before its drop.
    finish_pending_drop() {
        if [ -e "$drop_pending_host" ]; then
            log "an earlier run switched the snapshotter but did not drop cached images"
            drop_all_cached_images
            rm -f "$drop_pending_host"
        fi
    }
    log "host already installed at the same version — verifying containersnapd is healthy"
    if nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1 \
       && [ -S /host/run/containersnap/snapshotter.sock ]; then
        log "containersnapd active + socket present — install is a no-op"
        finish_pending_drop
        exit 0
    fi
    log "containersnapd not active or socket missing — restarting to recover"
    nsenter $HOST_NS_FLAGS -- systemctl restart containersnapd || \
        die "containersnapd would not restart; manual debug needed"
    sleep 2
    if nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1; then
        log "containersnapd restarted successfully — install no-op complete"
        finish_pending_drop
        exit 0
    fi
    die "containersnapd still not active after restart; check journalctl -u containersnapd"
    ;;
HALF_STATE)
    warn "host is in a half-installed state. Inconsistent set of files present:"
    warn "  /usr/local/bin/containersnapd:             $([ -f $bin_host ] && echo PRESENT || echo absent)"
    warn "  /etc/systemd/system/containersnapd.service: $([ -f $unit_host ] && echo PRESENT || echo absent)"
    warn "  /etc/containerd/containersnap-edits.json: $([ -f $edits_host ] && echo PRESENT || echo absent)"
    warn "  containersnap in containerd config:        $($config_has_containersnap && echo YES || echo no)"
    warn ""
    warn "Refusing to proceed — overwriting in this state can wedge containerd."
    warn "To recover this node, run the revert mode first:"
    warn ""
    warn "  # Pass CONTAINERSNAP_MODE=revert via the chart:"
    warn "  helm upgrade containersnap chart -n containersnap --reuse-values --set mode=revert"
    warn "  kubectl rollout status ds/containersnap -n containersnap --timeout=5m"
    warn ""
    warn "After the revert DaemonSet finishes, run helm upgrade to mode=install."
    die "half-installed state detected"
    ;;
INSTALLED_DIFFERENT_VERSION)
    log "host installed at a different version — performing upgrade in place"
    log "  (binary will be overwritten, containerd config left alone)"
    # Fall through to the install logic. The script is safe to re-run:
    # - install -m overwrites the binary atomically
    # - the systemd unit gets rewritten (idempotent)
    # - update_containerd_config.py is idempotent (won't add a duplicate
    #   proxy_plugins entry)
    # - containersnapd gets restarted at the end, picking up the new binary
    ;;
FRESH)
    log "host is in fresh state — performing full install"
    ;;
esac

# --- Defaults ---------------------------------------------------------
: "${CONTAINERSNAP_ALLOW_REFS:=docker.io/,nvcr.io/}"
: "${CONTAINERSNAP_HTTP_PORT:=9880}"
: "${CONTAINERSNAP_BT_PORT:=0}"
: "${CONTAINERSNAP_EROFS_CACHE_CAP_BYTES:=0}"
: "${CONTAINERSNAP_RESTART_CONTAINERD:=true}"

# --- 1. Copy binaries -----------------------------------------------
# containersnapd shells out to mkfs.erofs at runtime to pack snapshots into
# the on-wire erofs format. Both binaries are static-musl so they run
# on any host distro without library version concerns.
log "installing containersnapd binary to host"
install -m 0755 /opt/containersnap/bin/containersnapd /host/usr/local/bin/containersnapd

log "installing mkfs.erofs binary to host"
install -m 0755 /opt/containersnap/bin/mkfs.erofs /host/usr/local/bin/mkfs.erofs

# --- 2. Ensure host directories exist --------------------------------
mkdir -p /host/var/lib/containersnap/overlay /host/run/containersnap

# --- 3. Build the systemd ExecStart line -----------------------------
EXEC_START="/usr/local/bin/containersnapd"
EXEC_START+=" --address /run/containersnap/snapshotter.sock"
# CONTAINERSNAP_DATA_ROOT lets the chart relocate containersnap's state directory off
# the (often slow) boot disk and onto a faster local mount. On a GKE
# H100 node pool the boot disk is pd-balanced at ~200 MB/s, while the local NVMe RAID
# at /mnt/stateful_partition/kube-ephemeral-ssd does ~6.8 GB/s — a 34×
# improvement for cold reads of erofs files during P2P serves.
# Default keeps backward-compatible /var/lib/containersnap behavior.
: "${CONTAINERSNAP_DATA_ROOT:=/var/lib/containersnap}"
EXEC_START+=" --overlay-root ${CONTAINERSNAP_DATA_ROOT}/overlay"
EXEC_START+=" --data-root ${CONTAINERSNAP_DATA_ROOT}"
EXEC_START+=" --name containersnap"
EXEC_START+=" --allow-refs ${CONTAINERSNAP_ALLOW_REFS}"
EXEC_START+=" --http-port ${CONTAINERSNAP_HTTP_PORT}"
# BT swarming is opt-in: only put --bt-port on the unit line when enabled,
# so units on clusters that never set btPort stay byte-identical across
# upgrades (no spurious systemd unit churn).
if [ "${CONTAINERSNAP_BT_PORT}" != "0" ] && [ -n "${CONTAINERSNAP_BT_PORT}" ]; then
    EXEC_START+=" --bt-port ${CONTAINERSNAP_BT_PORT}"
fi
EXEC_START+=" --erofs-cache-cap-bytes ${CONTAINERSNAP_EROFS_CACHE_CAP_BYTES}"
if [ -n "${CONTAINERSNAP_PEER:-}" ]; then
    EXEC_START+=" --peer ${CONTAINERSNAP_PEER}"
fi
if [ -n "${CONTAINERSNAP_REGISTRY:-}" ]; then
    EXEC_START+=" --registry ${CONTAINERSNAP_REGISTRY}"
fi
# Mesh and DB-backed discovery are mutually exclusive. Mesh wins when
# CONTAINERSNAP_SEED_PEER is set, since mesh has no db_url to consume and
# operators picking mesh expect db-* env vars to be ignored.
if [ -n "${CONTAINERSNAP_SEED_PEER:-}" ]; then
    EXEC_START+=" --db-backend mesh"
    EXEC_START+=" --seed-peer ${CONTAINERSNAP_SEED_PEER}"
    EXEC_START+=" --mesh-port ${CONTAINERSNAP_MESH_PORT:-9881}"
elif [ -n "${CONTAINERSNAP_DB_URL:-}" ]; then
    EXEC_START+=" --db-url ${CONTAINERSNAP_DB_URL}"
    EXEC_START+=" --db-backend ${CONTAINERSNAP_DB_BACKEND:-etcd}"
    if [ -n "${CONTAINERSNAP_DB_TOKEN:-}" ]; then
        EXEC_START+=" --db-token ${CONTAINERSNAP_DB_TOKEN}"
    fi
fi

# --- 4. Write systemd unit -------------------------------------------
log "writing systemd unit"
cat > /host/etc/systemd/system/containersnapd.service <<UNIT
[Unit]
Description=containersnapd P2P container snapshotter
After=containerd.service
Requires=containerd.service

[Service]
ExecStart=${EXEC_START}
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT

# nsenter into PID 1 lets systemctl etc. talk to the HOST systemd
# instead of the pod's nonexistent one. HOST_NS_FLAGS is defined near
# the top of the script so the drop_all_cached_images helper can use it.

# --- 5. Daemon-reload + start containersnapd FIRST ------------------------
# We must NOT touch containerd's config until containersnapd is verified
# alive on the host. The earlier ordering — edit containerd config →
# restart containerd → start containersnapd → wait — would on a containersnapd
# startup failure (bad --db-url, network gap, etc.) leave containerd
# pointing at a snapshotter socket that never appears. Result: the
# kubelet's pod-sandbox unpacks all hang on the dead snapshotter
# socket and the entire node is wedged for new pods (existing pods
# keep running because their snapshots are already mounted).
#
# New ordering: (a) start containersnapd, (b) wait for the socket to
# appear, (c) only then point containerd at it. If (b) fails, the
# host's containerd config is untouched and the cluster keeps
# working at the cost of P2P being inactive.
log "host: systemctl daemon-reload"
nsenter $HOST_NS_FLAGS -- systemctl daemon-reload

log "host: enabling + starting containersnapd"
nsenter $HOST_NS_FLAGS -- systemctl enable containersnapd
nsenter $HOST_NS_FLAGS -- systemctl restart containersnapd

log "waiting for containersnapd to come up before touching containerd"
for _ in $(seq 1 60); do
    if nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1 \
       && [ -S /host/run/containersnap/snapshotter.sock ]; then
        log "containersnapd active and socket present"
        break
    fi
    sleep 1
done

if ! nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1 \
   || [ ! -S /host/run/containersnap/snapshotter.sock ]; then
    echo "ERROR: containersnapd did not become active within 60s — refusing to" >&2
    echo "       reconfigure containerd because that would wedge the node" >&2
    nsenter $HOST_NS_FLAGS -- journalctl -u containersnapd -n 30 --no-pager >&2 || true
    exit 1
fi

# --- 6. NOW edit containerd config (containersnapd is verified up) --------
# The editor sets each key in the file whose plugin section containerd
# actually uses (a conf.d drop-in can replace config.toml's), and records the
# edits for revert. Then check containerd's own merge of the files before
# reloading it; if it does not use containersnap, undo the edits and stop.
case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64) arch=arm64 ;;
    *) die "unsupported architecture $(uname -m)" ;;
esac
log "editing the containerd configuration"
: > "$drop_pending_host"
python3 /opt/containersnap/update_containerd_config.py --root /host \
    --socket /run/containersnap/snapshotter.sock \
    --platforms "linux/$arch"
if ! nsenter $HOST_NS_FLAGS -- containerd config dump \
        | python3 /opt/containersnap/update_containerd_config.py --check-dump -; then
    if python3 /opt/containersnap/update_containerd_config.py --root /host --revert; then
        rm -f "$drop_pending_host"
        die "containerd's merged configuration does not use containersnap; edits undone (see docs/operate/troubleshoot.md)"
    fi
    die "containerd's merged configuration does not use containersnap, and undoing the edits failed: check /etc/containerd by hand before containerd restarts (see docs/operate/troubleshoot.md)"
fi

# Try a graceful reload first (SIGHUP). Recent containerd builds
# re-register proxy_plugins on reload, which avoids tearing down all
# the running pod shims. If the containersnap plugin doesn't show up after
# reload, fall back to a full restart.

if [ "$CONTAINERSNAP_RESTART_CONTAINERD" = "true" ]; then
    log "host: reloading containerd (SIGHUP) to pick up proxy plugin"
    nsenter $HOST_NS_FLAGS -- systemctl reload containerd || true

    registered=false
    for _ in $(seq 1 5); do
        if plugin_registered; then
            registered=true
            break
        fi
        sleep 1
    done

    if [ "$registered" = "true" ]; then
        log "containersnap snapshotter registered via reload (no restart needed)"
    else
        log "reload didn't register containersnap plugin; falling back to full restart"
        nsenter $HOST_NS_FLAGS -- systemctl restart containerd
    fi
else
    log "host: skipping containerd reload/restart (CONTAINERSNAP_RESTART_CONTAINERD=$CONTAINERSNAP_RESTART_CONTAINERD)"
fi

# --- 7. Final verification — containersnapd socket present and snapshotter
# plugin is registered with containerd. After reload, containersnapd was not
# restarted so the socket is unchanged; after restart, containersnapd has
# Requires=containerd.service so it may have been bounced. Wait for
# both conditions either way.
log "verifying containersnapd socket + containerd plugin"
for _ in $(seq 1 60); do
    if nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1 \
       && [ -S /host/run/containersnap/snapshotter.sock ] \
       && plugin_registered; then
        log "containersnapd active, socket present, snapshotter registered"
        drop_all_cached_images
        rm -f "$drop_pending_host"
        exit 0
    fi
    sleep 1
done

echo "ERROR: containersnapd socket missing or plugin not registered after install" >&2
nsenter $HOST_NS_FLAGS -- journalctl -u containersnapd -n 30 --no-pager >&2 || true
nsenter $HOST_NS_FLAGS -- ctr plugins ls 2>&1 | grep -i containersnap >&2 || true
exit 1
