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

# install-on-host.sh — install containersnapd for containerd on one node.
#
# Runs inside the installer DaemonSet's init container (host paths under
# /host, host commands through nsenter into PID 1), or on the node itself
# through deploy/install.sh (CONTAINERSNAP_HOST_ROOT= CONTAINERSNAP_ON_HOST=1).
#
# containerd is never restarted, reloaded or reconfigured. containersnapd
# works with containerd as configured: it lists its pull trigger in the
# registries' hosts.toml (read on every pull) and injects layers through
# containerd's snapshots API. This script only checks containerd's
# configuration allows that (containerd_config.py), installs the binaries
# and the systemd unit, and (re)starts containersnapd.
# See docs/operate/containerd.md.
#
# Inputs (environment; the DaemonSet template sets them):
#   CONTAINERSNAP_PEER          — optional --peer arg
#   CONTAINERSNAP_REGISTRY      — optional --registry arg
#   CONTAINERSNAP_DB_URL        — optional --db-url arg (etcd endpoints)
#   CONTAINERSNAP_DB_TOKEN      — optional etcd user:password
#   CONTAINERSNAP_DB_BACKEND    — DB backend (default etcd)
#   CONTAINERSNAP_SEED_PEER     — optional mesh seed peer(s). Non-empty selects
#                                 --db-backend mesh and overrides CONTAINERSNAP_DB_*.
#   CONTAINERSNAP_MESH_PORT     — mesh gRPC listen port (default 9881)
#   CONTAINERSNAP_ALLOW_REFS    — comma-separated allow-list (default docker.io/,nvcr.io/);
#                                 its registries get the pull trigger
#   CONTAINERSNAP_HTTP_PORT     — HTTP transfer port (default 9880)
#   CONTAINERSNAP_BT_PORT       — BitTorrent peer-wire port, 0 = disabled (default 0)
#   CONTAINERSNAP_TRIGGER_PORT  — pull trigger port on 127.0.0.1 (default 19891)
#   CONTAINERSNAP_EROFS_CACHE_CAP_BYTES — disk cap, 0 = unlimited (default 0)
#   CONTAINERSNAP_DATA_ROOT     — state directory (default /var/lib/containersnap)
#   CONTAINERSNAP_HOST_ROOT     — where the host's / is (default /host; empty on the host)
#   CONTAINERSNAP_ON_HOST       — 1: run host commands directly, not through nsenter
#   CONTAINERSNAP_BIN_DIR       — where containersnapd and mkfs.erofs are
#                                 (default /opt/containersnap/bin)
#
# In the DaemonSet: hostPath mounts of /usr/local/bin, /etc/systemd/system
# and /etc/containerd under /host; hostPID and privileged, for nsenter.

set -euo pipefail

log()  { echo "[containersnap-installer] $*"; }
die()  { echo "[containersnap-installer] FATAL: $*" >&2; exit 1; }

H="${CONTAINERSNAP_HOST_ROOT-/host}"
if [ "${CONTAINERSNAP_ON_HOST:-0}" = 1 ]; then
    host() { "$@"; }
else
    host() { nsenter --target 1 --mount --uts --ipc --net --pid -- "$@"; }
fi
SELF_DIR="$(cd "$(dirname "$0")" && pwd)"
BIN_DIR="${CONTAINERSNAP_BIN_DIR:-/opt/containersnap/bin}"
# Beside this script in the installer image; one level up in the repository.
CHECKER="$SELF_DIR/containerd_config.py"
[ -f "$CHECKER" ] || CHECKER="$SELF_DIR/../containerd_config.py"

: "${CONTAINERSNAP_ALLOW_REFS:=docker.io/,nvcr.io/}"
: "${CONTAINERSNAP_HTTP_PORT:=9880}"
: "${CONTAINERSNAP_BT_PORT:=0}"
: "${CONTAINERSNAP_TRIGGER_PORT:=19891}"
: "${CONTAINERSNAP_EROFS_CACHE_CAP_BYTES:=0}"
: "${CONTAINERSNAP_DATA_ROOT:=/var/lib/containersnap}"

bin_host="$H/usr/local/bin/containersnapd"
mkfs_host="$H/usr/local/bin/mkfs.erofs"
unit_host="$H/etc/systemd/system/containersnapd.service"

for d in "$H/usr/local/bin" "$H/etc/systemd/system"; do
    [ -d "$d" ] || die "$d is missing; check the DaemonSet hostPath volumes"
done
[ -x "$BIN_DIR/containersnapd" ] || die "no containersnapd in $BIN_DIR"
[ -f "$CHECKER" ] || die "containerd_config.py not found beside $0"

# --- 1. Earlier releases: the proxy snapshotter --------------------------
# Earlier releases made containersnapd containerd's snapshotter by editing
# its configuration. Leaving that needs the earlier release's revert and a
# containerd start, which this installer never causes.
legacy=""
for f in /etc/containerd/containersnap-edits.json \
         /usr/local/bin/containersnap-activate \
         /etc/systemd/system/containerd.service.d/50-containersnap.conf; do
    if host test -e "$f"; then legacy+=" $f"; fi
done
if [ -n "$legacy" ]; then
    die "an earlier containersnap release (proxy snapshotter) is installed:${legacy}.
  Revert it with that release first: docs/operate/containerd.md#from-an-earlier-release"
fi

# --- 2. containerd's configuration, as it runs ----------------------------
dump=$(host containerd config dump) || die "containerd config dump failed; is containerd installed?"
rc=0
cfg=$(python3 "$CHECKER" <<<"$dump") || rc=$?
case $rc in
0) ;;
3) die "containerd runs the earlier containersnap snapshotter: docs/operate/containerd.md#from-an-earlier-release" ;;
*) die "containerd's configuration does not allow containersnapd (above): docs/operate/containerd.md#requirements" ;;
esac
{ read -r ctrd_root; read -r config_path; read -r snapshotter; } <<<"$cfg"
log "containerd: root $ctrd_root, config_path $config_path, snapshotter $snapshotter"

# --- 3. Data root ---------------------------------------------------------
# Injected layers are erofs images under the data root, mounted into
# containerd's snapshots. Moving the data root out from under them would
# leave those snapshots empty after the next reboot.
# data_root_of UNIT: the --data-root on UNIT's ExecStart line (tested by
# test/test_unit_args.sh).
data_root_of() {
    awk '/^ExecStart=/ { for (i = 1; i < NF; i++) if ($i == "--data-root") { print $(i+1); exit } }' "$1"
}
existing_root=""
[ -f "$unit_host" ] && existing_root=$(data_root_of "$unit_host")
if [ -n "$existing_root" ] && [ "$existing_root" != "$CONTAINERSNAP_DATA_ROOT" ]; then
    injected=$(host cat "$existing_root/containerd/injected.json" 2>/dev/null || true)
    if [ -n "$injected" ] && [ "$injected" != "[]" ]; then
        die "containersnapd has injected layers under $existing_root; revert before moving the data root to $CONTAINERSNAP_DATA_ROOT
  (docs/operate/containerd.md#moving-the-data-root)"
    fi
fi

# --- 4. Binaries ----------------------------------------------------------
# install(1) replaces the file: a running containersnapd keeps its copy
# until it is restarted below.
changed=false
install_if_changed() {
    if ! cmp -s "$1" "$2"; then
        install -m 0755 "$1" "$2"
        changed=true
        log "installed ${2#"$H"}"
    fi
}
install_if_changed "$BIN_DIR/containersnapd" "$bin_host"
if [ -x "$BIN_DIR/mkfs.erofs" ]; then
    install_if_changed "$BIN_DIR/mkfs.erofs" "$mkfs_host"
elif ! host sh -c 'command -v mkfs.erofs' >/dev/null; then
    die "mkfs.erofs is not on the host's PATH (erofs-utils)"
fi

# --- 5. The unit ----------------------------------------------------------
exec_start="/usr/local/bin/containersnapd --mode containerd"
exec_start+=" --data-root ${CONTAINERSNAP_DATA_ROOT}"
exec_start+=" --containerd-root ${ctrd_root}"
exec_start+=" --containerd-config-path ${config_path}"
exec_start+=" --containerd-trigger-port ${CONTAINERSNAP_TRIGGER_PORT}"
exec_start+=" --allow-refs ${CONTAINERSNAP_ALLOW_REFS}"
exec_start+=" --http-port ${CONTAINERSNAP_HTTP_PORT}"
if [ -n "${CONTAINERSNAP_BT_PORT}" ] && [ "${CONTAINERSNAP_BT_PORT}" != 0 ]; then
    exec_start+=" --bt-port ${CONTAINERSNAP_BT_PORT}"
fi
exec_start+=" --erofs-cache-cap-bytes ${CONTAINERSNAP_EROFS_CACHE_CAP_BYTES}"
if [ -n "${CONTAINERSNAP_PEER:-}" ]; then
    exec_start+=" --peer ${CONTAINERSNAP_PEER}"
fi
if [ -n "${CONTAINERSNAP_REGISTRY:-}" ]; then
    exec_start+=" --registry ${CONTAINERSNAP_REGISTRY}"
fi
# Mesh and DB-backed discovery are exclusive; mesh wins when a seed is set.
if [ -n "${CONTAINERSNAP_SEED_PEER:-}" ]; then
    exec_start+=" --db-backend mesh --seed-peer ${CONTAINERSNAP_SEED_PEER}"
    exec_start+=" --mesh-port ${CONTAINERSNAP_MESH_PORT:-9881}"
elif [ -n "${CONTAINERSNAP_DB_URL:-}" ]; then
    exec_start+=" --db-url ${CONTAINERSNAP_DB_URL} --db-backend ${CONTAINERSNAP_DB_BACKEND:-etcd}"
    if [ -n "${CONTAINERSNAP_DB_TOKEN:-}" ]; then
        exec_start+=" --db-token ${CONTAINERSNAP_DB_TOKEN}"
    fi
fi

# Type=notify and ordered before containerd: at boot containersnapd puts
# the injected layers' mounts back before containerd starts, and reports
# ready only then. Neither requires the other: if containersnapd fails,
# containerd starts anyway and pulls go to the registries.
unit="[Unit]
Description=containersnapd: container image layers from peers, for containerd
Documentation=https://github.com/NVIDIA/nvcf/tree/main/src/compute-plane-services/containersnap/docs/operate/containerd.md
After=local-fs.target
Before=containerd.service kubelet.service

[Service]
Type=notify
ExecStart=${exec_start}
Restart=always
RestartSec=3
TimeoutStartSec=300

[Install]
WantedBy=multi-user.target"
if [ "$(cat "$unit_host" 2>/dev/null)" != "$unit" ]; then
    printf '%s\n' "$unit" > "$unit_host"
    changed=true
    log "wrote ${unit_host#"$H"}"
fi

# --- 6. (Re)start ---------------------------------------------------------
# Restarting containersnapd touches no container: the mounts stay, and
# pulls during the restart find the trigger closed (connection refused) and
# go to the next host in hosts.toml.
host systemctl daemon-reload
host systemctl enable containersnapd >/dev/null 2>&1
if $changed || ! host systemctl is-active --quiet containersnapd; then
    log "starting containersnapd"
    # Type=notify: returns once containersnapd reports ready.
    if ! host systemctl restart containersnapd; then
        host journalctl -u containersnapd -n 30 --no-pager >&2 || true
        die "containersnapd did not start"
    fi
fi
host systemctl is-active --quiet containersnapd || die "containersnapd is not active"
log "containersnapd is running; containerd was not restarted"
