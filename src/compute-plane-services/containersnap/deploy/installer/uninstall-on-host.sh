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

# uninstall-on-host.sh — runs INSIDE the installer DaemonSet's init
# container in revert mode (CONTAINERSNAP_MODE=revert). Undoes everything
# install-on-host.sh did to the host. Idempotent — safe to run on a
# clean host (no-op) or on a half-installed host (cleans up what's there).
#
# Sequence:
#   1. Undo the recorded containerd configuration edits
#      (update_containerd_config.py --revert) and check the merged result
#   2. Restart containerd to pick up the reverted config, if it still has
#      the containersnap plugin
#   3. Stop + disable containersnapd systemd unit
#
# containerd is restarted before containersnapd stops. The other way round,
# a revert interrupted between the two (its pod deleted, as happened on a
# test node) left containerd using a snapshotter that was gone: no pod could
# start on the node, the revert pod included. In this order every
# interruption leaves a working node, and a re-run finishes the revert.
#   4. Remove containersnapd binary, mkfs.erofs binary, systemd unit
#   5. Empty /run/containersnap (/var/lib/containersnap is kept; see step 5)
#   6. Remove cached containersnap-installer image (so a fresh install pulls
#      fresh content under the now-restored default snapshotter)
#
# containersnap snapshots are not removed through containerd first:
# containersnapd's Remove does not check whether a running container uses
# the snapshot, so removing them could take a running container's root
# filesystem.
#
# Required hostPath mounts: same as install-on-host.sh.
# nsenter requires hostPID:true + privileged.

set -euo pipefail

log()  { echo "[containersnap-revert] $*"; }
warn() { echo "[containersnap-revert] WARN: $*" >&2; }

require() {
    local what="$1"
    if [ ! -e "$what" ]; then
        echo "[containersnap-revert] FATAL: $what is not mounted; check DaemonSet hostPath volumes" >&2
        exit 1
    fi
}
require /host/usr/local/bin
require /host/etc/systemd/system
require /host/etc/containerd

HOST_NS_FLAGS="--target 1 --mount --uts --ipc --net --pid"

bin_host=/host/usr/local/bin/containersnapd
mkfs_host=/host/usr/local/bin/mkfs.erofs
unit_host=/host/etc/systemd/system/containersnapd.service
unit_link=/host/etc/systemd/system/multi-user.target.wants/containersnapd.service
config_host=/host/etc/containerd/config.toml
edits_host=/host/etc/containerd/containersnap-edits.json
drop_pending_host=/host/etc/containerd/containersnap-drop-pending
state_host=/host/var/lib/containersnap
run_host=/host/run/containersnap

log "starting revert on $(hostname)"
log "host state before revert:"
log "  containersnapd binary:      $([ -f $bin_host ] && echo present || echo absent)"
log "  containersnapd unit:        $([ -f $unit_host ] && echo present || echo absent)"
log "  containerd config:    $(grep -q containersnap $config_host 2>/dev/null && echo 'has containersnap' || echo 'no containersnap')"
log "  containerd edits record: $([ -f $edits_host ] && echo present || echo absent)"
log "  /var/lib/containersnap:     $([ -d $state_host ] && echo present || echo absent)"

# 1. Undo the containerd configuration edits, and check containerd's merged
# configuration no longer names containersnap. A failed check leaves the node
# as it was: still served by containersnapd, and containerd not restarted.
log "[1/6] reverting the containerd configuration"
python3 /opt/containersnap/update_containerd_config.py --root /host --revert
if ! nsenter $HOST_NS_FLAGS -- containerd config dump \
        | python3 /opt/containersnap/update_containerd_config.py --check-dump - --want absent; then
    echo "[containersnap-revert] FATAL: containerd's merged configuration still names containersnap" >&2
    echo "[containersnap-revert]        (containerd config dump); fix it by hand, then re-run revert." >&2
    exit 1
fi

# 2. Restart containerd to load the reverted configuration, only while the
# running containerd still has the containersnap plugin: a revert that runs
# again (an init container retry) must not restart containerd each time.
#
# containerd_needs_restart CMD...: CMD lists containerd's plugins. True unless
# it answered and the list has no containersnap plugin. ctr's whole answer is
# read before matching: `ctr ... | grep -q` under pipefail also fails when
# ctr fails or dies of SIGPIPE, and that skipped this restart on a node.
# Tested by test/test_containerd_restart_check.sh.
containerd_needs_restart() {
    local plugins
    plugins=$("$@" 2>/dev/null) || return 0
    grep -qE '[[:space:]]containersnap[[:space:]]' <<<"$plugins"
}
if containerd_needs_restart nsenter $HOST_NS_FLAGS -- ctr plugins ls; then
    log "[2/6] restarting containerd"
    nsenter $HOST_NS_FLAGS -- systemctl restart containerd
    ready=false
    for _ in $(seq 1 30); do
        if nsenter $HOST_NS_FLAGS -- ctr version >/dev/null 2>&1; then
            ready=true
            break
        fi
        sleep 1
    done
    if $ready; then
        log "[2/6] containerd responsive"
    else
        warn "[2/6] containerd did not respond within 30s — continuing anyway"
    fi
else
    log "[2/6] containerd no longer has the containersnap plugin; not restarting it"
fi

# 3. Stop + disable containersnapd
if nsenter $HOST_NS_FLAGS -- systemctl list-unit-files containersnapd.service >/dev/null 2>&1; then
    log "[3/6] stopping containersnapd"
    nsenter $HOST_NS_FLAGS -- systemctl stop containersnapd 2>&1 || \
        warn "systemctl stop containersnapd returned non-zero (already stopped?)"
    log "[3/6] disabling containersnapd"
    nsenter $HOST_NS_FLAGS -- systemctl disable containersnapd 2>&1 || \
        warn "systemctl disable containersnapd returned non-zero (already disabled?)"
else
    log "[3/6] no containersnapd unit found, skipping stop/disable"
fi

# 4. Remove binaries + systemd unit
log "[4/6] removing containersnapd binaries + systemd unit"
rm -f "$bin_host" "$mkfs_host" "$unit_host" "$unit_link" "$drop_pending_host"

# 5. Empty /run/containersnap; keep /var/lib/containersnap. Containers
# started while containersnap was the snapshotter have root filesystems
# built from directories there, and containerd keeps its records of those
# snapshots: without containersnap it cannot remove them. Emptying the
# directory would empty those containers' filesystems, and a later install
# would fail to unpack any image whose layers containerd still believes are
# there ("parent does not exist"). A later install uses the directory as it
# is; docs/operate/troubleshoot.md#coupled-wipe removes both sides together.
log "[5/6] emptying $run_host; keeping $state_host ($(du -sh "$state_host" 2>/dev/null | cut -f1))"
[ -d "$run_host" ] && find "$run_host" -xdev -mindepth 1 -delete 2>/dev/null || true

# 6. Force re-pull of the installer image on next install attempt.
# Without this, kubelet will still see the image cached under the OLD
# default snapshotter (containersnap). After revert, default is overlayfs again,
# and the cached image's snapshot under containersnap is orphan. Better to drop
# the cached image entirely so a future install pulls + extracts under
# the now-restored default snapshotter cleanly. (This is the same root
# cause as the snapshotter-switch race we hit on first install.) ctr, not
# crictl: ctr ships with containerd, crictl is often absent.
log "[6/6] removing cached containersnap-installer images so next install pulls fresh"
images=$(nsenter $HOST_NS_FLAGS -- ctr -n k8s.io images ls -q 2>/dev/null \
         | grep containersnap-installer || true)
if [ -n "$images" ]; then
    for img in $images; do
        log "  rmi $img"
        nsenter $HOST_NS_FLAGS -- ctr -n k8s.io images rm "$img" >/dev/null 2>&1 || \
            warn "could not remove $img"
    done
else
    log "  no containersnap-installer image cached"
fi

# Final state report
log ""
log "host state after revert:"
log "  containersnapd binary:      $([ -f $bin_host ] && echo present || echo absent)"
log "  containersnapd unit:        $([ -f $unit_host ] && echo present || echo absent)"
log "  containerd config:    $(grep -q containersnap $config_host 2>/dev/null && echo 'STILL HAS containersnap' || echo 'clean')"
log "  /var/lib/containersnap:     kept"
log "revert complete on $(hostname)"
