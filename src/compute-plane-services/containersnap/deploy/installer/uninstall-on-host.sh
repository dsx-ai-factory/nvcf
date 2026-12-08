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
# container in revert mode (CONTAINERSNAP_MODE=revert). Undoes what
# install-on-host.sh did, without restarting or reloading containerd.
# Idempotent: safe on a clean host, a half-installed one, or again after a
# staged revert.
#
#   1. Undo the recorded containerd configuration edits
#      (update_containerd_config.py --revert) and check the merged result.
#   2. If the running containerd does not use containersnap (it never
#      started with it, or has started since without it), finish now:
#      containersnap-activate stops containersnapd, removes its files and,
#      if containerd ran with containersnap, drops the cached images.
#   3. Otherwise stage the revert: containersnapd keeps serving the running
#      containerd, and containersnap-activate finishes the revert when
#      containerd next starts (node reboot, upgrade).
#
# /var/lib/containersnap is kept: containers started while containersnap was
# the snapshotter have root filesystems built from it, and containerd keeps
# its records of those snapshots. Emptying it would empty those containers'
# filesystems, and a later install would fail to unpack images whose layers
# containerd believes are there ("parent does not exist").
# docs/operate/troubleshoot.md#coupled-wipe removes both sides together.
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
unit_host=/host/etc/systemd/system/containersnapd.service
edits_host=/host/etc/containerd/containersnap-edits.json
drop_pending_host=/host/etc/containerd/containersnap-drop-pending
revert_pending_host=/host/etc/containerd/containersnap-revert-pending
activate_host=/host/usr/local/bin/containersnap-activate
run_host=/host/run/containersnap

# containerd_runs_containersnap CMD...: CMD lists containerd's plugins. True
# unless it answered and the list has no containersnap plugin: when ctr
# fails, containerd may still use containersnapd, so the revert is staged
# rather than stopping it. ctr's whole answer is read before matching:
# `ctr ... | grep -q` under pipefail also fails when ctr dies of SIGPIPE.
# Tested by test/test_revert_check.sh.
containerd_runs_containersnap() {
    local plugins
    plugins=$("$@" 2>/dev/null) || return 0
    grep -E '[[:space:]]containersnap[[:space:]]' >/dev/null <<<"$plugins"
}

log "starting revert on $(hostname)"
log "  containersnapd binary:   $([ -f $bin_host ] && echo present || echo absent)"
log "  containersnapd unit:     $([ -f $unit_host ] && echo present || echo absent)"
log "  edits record:            $([ -f $edits_host ] && echo present || echo absent)"
log "  revert already staged:   $([ -e $revert_pending_host ] && echo yes || echo no)"

# 1. Undo the containerd configuration edits, and check containerd's merged
# configuration no longer names containersnap. A failed check leaves the node
# as it was.
log "[1/3] reverting the containerd configuration"
python3 /opt/containersnap/update_containerd_config.py --root /host --revert
if ! nsenter $HOST_NS_FLAGS -- containerd config dump \
        | python3 /opt/containersnap/update_containerd_config.py --check-dump - --want absent; then
    echo "[containersnap-revert] FATAL: containerd's merged configuration still names containersnap" >&2
    echo "[containersnap-revert]        (containerd config dump); fix it by hand, then re-run revert." >&2
    exit 1
fi

if [ ! -f "$bin_host" ] && [ ! -f "$unit_host" ] && [ ! -f "$activate_host" ]; then
    log "containersnap is not installed on this node; nothing more to do"
    rm -f "$drop_pending_host" "$revert_pending_host"
    exit 0
fi

# 2./3. containerd keeps the snapshotter it started with. The marker tells
# containersnap-activate what to finish, now or at containerd's next start.
# A drop marker still present means containerd never ran with containersnap:
# its cached images were never unpacked under it and are kept.
if [ -e "$drop_pending_host" ] && [ ! -e "$revert_pending_host" ]; then
    echo keep-images > "$revert_pending_host"
else
    [ -e "$revert_pending_host" ] || : > "$revert_pending_host"
fi
rm -f "$drop_pending_host"

if containerd_runs_containersnap nsenter $HOST_NS_FLAGS -- ctr plugins ls; then
    log "[2/3] the running containerd uses containersnap; containerd is not restarted"
    log "[3/3] revert staged: containersnapd keeps serving until containerd next starts"
    log "      (node reboot or containerd upgrade), when containersnap-activate"
    log "      stops it and removes its files"
    exit 0
fi

log "[2/3] the running containerd does not use containersnap; finishing now"
if [ -x "$activate_host" ]; then
    nsenter $HOST_NS_FLAGS -- /usr/local/bin/containersnap-activate || true
else
    # An install from before containersnap-activate: do its part here.
    nsenter $HOST_NS_FLAGS -- systemctl disable --now containersnapd >/dev/null 2>&1 || true
    rm -f "$bin_host" /host/usr/local/bin/mkfs.erofs "$unit_host" \
          /host/etc/systemd/system/multi-user.target.wants/containersnapd.service \
          "$revert_pending_host"
fi
nsenter $HOST_NS_FLAGS -- systemctl daemon-reload || warn "systemctl daemon-reload failed"

log "[3/3] emptying $run_host; keeping /var/lib/containersnap"
[ -d "$run_host" ] && find "$run_host" -xdev -mindepth 1 -delete 2>/dev/null || true

if [ -e "$revert_pending_host" ] || [ -f "$bin_host" ]; then
    warn "revert did not finish: $(ls "$revert_pending_host" "$bin_host" 2>/dev/null | tr '\n' ' ')"
    exit 1
fi
log "revert complete on $(hostname)"
