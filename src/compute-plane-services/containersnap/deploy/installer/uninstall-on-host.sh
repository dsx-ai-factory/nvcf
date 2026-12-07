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
#   0. Drain containersnap-namespace snapshots from containerd's meta.db via
#      ctr. Done WHILE containersnapd is still serving so each
#      Remove call routes through the proxy plugin and clears both
#      sides (containerd's bookkeeping + containersnap's redb). Without this,
#      every uninstall leaves orphan refs that become landmines for any
#      future containersnap install or any switch to a different snapshotter.
#   1. Stop + disable containersnapd systemd unit
#   2. Restore /etc/containerd/config.toml from .bak (or warn if missing)
#   3. Restart containerd to pick up the reverted config
#   4. Remove containersnapd binary, mkfs.erofs binary, systemd unit
#   5. Remove /var/lib/containersnap and /run/containersnap
#   6. Remove cached containersnap-installer image (so a fresh install pulls
#      fresh content under the now-restored default snapshotter)
#
# Optional env vars:
#   CONTAINERSNAP_DRAIN_TIMEOUT  Seconds to spend draining snapshots before
#                          giving up. Default: 60. Set to 0 to skip the
#                          drain (revert-force semantics — only do this
#                          on a node where containersnapd is already wedged
#                          and you accept the orphan-refs cost).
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
bak_host=/host/etc/containerd/config.toml.bak
state_host=/host/var/lib/containersnap
run_host=/host/run/containersnap

log "starting revert on $(hostname)"
log "host state before revert:"
log "  containersnapd binary:      $([ -f $bin_host ] && echo present || echo absent)"
log "  containersnapd unit:        $([ -f $unit_host ] && echo present || echo absent)"
log "  containerd config:    $(grep -q containersnap $config_host 2>/dev/null && echo 'has containersnap' || echo 'no containersnap')"
log "  containerd config.bak:$([ -f $bak_host ] && echo present || echo absent)"
log "  /var/lib/containersnap:     $([ -d $state_host ] && echo present || echo absent)"

# 0. Drain containersnap-namespace snapshots from containerd's meta.db via
# ctr. This is critical for clean uninstall: without it,
# containerd's meta.db retains snapshot refs in containersnap's namespace.
# Those refs are landmines for any future containersnap install (drift fence
# will fire) or for switching to a different snapshotter
# (every new pod extract fails with `parent does not exist`).
#
# We do this BEFORE stopping containersnapd because the snapshotter API is
# a proxy plugin — Remove RPCs route through containersnap's gRPC to clean
# both containerd's bookkeeping and containersnap's redb atomically. Once
# containersnapd is stopped there's no proxy to remove through.
#
# Best-effort: failures here log warnings but don't block the revert.
# A node with containersnapd already wedged can set CONTAINERSNAP_DRAIN_TIMEOUT=0
# to skip this step entirely (revert-force semantics).
drain_containersnap_snapshots() {
    local timeout="${CONTAINERSNAP_DRAIN_TIMEOUT:-60}"
    if [ "$timeout" = "0" ]; then
        log "[0/7] CONTAINERSNAP_DRAIN_TIMEOUT=0 — skipping snapshot drain (force mode)"
        return 0
    fi

    # If containersnapd isn't active we can't drain via the proxy. Skip with
    # a clear warning so operators understand orphan refs may remain.
    if ! nsenter $HOST_NS_FLAGS -- systemctl is-active containersnapd >/dev/null 2>&1; then
        warn "[0/7] containersnapd not active; skipping snapshot drain."
        warn "      Orphan refs may remain in containerd meta.db. Future containersnap"
        warn "      installs will hit the startup self-fence until"
        warn "      the coupled wipe in docs/operate/troubleshoot.md is performed."
        return 0
    fi

    # Confirm ctr can reach containerd. If not, no point trying the
    # per-namespace walk.
    if ! nsenter $HOST_NS_FLAGS -- ctr version >/dev/null 2>&1; then
        warn "[0/7] ctr version failed; skipping snapshot drain"
        return 0
    fi

    local namespaces
    namespaces=$(nsenter $HOST_NS_FLAGS -- ctr namespaces ls -q 2>/dev/null || true)
    if [ -z "$namespaces" ]; then
        log "[0/7] no containerd namespaces — nothing to drain"
        return 0
    fi

    local drained=0
    local skipped=0
    local deadline=$(( $(date +%s) + timeout ))
    for ns in $namespaces; do
        # ctr's --snapshotter is a top-level flag, not per-subcommand.
        # The output of `snapshots ls` is "KEY KIND PARENT LABELS"
        # (header line first). Skip the header, grab the key column.
        local keys
        keys=$(nsenter $HOST_NS_FLAGS -- ctr --namespace="$ns" --snapshotter=containersnap snapshots ls 2>/dev/null \
               | tail -n +2 | awk '{print $1}' | grep -v '^$' || true)
        if [ -z "$keys" ]; then
            continue
        fi
        local count
        count=$(echo "$keys" | wc -l)
        log "[0/7] draining $count containersnap snapshots in namespace $ns"
        while IFS= read -r key; do
            [ -z "$key" ] && continue
            if [ "$(date +%s)" -ge "$deadline" ]; then
                warn "[0/7] drain timeout (${timeout}s) reached; $(( count - drained )) snapshots left in $ns"
                break 2
            fi
            if nsenter $HOST_NS_FLAGS -- ctr --namespace="$ns" --snapshotter=containersnap \
                   snapshots rm "$key" 2>/dev/null; then
                drained=$(( drained + 1 ))
            else
                # Most likely: key is mounted by a running container.
                # containerd will GC the snapshot when the container
                # exits. Surfacing this lets operators understand why
                # full drain didn't happen but isn't a revert blocker.
                skipped=$(( skipped + 1 ))
            fi
        done <<< "$keys"
    done

    log "[0/7] drain complete: removed=$drained, skipped=$skipped (in-use)"
    if [ "$skipped" -gt 0 ]; then
        warn "      $skipped snapshot(s) skipped because they're in use by running containers."
        warn "      These orphan refs will linger in containerd meta.db until those"
        warn "      containers exit. For a guaranteed clean revert, kubectl drain"
        warn "      the node first, then re-run revert."
    fi
}

drain_containersnap_snapshots

# 1. Stop + disable containersnapd
if nsenter $HOST_NS_FLAGS -- systemctl list-unit-files containersnapd.service >/dev/null 2>&1; then
    log "[1/7] stopping containersnapd"
    nsenter $HOST_NS_FLAGS -- systemctl stop containersnapd 2>&1 || \
        warn "systemctl stop containersnapd returned non-zero (already stopped?)"
    log "[1/7] disabling containersnapd"
    nsenter $HOST_NS_FLAGS -- systemctl disable containersnapd 2>&1 || \
        warn "systemctl disable containersnapd returned non-zero (already disabled?)"
else
    log "[1/7] no containersnapd unit found, skipping stop/disable"
fi

# 2. Restore containerd config from .bak
# .bak is the pristine pre-install copy made by update_containerd_config.py.
# If it's missing, the install never wrote one — possibly install was abandoned
# at a very early stage, or someone hand-rolled the install. Skip and warn.
if [ -f "$bak_host" ]; then
    log "[2/7] restoring $config_host from .bak"
    # Keep the modified version as a safety copy so the user can inspect if
    # anything goes wrong with the revert.
    if [ -f "$config_host" ]; then
        cp "$config_host" "${config_host}.preundo.$(date -u +%s)"
    fi
    mv "$bak_host" "$config_host"
elif [ -f "$config_host" ] && grep -q containersnap "$config_host" 2>/dev/null; then
    warn "[2/7] no .bak file but config has containersnap references — manual cleanup needed."
    warn "      Skipping config revert. The DS will fail next install until you"
    warn "      manually remove the [proxy_plugins.containersnap] block + restore snapshotter defaults."
else
    log "[2/7] no .bak and no containersnap config — nothing to revert"
fi

# 3. Restart containerd to load reverted config
log "[3/7] restarting containerd"
nsenter $HOST_NS_FLAGS -- systemctl restart containerd

# Wait for containerd to be responsive
log "[3/7] waiting for containerd CRI"
ready=false
for _ in $(seq 1 30); do
    if nsenter $HOST_NS_FLAGS -- crictl info >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 1
done
if $ready; then
    log "[3/7] containerd CRI responsive"
else
    warn "[3/7] containerd CRI did not respond within 30s — continuing anyway"
fi

# 4. Remove binaries + systemd unit
log "[4/7] removing containersnapd binaries + systemd unit"
rm -f "$bin_host" "$mkfs_host" "$unit_host" "$unit_link"

# 5. Remove state directories
log "[5/7] removing $state_host and $run_host"
rm -rf "$state_host" "$run_host"

# 6. Force re-pull of the installer image on next install attempt.
# Without this, kubelet will still see the image cached under the OLD
# default snapshotter (containersnap). After revert, default is overlayfs again,
# and the cached image's snapshot under containersnap is orphan. Better to drop
# the cached image entirely so a future install pulls + extracts under
# the now-restored default snapshotter cleanly. (This is the same root
# cause as the snapshotter-switch race we hit on first install.)
log "[6/7] removing cached containersnap-installer images so next install pulls fresh"
images=$(nsenter $HOST_NS_FLAGS -- crictl images 2>/dev/null \
         | awk '/containersnap-installer/ {print $3}' | sort -u || true)
if [ -n "$images" ]; then
    for img in $images; do
        log "  rmi $img"
        nsenter $HOST_NS_FLAGS -- crictl rmi "$img" 2>&1 || \
            warn "could not remove $img (image in use?)"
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
log "  /var/lib/containersnap:     $([ -d $state_host ] && echo present || echo absent)"
log "revert complete on $(hostname)"
