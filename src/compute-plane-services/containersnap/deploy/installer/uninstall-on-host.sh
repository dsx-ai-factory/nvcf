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

# uninstall-on-host.sh — remove containersnapd from one containerd node,
# leaving every image and container as it is. containerd is not restarted.
#
# Runs in the installer DaemonSet's init container in revert mode
# (CONTAINERSNAP_MODE=revert), or on the node through deploy/uninstall.sh.
# Idempotent: safe on a clean node and after a revert that stopped part way.
#
#   1. Stop containersnapd, so it puts nothing back.
#   2. `containersnapd --mode containerd-revert` with the unit's own
#      arguments: takes the pull trigger out of every hosts.toml, then turns
#      each injected layer into plain files in its containerd snapshot
#      (copy, then unmount the erofs image). Containers keep running: their
#      overlay mounts hold the layers they started with.
#   3. Only when no injected layer remains: remove the unit and binaries.
#      Otherwise start containersnapd again (it must put the layers back
#      after a reboot) and fail, so the revert is retried.
#
# The data root is kept; nothing reads it after a revert. It is printed so
# it can be removed by hand.

set -euo pipefail

log()  { echo "[containersnap-revert] $*"; }
die()  { echo "[containersnap-revert] FATAL: $*" >&2; exit 1; }

H="${CONTAINERSNAP_HOST_ROOT-/host}"
if [ "${CONTAINERSNAP_ON_HOST:-0}" = 1 ]; then
    host() { "$@"; }
else
    host() { nsenter --target 1 --mount --uts --ipc --net --pid -- "$@"; }
fi

bin_host="$H/usr/local/bin/containersnapd"
unit_host="$H/etc/systemd/system/containersnapd.service"

if host test -e /etc/containerd/containersnap-edits.json \
        || host test -e /usr/local/bin/containersnap-activate; then
    die "an earlier containersnap release (proxy snapshotter) is installed; revert it with that release:
  docs/operate/containerd.md#from-an-earlier-release"
fi
if [ ! -f "$unit_host" ] && [ ! -f "$bin_host" ]; then
    log "containersnapd is not installed; nothing to do"
    exit 0
fi
[ -f "$unit_host" ] || die "${bin_host#"$H"} is present without its unit; remove it by hand"
[ -f "$bin_host" ] || die "${unit_host#"$H"} is present without its binary; remove it by hand"

# revert_args UNIT: the unit's ExecStart arguments, in revert mode (tested
# by test/test_revert_args.sh).
revert_args() {
    sed -n 's/^ExecStart=[^ ]*containersnapd //p' "$1" | head -1 \
        | sed 's/--mode containerd\( \|$\)/--mode containerd-revert\1/'
}
args=$(revert_args "$unit_host")
case " $args " in
*" --mode containerd-revert "*) ;;
*) die "no containerd-mode ExecStart in ${unit_host#"$H"}" ;;
esac
data_root=$(awk '{ for (i = 1; i < NF; i++) if ($i == "--data-root") { print $(i+1); exit } }' <<<"$args")

log "[1/3] stopping containersnapd"
host systemctl stop containersnapd

log "[2/3] removing the pull trigger and turning injected layers into plain files"
# shellcheck disable=SC2086 # the unit's arguments, split as systemd splits them
if ! host /usr/local/bin/containersnapd $args; then
    log "starting containersnapd again: it must keep restoring the remaining layers"
    host systemctl start containersnapd || true
    die "revert did not finish (above); run it again"
fi

log "[3/3] removing containersnapd"
host systemctl disable containersnapd >/dev/null 2>&1 || true
rm -f "$unit_host" "$bin_host" "$H/usr/local/bin/mkfs.erofs"
host systemctl daemon-reload
log "revert complete; containerd was not restarted"
log "the data root ${data_root:-/var/lib/containersnap} is no longer used and may be removed"
