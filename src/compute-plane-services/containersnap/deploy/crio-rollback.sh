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

# crio-rollback.sh: undo crio-install.sh on this node, without restarting
# CRI-O. Safe to run twice.
#
#   sudo bash <data root>/crio-rollback.sh [--keep-data] [--data-root DIR]
#
# The data root is read from containersnapd.service; --data-root is needed
# only if that unit is gone and the install did not use the default
# (/var/lib/containersnap).
#
# Steps:
#   1. remove the registries.conf drop-in and its path unit; reload CRI-O
#      (SIGHUP). No new pull goes through containersnap from here on.
#   2. stop containersnapd and revert every layer it injected into CRI-O's
#      store (containersnapd --mode crio-revert): copy the layer's files into
#      a plain directory and swap it in for the link to the erofs mount.
#      Images and running containers stay as they are. If a copy would cross
#      the disk's free-space floor, or a layer's erofs image is missing, stop
#      here with containersnapd running again: free space (or remove the
#      images named), then run this again.
#   3. remove containersnapd, its unit and, unless --keep-data, the data root.

set -uo pipefail
# modprobe, losetup and ss live in sbin, which a minimal PATH may lack.
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

BIN=/usr/local/bin/containersnapd
UNIT=/etc/systemd/system/containersnapd.service
REG_UNIT=containersnap-registries
CONF=/etc/containers/storage.conf
KEEP_DATA=0
DATA_ROOT=
while [ $# -gt 0 ]; do
    case "$1" in
        --keep-data) KEEP_DATA=1; shift ;;
        --data-root) DATA_ROOT="${2%/}"; shift 2 ;;
        *) echo "usage: $0 [--keep-data] [--data-root DIR]" >&2; exit 2 ;;
    esac
done
[ -n "$DATA_ROOT" ] || DATA_ROOT=$(sed -n 's/.* --data-root \([^ ]*\).*/\1/p' "$UNIT" 2>/dev/null | head -1)
[ -n "$DATA_ROOT" ] || DATA_ROOT=/var/lib/containersnap
WORK=$DATA_ROOT/crio

say() { echo "crio-rollback: $*"; }

EDITOR_PY=$DATA_ROOT/update_crio_config.py
[ -f "$EDITOR_PY" ] || EDITOR_PY="$(dirname "$0")/update_crio_config.py"

# 1. registries.conf drop-in
for u in "$REG_UNIT.path" "$REG_UNIT.service"; do
    if [ -f "/etc/systemd/system/$u" ]; then
        systemctl disable --no-reload --now "$u" 2>/dev/null
        rm -f "/etc/systemd/system/$u"
    fi
done
if python3 "$EDITOR_PY" registries --remove --changed-exit-code 10; [ $? = 10 ]; then
    if systemctl is-active --quiet crio; then
        systemctl reload crio && say "CRI-O reloaded without the pull trigger"
    fi
fi

# 2. injected layers become plain directories
if [ -x "$BIN" ] && [ -f "$WORK/injected.json" ]; then
    # The graph root containersnapd was installed with.
    GRAPHROOT=$(sed -n 's/.* --crio-storage \([^ ]*\).*/\1/p' "$UNIT" 2>/dev/null | head -1)
    [ -n "$GRAPHROOT" ] || GRAPHROOT=$(python3 "$EDITOR_PY" graphroot --conf "$CONF")
    systemctl stop containersnapd 2>/dev/null
    if ! "$BIN" --mode crio-revert --crio-storage "$GRAPHROOT" --data-root "$DATA_ROOT"; then
        say "ERROR: some injected layers could not be reverted (above); containersnapd"
        say "       is running again so they stay mounted. Fix the cause, run this again."
        systemctl start containersnapd
        exit 1
    fi
    say "every injected layer is a plain directory in $GRAPHROOT"
fi

# 3. service, binaries, data
if [ -f "$UNIT" ]; then
    systemctl disable --no-reload --now containersnapd 2>/dev/null
    rm -f "$UNIT"
    say "containersnapd stopped and removed"
fi
# One reload for every unit removed (it can take minutes on hosts with very
# large mount tables).
systemctl daemon-reload
rm -f "$BIN"
if [ -f "$DATA_ROOT/installed-mkfs.erofs" ]; then
    rm -f /usr/local/bin/mkfs.erofs "$DATA_ROOT/installed-mkfs.erofs"
    say "removed /usr/local/bin/mkfs.erofs (installed by crio-install.sh)"
fi
if [ "$KEEP_DATA" = 1 ]; then
    say "kept $WORK (--keep-data)"
elif [ -d "$WORK/store" ] && crio status config 2>/dev/null | grep -qF "$WORK/store"; then
    # An earlier release's empty read-only store, which the running CRI-O
    # lists until its next start: deleting it would break that CRI-O's
    # image operations.
    find "$WORK" -mindepth 1 -maxdepth 1 ! -name store -exec rm -rf {} +
    say "removed $WORK except store/, an earlier release's empty store the running CRI-O"
    say "  still lists; delete it after CRI-O's next start"
else
    rm -rf "$WORK"
    say "removed $WORK"
fi
rm -f "$DATA_ROOT/update_crio_config.py" "$DATA_ROOT/registries.cmd"
say "done"
# This script removes itself last.
[ "$(readlink -f "$0")" = "$DATA_ROOT/crio-rollback.sh" ] && rm -f "$DATA_ROOT/crio-rollback.sh"
rmdir "$DATA_ROOT" 2>/dev/null
exit 0
