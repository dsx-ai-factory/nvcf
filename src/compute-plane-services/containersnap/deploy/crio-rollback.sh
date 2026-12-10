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
# Order matters:
#   1. remove the registries.conf drop-in and its path unit; reload CRI-O
#      (SIGHUP). No new pull uses our store from here on.
#   2. remove the images CRI-O built on our store's layers (kubelet pulls them
#      from the registry again when needed). An image a container still uses
#      can't be removed: then stop with containersnapd still running, so the
#      operator can move those pods away (kubectl delete pod / drain) and run
#      this again.
#   3. stop containersnapd and unpublish every layer: the store is now empty.
#   4. remove our store from storage.conf. The running CRI-O keeps the empty
#      store loaded until its next start; nothing is in it, so nothing breaks.
#   5. remove containersnapd, detach our mounts and remove
#      <data root>/crio unless --keep-data. While the running
#      CRI-O still has the store loaded, its empty skeleton
#      (<data root>/crio/store, a few KiB) stays.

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
STORE=$DATA_ROOT/crio/store
WORK=$DATA_ROOT/crio

say() { echo "crio-rollback: $*"; }
crio_has_store() { crio status config 2>/dev/null | grep -F "imagestore=$STORE\"" >/dev/null; }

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

if [ -f "$STORE/overlay-layers/layers.json" ]; then
    # 2. images on our layers
    GRAPHROOT=$(python3 "$EDITOR_PY" graphroot --conf "$CONF")
    blocked=0
    while read -r kind id; do
        if [ "$kind" = image ]; then
            crictl rmi "$id" >/dev/null 2>&1
            # containers/storage removes the record but may report "layer
            # not known" for our read-only layer; check the record instead.
            if python3 "$EDITOR_PY" images-on-store --graphroot "$GRAPHROOT" --store "$STORE" | grep "^image $id\$" >/dev/null; then
                say "image $id is still in use"
                blocked=1
            else
                say "removed image $id (built on containersnap layers)"
            fi
        else
            say "container $id runs on containersnap layers"
            blocked=1
        fi
    done < <(python3 "$EDITOR_PY" images-on-store --graphroot "$GRAPHROOT" --store "$STORE")
    if [ "$blocked" = 1 ]; then
        say "ERROR: containers use layers from $STORE. Delete those pods (crictl ps -a)"
        say "       or drain the node, then run this script again. containersnapd keeps"
        say "       serving their layers meanwhile."
        exit 1
    fi

    # 3. unpublish every layer
    if [ -x "$BIN" ]; then
        systemctl stop containersnapd 2>/dev/null
        if ! "$BIN" --mode crio-unpublish --layer-store "$STORE" --crio-storage "$GRAPHROOT" --data-root "$DATA_ROOT"; then
            say "ERROR: layers in $STORE are in use again (a pull raced this script)."
            say "       containersnapd restarted; run this script again."
            systemctl start containersnapd
            exit 1
        fi
        say "store $STORE is empty"
    fi
fi

# 4. storage.conf, no restart
if grep -qF "\"$STORE\"" "$CONF" 2>/dev/null; then
    python3 "$EDITOR_PY" remove --conf "$CONF" --store "$STORE" || { say "ERROR: could not edit $CONF; stopping"; exit 1; }
    say "removed $STORE from $CONF (CRI-O drops it at its next start)"
fi

# 5. service, binaries, mounts, data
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
findmnt -rn -o TARGET | awk -v w="$WORK/" 'index($0, w) == 1' | sort -r | while read -r m; do
    umount -l "$m" && say "detached $m"
done
losetup -n -O NAME,BACK-FILE -l 2>/dev/null | awk -v w="$WORK/" 'index($2, w) == 1 {print $1}' | while read -r dev; do
    losetup -d "$dev" && say "released $dev"
done
if [ "$KEEP_DATA" = 1 ]; then
    say "kept $WORK (--keep-data)"
elif findmnt -rn -o TARGET | grep "^$WORK/" >/dev/null; then
    say "WARNING: mounts remain under $WORK; not deleting it"
elif crio_has_store; then
    find "$WORK" -mindepth 1 -maxdepth 1 ! -name store -exec rm -rf {} +
    say "removed $WORK except the empty store, which the running CRI-O still lists"
    say "  (until its next start; a reinstall reuses it)"
else
    rm -rf "$WORK"
    say "removed $WORK"
fi
rm -f "$DATA_ROOT/update_crio_config.py" "$DATA_ROOT/registries.cmd" "$DATA_ROOT/storage.conf.before-containersnap"
say "done"
# This script removes itself last.
[ "$(readlink -f "$0")" = "$DATA_ROOT/crio-rollback.sh" ] && rm -f "$DATA_ROOT/crio-rollback.sh"
rmdir "$DATA_ROOT" 2>/dev/null
exit 0
